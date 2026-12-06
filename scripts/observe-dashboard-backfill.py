#!/usr/bin/env python3
"""Read committed chart files, chart-topic tails and Batch metadata from music."""
import argparse
from collections import Counter, defaultdict
from contextlib import contextmanager
from datetime import datetime, timezone
import io
import json
from pathlib import Path, PurePosixPath
import re
import socket
import subprocess
import sys
import time
from urllib.parse import unquote, urlsplit

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'tests'))
from cloud.readonly import ReadOnly
from cloud.safety import poll, sha256

TOPICS = ('music.charts', 'music.country-charts')
RAW = '/datalake/raw'
CHECKPOINT = '/checkpoints/ingest'
ALIAS = 'music-insights-batch-active'
MAX_SCAN_BYTES = 64 * 1024 * 1024


def hdfs(observer, *args):
    return subprocess.run(['kubectl', '--context', observer.scope['context'], '-n', 'music',
                           'exec', 'hdfs-namenode-0', '--', 'hdfs', 'dfs', *args],
                          check=True, capture_output=True, timeout=95).stdout


def files(observer, path):
    return {fields[-1]: int(fields[4]) for line in hdfs(observer, '-ls', path).decode().splitlines()
            if (fields := line.split()) and len(fields) >= 8 and fields[0][0] == '-'}


def bytes_for_files(observer, paths):
    # Binary stdout is captured directly, with known immutable file lengths.
    entries = list(paths.items())
    for i in range(0, len(entries), 35):
        group = entries[i:i+35]
        payload = memoryview(hdfs(observer, '-cat', *(path for path, _ in group)))
        if len(payload) != sum(size for _, size in group):
            raise ValueError('Length mismatch while reading committed HDFS files')
        cursor = 0
        for path, size in group:
            yield path, payload[cursor:cursor+size]
            cursor += size


def checkpoint(observer):
    committed = files(observer, CHECKPOINT+'/commits')
    batch = max(int(PurePosixPath(path).name) for path in committed if PurePosixPath(path).name.isdigit())
    metadata = json.loads(hdfs(observer, '-cat', CHECKPOINT+'/metadata'))
    offsets = [json.loads(line) for line in hdfs(observer, '-cat', CHECKPOINT+f'/offsets/{batch}').splitlines()[2:]]
    if len(offsets) != 1 or not set(TOPICS) <= set(offsets[0]):
        raise ValueError('Unexpected ingest checkpoint layout')
    return {'query_id': metadata['id'], 'batch': batch, 'offsets': {t: offsets[0][t] for t in TOPICS}}


def chart_files(observer, batch):
    root = RAW+'/_spark_metadata'
    files_by_name = {PurePosixPath(p).name: (p, size) for p, size in files(observer, root).items()}
    compact = max((int(name.split('.')[0]) for name in files_by_name
                   if re.fullmatch(r'\d+\.compact',name) and int(name.split('.')[0]) <= batch), default=-1)
    names = ([f'{compact}.compact'] if compact >= 0 else [])
    names += [str(n) for n in range(compact+1,batch+1)]
    if len(names)>35 or any(n not in files_by_name for n in names):
        raise ValueError('Raw sink commit log changed or has a gap')
    selected = {}
    for _, payload in bytes_for_files(observer, dict(files_by_name[n] for n in names)):
        version, *records = payload.tobytes().splitlines()
        if version != b'v1':
            raise ValueError('Unsupported Spark sink log')
        for line in records:
            row = json.loads(line)
            path = unquote(urlsplit(row['path']).path)
            if '..' in path.split('/') or not path.startswith(RAW+'/'):
                raise ValueError('Raw sink commit points outside expected directory')
            if path.split('/')[3] not in {'topic='+topic for topic in TOPICS}:
                continue
            if row['action'] == 'delete':
                selected.pop(path,None)
            elif row['action'] == 'add' and not row['isDir'] and path.endswith('.parquet'):
                selected[path] = row['size']
            else:
                raise ValueError('Unexpected raw chart sink record')
    if sum(selected.values()) > MAX_SCAN_BYTES or len(selected)>5000:
        raise ValueError('Chart Parquet exceeds observer budget')
    return selected


def projection(record):
    fields = ('data_provider','source','country_code','chart_scope','chart_id','period_type',
              'source_period','snapshot_id','crawled_ms','chart_size','rank','platform_id','track_key','metric_value')
    return {key:record.get(key) for key in fields}


def parquet_rows(observer, selected, bound, start, end):
    import pyarrow.parquet as pq
    states = Counter()
    result = []
    latest = {}
    positions = set()
    for path, payload in bytes_for_files(observer, selected):
        topic = path.split('/')[3].removeprefix('topic=')
        frame = pq.read_table(io.BytesIO(payload), columns=['partition','offset','value'])
        for row in frame.to_pylist():
            part, offset = str(row['partition']), row['offset']
            if offset >= bound[topic][part]:
                raise ValueError('Raw file contains offset outside capture bounds')
            position = topic,part,offset
            if position in positions:
                states['duplicate_offsets'] += 1
            positions.add(position)
            if (topic,part) not in latest or latest[topic,part]['offset'] < offset:
                latest[topic,part] = {'topic':topic,'partition':int(part),'offset':offset,
                                      'payload_sha256':sha256(row['value'].encode('utf8'))}
            try:
                value = json.loads(row['value'])
            except (ValueError,TypeError):
                states['malformed'] += 1
                continue
            day = value.get('source_period') if isinstance(value,dict) else None
            if isinstance(day,str) and start <= day <= end:
                result.append(dict(topic=topic,partition=int(part),offset=offset,value=projection(value),
                                   payload_sha256=sha256(row['value'].encode('utf8'))))
                states['in_window'] += 1
            else:
                states['outside_window_or_unknown'] += 1
    return result, states, list(latest.values())


def raw_sink_samples(observer, charts):
    checked=[]
    for item in charts:
        identifier = f"{item['topic']}:{item['partition']}:{item['offset']}"
        hit = observer.read('/music-insight-raw/_doc/'+identifier,'elasticsearch')
        value = hit['body'].get('_source',{}).get('value') if isinstance(hit['body'],dict) else None
        checked.append({**item,'es_status':hit['status'],
                        'payload_match':isinstance(value,str) and sha256(value.encode('utf8'))==item['payload_sha256']})
    return checked


@contextmanager
def kafka_brokers(observer):
    brokers = observer.env['KAFKA_BOOTSTRAP'].split(',')
    routes = {}
    for broker in brokers:
        host, _, port = broker.partition(':')
        if port!='9092' or not re.fullmatch(r'kafka-\d+\.kafka-headless\.music\.svc\.cluster\.local',host):
            raise ValueError('Unexpected live Kafka broker')
        pod = host.split('.')[0]
        process, log = observer._spawn(['kubectl','--context='+observer.scope['context'],'-n','music',
            'port-forward','pod/'+pod,':9092','--address=127.0.0.1'],'readonly-'+pod)
        def forwarding():
            if process.poll() is not None:
                raise RuntimeError('Kafka port-forward exited')
            return re.search(r'127\.0\.0\.1:(\d+)',log.read_text(encoding='utf8',errors='replace'))
        routes[host] = int(poll(forwarding,timeout=20,interval=.3)[1])

    getaddrinfo = socket.getaddrinfo
    def resolve(host, port, *args, **kwargs):
        if str(port)=='9092':
            if host not in routes:
                raise OSError('Kafka advertised a broker outside the observed scope')
            return getaddrinfo('127.0.0.1',routes[host],*args,**kwargs)
        return getaddrinfo(host,port,*args,**kwargs)

    socket.getaddrinfo = resolve
    try:
        yield brokers
    finally:
        socket.getaddrinfo = getaddrinfo


def kafka_tail(observer, offsets, start, end):
    from kafka import KafkaConsumer, TopicPartition
    with kafka_brokers(observer) as brokers:
        return read_tail(brokers, offsets, start, end)


def read_tail(brokers, offsets, start, end):
    from kafka import KafkaConsumer, TopicPartition
    consumer = None
    try:
        consumer = KafkaConsumer(bootstrap_servers=brokers,group_id=None,enable_auto_commit=False,
                                request_timeout_ms=10000,auto_offset_reset='none',api_version_auto_timeout_ms=8000)
        partitions = [TopicPartition(t,int(p)) for t in offsets for p in offsets[t]]
        for topic in offsets:
            if consumer.partitions_for_topic(topic)!={t.partition for t in partitions if t.topic==topic}:
                raise RuntimeError('Kafka partition set changed')
        beginning, ending = consumer.beginning_offsets(partitions), consumer.end_offsets(partitions)
        gaps, rows, bounds = [], [], defaultdict(dict)
        if sum(ending[t]-max(beginning[t],offsets[t.topic][str(t.partition)]) for t in partitions)>6000:
            raise RuntimeError('Kafka tail exceeds bounded observation budget')
        for t in partitions:
            cursor, earliest, latest = offsets[t.topic][str(t.partition)], beginning[t], ending[t]
            bounds[t.topic][str(t.partition)] = {'earliest':earliest,'committed':cursor,'end':latest}
            if cursor<earliest or cursor>latest:
                gaps.append([t.topic,t.partition,cursor,earliest,latest])
            if max(cursor,earliest)>=latest:
                continue
            consumer.assign([t])
            consumer.seek(t,max(cursor,earliest))
            deadline = time.monotonic()+10
            while consumer.position(t)<latest and time.monotonic()<deadline:
                for row in consumer.poll(timeout_ms=500,max_records=200).get(t,[]):
                    if row.offset>=latest:
                        continue
                    try:
                        value=json.loads(row.value)
                    except (ValueError,TypeError):
                        continue
                    day=value.get('source_period') if isinstance(value,dict) else None
                    if isinstance(day,str) and start<=day<=end:
                        rows.append(dict(topic=t.topic,partition=t.partition,offset=row.offset,value=projection(value),
                                         payload_sha256=sha256(row.value)))
            if consumer.position(t)<latest:
                gaps.append([t.topic,t.partition,'timed_out'])
        return {'rows':rows,'bounds':bounds,'gaps':gaps}
    finally:
        if consumer:
            consumer.close()


def batch_metadata(observer):
    def get(path):
        receipt = observer.read(path, 'elasticsearch')
        if receipt['status'] != 200:
            raise ValueError(f'Unexpected HTTP {receipt["status"]} while reading {path}')
        return receipt['body']
    active, = get('/_alias/'+ALIAS)
    manifest = json.loads(get(f'/{active}/_doc/manifest')['_source']['payload'])
    result = {'active':active,'manifest':manifest,
              'indices':get('/_cat/indices/'+ALIAS+'-v-*?format=json&bytes=b&h=index,store.size,pri.store.size,docs.count'),
              'allocation':get('/_cat/allocation?format=json&bytes=b&h=node,disk.used,disk.avail,disk.total'),
              'health':get('/_cluster/health'),
              'versions_hdfs':hdfs(observer,'-ls','-R','/views/dashboard/'+ALIAS).decode()}
    after = get('/_alias/'+ALIAS)
    if list(after) != [active]:
        raise ValueError('Active generation changed during observation')
    return result


def active_view_rows(observer, batch, start, end):
    import pyarrow.parquet as pq
    path=urlsplit(batch['manifest']['hdfs_path']).path
    if not path.startswith('/views/dashboard/'+ALIAS+'/run_id=') or '..' in path.split('/'):
        raise ValueError('Unexpected active view location')
    matched=files(observer,path+'/kind=lifecycle')
    if sum(matched.values())>16*1024*1024 or len(matched)>100:
        raise ValueError('Active lifecycle exceeds read budget')
    output=[]
    for _, payload in bytes_for_files(observer,matched):
        for view in pq.read_table(io.BytesIO(payload),columns=['payload']).to_pylist():
            for capture in json.loads(view['payload']):
                day=capture.get('period')
                if not (capture['complete'] and isinstance(day,str) and start<=day<=end):
                    continue
                output.extend({'value':projection(row)} for row in capture['rows'])
    return output


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--scope',required=True,type=Path)
    parser.add_argument('--manifest',required=True,type=Path)
    parser.add_argument('--output',required=True,type=Path)
    args = parser.parse_args()
    plan = json.loads(args.manifest.read_bytes())
    scope = json.loads(args.scope.read_text(encoding='utf-8-sig'))
    observer = ReadOnly(scope,ROOT,args.output,'music')
    args.output.mkdir(parents=True,exist_ok=True)
    try:
        observer.observe_open()
        namespace_uid=observer.kube('get','namespace','music','-o','jsonpath={.metadata.uid}').strip()
        health=observer.read('/api/health')
        observer.save('api-health.json',health)
        batch = batch_metadata(observer)
        observer.save('batch.json',batch)
        view_rows = active_view_rows(observer,batch,plan['start'],plan['end'])
        before = checkpoint(observer)
        selected = chart_files(observer,before['batch'])
        observer.save('raw-file-inventory.json',{'bytes':sum(selected.values()),'files':selected})
        kafka = kafka_tail(observer,before['offsets'],plan['start'],plan['end'])
        observer.save('kafka-tail.json',kafka)
        rows, states, latest_chart_offsets = parquet_rows(observer,selected,before['offsets'],plan['start'],plan['end'])
        sample=raw_sink_samples(observer,latest_chart_offsets)
        observer.save('raw-sink-samples.json',sample)
        after = checkpoint(observer)
        if before['query_id'] != after['query_id'] or before['batch'] > after['batch']:
            raise ValueError('Streaming checkpoint changed identity or regressed')
        result = {'context':scope['context'],'namespace':'music','namespace_uid':namespace_uid,
                  'obs_utc':datetime.now(timezone.utc).isoformat(),
                  'manifest_sha256':sha256(args.manifest.read_bytes()),'checkpoint':before,'checkpoint_after':after,
                  'kafka':kafka,'raw_rows':rows,'active_view_rows':view_rows,'raw_scan':states,'raw_files':len(selected),
                  'raw_bytes':sum(selected.values()),'raw_sink_samples':sample,'active':batch['active']}
        observer.save('inventory.json',result)
        print(json.dumps({k:v for k,v in result.items() if k not in ('raw_rows','active_view_rows','kafka','raw_sink_samples')},ensure_ascii=False))
    finally:
        observer.close()


if __name__ == '__main__':
    main()
