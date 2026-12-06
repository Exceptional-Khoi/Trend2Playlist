#!/usr/bin/env python3
"""Publish verified historical charts with durable per-record acknowledgments."""
import argparse
from collections import Counter, defaultdict
import csv
from datetime import datetime, timezone
from hashlib import sha256
import json
from pathlib import Path
import sqlite3
import sys
import time
import runpy
from urllib.parse import urlsplit

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'crawler'))
from country_markets import configured_country_markets

TOPIC = 'music.country-charts'
PROVIDERS = {'spotify_kworb', 'youtube_kworb', 'youtube_charts', 'zing', 'apple_music_rss', 'itunes_rss'}
PRODUCTION = 'gke_api-youtube-271308_asia-southeast1-b_music'
ALLOWED_HOSTS = {
    'spotify_kworb': {'kworb.net','www.kworb.net'}, 'youtube_kworb': {'kworb.net','www.kworb.net'},
    'youtube_charts': {'charts.youtube.com'}, 'zing': {'zingmp3.vn'},
    'apple_music_rss': {'rss.marketingtools.apple.com'}, 'itunes_rss': {'itunes.apple.com'},
}


def capture_key(row):
    return (row.get('data_provider') or row.get('source'),
            row.get('country_code') or row.get('chart_scope'),row.get('period_type'),row.get('source_period'))


def entry_key(entry):
    return tuple(entry[k] for k in ('source','country','period_type','requested_period'))


def uri_matches(value, provider):
    parsed = urlsplit(value or '')
    return parsed.scheme=='https' and parsed.hostname in ALLOWED_HOSTS.get(provider,set()) and not parsed.username


def profile(rows):
    """Compare identity, rank and metric without modifying the recorded capture."""
    return tuple(sorted(((r['rank'],str(r.get('platform_id') or r.get('track_key')),r.get('metric_value'))
                         for r in rows if type(r.get('rank')) is int and 1<=r['rank']<=20),
                        key=lambda x:(x[0],x[1])))


def same_capture(expected, observed):
    return len(expected)==len(observed) and all(
        a[:2]==b[:2] and (a[2] is None or b[2] is None or a[2]==b[2]) for a,b in zip(expected,observed))


def snapshots(evidence):
    by_period = defaultdict(lambda:defaultdict(list))
    for item in evidence:
        row = item['value']
        key = capture_key(row)
        by_period[key][(row.get('chart_id'),row.get('snapshot_id'),row.get('crawled_ms'))].append(row)
    return by_period


def validate_archive(root, entry):
    provider,country,edition,day=entry_key(entry)
    if (edition not in ('daily','weekly') or day!=entry.get('verified_source_period')
            or not uri_matches(entry.get('source_url'),provider) or not entry.get('snapshot_complete')):
        raise ValueError('Capture provenance or source period is invalid')
    if datetime.strptime(day,'%Y-%m-%d').date().isoformat()!=day:
        raise ValueError('Source period must use ISO date format')
    file = (root / entry['file']).resolve()
    if file.parent != root/provider:
        raise ValueError('Capture filename outside its provider directory')
    content=file.read_bytes()
    if sha256(content).hexdigest()!=entry.get('sha256'):
        raise ValueError('Capture checksum mismatch')
    records=[json.loads(line) for line in content.splitlines()]
    rows=[item['value'] for item in records]
    if (entry.get('valid_records') != 20 or len(rows)!=20
            or any(type(r.get('rank')) is not int for r in rows)
            or [r['rank'] for r in rows]!=list(range(1,21))
            or len({r.get('platform_id') or r.get('track_key') for r in rows})!=20
            or len({(r.get('chart_id'),r.get('snapshot_id'),r.get('crawled_ms')) for r in rows})!=1):
        raise ValueError('Capture does not establish one complete, unique Top 20')
    for item,row in zip(records,rows):
        metric=row.get('metric_value')
        if (capture_key(row)!=(provider,country,edition,day) or row.get('record_type') not in (None,'chart_entry')
                or row.get('historical_backfill') is not True or row.get('chart_size')!=20 or item.get('topic')!=TOPIC
                or not all(isinstance(row.get(field),str) and row[field].strip()
                           for field in ('chart_id','title','track_key'))
                or type(row['crawled_ms']) is not int or row['crawled_ms']<=0
                or not (row.get('platform_id') or row.get('track_key'))
                or not uri_matches(row.get('source_url') or entry.get('source_url'),provider)
                or metric is not None and (type(metric) not in (int,float) or not 0<=metric<float('inf'))):
            raise ValueError('Capture row is invalid or disagrees with manifest')
        # The earlier lifecycle export omitted this field. A complete ranked
        # chart still identifies the kind, while source dates are never filled in.
        row['record_type']='chart_entry'
    return records,len(content),sum(len(encoded(row)) for row in rows)


def encoded(value):
    return json.dumps(value,ensure_ascii=False,allow_nan=False).encode('utf8')


def classify(manifest, inventory, budgets, countries):
    root=manifest.resolve().parent
    plan=json.loads(manifest.read_bytes())
    binding=sha256(manifest.read_bytes()).hexdigest()
    fresh_source=(inventory and inventory.get('manifest_sha256')==binding and
                  inventory.get('namespace')=='music' and inventory.get('context')==PRODUCTION
                  and not inventory['kafka']['gaps'])
    raw=snapshots(inventory.get('raw_rows',[]) if inventory else [])
    pending=snapshots(inventory.get('kafka',{}).get('rows',[]) if inventory else [])
    views=snapshots(inventory.get('active_view_rows',[]) if inventory else [])
    states=[]
    candidates=[]
    counts=Counter(entry_key(item) for item in plan['entries'])
    for entry in plan['entries']:
        key=entry_key(entry)
        item=dict(zip(('source','country','edition','period'),key),
                  source_url=entry.get('source_url'), records_in_archive=0, archive_bytes=0, payload_bytes=0,
                  active_view='NOT_OBSERVED' if not inventory or 'active_view_rows' not in inventory else 'ABSENT')
        states.append(item)
        if counts[key]!=1:
            item.update(state='FAILED',reason='Duplicate manifest capture key')
            continue
        if entry['status']!='SUCCESS':
            item.update(state=entry['status'],reason=entry.get('reason'))
            continue
        if not entry.get('file'):
            item.update(state='NEEDS_VERIFICATION',reason='Manifest does not provide a capture file')
            continue
        try:
            records,size,payload=validate_archive(root,entry)
            expected=profile([record['value'] for record in records])
        except (OSError,KeyError,ValueError,TypeError) as exc:
            item.update(state='FAILED',reason=str(exc))
            continue
        item.update(records_in_archive=len(records),archive_bytes=size,payload_bytes=payload,sha256=entry['sha256'])
        for captured in views[key].values():
            if same_capture(expected,profile(captured)):
                item['active_view']='EXACT_TOP20'
                break
        hdfs_match=any(same_capture(expected,profile(capture)) for capture in raw[key].values())
        if hdfs_match:
            item.update(state='ALREADY_INGESTED',reason='Exact ranked Top 20 found in committed HDFS Parquet')
        elif not fresh_source:
            item.update(state='NEEDS_VERIFICATION',reason='Live Kafka and committed HDFS coverage not established')
        elif raw[key] or pending[key]:
            item.update(state='NEEDS_VERIFICATION',reason='Same source period exists in raw/Kafka with a different or partial capture')
        elif any(row[2] is None for row in expected):
            item.update(state='NEEDS_VERIFICATION',reason='Legacy projection omits the source metric; verify the original capture')
        else:
            item.update(state='READY_TO_INGEST',reason='Verified archive and no matching period at observed HDFS/Kafka boundary')
            if key[1] in countries:
                candidates.append((item,records))
    priority={market:order for order,market in enumerate(countries)}
    chosen=[]
    used=Counter()
    for item,records in sorted(candidates,key=lambda x:(priority[x[0]['country']],x[0]['period'],x[0]['edition'],x[0]['source'])):
        next_size=used+Counter(periods=1,records=len(records),bytes=item['payload_bytes'])
        if any(next_size[k]>budgets[k] for k in budgets):
            break
        used=next_size
        chosen.append((item,records))
    receipt={'manifest_sha256':binding,'context':inventory.get('context') if inventory else None,
             'inventory_sha256':sha256(encoded(inventory)).hexdigest() if inventory else None,
             'obs_utc':inventory.get('obs_utc') if inventory else None,
             'checkpoint':inventory.get('checkpoint') if inventory else None,'limits':budgets,
             'selection':[item for item,_ in chosen],'selected':dict(used),'states':dict(Counter(x['state'] for x in states)),
             'inventory_complete':bool(fresh_source)}
    receipt['plan_sha256']=sha256(encoded(receipt)).hexdigest()
    return receipt,states,[records for _,records in chosen]


def record_id(value):
    key = [value[field] for field in ('data_provider', 'country_code', 'chart_id', 'period_type', 'source_period')]
    key.append(value.get('platform_id') or value['track_key'])
    return sha256(json.dumps(key, ensure_ascii=False, separators=(',', ':')).encode()).hexdigest()


def prepare_ledger(database):
    database.execute('''CREATE TABLE IF NOT EXISTS deliveries (
        scope TEXT NOT NULL, identity TEXT NOT NULL, state TEXT NOT NULL,
        partition INTEGER, offset INTEGER, payload_sha256 TEXT, PRIMARY KEY(scope, identity)
    )''')
    if 'payload_sha256' not in {column[1] for column in database.execute('PRAGMA table_info(deliveries)')}:
        database.execute('ALTER TABLE deliveries ADD COLUMN payload_sha256 TEXT')
    database.commit()


def ledger_rows(database, namespace):
    return list(database.execute('SELECT identity,state,partition,offset FROM deliveries WHERE scope=?',
                                 (namespace,)))


def publish(producer, database, namespace, captures, interval=0):
    prepare_ledger(database)
    if any(state!='acked' for _,state,_,_ in ledger_rows(database,namespace)):
        raise RuntimeError('Unresolved Kafka delivery; reconcile the ledger against Kafka/HDFS')
    for series in captures:
        for item in series:
            value = item['value']
            identity = record_id(value)
            payload = json.dumps(value, ensure_ascii=False, allow_nan=False).encode('utf8')
            payload_sha=sha256(payload).hexdigest()
            if len(payload) > 65536:
                raise ValueError('Record exceeds 64 KiB')
            with database:
                inserted = database.execute('''INSERT OR IGNORE INTO deliveries
                    (scope,identity,state,partition,offset,payload_sha256) VALUES (?,?,?,NULL,NULL,?)''',
                                            (namespace,identity,'pending',payload_sha)).rowcount
            if not inserted:
                state, earlier_sha = database.execute('SELECT state,payload_sha256 FROM deliveries WHERE scope=? AND identity=?',
                                                     (namespace,identity)).fetchone()
                if state != 'acked':
                    raise RuntimeError(f'Unresolved Kafka delivery {identity}; reconcile broker offsets before rerun')
                if earlier_sha != payload_sha:
                    raise RuntimeError('Previously acknowledged identity has a different or unverified payload hash')
                continue
            # A process/network error after send leaves a pending entry, never an automatic replay.
            ack = producer.send(TOPIC, key=identity.encode(), value=payload).get(timeout=20)
            with database:
                database.execute('UPDATE deliveries SET state=?, partition=?, offset=? WHERE scope=? AND identity=?',
                                 ('acked', ack.partition, ack.offset, namespace, identity))
            yield dict(record_id=identity, topic=TOPIC, partition=ack.partition, offset=ack.offset,
                       period_type=value['period_type'], period=value['source_period'])
            if interval:
                time.sleep(interval)


def end_offsets(proof):
    return {t:{int(part):r['end'] for part,r in parts.items()} for t,parts in proof['bounds'].items()}


def verify_offset_fence(approved, current, previous, planned_ids):
    expected=end_offsets(approved)
    advances=defaultdict(list)
    if any(state!='acked' for _,state,_,_ in previous):
        raise RuntimeError('Pending Kafka ACK must be reconciled before resume')
    for identity, _, part, offset in previous:
        if identity in planned_ids and offset>=expected[TOPIC][part]:
            advances[part].append(offset)
    for part, offsets in advances.items():
        low=expected[TOPIC][part]
        if sorted(offsets)!=list(range(low,low+len(offsets))):
            raise RuntimeError('Ledger offsets are not contiguous with the prior observation')
        expected[TOPIC][part]+=len(offsets)
    if current['gaps'] or end_offsets(current)!=expected:
        raise RuntimeError('Chart-topic offsets changed outside the approved plan; reconcile and replan')


def reconcile_deliveries(inventory, previous, hashes):
    raw={(r['topic'],r['partition'],r['offset']):(record_id(r['value']),r.get('payload_sha256'))
         for r in inventory['raw_rows'] if all(r['value'].get(k) for k in
             ('data_provider','country_code','chart_id','period_type','source_period')) and
             (r['value'].get('platform_id') or r['value'].get('track_key'))}
    offsets=inventory['checkpoint']['offsets'][TOPIC]
    result=[]
    for identity,status,part,offset in previous:
        key=(TOPIC,part,offset)
        if status!='acked':
            state='PENDING_ACK'
        elif offsets.get(str(part),-1)<=offset:
            state='AWAITING_CHECKPOINT'
        elif hashes.get(identity) and raw.get(key)==(identity,hashes[identity]):
            state='HDFS_VERIFIED'
        else:
            state='NEEDS_VERIFICATION'
        result.append({'record_id':identity,'partition':part,'offset':offset,'state':state})
    return result


def check_streaming_driver(observer):
    workload=json.loads(observer.kube('get','pods','-n','music','-l','app=speed-layer','-o','json'))
    pods=[pod for pod in workload['items'] if not pod['metadata'].get('deletionTimestamp')]
    if len(pods)!=1:
        raise RuntimeError('Expected one live Streaming driver')
    driver=next(c for c in pods[0]['status']['containerStatuses'] if c['name']=='driver')
    if not driver.get('ready') or not driver.get('state',{}).get('running'):
        raise RuntimeError('Streaming driver has not returned Ready')
    oom=driver.get('lastState',{}).get('terminated',{})
    if oom.get('reason')=='OOMKilled':
        elapsed=datetime.now(timezone.utc)-datetime.fromisoformat(oom['finishedAt'].replace('Z','+00:00'))
        if elapsed.total_seconds()<1800:
            raise RuntimeError('Streaming driver OOMKilled within the last 30 minutes')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('manifest', type=Path)
    parser.add_argument('--country', action='append', default=[])
    mode=parser.add_mutually_exclusive_group()
    mode.add_argument('--dry-run', action='store_true')
    mode.add_argument('--execute', action='store_true')
    mode.add_argument('--postflight', action='store_true')
    parser.add_argument('--inventory',type=Path,help='Fresh observe-dashboard-backfill.py inventory.json')
    parser.add_argument('--output',type=Path)
    parser.add_argument('--scope',type=Path)
    parser.add_argument('--approval',type=Path)
    parser.add_argument('--ledger', type=Path)
    parser.add_argument('--max-captures','--max-periods',dest='max_periods',type=int,default=4)
    parser.add_argument('--max-records',type=int,default=80)
    parser.add_argument('--max-bytes',type=int,default=131072)
    args = parser.parse_args()
    configured = [market.upper() for market in configured_country_markets()]
    markets = list(dict.fromkeys(market.upper() for market in args.country)) or configured
    if (not set(markets)<=set(configured) or not 1<=args.max_periods<=8
            or not 20<=args.max_records<=160 or not 1024<=args.max_bytes<=262144):
        parser.error('Keep configured markets and budgets of 1–8 periods, 20–160 records and at most 256 KiB')
    inventory = json.loads(args.inventory.read_bytes()) if args.inventory else None
    namespace=PRODUCTION+'/music/'+TOPIC
    if args.postflight:
        if (not args.ledger or not args.ledger.is_file() or not inventory
                or inventory.get('context')!=PRODUCTION or inventory.get('namespace')!='music'):
            parser.error('Postflight requires a persistent ledger and a current production observation')
        with sqlite3.connect(args.ledger.resolve().as_uri()+'?mode=ro',uri=True) as db:
            columns={column[1] for column in db.execute('PRAGMA table_info(deliveries)')}
            hashes=(dict(db.execute('SELECT identity,payload_sha256 FROM deliveries WHERE scope=?',(namespace,)))
                    if 'payload_sha256' in columns else {})
            result=reconcile_deliveries(inventory,ledger_rows(db,namespace),hashes)
        if args.output:
            args.output.mkdir(parents=True,exist_ok=True)
            (args.output/'postflight.json').write_bytes(encoded(result))
        print(json.dumps(dict(Counter(item['state'] for item in result))))
        return
    receipt,states,captures=classify(args.manifest,inventory,
        {'periods':args.max_periods,'records':args.max_records,'bytes':args.max_bytes},markets)
    if args.output:
        args.output.mkdir(parents=True,exist_ok=True)
        (args.output/'rollout-plan.json').write_bytes(encoded(receipt))
        (args.output/'period-readiness.json').write_bytes(encoded(states))
        with (args.output/'period-readiness.csv').open('w',encoding='utf-8-sig',newline='') as report:
            writer=csv.DictWriter(report,fieldnames=list(dict.fromkeys(k for state in states for k in state)))
            writer.writeheader()
            writer.writerows(states)
    print(json.dumps({'plan_sha256':receipt['plan_sha256'],'selected':receipt['selected'],
                      'states':receipt['states'],'mode':'execute' if args.execute else 'dry-run'}))
    if not args.execute:
        return
    if not all((args.ledger,args.output,args.approval,args.scope,receipt['inventory_complete'],captures)):
        parser.error('Execute requires an explicitly approved live plan, scope, output and persistent ledger')
    approval = json.loads(args.approval.read_bytes())
    if approval != {'action':'ingest-backfill-kafka','context':PRODUCTION,'namespace':'music',
                    'plan_sha256':receipt['plan_sha256']}:
        parser.error('Approval must match exactly the action, live target and plan digest')
    if not 0 <= (datetime.now(timezone.utc)-datetime.fromisoformat(receipt['obs_utc'])).total_seconds() <= 600:
        parser.error('The approved live observation has expired')
    scope=json.loads(args.scope.read_text(encoding='utf-8-sig'))
    if scope.get('context')!=PRODUCTION:
        parser.error('This production execute path requires the explicit application context')
    live=runpy.run_path(str(Path(__file__).with_name('observe-dashboard-backfill.py')))
    observer=live['ReadOnly'](scope,live['ROOT'],args.output/'execute-preflight','music')
    from kafka import KafkaProducer
    try:
        observer.observe_open()
        check_streaming_driver(observer)
        uid=observer.kube('get','namespace','music','-o','jsonpath={.metadata.uid}').strip()
        live_batch=live['batch_metadata'](observer)
        disk=live['hdfs'](observer,'-df','/').decode().splitlines()[-1].split()
        metadata_disk=observer.kube('exec','-n','music','hdfs-namenode-0','--','df','-Pk','/data').splitlines()[-1].split()
        nodes=observer.kube('top','nodes','--no-headers').splitlines()
        usage=[(int(line.split()[2].rstrip('%')),int(line.split()[4].rstrip('%'))) for line in nodes]
        current=live['checkpoint'](observer)
        if (live_batch['health']['status']!='green' or not live_batch['allocation']
                or min(int(node['disk.avail']) for node in live_batch['allocation'])<2*1024**3
                or int(disk[-2])<2*1024**3
                or int(metadata_disk[-3])<256*1024
                or len(usage)!=3 or any(cpu>=80 or memory>=80 for cpu,memory in usage)
                or uid!=inventory.get('namespace_uid') or current['query_id']!=receipt['checkpoint']['query_id']
                or current['batch']<receipt['checkpoint']['batch']):
            raise RuntimeError('Resource or checkpoint preflight failed')
        with live['kafka_brokers'](observer) as brokers:
            tail=live['read_tail'](brokers,current['offsets'],'1900-01-01','1900-01-01')
            if sum(data['end']-data['committed'] for parts in tail['bounds'].values()
                   for data in parts.values())>200:
                raise RuntimeError('Live chart-topic lag exceeds 200 offsets')
            with sqlite3.connect(args.ledger) as ledger, (args.output/'producer-acks.jsonl').open('ab') as log:
                prepare_ledger(ledger)
                ids={record_id(record['value']) for group in captures for record in group}
                verify_offset_fence(inventory['kafka'],tail,ledger_rows(ledger,namespace),ids)
                producer=KafkaProducer(bootstrap_servers=brokers,acks='all',enable_idempotence=True,
                                       retries=3,max_in_flight_requests_per_connection=1,max_block_ms=10000)
                try:
                    for ack in publish(producer,ledger,namespace,captures,interval=.2):
                        log.write(encoded(ack)+b'\n'); log.flush()
                        print(json.dumps(ack),flush=True)
                finally:
                    producer.close(timeout=15)
    finally:
        observer.close()


if __name__ == '__main__':
    main()
