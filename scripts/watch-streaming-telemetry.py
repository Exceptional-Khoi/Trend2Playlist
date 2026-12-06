#!/usr/bin/env python3
"""Read production Streaming progress and run a bounded local observation."""
import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
import subprocess
import time

CONTEXT = 'gke_api-youtube-271308_asia-southeast1-b_music'
NAMESPACE = 'music'
CHECKPOINTS = {
    'ingest_raw': 'ingest', 'insight_raw': 'insight-raw', 'rt_plays': 'plays-v2',
    'comment_samples': 'comment-samples', 'rt_mentions': 'mentions',
    'rt_charts': 'charts', 'recommend': 'recommend',
}


def kubectl(*args, timeout=55):
    result = subprocess.run(['kubectl', '--context', CONTEXT, '-n', NAMESPACE, *args],
                            capture_output=True, timeout=timeout)
    if result.returncode:
        raise RuntimeError(result.stderr.decode('utf8', errors='replace').strip())
    return result.stdout.decode('utf8', errors='replace')


def hdfs(*args):
    return kubectl('exec', 'hdfs-namenode-0', '--', 'hdfs', 'dfs', *args)


def utc():
    return datetime.now(timezone.utc).isoformat()


def checkpoints():
    bases = {name: '/checkpoints/' + slug for name, slug in CHECKPOINTS.items()}
    listing = hdfs('-ls', *(base + '/commits' for base in bases.values()))
    groups = {name: [] for name in bases}
    for line in listing.splitlines():
        path = line.split()[-1] if line.split() else ''
        for name, base in bases.items():
            if path.startswith(base + '/commits/') and path.rsplit('/', 1)[1].isdigit():
                groups[name].append(int(path.rsplit('/', 1)[1]))
    if not all(groups.values()):
        raise ValueError('At least one expected checkpoint has no committed batch')
    committed = {name: max(values) for name, values in groups.items()}
    raw_meta = hdfs('-cat', *(base + '/metadata' for base in bases.values()))
    decoder = json.JSONDecoder()
    metadata = {}
    for name in bases:
        item, consumed = decoder.raw_decode(raw_meta.lstrip())
        metadata[name] = item['id']
        raw_meta = raw_meta.lstrip()[consumed:]
    if raw_meta.strip():
        raise ValueError('Unexpected trailing HDFS checkpoint metadata')
    raw_offsets = hdfs('-cat', *(f'{base}/offsets/{committed[name]}' for name, base in bases.items()))
    groups = raw_offsets.split('v1\n')
    if groups[0] or len(groups) != len(bases) + 1:
        raise ValueError('Unexpected HDFS offsets format')
    return {name: {'path': base, 'query_id': metadata[name], 'batch': committed[name],
                   'offsets': json.loads(content.splitlines()[1])}
            for (name, base), content in zip(bases.items(), groups[1:])}


def lag(checkpoint):
    data = kubectl('exec', 'kafka-0', '--', '/opt/kafka/bin/kafka-get-offsets.sh',
                   '--bootstrap-server', 'kafka-bootstrap:9092', '--time', '-1',
                   '--topic', 'music[.].*')
    ends = {}
    for row in data.splitlines():
        topic, part, end = row.strip().split(':')
        ends[topic, part] = int(end)
    offsets = checkpoint['ingest_raw']['offsets']
    expected = {(topic, part) for topic, partitions in offsets.items() for part in partitions}
    if not expected or set(ends) != expected:
        raise ValueError('Kafka topic and partition sets differ from the ingest checkpoint')
    result = []
    for topic, part in sorted(ends):
        committed = offsets[topic][part]
        end = ends[topic, part]
        if end < committed:
            raise ValueError('Kafka end offset is behind committed HDFS offset')
        result.append(dict(topic=topic, partition=int(part), committed=committed,
                           end=end, lag=end - committed))
    return result


def downstream():
    code = """import json, urllib.request
endpoints = {'api': 'http://127.0.0.1:8000/api/health',
             'elasticsearch': 'http://elasticsearch:9200/_cluster/health?timeout=4s'}
report = {}
for name, url in endpoints.items():
    with urllib.request.urlopen(url, timeout=10) as response:
        payload = json.load(response)
        report[name] = {'http_status': response.status,
                        'result': payload.get('status') if name == 'elasticsearch' else payload}
print(json.dumps(report))
"""
    safe_code = f"exec(bytes.fromhex('{code.encode().hex()}'))"
    return json.loads(kubectl('exec', 'deployment/music-api', '-c', 'api', '--',
                             'python', '-c', safe_code))


def driver():
    items = json.loads(kubectl('get', 'pods', '-l', 'app=speed-layer', '-o', 'json'))['items']
    if len(items) != 1:
        raise ValueError(f'Expected one driver pod, found {len(items)}')
    pod = items[0]
    md = pod['metadata']
    container = next((c for c in pod['status'].get('containerStatuses', []) if c['name'] == 'driver'), {})
    terminated = container.get('lastState', {}).get('terminated', {})
    return dict(pod=md['name'], uid=md['uid'], node=pod['spec'].get('nodeName'),
                ready=container.get('ready', False), restart_count=container.get('restartCount'),
                last_termination={key: terminated[key] for key in ('reason', 'exitCode', 'finishedAt')
                                  if key in terminated})


def snapshot():
    state = checkpoints()
    return dict(utc=utc(), driver=driver(), checkpoints=state, kafka_lag=lag(state),
                downstream=downstream(), nodes=kubectl('top', 'nodes'),
                workloads=kubectl('top', 'pods', '-l', 'app in (speed-layer,spark-worker)'),
                jobs=kubectl('get', 'jobs', '--sort-by=.metadata.creationTimestamp'))


def telemetry(pod, minutes):
    logs = kubectl('logs', pod, '-c', 'driver', f'--since={minutes}m', '--limit-bytes=1048576')
    result = {'memory': [], 'progress': [], 'failures': []}
    for line in logs.splitlines():
        prefix, _, body = line.partition(' ')
        if prefix in ('DRIVER_MEMORY', 'STREAM_PROGRESS'):
            try:
                result['memory' if prefix == 'DRIVER_MEMORY' else 'progress'].append(json.loads(body))
            except ValueError:
                continue
        if ('StreamingQueryException' in line or 'OutOfMemoryError' in line
                or 'memory sample unavailable' in line):
            result['failures'].append(line[:180])
    return result


def observe(args):
    expected_uid = kubectl('get', 'namespace', NAMESPACE, '-o', 'jsonpath={.metadata.uid}').strip()
    if expected_uid != args.namespace_uid:
        raise ValueError('Deployment namespace UID does not match the approved scope')
    if args.duration_minutes is None:
        args.output.write_text(json.dumps(snapshot(), indent=2), encoding='utf8')
        return
    deadline = time.monotonic() + args.duration_minutes * 60
    count = 0
    with args.output.open('x', encoding='utf8') as output:
        while time.monotonic() < deadline:
            row = {'kind': 'sample', 'utc': utc()}
            try:
                if kubectl('get', 'namespace', NAMESPACE, '-o', 'jsonpath={.metadata.uid}').strip() != expected_uid:
                    raise ValueError('Namespace identity changed')
                row['driver'] = driver()
                row.update(telemetry(row['driver']['pod'], args.interval_seconds // 60 + 2))
                if row['memory']:
                    latest = row['memory'][-1]
                    if latest.get('limit_bytes') and latest.get('current_bytes') is not None:
                        ratio = latest['current_bytes'] / latest['limit_bytes']
                        row['memory_alert'] = next((level for level in (95, 90, 80)
                                                    if ratio >= level / 100), None)
                if count % 5 == 0:
                    row['snapshot'] = snapshot()
            except (ValueError, RuntimeError, subprocess.TimeoutExpired) as exc:
                row['error'] = str(exc)[:200]
            output.write(json.dumps(row) + '\n')
            output.flush()
            if row.get('error') == 'Namespace identity changed':
                break
            count += 1
            remaining = deadline - time.monotonic()
            if remaining > 0:
                time.sleep(min(args.interval_seconds, remaining))
        output.write(json.dumps({'kind': 'completed', 'utc': utc(), 'samples': count}) + '\n')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--namespace-uid', required=True)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--duration-minutes', type=int, choices=range(1, 1441), metavar='1..1440')
    parser.add_argument('--interval-seconds', type=int, choices=range(60, 601), default=60, metavar='60..600')
    observe(parser.parse_args())


if __name__ == '__main__':
    main()
