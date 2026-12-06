import json
import math
import time
import urllib.parse

import pytest

from .cases import case
from .harness import ObservationUnavailable
from .safety import poll
from .test_e2e_pipeline import hits
from .storage_audit import FRESH_HDFS_CODE,assert_fresh_acks


@case('CR-001','Driver restart resumes same checkpoint query without raw duplication',200,kind='reliability',destructive=True,timeout=500)
def test_driver_checkpoint_recovery(stack,dataset):
    first=dataset.publish([dataset.event('before')],'music.events');stack.await_records(first)
    before=stack.rpc('checkpoints');stack.restart('speed-layer')
    poll(lambda:stack.rpc('checkpoints'),lambda c:'plays' in c,timeout=120,interval=3,guard=stack.guard)
    second=dataset.publish([dataset.event('after')],'music.events');proof=stack.await_records(second,timeout=240)
    after=stack.rpc('checkpoints')
    assert all(after[k]['query_id']==before[k]['query_id'] for k in before if k in after)
    observed=stack.rpc('hdfs_records')['rows']
    for ack in first+second:
        assert sum((r['topic'],r['partition'],r['offset'])==(ack['topic'],ack['partition'],ack['offset']) for r in observed)==1
    poll(lambda: hits(stack,'music-rt-plays',{'match':{'track_key':dataset.track()}}),
         lambda rows: sum(r['_source']['plays'] for r in rows)==2,timeout=120,interval=3,guard=stack.guard)


@pytest.mark.parametrize('app',['spark-worker','music-api','kafka','hdfs-datanode'])
@case('CR-002','Owned component restart retains acknowledged records',210,kind='reliability',destructive=True,timeout=500)
def test_component_restart(stack,dataset,app):
    before=dataset.publish([dataset.event('before')],'music.events');stack.await_records(before)
    inflight=dataset.publish([dataset.event('inflight')],'music.events')
    stack.restart(app)
    after=dataset.publish([dataset.event('after')],'music.events');stack.await_records(before+inflight+after,timeout=240)
    poll(lambda: hits(stack,'music-rt-plays',{'match':{'track_key':dataset.track()}}),
         lambda rows: sum(r['_source']['plays'] for r in rows)==3,timeout=120,interval=3,guard=stack.guard)
    assert stack.http('/api/health')['status']==200
    if app=='hdfs-datanode':
        fresh=json.loads(stack.exec('qa-agent',['python','-u','-c',FRESH_HDFS_CODE],timeout=120))
        assert_fresh_acks(before+inflight+after,fresh)
        stack.trace('fresh_storage_after_fault','PASS',fresh)


@case('CR-003','Real ES unavailable then restored with checkpoint retry recovery',35,kind='reliability',destructive=True,timeout=620)
def test_es_outage(stack,dataset):
    before = dataset.chart_rows([dataset.track('before')])
    settled = dataset.publish(before)
    stack.await_records(settled)
    try:
        stack.es_fault('unavailable')
        # Kubernetes may remove the API from its Service when dependency readiness
        # fails. A request from the pod to loopback distinguishes API behavior.
        script = """import urllib.error
import urllib.request
try:
    with urllib.request.urlopen("http://127.0.0.1:8000/api/insights/lifecycle?days=7", timeout=15) as response:
        print(response.status)
except urllib.error.HTTPError as exc:
    print(exc.code)
"""
        command = f"exec(bytes.fromhex('{script.encode().hex()}'))"
        status = int(stack.exec('music-api', ['python', '-c', command]).strip())
        stack.trace('outage_api', 'OBSERVED', {'status': status, 'transport': 'pod-loopback'})
        assert status == 503
        published_ms = int(time.time() * 1000)
        records = dataset.chart_rows([dataset.track('during')], chart_id=dataset.prefix + '-outage')
        pending = dataset.publish(records)

        def sink_attempts():
            lines = stack.kube('logs', '-n', stack.namespace, 'deployment/es-gate', '--tail=300')
            records = [json.loads(line.removeprefix('QA_ES_FAULT ')) for line in lines.splitlines()
                       if line.startswith('QA_ES_FAULT ')]
            # The connector can fail while discovering the cluster, before bulk writes.
            connector = ('elasticsearch-hadoop', 'es-hadoop', 'commons-httpclient', '(java/')
            return [record for record in records if record['time_ms'] >= published_ms
                    and (any(name in record.get('agent', '').lower() for name in connector)
                         or '/music-insight-raw/' in record['path'])]
        attempts = poll(sink_attempts, timeout=105, interval=4, guard=stack.guard)
        stack.trace('real_sink_outage_observed', 'PASS', attempts)
        invisible = stack.http('/music-insight-raw/_mget', method='POST',
                               body={'ids': [pending[0]['doc_id']]}, service='elasticsearch')
        assert invisible['status'] == 200 and not invisible['body']['docs'][0]['found']
        stack.trace('pre_restore_checkpoints', 'OBSERVED', stack.rpc('checkpoints'))
    finally:
        restored = time.monotonic()
        stack.es_fault('')
    after = dataset.chart_rows([dataset.track('after')], chart_id=dataset.prefix + '-restored')
    accepted = dataset.publish(after)
    acks = settled + pending + accepted
    proof = stack.await_records(acks, timeout=210)
    recovered = {document['_id'] for document in proof['es']['body']['docs'] if document['found']}
    assert recovered == {ack['doc_id'] for ack in acks}
    for ack in acks:
        key = tuple(ack[field] for field in ('topic', 'partition', 'offset'))
        assert sum(tuple(row[field] for field in ('topic', 'partition', 'offset')) == key
                   for row in proof['hdfs']['rows']) == 1

    def ready_insights():
        try:
            return dataset.insights('lifecycle')
        except ObservationUnavailable:
            return None

    response = poll(ready_insights, lambda value: value is not None and value['status'] == 200,
                    timeout=70, interval=3, guard=stack.guard)
    expected_titles = {row['title'] for row in before + records + after}
    assert expected_titles <= {item['title'] for item in response['body']['items']}
    stack.trace('es_recovery', 'PASS', {'doc_ids': sorted(recovered), 'acked_records': len(acks),
                'logical_duplicates': 0, 'data_loss': 0, 'api_status': response['status'],
                'restore_to_api_seconds': time.monotonic() - restored})


@case('CR-004','Real ES latency still permits chart reads',230,kind='reliability',destructive=True,timeout=300)
def test_dependency_latency(stack,dataset):
    try:
        stack.es_fault('latency')
        result=dataset.insights('lifecycle')
        stack.trace('latency_fault_requests','MEASURED',result)
        assert result['status']==200
    finally:
        stack.es_fault('')

def _percentile(values, quantile):
    samples = sorted(values)
    return samples[math.ceil(quantile * len(samples)) - 1]


@case('D1-PERF-001', 'Three bounded producer rates reconciled with Kafka, Spark and HDFS', 20,
      kind='performance', timeout=900)
def test_bounded_ingestion_and_api_latency(stack, dataset):
    all_results = []
    for rate in (5, 10, 20):
        rows = [dataset.event(f'r{rate}-{number}') for number in range(60)]
        messages = dataset.messages(rows, 'music.events')
        started = time.monotonic()
        acks = stack.rpc('publish', {'messages': messages, 'rate': rate}, timeout=80)
        duration = time.monotonic() - started
        assert len(acks) == len(rows)
        positions = {(a['topic'], a['partition'], a['offset']) for a in acks}
        observed = stack.rpc('observe', {'positions': acks}, timeout=90)
        assert {(a['topic'], a['partition'], a['offset']) for a in observed} == positions
        after_send = stack.rpc('checkpoints')
        committed = {}
        for line in after_send.get('ingest', {}).get('offset_log', []):
            if isinstance(line, dict):
                committed.update(line.get('music.events', {}))
        ending = stack.rpc('end_offsets')['music.events']
        lag = (sum(max(0, offset - committed.get(partition, 0)) for partition, offset in ending.items())
               if committed else None)
        proof = stack.await_records(acks, timeout=130)
        durable_at = time.monotonic()
        stored = [row for row in proof['hdfs']['rows']
                  if (row['topic'], row['partition'], row['offset']) in positions]
        assert len(stored) == len(rows) and len(positions) == len(rows)
        assert {json.loads(row['value'])['event_id'] for row in stored} == {row['event_id'] for row in rows}
        api_samples = [dataset.insights('lifecycle') for _ in range(5)]
        assert all(result['status'] == 200 for result in api_samples)
        samples = [item['latency_ms'] for item in api_samples]
        metrics = stack.http('/music-metrics-history/_search', method='POST', body={
            'size': 10, 'sort': [{'ts_ms': 'desc'}], 'query': {'bool': {'filter': [
                {'match_phrase': {'query': 'ingest_raw'}},
                {'range': {'ts_ms': {'gte': acks[0]['ack_ms']}}},
                {'range': {'input_rows': {'gt': 0}}},
            ]}}}, service='elasticsearch')
        stat = {'target_events_s': rate, 'acked_events': len(acks), 'reconciled_events': len(stored),
                'send_wall_seconds': duration, 'producer_events_s': len(acks) / duration,
                'lag_snapshot': lag, 'api_sample_count': len(samples),
                'api_latency_ms': {name: _percentile(samples, p)
                                   for name, p in [('p50', .5), ('p95', .95), ('p99', .99)]},
                'hdfs_observed_batch_id': proof['checkpoints']['ingest']['batch_id'],
                'spark_progress': metrics['body'] if metrics['status'] == 200 else None,
                'after_send_to_hdfs_verified_seconds': durable_at - started - duration,
                'es_progress_search_took_ms': metrics['body'].get('took') if metrics['status'] == 200 else None}
        try:
            stat['pod_metrics'] = stack.request('GET', '/apis/metrics.k8s.io/v1beta1/namespaces/'
                                                 + stack.namespace + '/pods')['items']
        except (OSError, KeyError):
            stat['pod_metrics'] = None
        stack.trace('controlled_load', 'MEASURED', stat)
        all_results.append(stat)
    stack.save('direction1-load.json', all_results)
