"""Compare Kafka ? Spark ? HDFS with a fixed workload and 1 to 3 owned workers."""
import ast
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from copy import deepcopy
import json
import math
import time
from unittest.mock import Mock

import pytest

from .cases import case
from .harness import ObservationUnavailable
from .safety import poll, quantity

RATE = 20
WAVES = 6
PER_WAVE = 100


def spark_get(stack, service, path, expected_type):
    try:
        response = stack.rpc('http', {'url': 'http://'+service+path, 'timeout': 4},
                             timeout=12, read_retries=1)
    except ObservationUnavailable:
        return None
    # During a driver rollout Spark can return an HTML page with status 200
    # before the REST endpoint starts serving its application JSON.
    body = response['body']
    return body if response['status'] == 200 and isinstance(body, expected_type) else None


def event_lag(stack):
    cursor = {}
    checkpoint = stack.rpc('checkpoints').get('ingest', {})
    for entry in checkpoint.get('offset_log', []):
        if isinstance(entry, dict):
            cursor.update(entry.get('music.events', {}))
    broker = stack.rpc('end_offsets')['music.events']
    return {'t_ms':int(time.time()*1000), 'batch_id':checkpoint.get('batch_id', -1),
            'committed':cursor,'broker':broker,
            'lag':sum(max(0,offset-cursor.get(partition,0)) for partition,offset in broker.items())}


def topology(stack, workers):
    applications = spark_get(stack, 'speed-layer-ui:4040', '/api/v1/applications', list) or []
    if not applications:
        return None
    app = applications[0]['id']
    executors = spark_get(stack, 'speed-layer-ui:4040', f'/api/v1/applications/{app}/executors', list) or []
    active = [e for e in executors if e['id'] != 'driver' and e.get('isActive')]
    master = spark_get(stack, 'spark-master:8080', '/json/', dict) or {}
    hosts = {entry['host'] for entry in master.get('workers', []) if entry.get('state') == 'ALIVE'}
    if len(hosts) != workers or len(active) != workers:
        return None
    assigned = {e['hostPort'].rsplit(':',1)[0] for e in active}
    if assigned != hosts or any(e['totalCores'] != 1 for e in active):
        return None
    return {'app':app,'workers':sorted(hosts),'executors':active,'allocated_cores':len(active)}


def test_starting_spark_ui_returns_no_topology_until_json_is_ready():
    stack = Mock()
    stack.rpc.side_effect = [
        {'status':200,'body':'<html>Starting Spark</html>'},
        {'status':200,'body':[{'id':'app-1'}]},
        {'status':200,'body':[{'id':'1','isActive':True,'hostPort':'worker-a:7079','totalCores':1}]},
        {'status':200,'body':{'workers':[{'host':'worker-a','state':'ALIVE'}]}},
    ]
    assert topology(stack,1) is None
    assert topology(stack,1)['allocated_cores'] == 1


def size_options(stack, worker):
    limits = stack.get('ResourceQuota','qa-budget')['spec']['hard']
    others = [c for pod in stack.list('Pod')
              if pod['metadata'].get('labels',{}).get('app') != 'spark-worker'
              and pod['status'].get('phase') not in ('Succeeded','Failed')
              for c in pod['spec']['containers']]
    resources = worker['resources']
    for workers in (3,2,1):
        if all(sum(quantity(c['resources'].get(mode,{}).get(kind),kind) for c in others)
               + workers*quantity(resources[mode][kind],kind) <= quantity(limits[mode+'.'+kind],kind)
               for mode in ('requests','limits') for kind in ('cpu','memory')):
            return workers
    return 0


def configure(stack, count, worker, driver):
    stack.patch('Deployment','speed-layer',{'spec':{'replicas':0}})
    poll(lambda: all(p['metadata'].get('labels',{}).get('app') != 'speed-layer'
                     for p in stack.list('Pod')), timeout=90, interval=3, guard=stack.guard)
    worker['args'] = [worker['args'][0].replace('--cores 2 --memory 1400m','--cores 1 --memory 768m')]
    stack.patch('Deployment', 'spark-worker', {'spec':{'replicas':count,'template':{'spec':{'containers':[worker]}}}})
    stack.ready('Deployment','spark-worker',timeout=180)
    driver['args'] = [f'exec bash /opt/app/submit.sh speed_layer.py cloud-e2e-speed {count}']
    driver['env'] = [item for item in driver['env'] if item['name'] != 'SPEED_QUERIES']
    driver['env'].append({'name':'SPEED_QUERIES','value':'ingest'})
    stack.patch('Deployment','speed-layer',{'spec':{'replicas':1,'template':{'spec':{'containers':[driver]}}}})
    stack.ready('Deployment','speed-layer',timeout=240)
    return poll(lambda: topology(stack,count), timeout=100, interval=4, guard=stack.guard)


def verified_subset(stack, acknowledgements, positions):
    proof = stack.await_records(acknowledgements,timeout=160)
    rows = [row for row in proof['hdfs']['rows'] if (row['partition'],row['offset']) in positions
            and row['topic']=='music.events']
    assert Counter((row['partition'],row['offset']) for row in rows) == Counter(positions)
    return rows


def snapshot_metrics(stack):
    try:
        return stack.request('GET','/apis/metrics.k8s.io/v1beta1/namespaces/'+stack.namespace+'/pods')['items']
    except (OSError, KeyError):
        return []


def scenario(stack, dataset, workers, before, *, rate=RATE, waves=WAVES, key='', detail=False):
    count = waves*PER_WAVE
    rows = [dataset.event(f'workers{workers}-{key}-{i}', track=dataset.track(f'w{workers}-independent'), synthetic=True)
            for i in range(count)]
    messages = [{**message,'partition':i%3} for i,message in enumerate(dataset.messages(rows,'music.events'))]
    initial = event_lag(stack)
    assert set(initial['broker']) == {'0','1','2'}
    earlier_stages = stage_attempts(stack,before['app']) if detail else set()
    samples = [initial]
    metrics = [snapshot_metrics(stack)]
    sent = []

    def send():
        started = time.monotonic()
        for i in range(0,count,PER_WAVE):
            sent.extend(stack.rpc('publish',{'messages':messages[i:i+PER_WAVE], 'rate':rate},timeout=25))
        return time.monotonic()-started
    with ThreadPoolExecutor(max_workers=1) as executor:
        workload = executor.submit(send)
        while not workload.done():
            time.sleep(3)
            samples.append(event_lag(stack))
        producer_seconds = workload.result()
    samples.append(event_lag(stack))
    assert len(sent)==count
    positions = {(a['partition'],a['offset']) for a in sent}
    assert len(positions)==count and {item[0] for item in positions}=={0,1,2}
    observed = []
    for pos in range(0,count,200):
        observed.extend(stack.rpc('observe',{'positions':sent[pos:pos+200]},timeout=45))
    assert {(a['partition'],a['offset'],a['value']) for a in observed} == {
        (a['partition'],a['offset'],a['value']) for a in sent}
    stored = verified_subset(stack,sent,positions)
    ids = Counter(json.loads(row['value'])['event_id'] for row in stored)
    assert ids == Counter(record['event_id'] for record in rows)
    samples.append(event_lag(stack))
    metrics.append(snapshot_metrics(stack))
    progress = {}
    logs = stack.kube('logs','-n',stack.namespace,'deployment/speed-layer','--tail=550')
    for line in logs.splitlines():
        if line.startswith('PROGRESS '):
            record = ast.literal_eval(line.removeprefix('PROGRESS '))
            if record['query']=='ingest_raw' and record['input_rows']>0 and record['batch_id']>initial['batch_id']:
                progress[record['batch_id']] = record
    assert len(progress) >= (1 if detail else 3), 'No usable observations for nonempty micro-batches'
    after = topology(stack, workers)
    assert after
    observed_before = {e['id']:e['totalTasks'] for e in before['executors']}
    for entry in after['executors']:
        assert entry['totalTasks'] > observed_before.get(entry['id'],0), 'An allocated executor did not process tasks'
    ack_latencies = []
    for a in sent:
        covered = [sample['t_ms'] for sample in samples
                   if sample['committed'].get(str(a['partition']),-1)>a['offset'] and sample['t_ms']>=a['ack_ms']]
        assert covered
        ack_latencies.append(min(covered)-a['ack_ms'])
    execution_ms = sum(r['duration_ms'] for r in progress.values())
    reconciled_seconds = (samples[-1]['t_ms'] - initial['t_ms'])/1000
    result = {'worker_count':workers,'requested_events_s':rate,'producer_events_s':count/producer_seconds,
            'producer_seconds':producer_seconds,'kafka_offsets':len(observed),'hdfs_records':len(stored),
            'lost':0,'logical_duplicates':0,'partitions':sorted(initial['broker']),
            'lag':samples,'p95_ack_to_checkpoint_observed_ms':sorted(ack_latencies)[math.ceil(.95*count)-1],
            'progress':list(progress.values()),'progress_sampled_rows':sum(r['input_rows'] for r in progress.values()),
            'processed_rows_s_observed':sum(r['input_rows'] for r in progress.values())*1000/execution_ms,
            'full_reconciliation_seconds':reconciled_seconds,'full_reconciled_rows_s':count/reconciled_seconds,
            'topology':after,'pod_metrics':metrics}
    if detail:
        committed_ms = max(a['ack_ms']+dt for a,dt in zip(sent,ack_latencies))
        first_ack_ms = min(a['ack_ms'] for a in sent)
        result.update(key=key,ack_latencies_ms=ack_latencies,
                      steady_checkpoint_rows_s=count*1000/(committed_ms-first_ack_ms),
                      measurement_window_ms=committed_ms-first_ack_ms,
                      executor_tasks={e['id']:e['totalTasks']-observed_before.get(e['id'],0)
                                      for e in after['executors']},
                      executor_metrics=execution_metrics(stack,after['app'],earlier_stages),
                      errors=0)
    return result


def stage_attempts(stack, app):
    path = f'/api/v1/applications/{app}/stages?status=complete'
    rows = spark_get(stack,'speed-layer-ui:4040',path,list)
    return {(row['stageId'],row['attemptId']) for row in rows or []}


def execution_metrics(stack, app, earlier):
    totals = {}
    observed = stage_attempts(stack,app) - earlier
    for stage, attempt in sorted(observed)[-24:]:
        path = f'/api/v1/applications/{app}/stages/{stage}/{attempt}/taskList?length=64'
        rows = spark_get(stack,'speed-layer-ui:4040',path,list) or []
        for row in rows:
            metrics = row.get('taskMetrics')
            if not metrics:
                continue
            item = totals.setdefault(row['executorId'],{
                'tasks_sampled':0,'executorCpuTime_ns':0,'jvmGcTime_ms':0,'peakExecutionMemory_bytes':None})
            item['tasks_sampled'] += 1
            item['executorCpuTime_ns'] += metrics.get('executorCpuTime',0)
            item['jvmGcTime_ms'] += metrics.get('jvmGcTime',0)
            if metrics.get('peakExecutionMemory') is not None:
                item['peakExecutionMemory_bytes'] = max(item['peakExecutionMemory_bytes'] or 0,
                                                        metrics['peakExecutionMemory'])
    return {'distinct_completed_stages':len(observed),'by_executor':totals}


def warm_up(stack,dataset,workers):
    records = [dataset.event(f'warm-{workers}-{i}',synthetic=True) for i in range(120)]
    messages = [{**message,'partition':i%3}
                for i,message in enumerate(dataset.messages(records,'music.events'))]
    acks = []
    for start in range(0,len(messages),PER_WAVE):
        acks.extend(stack.rpc('publish',{'messages':messages[start:start+PER_WAVE],'rate':18},timeout=25))
    stack.await_records(acks,timeout=145)
    assert event_lag(stack)['lag']==0


@case('D1-SCALE-003','Repeated, warmed one-to-two-worker ingestion comparison',55,
      kind='performance',timeout=1550)
def test_warmed_scale_out(stack,dataset):
    workers = stack.get('Deployment','spark-worker')['spec']['template']['spec']['containers']
    driver = stack.get('Deployment','speed-layer')['spec']['template']['spec']['containers']
    capacity = size_options(stack,workers[0])
    stack.save('steady-design.json',{'eligible_workers':capacity,'rates':[18,30],
               'repeats':2,'records_per_run':500,'warm_up_per_configuration':120})
    if capacity<2:
        pytest.skip('BLOCKED: existing QA quota cannot host two fixed workers')
    results = []
    try:
        for count in (1,2):
            configure(stack,count,deepcopy(workers[0]),deepcopy(driver[0]))
            warm_up(stack,dataset,count)
            for repeat, rates in enumerate(((18,30),(30,18)),1):
                for rate in rates:
                    before = poll(lambda: topology(stack,count),timeout=90,interval=3,guard=stack.guard)
                    measurement = scenario(stack,dataset,count,before,rate=rate,waves=5,
                                           key=f'{rate}-{repeat}',detail=True)
                    results.append(measurement)
                    stack.save('steady-scale-out.json',results)
    finally:
        # The runner owns this namespace and will delete its controllers.
        # Leave the original specifications in place even when a measurement aborts.
        stack.patch('Deployment','speed-layer',{'spec':{'replicas':0}})
        stack.patch('Deployment','spark-worker',{'spec':{'replicas':1,'template':{'spec':{'containers':workers}}}})
        stack.ready('Deployment','spark-worker',timeout=150)
        stack.patch('Deployment','speed-layer',{'spec':{'replicas':1,'template':{'spec':{'containers':driver}}}})
        stack.ready('Deployment','speed-layer',timeout=240)


@case('D1-SCALE-002', 'Fixed partitioned workload with verified tasks on multiple Spark workers', 50,
      kind='performance', timeout=1100)
def test_spark_worker_scale_out(stack,dataset):
    old_worker = stack.get('Deployment','spark-worker')['spec']['template']['spec']['containers']
    old_driver = stack.get('Deployment','speed-layer')['spec']['template']['spec']['containers']
    limit = size_options(stack,old_worker[0])
    if limit<2:
        pytest.skip('BLOCKED: owned resource quota cannot fit two unchanged Spark worker pods')
    results = []
    try:
        for count in range(1,limit+1):
            initial = configure(stack,count,deepcopy(old_worker[0]),deepcopy(old_driver[0]))
            result = scenario(stack,dataset,count,initial)
            results.append(result)
            stack.save('scale-out.json',results)
            stack.trace('measured_scale_out','PASS',{'workers':count,'allocated_cores':initial['allocated_cores'],
                                                    'kafka_offsets':result['kafka_offsets']})
    finally:
        stack.patch('Deployment','speed-layer',{'spec':{'replicas':0}})
        stack.patch('Deployment','spark-worker',{'spec':{'replicas':1,'template':{'spec':{'containers':old_worker}}}})
        stack.ready('Deployment','spark-worker',timeout=150)
        stack.patch('Deployment','speed-layer',{'spec':{'replicas':1,'template':{'spec':{'containers':old_driver}}}})
        stack.ready('Deployment','speed-layer',timeout=240)
