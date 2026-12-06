"""Concurrent same-data comparison for three dashboard APIs on owned GKE."""
from concurrent.futures import ThreadPoolExecutor
from datetime import date, timedelta
import json
import runpy
import threading
from urllib.parse import urlencode

from .cases import case
from .test_direction1_backfill import batch_response, dashboard_mode, generation

FEATURES = ('lifecycle','countries','playlists')
CLIENTS = 3
ROUNDS = 8


def memory(stack):
    return json.loads(stack.exec('music-api', [
        'python','-c',
        'import json,pathlib; root=pathlib.Path("/sys/fs/cgroup"); '
        'print(json.dumps({x:int((root/x).read_text()) if (root/x).is_file() else None '
        'for x in ("memory.current","memory.peak")}))',
    ]))


def get_batch(stack, paths):
    gate = threading.Barrier(len(paths))

    def request(path):
        gate.wait(timeout=5)
        return stack.http(path)

    with ThreadPoolExecutor(max_workers=len(paths)) as executor:
        return list(executor.map(request,paths))


def exercise(stack, dataset, mode, percentiles, canonical):
    output = {}
    before = memory(stack)
    as_of = date.fromisoformat(dataset.as_of)
    for name in FEATURES:
        base = f'/api/insights/{name}?'+urlencode({'as_of':as_of.isoformat(),'days':30})
        response = stack.http(base)
        assert response['status']==200 and response['body']['data']['mode']==mode
        oracle = canonical(response['body'],name)
        assert oracle, f'{name} benchmark must use nonempty results'
        samples = {'cold':[],'warm':[]}
        for round_no in range(ROUNDS):
            offsets = [(as_of-timedelta(days=65+round_no*CLIENTS+c)).isoformat() for c in range(CLIENTS)]
            cold = [base+'&chart_date='+period for period in offsets]
            for phase, group in (('cold',cold),('warm',cold)):
                responses = get_batch(stack,group)
                for item in responses:
                    assert item['status']==200 and item['body']['data']['mode']==mode
                    assert canonical(item['body'],name)==oracle
                    assert item['body']['input_records']==response['body']['input_records']
                    samples[phase].append(item['latency_ms'])
        output[name]={'result_signature':oracle,'input_records':response['body']['input_records'],
                      'fields':sorted(response['body']),
                      'cold':{'samples':len(samples['cold']),**percentiles(samples['cold'])},
                      'warm':{'samples':len(samples['warm']),**percentiles(samples['warm'])}}
    return {'mode':mode,'features':output,'memory_before':before,'memory_after':memory(stack)}


@case('D1-API-001', 'Concurrent cold/warm API comparison on one frozen Kafka dataset', 25,
      kind='performance', timeout=800)
def test_concurrent_api_accuracy_and_profiles(stack,dataset):
    seed = dataset.chart_rows([dataset.track('a'),dataset.track('b')])
    playlist = [dict(record_type='playlist_item',source='spotify',playlist_id=dataset.track('playlist'),
                     playlist_name='Isolated QA playlist',playlist_type='editorial',position=i,
                     playlist_size=len(seed),crawled_ms=dataset.now,
                     track_key=row['track_key'],platform_id=row['platform_id'],
                     title=row['title'],artists=row['artists'],synthetic=True)
                for i,row in enumerate(seed,1)]
    acks = dataset.publish(seed)+dataset.publish(playlist,'music.playlists')
    stack.await_records(acks)
    job = stack.batch('batch_insights.py',timeout=360)
    index = generation(stack)
    tools = runpy.run_path(str(stack.source/'scripts/benchmark-batch-insights.py'))
    legacy = exercise(stack,dataset,'elasticsearch',tools['percentiles'],tools['for_comparison'])
    dashboard_mode(stack,'materialized')
    try:
        version = index.removeprefix('music-insights-batch-active-v-')
        batch_response(stack,'/api/insights/lifecycle',version)
        batch = exercise(stack,dataset,'materialized',tools['percentiles'],tools['for_comparison'])
        report = {'job':job,'generation':index,'concurrent_clients':CLIENTS,'rounds':ROUNDS,
                  'legacy':legacy,'materialized':batch}
        stack.save('api-concurrent-profile.json',report)
        for name in FEATURES:
            old,new = legacy['features'][name],batch['features'][name]
            assert old['result_signature']==new['result_signature'],name
            assert old['input_records']==new['input_records'],name
            assert old['fields']==new['fields'],name
        stack.trace('same_data_api_profiles','PASS',{'features':list(FEATURES),'clients':CLIENTS,
                    'samples_per_mode_per_feature':2*CLIENTS*ROUNDS,'generation':index})
    finally:
        dashboard_mode(stack,'elasticsearch')
