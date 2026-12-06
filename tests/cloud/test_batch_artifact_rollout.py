"""Exercise packaged Batch, staged reads and rollback in an owned namespace."""
import datetime
import json
import runpy
from urllib.parse import urlencode, urlsplit

from .cases import case
from .safety import poll
from .stack import LABEL
from .test_direction1_backfill import ALIAS, batch_response, dashboard_mode, generation

FEATURES = ('lifecycle','playlists','countries')


def version_payloads(stack,as_of,run_id):
    path='?'+urlencode({'as_of':as_of,'days':7})
    return {feature:batch_response(stack,f'/api/insights/{feature}{path}',run_id)['body']
            for feature in FEATURES}


def preview(stack,index,as_of):
    code=f"""
import asyncio, json, os, httpx
from materialized_insights import read
async def main():
    async with httpx.AsyncClient(base_url=os.environ['ES_URL'], timeout=20) as client:
        results = {{name: await read(client, {index!r}, name, 7, {as_of!r}, None, [])
                    for name in {FEATURES!r}}}
        print(json.dumps(results, ensure_ascii=True))
asyncio.run(main())
"""
    wrapped=f"exec(bytes.fromhex('{code.encode().hex()}'))"
    return json.loads(stack.exec('music-api',['python','-c',wrapped],timeout=85))


def checked_generation(stack,index):
    response=stack.http(f'/{index}/_doc/manifest',service='elasticsearch')
    assert response['status']==200
    manifest=json.loads(response['body']['_source']['payload'])
    folder=urlsplit(manifest['hdfs_path']).path
    listing=stack.rpc('hdfs',{'path':folder})['FileStatuses']['FileStatus']
    assert {item['pathSuffix'] for item in listing} >= {'_SUCCESS','kind=lifecycle','kind=country','kind=playlist'}
    assert manifest['index']==index and manifest['hdfs_bytes']>0
    return manifest


@case('D1-OPS-001','Immutable Batch artifact, staged parity and production-style rollback',15,
      kind='reliability',destructive=True,timeout=1400)
def test_versioned_batch_rollout(stack,dataset):
    tool=runpy.run_path(str(stack.source/'scripts/package-batch-insights.py'))
    artifact,cron=tool['build'](stack.source,stack.namespace)
    assert cron['spec']['suspend'] is True
    artifact['metadata']['labels']={LABEL:stack.run_id}
    created=stack.create(artifact)
    assert created['immutable'] is True and created['data']==artifact['data']
    stack.save('batch-artifact.json',{'uid':created['metadata']['uid'],
               'resourceVersion':created['metadata']['resourceVersion'],
               'name':created['metadata']['name'],'annotations':created['metadata']['annotations'],
               'files':json.loads(created['data']['batch-checksums.json'])})
    memory=poll(lambda:stack.kube('logs','-n',stack.namespace,'deployment/speed-layer','--tail=120'),
                lambda output:'DRIVER_MEMORY ' in output,timeout=70,interval=4,guard=stack.guard)
    samples=[json.loads(row.split('DRIVER_MEMORY ',1)[1]) for row in memory.splitlines()
             if 'DRIVER_MEMORY ' in row]
    assert any(s['jvm_heap_used_bytes']>0 for s in samples)
    stack.save('driver-memory.json',samples)

    def run(*flags, failure=False):
        return stack.batch('batch_insights.py',flags=['--partitions','2',*flags],artifact=artifact,
                           timeout=310,expect_failure=failure)

    first=dataset.track('a')
    yesterday=dataset.day-datetime.timedelta(days=1)
    events=dataset.publish(dataset.chart_rows([first],day=yesterday))
    playlist={'record_type':'playlist_item','source':'spotify','data_provider':'spotify',
              'playlist_id':dataset.track('playlist'),'playlist_name':'QA playlist',
              'playlist_url':'https://open.spotify.com/playlist/test','position':1,'playlist_size':1,
              'crawled_ms':dataset.now,'platform_id':first,'track_key':first,'title':'QA song','artists':['QA Artist']}
    events+=dataset.publish([playlist],'music.playlists')
    stack.await_records(events)
    job=run('--publish','--retention','dry-run','--run-id','qaops-a')
    logs=stack.kube('logs','-n',stack.namespace,'job/'+job)
    assert 'Batch artifact verified:' in logs and 'BATCH STORAGE ' in logs and 'BATCH RETENTION ' in logs
    active_a=generation(stack)
    manifest_a=checked_generation(stack,active_a)
    dashboard_mode(stack,'materialized')
    original=version_payloads(stack,dataset.as_of,'qaops-a')
    stack.save('batch-a-evidence.json',{'manifest':manifest_a,'api':original})

    next_song=dataset.track('b')
    new=dataset.publish(dataset.chart_rows([next_song],day=dataset.day))
    stack.await_records(new)
    run('--stage','--retention','dry-run','--run-id','qaops-b')
    candidate=ALIAS+'-v-qaops-b'
    manifest=checked_generation(stack,candidate)
    assert manifest['previous_index']==active_a and manifest['staged'] is True
    assert generation(stack)==active_a
    staged=preview(stack,candidate,dataset.as_of)
    assert {first,next_song} <= {item['track_id'] for item in staged['lifecycle']['items']}
    assert all(staged[f]['input_records']>=original[f]['input_records'] for f in FEATURES)
    assert version_payloads(stack,dataset.as_of,'qaops-a')==original
    stack.save('batch-b-staged-evidence.json',{'manifest':manifest,'preview':staged,'alias':active_a})
    run('--activate-staged',candidate,'--expected-active',active_a,'--retention','dry-run')
    assert generation(stack)==candidate
    active=version_payloads(stack,dataset.as_of,'qaops-b')
    assert active==staged
    stack.save('batch-b-activated-evidence.json',{'alias':candidate,'api':active})
    run('--rollback-to',active_a)
    assert generation(stack)==active_a
    assert version_payloads(stack,dataset.as_of,'qaops-a')==original

    try:
        stack.es_fault('batch-writes')
        run('--stage','--retention','dry-run','--run-id','qaops-failed',failure=True)
        gate=stack.kube('logs','-n',stack.namespace,'deployment/es-gate','--tail=100')
        fault=next(json.loads(row.split('QA_ES_FAULT ',1)[1]) for row in gate.splitlines()
                   if 'QA_ES_FAULT ' in row and ALIAS+'-v-qaops-failed' in row)
        assert fault['status']==503 and fault['method']=='PUT'
        assert generation(stack)==active_a
        stack.save('batch-write-failure.json',{'fault':fault,'alias':active_a})
    finally:
        stack.es_fault('')
    job=run('--retention-only','--retention','dry-run','--protect-index',candidate)
    logs=stack.kube('logs','-n',stack.namespace,'job/'+job,'--tail=130')
    record=next(json.loads(row.split('BATCH RETENTION ',1)[1]) for row in logs.splitlines()
                if 'BATCH RETENTION ' in row)
    assert active_a not in record['candidates'] and candidate not in record['candidates']
    checked_generation(stack,candidate)
    stack.save('batch-rollout-verification.json',{'active':active_a,'candidate':candidate,
              'candidate_manifest':manifest,'retention':record,'api_validated':list(FEATURES)})
