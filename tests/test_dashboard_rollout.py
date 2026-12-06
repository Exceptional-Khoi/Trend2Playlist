"""A dry-run plan requires current raw/Kafka evidence and intact complete captures."""
from hashlib import sha256
import json
from pathlib import Path
import runpy
import sqlite3
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

PUBLISH = runpy.run_path(str(Path(__file__).resolve().parents[1]/'scripts/publish-dashboard-backfill.py'))
TOPIC='music.country-charts'
LIMITS={'periods':1,'records':20,'bytes':65536}


@pytest.fixture
def campaign(tmp_path):
    archive=tmp_path/'spotify_kworb'
    archive.mkdir()
    rows=[]
    entries=[]
    for date in ('2026-12-03','2026-12-04'):
        source='https://kworb.net/spotify/country/vn_daily.html'
        chart=[{'data_provider':'spotify_kworb','country_code':'VN','source_period':date,
                'period_type':'daily','rank':n,'title':str(n),'chart_id':'daily_vn',
                'track_key':str(n),'chart_size':20,'crawled_ms':1,'metric_value':n*10,
                'historical_backfill':True} for n in range(1,21)]
        file=archive/(date+'.jsonl')
        raw=b'\n'.join(PUBLISH['encoded']({'topic':TOPIC,'value':r}) for r in chart)
        file.write_bytes(raw)
        entries.append({'source':'spotify_kworb','country':'VN','period_type':'daily',
                        'requested_period':date,'verified_source_period':date,'source_url':source,
                        'valid_records':20,'snapshot_complete':True,'status':'SUCCESS',
                        'file':file.relative_to(tmp_path).as_posix(),'sha256':sha256(raw).hexdigest()})
        rows.append(chart)
    manifest=tmp_path/'manifest.json'
    manifest.write_text(json.dumps({'entries':entries}),encoding='utf8')
    inventory={'manifest_sha256':sha256(manifest.read_bytes()).hexdigest(),
               'namespace':'music','context':PUBLISH['PRODUCTION'],'raw_rows':[],
               'kafka':{'gaps':[],'rows':[]}}
    return manifest,inventory,rows


def test_dry_run_matches_raw_isolates_kafka_conflict_and_limits_complete_snapshots(campaign):
    manifest,live,rows=campaign
    receipt, states, selected=PUBLISH['classify'](manifest,live,LIMITS,['VN'])
    assert [r['state'] for r in states] == ['READY_TO_INGEST','READY_TO_INGEST']
    assert receipt['selected']['records']==20 and len(selected)==1
    live['raw_rows']=[{'value':r} for r in rows[0]]
    live['kafka']['rows']=[{'value':rows[1][0]}]
    receipt,states,selected=PUBLISH['classify'](manifest,live,LIMITS,['VN'])
    assert [r['state'] for r in states]==['ALREADY_INGESTED','NEEDS_VERIFICATION']
    assert not selected


def test_bad_checksum_and_missing_live_evidence_fail_closed(campaign):
    manifest,live,_=campaign
    (manifest.parent/'spotify_kworb/2026-12-03.jsonl').write_text('tampered',encoding='utf8')
    _,states,selected=PUBLISH['classify'](manifest,None,LIMITS,['VN'])
    assert [r['state'] for r in states]==['FAILED','NEEDS_VERIFICATION']
    assert not selected


def test_ledger_resume_and_pending_ack(campaign):
    _,_,rows=campaign
    records=[{'value':r} for r in rows[0][:2]]
    producer=Mock()
    producer.send.return_value.get.return_value=SimpleNamespace(partition=0,offset=150)
    with sqlite3.connect(':memory:') as db:
        ack,=PUBLISH['publish'](producer,db,'scope',[records[:1]])
        assert ack['offset']==150
        assert not list(PUBLISH['publish'](producer,db,'scope',[records[:1]]))
        producer.send.return_value.get.side_effect=TimeoutError
        with pytest.raises(TimeoutError):
            list(PUBLISH['publish'](producer,db,'scope',[records[1:]]))
        with pytest.raises(RuntimeError,match='Unresolved'):
            list(PUBLISH['publish'](producer,db,'scope',[records]))
    assert producer.send.call_count==2


def test_resume_fence_accepts_only_exact_contiguous_prior_acknowledgments():
    def result(end):
        return {'gaps':[],'bounds':{TOPIC:{'0':{'end':end}}}}
    PUBLISH['verify_offset_fence'](result(100),result(101),[('x','acked',0,100)],{'x'})
    with pytest.raises(RuntimeError,match='outside'):
        PUBLISH['verify_offset_fence'](result(100),result(102),[('x','acked',0,100)],{'x'})
    with pytest.raises(RuntimeError,match='Pending'):
        PUBLISH['verify_offset_fence'](result(100),result(101),[('x','pending',None,None)],{'x'})


def test_postflight_checks_committed_offset_and_payload(campaign):
    _,inventory,rows=campaign
    row=rows[0][0]
    identity=PUBLISH['record_id'](row)
    previous=[(identity,'acked',0,8)]
    inventory['raw_rows']=[{'topic':TOPIC,'partition':0,'offset':8,'value':row,'payload_sha256':'actual'}]
    inventory['checkpoint']={'offsets':{TOPIC:{'0':8}}}
    verify=PUBLISH['reconcile_deliveries']
    assert verify(inventory,previous,{identity:'actual'})[0]['state']=='AWAITING_CHECKPOINT'
    inventory['checkpoint']['offsets'][TOPIC]['0']=9
    assert verify(inventory,previous,{identity:'wrong'})[0]['state']=='NEEDS_VERIFICATION'
    assert verify(inventory,previous,{identity:'actual'})[0]['state']=='HDFS_VERIFIED'
