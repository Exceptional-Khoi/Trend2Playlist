"""Run against isolated real services with verified local Top 20 captures."""
from collections import Counter
from datetime import date, timedelta
from hashlib import sha256
import json
import os
import re
from pathlib import Path
from urllib.parse import urlencode, urlsplit

import pytest

from .cases import case
from .harness import ObservationUnavailable
from .safety import poll

ALIAS = 'music-insights-batch-active'


def generation(stack):
    response = stack.http('/_alias/' + ALIAS, service='elasticsearch')
    assert response['status'] == 200
    assert len(response['body']) == 1
    return next(iter(response['body']))


def dashboard_mode(stack, mode):
    spec = stack.get('Deployment', 'music-api')['spec']['template']['spec']
    api, = spec['containers']
    api['env'] = [item for item in api['env'] if item['name'] != 'INSIGHT_BACKEND']
    api['env'].append({'name': 'INSIGHT_BACKEND', 'value': mode})
    stack.patch('Deployment', 'music-api', {'spec': {'template': {'spec': {'containers': [api]}}}})
    stack.ready('Deployment', 'music-api', timeout=180)


def batch_response(stack, path, version):
    """Wait for the Service endpoint after the owned API Deployment switches mode."""
    def read():
        try:
            payload = stack.rpc('http', {'url': 'http://music-api:8000' + path, 'timeout': 4},
                                timeout=10, read_retries=1)
        except ObservationUnavailable:
            return None
        if payload['status'] == 503:
            return None
        assert payload['status'] == 200, payload
        data = payload['body']['data']
        return payload if data['mode'] == 'materialized' and data['version'] == version else None

    return poll(read, timeout=75, interval=2, guard=stack.guard)


def verified_periods(manifest):
    root = manifest.resolve().parent
    report = json.loads(manifest.read_text(encoding='utf8'))
    captures = {}
    for entry in report['entries']:
        if (entry['country'], entry['source'], entry['status'], entry['snapshot_complete']) != (
                'VN', 'spotify_kworb', 'SUCCESS', True) or not entry.get('file'):
            continue
        path = (root / entry['file']).resolve()
        assert path.parent == root / 'spotify_kworb'
        data = path.read_bytes()
        assert sha256(data).hexdigest() == entry['sha256']
        rows = [json.loads(line) for line in data.decode().splitlines()]
        verified = entry['verified_source_period']
        edition = entry['period_type']
        assert [row['value']['rank'] for row in rows] == list(range(1, 21))
        assert len({row['value']['platform_id'] for row in rows}) == 20
        for record in rows:
            row = record['value']
            assert record['topic'] == 'music.country-charts'
            assert row['source_period'] == verified and row['period_type'] == edition
            assert row['data_provider'] == 'spotify_kworb' and row['country_code'] == 'VN'
            assert row['historical_backfill'] is True
        assert (edition, verified) not in captures
        captures[edition, verified] = rows
    return captures


def verified_captures(manifest):
    periods = verified_periods(manifest)
    assert {edition for edition, _ in periods} == {'daily', 'weekly'}
    return {edition: periods[edition, day] for edition, day in sorted(periods)}


def verify_dashboard(stack, day, captures, version):
    try:
        from playwright.sync_api import sync_playwright
    except ImportError:
        stack.trace('browser_dashboard', 'NOT MEASURED', {'reason': 'Playwright unavailable'})
        return
    process, log = stack._spawn(
        ['kubectl', '--context=' + stack.scope['context'], '-n', stack.namespace,
         'port-forward', 'svc/music-api', ':8000', '--address=127.0.0.1'],
        'dashboard-forward',
    )

    def address():
        match = re.search(r'127\.0\.0\.1:(\d+)', log.read_text(encoding='utf8', errors='replace'))
        if process.poll() is not None:
            raise RuntimeError('Owned dashboard port-forward exited')
        return 'http://127.0.0.1:' + match[1] if match else None

    try:
        base = poll(address, timeout=30, interval=.25, guard=stack.guard)
        with sync_playwright() as playwright:
            options = {'channel': 'msedge'} if os.name == 'nt' else {}
            browser = playwright.chromium.launch(headless=True, **options)
            try:
                page = browser.new_page(viewport={'width': 1280, 'height': 820})
                page.route('**/*', lambda route: route.continue_() if
                           route.request.url.startswith(base + '/') else route.abort())
                page.goto(base + '/#lifecycle', wait_until='domcontentloaded')
                display_day = '/'.join(reversed(day.split('-')))
                page.locator('#as-of').fill(display_day)
                def is_pilot_response(response):
                    return '/api/insights/lifecycle?' in response.url and 'as_of=' + day in response.url

                with page.expect_response(is_pilot_response, timeout=30000) as done:
                    page.locator('#refresh').click()
                assert done.value.status == 200 and done.value.json()['data']['version'] == version
                page.wait_for_selector('tbody tr', timeout=30000)
                displayed = []
                for edition, records in captures.items():
                    expected = records[0]['value']
                    title = expected['title']
                    row = (page.locator('tbody tr').filter(has_text=expected['chart_id'].replace('_', ' '))
                           .filter(has=page.get_by_text(title, exact=True)))
                    assert row.count() == 1, (edition, title)
                    row.locator('summary').click()
                    value = row.locator('.report-meta').inner_text()
                    display_period = '/'.join(reversed(expected['source_period'].split('-')))
                    assert value == f"{display_period} \u00b7 #{expected['rank']}"
                    displayed.append({'edition': edition, 'title': title, 'period_and_rank': value})
                page.screenshot(path=str(stack.report/'dashboard-history.png'))
            finally:
                browser.close()
    finally:
        if process.poll() is None:
            process.terminate()
    stack.trace('browser_dashboard', 'PASS', {'day': day, 'version': version, 'displayed': displayed})


@case('D1-E2E-001', 'Verified daily and weekly source through Kafka, HDFS and Batch API', 10,
      timeout=700)
def test_verified_historical_pipeline(stack):
    filename = os.getenv('QA_HISTORICAL_MANIFEST')
    if not filename:
        pytest.skip('Requires an external verified pilot manifest and Top 20 captures')
    captures = verified_captures(Path(filename))
    # An isolated replay asserts Kafka offset multiplicity independently of logical snapshots.
    waves = [captures['weekly'], captures['daily'], captures['daily']]
    acks = []
    for wave in waves:
        acks.extend(stack.publish([dict(topic=item['topic'], key=item['key'], record=item['value'])
                                   for item in wave]))
    proof = stack.await_records(acks, timeout=150)
    expected = {(a['topic'], a['partition'], a['offset']) for a in acks}
    assert len(expected) == 60
    assert sum((row['topic'], row['partition'], row['offset']) in expected
               for row in proof['hdfs']['rows']) == 60

    stack.batch('batch_insights.py', timeout=450)
    index = generation(stack)
    result = stack.http(f'/{index}/_doc/manifest', service='elasticsearch')
    assert result['status'] == 200
    batch = json.loads(result['body']['_source']['payload'])
    assert batch['raw_counts']['valid'] >= 60
    root = urlsplit(batch['hdfs_path']).path
    storage = stack.rpc('hdfs', {'path': root})
    assert '_SUCCESS' in {entry['pathSuffix'] for entry in storage['FileStatuses']['FileStatus']}
    stack.trace('versioned_views', 'PASS', {'manifest': batch, 'hdfs': storage})
    dashboard_mode(stack, 'materialized')
    try:
        end = max(wave[0]['value']['source_period'] for wave in captures.values())
        query = urlencode({'as_of': end, 'days': 7})
        payload = batch_response(stack, '/api/insights/lifecycle?' + query, batch['run_id'])
        assert payload['status'] == 200
        assert payload['body']['data']['version'] == batch['run_id']
        for edition, wave in captures.items():
            oracle = {(row['value']['title'], row['value']['source_period'], row['value']['rank']) for row in wave}
            chart_id = wave[0]['value']['chart_id']
            tracks = [item for item in payload['body']['items'] if item['chart_id'] == chart_id]
            actual = {(track['title'], point['period'], point['rank'])
                      for track in tracks for point in track['history']}
            assert len(tracks) == len(actual) == 20, edition
            assert actual == oracle, edition
        maps = batch_response(stack, '/api/insights/countries?' + query, batch['run_id'])
        assert maps['status'] == 200
        country = next(item for item in maps['body']['items'] if item['country'] == 'VN')
        assert country['source_count'] == country['observed_days'] == 1
        assert stack.http('/')['status'] == 200
        stack.trace('dashboard_api', 'PASS', {'run': batch['run_id'], 'items': payload['body']['items'],
                                            'country': country, 'html_status': 200})
        verify_dashboard(stack, end, captures, batch['run_id'])
    finally:
        dashboard_mode(stack, 'elasticsearch')


@case('D1-E2E-002', 'Thirty verified daily and four weekly editions through real Batch serving', 12,
      timeout=930)
def test_verified_full_vietnam_history(stack):
    filename = os.getenv('QA_FULL_HISTORY_MANIFEST')
    if not filename:
        pytest.skip('Requires the verified 30-day and four-week VN manifest')
    full = verified_periods(Path(filename))
    last_day = date(2026,12,4)
    expected_days = {(last_day-timedelta(days=i)).isoformat() for i in range(30)}
    expected_weeks = {'2026-11-12','2026-11-19','2026-11-26','2026-12-03'}
    assert set(full) == ({('daily', day) for day in expected_days} |
                         {('weekly', day) for day in expected_weeks})
    captures = [row for key in sorted(full,reverse=True) for row in full[key]]
    replay = full['daily',last_day.isoformat()]
    offered = captures+replay
    acks = []
    for start in range(0,len(offered),85):
        acks.extend(stack.publish([dict(topic=item['topic'], key=item['key'], record=item['value'])
                                   for item in offered[start:start+85]]))
    assert len(acks)==700
    proof = stack.await_records(acks,timeout=195)
    identities = {(a['topic'],a['partition'],a['offset']) for a in acks}
    parquet = Counter((r['topic'],r['partition'],r['offset']) for r in proof['hdfs']['rows'])
    assert len(identities)==700 and all(parquet[offset]==1 for offset in identities)
    stack.batch('batch_insights.py',timeout=410)
    index = generation(stack)
    version = index.removeprefix(ALIAS+'-v-')
    dashboard_mode(stack,'materialized')
    try:
        query = urlencode({'as_of':last_day.isoformat(),'days':30})
        report = batch_response(stack,'/api/insights/lifecycle?'+query,version)['body']
        expected = Counter((row['value']['chart_id'],row['value']['title'],
                            row['value']['source_period'],row['value']['rank']) for row in captures)
        actual = Counter((item['chart_id'],item['title'],p['period'],p['rank'])
                         for item in report['items'] for p in item['history'])
        assert actual==expected
        assert any(item['periods']>=3 and item['status']!='insufficient_data' for item in report['items'])
        countries = batch_response(stack,'/api/insights/countries?'+query,version)['body']['items']
        vietnam, = [item for item in countries if item['country']=='VN']
        assert vietnam['source_count']==1 and vietnam['observed_days']==30
        stack.save('full-vietnam-pipeline.json',{'generation':index,'kafka_offsets':len(acks),
                   'raw_replay_records':len(replay),'unique_served_observations':sum(actual.values()),
                   'daily_periods':len(expected_days),'weekly_periods':len(expected_weeks),
                   'countries':countries,'lifecycle':report})
        stack.trace('full_history_reconciled','PASS',{'generation':version,'raw_offsets':len(identities),
                    'daily':len(expected_days),'weekly':len(expected_weeks),'served':sum(actual.values())})
    finally:
        dashboard_mode(stack,'elasticsearch')


@case('D1-REC-001', 'A failed Batch publish keeps the previously validated index active', 40,
      kind='reliability', destructive=True, timeout=1100)
def test_failed_publish_keeps_generation(stack, dataset):
    seeded = dataset.publish(dataset.chart_rows([dataset.track('a'), dataset.track('b')]))
    stack.await_records(seeded)
    stack.batch('batch_insights.py', timeout=375)
    before = generation(stack)
    dashboard_mode(stack, 'materialized')
    try:
        stack.es_fault('batch-writes')
        stack.batch('batch_insights.py', timeout=300, expect_failure=True)
        logs = stack.kube('logs', '-n', stack.namespace, 'deployment/es-gate', '--tail=200')
        assert any('QA_ES_FAULT' in line and '/music-insights-batch-active-v-' in line
                   and '"status": 503' in line for line in logs.splitlines())
        assert generation(stack) == before
        stack.trace('active_after_failed_publish', 'PASS', {'index': before})
        version = before.removeprefix(ALIAS + '-v-')
        path = '/api/insights/lifecycle?' + urlencode({'as_of': dataset.as_of, 'days': 30})
        response = batch_response(stack, path, version)
        assert response['status'] == 200
    finally:
        stack.es_fault('')
        dashboard_mode(stack, 'elasticsearch')
    assert stack.http('/api/health')['status'] == 200
