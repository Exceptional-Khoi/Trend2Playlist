"""Reference parity and independent checks on the materialized API contract."""
from collections import Counter, defaultdict
from datetime import datetime, timezone
import importlib.util
import json
from pathlib import Path
import sys

import httpx
import pytest
from fastapi.testclient import TestClient

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'serving'))
sys.path.insert(0, str(ROOT / 'shared'))

import api
import batch_insight_views as views
import insights


def ms(value):
    return int(datetime.fromisoformat(value).replace(tzinfo=timezone.utc).timestamp() * 1000)


def chart(day, tracks, *, country='VN', source='spotify', chart_id='main',
          crawled=None, period='auto', size=None, kind='daily'):
    return [dict(record_type='chart_entry', source=source, data_provider=source + '-provider',
                 chart_id=chart_id, chart_scope=country, country_code=country,
                 period_type=kind, source_period=day if period == 'auto' else period,
                 snapshot_id=f'{chart_id}:{day}', crawled_ms=ms(crawled or day + 'T08:00:00'),
                 platform_id=track, track_key=track, title=track, artists=['Nghệ sĩ'],
                 rank=rank, chart_size=size or len(tracks), metric_value=rank * 1000)
            for rank, track in enumerate(tracks, 1)]


def playlist(day, identifier, title, **extra):
    fields = dict(source='zing', playlist_id=identifier, playlist_name='Top thử',
                  playlist_type='unknown', platform_id=title, track_key=title, title=title,
                  artists=['Nghệ sĩ'], position=1, crawled_ms=ms(day + 'T08:00:00'))
    fields.update(extra)
    return dict(fields, record_type='playlist_item')


def project(records):
    chart_groups = defaultdict(list)
    markets = defaultdict(list)
    capture_times = defaultdict(list)
    playlist_groups = defaultdict(list)
    counts = defaultdict(Counter)
    for record in records:
        when = views.effective_us(record)
        day = views.day_of(when)
        if record['record_type'] == 'chart_entry':
            chart_groups[views.capture_key(record)].append(record)
            kind = 'chart_count'
        else:
            playlist_groups[record['source'], record['playlist_id'], when].append(record)
            kind = 'playlist_count'
        counts[kind, day][when, record.get('source_period')] += 1
    outputs = []
    for key, rows in chart_groups.items():
        document, snapshots = views.chart_captures(key, rows)
        outputs.append(document)
        for capture in snapshots:
            if views.country_date(capture):
                capture_times[views.observed_us(capture[0])].append(capture)
    for when, captures in capture_times.items():
        for destination, ranked in views.ordered_country_captures(when, captures):
            markets[destination].append(ranked)
    for key, rows in markets.items():
        outputs.extend(views.country_day_versions(key, rows))
    for key, rows in playlist_groups.items():
        outputs.append(views.playlist_capture(key, rows))
    for (kind, day), values in counts.items():
        outputs.append(views.document(kind, day, [[t, p, n] for (t, p), n in values.items()], day=day))
    return outputs


def matches(source, conditions):
    for condition in conditions:
        field, value = next(iter(condition.get('term', condition.get('range')).items()))
        if 'term' in condition and source[field] != value:
            return False
        if 'range' in condition:
            comparisons = {'gte': lambda a, b: a >= b, 'lte': lambda a, b: a <= b,
                           'gt': lambda a, b: a > b, 'lt': lambda a, b: a < b}
            if not all(comparisons[op](source[field], target) for op, target in value.items()):
                return False
    return True


class SearchIndex:
    def __init__(self, records):
        self.docs = project(records)
        self.version = 'test001'
        self.searches = []
        self.failed = False
        self.disabled = False

    def handle(self, request):
        alias = views.DEFAULT_ALIAS
        index = alias + '-v-' + self.version
        path = request.url.path
        if path == f'/_alias/{alias}':
            return httpx.Response(404 if self.disabled else 200, json={index: {}})
        if path == f'/{index}/_doc/manifest':
            metadata = dict(schema_version=views.SCHEMA_VERSION, index=index,
                            run_id=self.version, published_at='2026-12-01T00:00:00+00:00')
            return httpx.Response(200, json={'_source': {'payload': json.dumps(metadata)}})
        assert path == f'/{index}/_search'
        self.searches.append(path)
        query = json.loads(request.content)
        if self.failed:
            return httpx.Response(200, json={'timed_out': True})
        hits = []
        for document in self.docs:
            if matches(document, query['query']['bool']['filter']):
                order = [document[field] for field in query['sort']]
                if order > query.get('search_after', []):
                    hits.append({'sort': order, '_source': document})
        return httpx.Response(200, json={'hits': {'hits': sorted(hits, key=lambda d: d['sort'])[:query['size']]}})


@pytest.fixture
def materialized(monkeypatch):
    monkeypatch.setenv('INSIGHT_BACKEND', 'materialized')
    monkeypatch.delenv('INSIGHT_VIEW_ALIAS', raising=False)
    monkeypatch.setattr(api, '_cache', {})

    def make(records):
        backend = SearchIndex(records)
        monkeypatch.setattr(api, 'es', httpx.AsyncClient(transport=httpx.MockTransport(backend.handle),
                                                        base_url='http://batch.test'))
        return TestClient(api.app), backend
    return make


def equivalent(actual, reference, feature):
    assert {k: v for k, v in actual.items() if k not in ('data', 'items')} == {
        k: v for k, v in reference.items() if k != 'items'}
    if feature == 'lifecycle':
        key = lambda record: (record['country'], record['source'], record['chart_id'], record['track_id'])
        assert sorted(actual['items'], key=key) == sorted(reference['items'], key=key)
    elif feature == 'countries':
        assert len(actual['items']) == len(reference['items'])
        for observed, expected in zip(actual['items'], reference['items']):
            assert observed['score'] == pytest.approx(expected['score'])
            equal = lambda record: {k: v for k, v in record.items() if k not in ('score', 'charts')}
            assert equal(observed) == equal(expected)
            assert sorted(observed['charts'], key=lambda row: row['source']) == sorted(
                expected['charts'], key=lambda row: row['source'])
    else:
        assert actual['items'] == reference['items']


def test_lifecycle_windows_and_latest_partial_capture(materialized, monkeypatch):
    rows = chart('2026-11-01', ['một', 'hai', 'Tâm'])
    rows += chart('2026-11-02', ['một', 'Tâm', 'hai'])
    rows += chart('2026-11-03', ['Tâm', 'một', 'hai'])
    rows += chart('2026-11-03', ['Tâm', 'một', 'hai'], crawled='2026-11-03T09:05:00')
    rows += chart('2026-11-04', ['một'], size=3)
    rows += chart('2026-11-04', ['một'], source='zing', period=None)
    rows += [rows[2].copy()]
    rows.reverse()
    client, backend = materialized(rows)
    monkeypatch.setattr(api.materialized_insights, 'PAGE_SIZE', 2)
    for days in (1, 7, 30, 90, 365):
        params = dict(days=days, as_of='2026-11-04', track='Tâm')
        response = client.get('/api/insights/lifecycle', params=params)
        assert response.status_code == 200, response.text
        equivalent(response.json(), insights.analyze(rows, 'lifecycle', **params), 'lifecycle')
    result = client.get('/api/insights/lifecycle?days=7&as_of=2026-11-04&track=Tâm').json()['items'][0]
    assert result['status'] == 'rising'
    assert result['periods'] == 3
    assert [row['rank'] for row in result['history']] == [3, 2, 1]
    assert len(backend.searches) > 5


def test_country_votes_and_crawl_cutoff(materialized):
    rows = chart('2026-11-03', ['Tâm', 'Hai', 'Ba', 'Bốn'])
    rows += chart('2026-11-03', ['Hai', 'Tâm'], source='youtube', chart_id='daily')
    rows += chart('2026-11-03', ['Hai', 'Tâm'], source='youtube', chart_id='weekly', kind='weekly')
    rows += chart('2026-11-03', ['Một'], country='JP', source='apple_music')
    rows += chart('2026-11-03', ['Tâm'], country='AU', size=5)
    rows += chart('2026-11-03', ['Hai'], crawled='2026-11-04T09:05:00', size=4)
    client, _ = materialized(rows)
    for day in ('2026-11-03', '2026-11-04'):
        reference_rows = [r for r in rows if insights.timestamp(r).date().isoformat() <= day]
        reference = insights.analyze(reference_rows, 'countries', 7, day, countries=['VN'])
        response = client.get('/api/insights/countries', params=dict(days=7, as_of=day, countries='VN'))
        assert response.status_code == 200, response.text
        equivalent(response.json(), reference, 'countries')
    before = client.get('/api/insights/countries?as_of=2026-11-03&countries=VN').json()
    assert before['available_countries'] == ['JP', 'VN']
    assert before['items'][0]['title'] == 'Hai'
    assert before['items'][0]['score'] == pytest.approx((.75 + 1) / 2)
    assert before['data']['quality']['AU']['rejected_snapshots'] == 1


def test_playlist_metadata_window_and_duplicate_ids(materialized):
    rows = [playlist('2026-11-01', 'a', 'Tên', playlist_url='https://test.example/a'),
            playlist('2026-11-02', 'a', 'Tên', position=5), playlist('2026-11-02', 'a', 'Hai'),
            playlist('2026-11-02', 'b', 'Tên', playlist_type='chart_mirror'),
            playlist('2026-11-02', 'a', 'Tên', source='spotify', playlist_type='editorial')]
    client, _ = materialized(rows + [rows[-1]])
    for days in (1, 7):
        response = client.get('/api/insights/playlists', params=dict(days=days, as_of='2026-11-02'))
        assert response.status_code == 200
        equivalent(response.json(), insights.analyze(rows + [rows[-1]], 'playlists', days, '2026-11-02'), 'playlists')
    item = client.get('/api/insights/playlists?as_of=2026-11-02').json()['items'][0]
    assert item['playlist_count'] == 3
    assert {p['type'] for p in item['playlists']} == {'editorial', 'chart_mirror', 'unknown'}
    assert next(p for p in item['playlists'] if p['id'] == 'a' and p['source'] == 'zing')['size'] == 2


def test_backfill_preserves_observed_timestamp_and_makes_source_period_queryable(materialized):
    records = []
    for day, songs in [('2026-11-01', ['A', 'B', 'C']), ('2026-11-02', ['A', 'C', 'B']),
                       ('2026-11-03', ['C', 'A', 'B'])]:
        records.extend(dict(r, historical_backfill=True) for r in
                       chart(day, songs, country='GLOBAL', crawled='2026-12-05T15:00:00', kind='weekly'))
    client, _ = materialized(records)
    life = client.get('/api/insights/lifecycle?days=7&as_of=2026-11-03&track=C').json()['items'][0]
    assert life['status'] == 'rising'
    assert all(item['crawled_at'].startswith('2026-12-05') for item in life['history'])
    assert client.get('/api/insights/countries?as_of=2026-11-03').json()['items'] == []


def test_playlist_song_metadata_is_independent_of_membership_tie(materialized):
    a = playlist('2026-11-02', 'a', 'Tên', playlist_name='Zeta', platform_id='id-a',
                 url='https://test.example/a')
    b = playlist('2026-11-02', 'a', 'Tên', playlist_name='Alpha', platform_id='id-b',
                 url='https://test.example/z')
    client, _ = materialized([a, b])
    result = client.get('/api/insights/playlists?as_of=2026-11-02').json()
    assert result['items'][0]['url'] == 'https://test.example/z'
    equivalent(result, insights.analyze([b, a], 'playlists', 30, '2026-11-02'), 'playlists')


def test_playlist_document_ids_distinguish_captures_with_the_same_last_song():
    a = playlist('2026-11-02', 'a', 'Tên')
    b = playlist('2026-11-03', 'a', 'Tên')
    c = playlist('2026-11-02', 'b', 'Tên')
    ids = {views.playlist_capture((r['source'], r['playlist_id'], views.observed_us(r)), [r])['doc_id']
           for r in (a, b, c)}
    assert len(ids) == 3


def test_alias_change_invalidates_cache_and_es_failure_never_uses_raw(materialized):
    client, backend = materialized([])
    path = '/api/insights/lifecycle?as_of=2026-11-03'
    assert client.get(path).json()['data']['version'] == 'test001'
    backend.version = 'test002'
    assert client.get(path).json()['data']['version'] == 'test002'
    backend.version = 'test003'
    backend.failed = True
    assert client.get(path).status_code == 503
    backend.disabled = True
    assert client.get(path).status_code == 503
    assert all('music-insight-raw' not in path for path in backend.searches)


def test_country_winner_ties_ignore_floating_point_addition_order():
    a, b = ('a', 'artist'), ('b', 'artist')
    scores = {a: 0.4 + 0.3 + 0.2, b: 0.3 + 0.2 + 0.4}
    assert scores[a] < scores[b]
    assert insights.winner_by_score(scores) == a
    assert insights.winner_by_score({**scores, b: scores[b] + 1e-8}) == b
