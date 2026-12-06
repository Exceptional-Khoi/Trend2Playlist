import json
from datetime import date
from pathlib import Path
import runpy

import pytest

BACKFILL = runpy.run_path(str(Path(__file__).resolve().parents[1] / 'scripts/backfill-dashboard-history.py'))
TRACK_HISTORY = runpy.run_path(str(Path(__file__).resolve().parents[1] / 'scripts/backfill-kworb-track-history.py'))
COLLECTOR = runpy.run_path(str(Path(__file__).resolve().parents[1] / 'scripts/collect-dated-chart-snapshots.py'))


def test_campaign_scope_and_week_labels():
    rows = BACKFILL['make_plan']({})
    selected = [r for r in rows if r['source'] == 'spotify_kworb' and r['country'] == 'VN']
    daily = [r['requested_period'] for r in selected if r['period_type'] == 'daily']
    assert (len(set(daily)), daily[0], daily[-1]) == (30, '2026-11-05', '2026-12-04')
    assert [(r['requested_start'], r['requested_period']) for r in selected
            if r['period_type'] == 'weekly'] == [
                ('2026-11-06', '2026-11-12'), ('2026-11-13', '2026-11-19'),
                ('2026-11-20', '2026-11-26'), ('2026-11-27', '2026-12-03')]
    assert {r['source'] for r in rows} == {
        'spotify_kworb', 'youtube_kworb', 'youtube_charts', 'zing', 'apple_music_rss', 'itunes_rss'}
    assert all(r['verified_source_period'] is None for r in rows)


def spotify_chart_fixture(period='weekly', stamp='2026/12/03'):
    title = (f'<span class="pagetitle">Spotify {period.title()} Chart - Vietnam - {stamp} | '
             f'<a href="vn_{period}_totals.html">Totals</a></span>')
    body = ''.join(f'<tr><td>{rank}</td><td></td><td><a href="../artist/x">Artist</a>'
                   f'<a href="../track/{rank:022d}.html">Song {rank}</a></td>'
                   '<td></td><td></td><td></td><td>1,234</td></tr>' for rank in range(1, 21))
    return title + '<tbody>' + body + '</tbody>'


def test_kworb_heading_defines_source_period_and_distinguishes_weekly():
    page = spotify_chart_fixture()
    rows = BACKFILL['spotify_page'](page, 'VN', 'weekly', 456)
    assert {r['source_period'] for r in rows} == {'2026-12-03'}
    assert {r['crawled_ms'] for r in rows} == {456}
    assert len(rows) == 20 and {r['metric_value'] for r in rows} == {1234}
    with pytest.raises(ValueError):
        BACKFILL['spotify_page'](page, 'VN', 'daily', 456)
    with pytest.raises(ValueError):
        BACKFILL['spotify_page'](page.replace('<td>20</td>', '<td>19</td>'), 'VN', 'weekly', 456)


def test_incomplete_pilot_blocks_expansion(tmp_path):
    proof = tmp_path / 'spark.json'
    proof.write_text(json.dumps({'verified_stage': 'pilot', 'spark_version': '3.5.9',
                                 'requested_vn_days': BACKFILL['dates']('2026-11-28', '2026-12-04'),
                                 'complete_vn_daily_series': []}), encoding='utf8')
    with pytest.raises(ValueError, match='pilot'):
        BACKFILL['verify_gate'](proof, 'full-vn')


def test_campaign_reads_current_markets_and_only_counts_verified_periods(monkeypatch):
    monkeypatch.setenv('COUNTRY_MARKETS', ' VN, fr, KR,fr ')
    markets = BACKFILL['all_markets']()
    assert markets == ('VN', 'FR', 'KR')
    rows = BACKFILL['make_plan']({}, markets)
    assert {r['country'] for r in rows} == set(markets)
    assert sum(r['country'] == 'FR' and r['source'] == 'spotify_kworb' for r in rows) == 34
    assert BACKFILL['country_coverage'](markets, rows)['configured'] == 3
    assert BACKFILL['country_coverage'](markets, rows)['with_verified_requested_periods'] == 0


@pytest.mark.parametrize('artist_field', ['Artist', 'Artists'])
def test_track_history_keeps_market_and_edition_separate(artist_field):
    def edition(kind, rank):
        return (f'<div class="{kind}"><table><tr><th>Date</th><th>US</th><th>VN</th></tr>'
                '<tr><td>2026/12/03</td><td><span class="p">1</span><span class="s">99</span></td>'
                f'<td><span class="p">{rank}</span><span class="s">1,234</span></td></tr></table></div>')
    page = f'Title: Đêm<br>{artist_field}: <a href="artist/x">Nghệ sĩ</a><br>' + edition('daily', 17) + edition('weekly', 8)
    title, artists, observations = TRACK_HISTORY['history_positions'](page, 'VN')
    assert (title, artists) == ('Đêm', ['Nghệ sĩ'])
    assert observations == {('daily', '2026-12-03'): (17, 1234), ('weekly', '2026-12-03'): (8, 1234)}
    assert TRACK_HISTORY['history_positions'](page, 'TH')[2] == {}
    with pytest.raises(ValueError, match='Conflicting'):
        TRACK_HISTORY['history_positions'](page + edition('daily', 19), 'VN')


def test_assembled_capture_rejects_duplicate_track_ids():
    evidence = {'url':'https://kworb.net/spotify/track/fixture.html'}
    candidates = [(f'{rank:022d}', 'Fixture song', ['Artist'], rank, 100, evidence) for rank in range(1, 21)]
    result = TRACK_HISTORY['assemble'](candidates, 'VN', 'daily', '2026-12-04', 867)
    assert TRACK_HISTORY['chart_signature'](result) == [(rank,f'{rank:022d}',100) for rank in range(1,21)]
    assert {r['source_period'] for r in result} == {'2026-12-04'}
    assert {r['crawled_ms'] for r in result} == {867}
    candidates[-1] = (candidates[0][0],*candidates[-1][1:])
    with pytest.raises(ValueError, match='distinct'):
        TRACK_HISTORY['assemble'](candidates, 'VN', 'daily', '2026-12-04', 867)


def test_totals_candidates_use_bounds_without_claiming_a_dated_rank():
    def row(identifier, days, peak, streams):
        return (f'<tr><td><a href="../track/{identifier:022d}.html">Track</a></td>'
                f'<td>{days}</td><td></td><td>{peak}</td><td></td><td>{streams}</td><td></td></tr>')
    page = ('<a href="vn_daily.html">Back to chart</a><tbody>'+row(1,90,7,'101,531')+
            row(2,4,5,'151,000')+row(3,1,8,'300,000')+row(4,2,4,'101,530')+'</tbody>')
    assert TRACK_HISTORY['totals_candidates'](page,'VN',7,101531) == [f'{2:022d}',f'{1:022d}']
    with pytest.raises(ValueError,match='country daily chart'):
        TRACK_HISTORY['totals_candidates'](page,'JP',7,101531)


def test_periodic_archive_preserves_first_valid_edition_and_counts_gaps(tmp_path):
    database = COLLECTOR['open_archive'](tmp_path/'archive.sqlite')
    page = spotify_chart_fixture('daily', '2026/12/04').encode()
    url = BACKFILL['kworb_url']('spotify_kworb', 'VN', 'daily')
    def save(html, timestamp):
        return COLLECTOR['save_edition'](database, 'spotify_kworb', 'VN', 'daily', url, html, timestamp)
    try:
        assert save(page, 100)['status'] == 'STORED'
        assert save(page, 200)['status'] == 'UNCHANGED'
        assert save(page.replace(b'1,234', b'1,235', 1), 300)['status'] == 'SOURCE_CHANGED'
        assert database.execute('SELECT crawled_ms FROM snapshots').fetchall() == [(100,)]
        details = COLLECTOR['coverage'](database, ['VN'], [('spotify_kworb','daily')], date(2026,12,3), date(2026,12,5))[0]
        assert details['available'] == ['2026-12-04']
        assert details['missing'] == ['2026-12-03','2026-12-05']
    finally:
        database.close()
