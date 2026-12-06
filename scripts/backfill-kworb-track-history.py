#!/usr/bin/env python3
"""Reconstruct dated Spotify/Kworb Top 20 from publisher per-track history."""
import argparse
from collections import defaultdict
from hashlib import sha256
from html import unescape
import json
from pathlib import Path
import re
import runpy
from urllib.error import HTTPError, URLError

HISTORY = runpy.run_path(str(Path(__file__).with_name('backfill-dashboard-history.py')))
TOP = HISTORY['TOP']
TRACK_ID = r'[A-Za-z0-9]{22}'
TRACK_URL = 'https://kworb.net/spotify/track/{}.html'
EDITION = re.compile(r'<div class="(daily|weekly)">\s*<table>(.*?)</table>', re.S)
ROW = re.compile(r'<tr(?:\s[^>]*)?>(.*?)</tr>', re.S)
FIELD = re.compile(r'<td(?:\s[^>]*)?>(.*?)</td>', re.S)
DATE = re.compile(r'20\d{2}/\d{2}/\d{2}')
POSITION = re.compile(r'<span class="p">(\d+)</span>')
STREAMS = re.compile(r'<span class="s">([0-9,]+)</span>')
TRACK_LINK = re.compile(r'href="\.\./track/(' + TRACK_ID + r')\.html"')


def history_positions(html, country):
    title_match = re.search(r'\bTitle:\s*(.*?)<br\s*/?>', html, re.S)
    artist_match = re.search(r'\bArtists?:\s*(.*?)<br\s*/?>', html, re.S)
    if not title_match or not artist_match:
        raise ValueError('Track history is missing its title or artists')
    title = unescape(re.sub(r'<[^>]+>', '', title_match[1])).strip()
    artists = [unescape(name).strip() for name in re.findall(r'<a\b[^>]*>([^<]+)</a>', artist_match[1])]
    if not title or not artists:
        raise ValueError('Track metadata is empty')
    known = {}
    for edition, table in EDITION.findall(html):
        rows = ROW.findall(table)
        headers = re.findall(r'<th[^>]*>([^<]+)</th>', rows[0]) if rows else []
        if not headers or headers[0] != 'Date' or len(set(headers)) != len(headers):
            raise ValueError('Invalid track history market headings')
        if country not in headers:
            continue
        idx = headers.index(country)
        for row in rows[1:]:
            cells = FIELD.findall(row)
            if not cells or not DATE.fullmatch(cells[0]):
                continue
            if len(cells) != len(headers):
                raise ValueError('Track history columns do not match their markets')
            position = POSITION.search(cells[idx])
            plays = STREAMS.search(cells[idx])
            if not position:
                continue
            rank = int(position[1])
            if rank < 1 or not plays:
                raise ValueError('Chart observation lacks a valid rank or streams')
            key = edition, cells[0].replace('/', '-')
            pair = rank, int(plays[1].replace(',', ''))
            if key in known and known[key] != pair:
                raise ValueError('Conflicting ranks for the same track and period')
            known[key] = pair
    if not EDITION.search(html):
        raise ValueError('No weekly or daily chart tables')
    return title, artists, known


def source_tracks(html, country, edition):
    # The current country page supplies candidate identities, not historical ranks.
    HISTORY['spotify_page'](html, country, edition, 1)
    table = re.search(r'<tbody[^>]*>(.*?)</tbody>', html, re.S)
    return list(dict.fromkeys(TRACK_LINK.findall(table[1])))


def totals_candidates(html, country, peak_rank, min_streams):
    if f'href="{country.lower()}_daily.html">Back to chart</a>' not in html:
        raise ValueError('Totals page did not verify the country daily chart')
    table = re.search(r'<tbody[^>]*>(.*?)</tbody>', html, re.S)
    if not table:
        raise ValueError('Country totals table is missing')
    ranked = []
    for row in ROW.findall(table[1]):
        cells = FIELD.findall(row)
        ids = TRACK_LINK.findall(cells[0]) if cells else []
        if not ids or len(cells)<7:
            continue
        days, peak, streams = int(cells[1]), int(cells[3]), int(cells[5].replace(',',''))
        if peak <= peak_rank and streams >= min_streams:
            ranked.append((days,ids[0]))
    return [identifier for _,identifier in sorted(ranked)]


def load(url, path, fetch):
    if not path.exists():
        HISTORY['atomic_bytes'](path, fetch(url))
    data = path.read_bytes()
    return data.decode('utf8'), {'url':url, 'sha256':sha256(data).hexdigest(),
                                 'fetched_ms':int(path.stat().st_mtime*1000)}


def assemble(candidates, country, edition, day, assembled_ms):
    # Every position is independently reported by the source for this exact period.
    chart = f'spotify_{edition}_streams_{country.lower()}_top20'
    rows = []
    for identifier, title, artists, rank, streams, evidence in candidates:
        rows.append(dict(record_type='chart_entry', source='spotify', data_provider='spotify_kworb',
                         chart_id=chart, chart_scope=country, country_code=country, chart_size=TOP,
                         rank=rank, source_period=day, period_type=edition,
                         source_url=evidence['url'], source_evidence=evidence,
                         crawled_ms=assembled_ms, snapshot_id=f'{chart}@{day}', platform_id=identifier,
                         track_key='spotify:'+identifier, title=title, artists=artists,
                         url='https://open.spotify.com/track/'+identifier, metric_name='streams',
                         metric_value=streams))
    return HISTORY['top_twenty'](rows)


def chart_signature(rows):
    return [(row['rank'], row['platform_id'], row['metric_value']) for row in rows]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--country', default='VN')
    parser.add_argument('--stage', choices=['pilot','full'], default='pilot')
    parser.add_argument('--validation', type=Path)
    parser.add_argument('--output', required=True, type=Path)
    parser.add_argument('--track-cache', type=Path, help='Reuse public pages already downloaded for other markets')
    parser.add_argument('--totals-candidates', action='store_true', help='Also investigate tracks in the daily totals page')
    parser.add_argument('--peak-rank', type=int, default=20, help='Upper bound on published peak rank for extra candidates')
    parser.add_argument('--min-peak-streams', type=int, default=0, help='Lower bound for extra candidates')
    parser.add_argument('--max-requests', type=int, default=80)
    parser.add_argument('--max-tracks', type=int, default=100)
    args = parser.parse_args()
    country = args.country.upper()
    if (country not in HISTORY['all_markets']() or not 1 <= args.max_requests <= 100
            or not 20 <= args.max_tracks <= 500 or not 1 <= args.peak_rank <= TOP or args.min_peak_streams < 0):
        parser.error('Unknown market or collection budget outside bounds')
    if args.stage == 'full':
        if not args.validation:
            parser.error('A successful Spark pilot is required')
        HISTORY['verify_gate'](args.validation, 'full-vn' if country == 'VN' else 'expand')
    if country != 'VN':
        if args.stage != 'full' or not args.validation:
            parser.error('Validate the Vietnam pilot before processing other configured markets')
    start = HISTORY['PILOT'] if args.stage == 'pilot' else HISTORY['START']
    end = HISTORY['END']
    target = {('daily', day):day for day in HISTORY['dates'](start, end)}
    target.update({('weekly', end):begin for begin, end in HISTORY['WEEKS']})
    folder = args.output / 'source' / country
    folder.mkdir(parents=True, exist_ok=True)
    track_cache = args.track_cache or folder
    track_cache.mkdir(parents=True, exist_ok=True)
    fetch = HISTORY['Fetch'](args.max_requests, 1.5)
    ids = []
    observations = defaultdict(list)
    failures = []
    direct_charts = {}
    for edition in ('daily','weekly'):
        url = HISTORY['kworb_url']('spotify_kworb', country, edition)
        try:
            html, provenance = load(url, folder/f'{edition}.html', fetch)
            ids.append(source_tracks(html, country, edition))
            rows = HISTORY['spotify_page'](html, country, edition, provenance['fetched_ms'])
            direct_charts[edition, rows[0]['source_period']] = chart_signature(rows)
        except (ValueError, OSError, RuntimeError) as exc:
            failures.append({'url':url,'error':str(exc)})
    ordered = list(dict.fromkeys(identifier for i in range(max(map(len, ids), default=0))
                                for candidates in ids for identifier in candidates[i:i+1]))
    if args.totals_candidates:
        url = HISTORY['kworb_url']('spotify_kworb', country, 'daily').removesuffix('.html')+'_totals.html'
        html, _ = load(url, folder/'daily-totals.html', fetch)
        extras = totals_candidates(html, country, args.peak_rank, args.min_peak_streams)
        # Start with cached observations, then examine likely dropouts. The totals
        # page only chooses candidates. Every accepted rank still uses the dated page.
        cached = [identifier for identifier in ordered if (track_cache/(identifier+'.html')).is_file()]
        ordered = list(dict.fromkeys([*cached, *extras, *ordered]))
    inspected = 0
    for identifier in ordered[:args.max_tracks]:
        url = TRACK_URL.format(identifier)
        cache = track_cache / (identifier+'.html')
        if fetch.requests >= args.max_requests and not cache.is_file():
            break
        try:
            page, evidence = load(url, cache, fetch)
            title, artists, positions = history_positions(page, country)
        except (HTTPError, URLError, TimeoutError, ValueError, RuntimeError, OSError) as exc:
            failures.append({'url':url,'error':str(exc)})
            if getattr(exc,'code',None) in (403,429) or 'deferred' in str(exc):
                break
            continue
        inspected += 1
        for key, (rank, streams) in positions.items():
            if key in target and 1 <= rank <= TOP:
                observations[key].append((identifier,title,artists,rank,streams,evidence))
        if all(len(observations[key]) == len({row[3] for row in observations[key]}) == TOP
               for key in target):
            break
    entries = []
    for (edition, day), begin in sorted(target.items()):
        observed = observations[edition, day]
        result = HISTORY['status']('spotify_kworb', country, begin, day, edition,
                                  HISTORY['kworb_url']('spotify_kworb',country,edition),
                                  'MISSING','Published track pages in this run do not establish all Top 20 ranks.')
        result['observed_ranks'] = sorted({row[3] for row in observed})
        result['source_urls'] = sorted({row[5]['url'] for row in observed})
        result['valid_records'] = len(result['observed_ranks'])
        if len(observed) != len(result['observed_ranks']):
            result.update(status='FAILED',reason='Publisher pages returned conflicting candidates for a rank.')
        elif len(observed) == TOP:
            assembled_ms = max(row[5]['fetched_ms'] for row in observed)
            rows = assemble(observed, country, edition, day, assembled_ms)
            direct = direct_charts.get((edition, day))
            if direct is not None and chart_signature(rows) != direct:
                result.update(status='FAILED', reason='Per-track ranks or streams disagree with the dated country chart.')
            else:
                result.update(status='SUCCESS',snapshot_complete=True,verified_source_period=day,
                              direct_chart_cross_checked=direct is not None,
                              reason='20 independent source ranks from Kworb track history; daily and weekly kept separate.')
                HISTORY['write_capture'](args.output,result,rows)
        entries.append(result)
    output = {'stage':'pilot' if args.stage=='pilot' else ('full-vn' if country=='VN' else 'expand'),
              'start':HISTORY['START'],'pilot_start':HISTORY['PILOT'],'end':end,'country':country,
              'requests':fetch.requests,'tracks_inspected':inspected,'failures':failures,'entries':entries}
    HISTORY['atomic_bytes'](args.output/'manifest.json',json.dumps(output,indent=2,ensure_ascii=False).encode())
    print(json.dumps({'country':country,'requests':fetch.requests,'tracks_inspected':inspected,
          'periods':{t:sum(row['status']=='SUCCESS' and row['period_type']==t for row in entries)
                     for t in ('daily','weekly')},'failures':len(failures)}),flush=True)


if __name__ == '__main__':
    main()
