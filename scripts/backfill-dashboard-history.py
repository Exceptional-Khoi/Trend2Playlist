#!/usr/bin/env python3
"""Audit the fixed backfill campaign and save verified Kworb snapshots locally."""
import argparse
from collections import Counter, defaultdict
from datetime import date, datetime, timedelta, timezone
from hashlib import sha256
from html import unescape
import json
from pathlib import Path
import re
import sys
import time
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'crawler'))
from country_markets import configured_country_markets


def all_markets():
    return tuple(country.upper() for country in configured_country_markets())


START, PILOT, END = '2026-11-05', '2026-11-28', '2026-12-04'
WEEKS = [('2026-11-06', '2026-11-12'), ('2026-11-13', '2026-11-19'),
         ('2026-11-20', '2026-11-26'), ('2026-11-27', '2026-12-03')]
TOP = 20
KWORB = {'spotify_kworb': 'spotify/country', 'youtube_kworb': 'youtube/insights'}
DAILY_FEEDS = {
    'itunes_rss': 'https://itunes.apple.com/{market}/rss/topsongs/limit=20/json',
    'apple_music_rss': 'https://rss.marketingtools.apple.com/api/v2/{market}/music/most-played/20/songs.json',
}


class Fetch:
    def __init__(self, limit, delay):
        self.requests = 0
        self.limit = limit
        self.delay = delay
        self.after = 0

    def __call__(self, url):
        for attempt in range(3):
            if self.requests >= self.limit:
                raise RuntimeError('Backfill request budget exhausted')
            time.sleep(max(0, self.after - time.monotonic()))
            self.requests += 1
            try:
                request = Request(url, headers={'User-Agent': 'Trend2Playlist Academic Chart Archive/1.0'})
                with urlopen(request, timeout=15) as response:
                    if response.geturl() != url:
                        raise ValueError('Unexpected chart redirect')
                    content = response.read(2_000_001)
                    if len(content) > 2_000_000:
                        raise ValueError('Chart page exceeds 2 MB')
                    return content
            except HTTPError as error:
                if attempt == 2 or error.code not in (429, 500, 502, 503, 504):
                    raise
                retry_after = error.headers.get('Retry-After', '')
                if retry_after and (not retry_after.isdigit() or int(retry_after) > 30):
                    raise RuntimeError('Backfill deferred by source Retry-After') from error
                self.after = time.monotonic() + max(self.delay, 2 ** attempt, int(retry_after or 0))
            except (URLError, TimeoutError):
                if attempt == 2:
                    raise
                self.after = time.monotonic() + max(self.delay, 2 ** attempt)
            finally:
                self.after = max(self.after, time.monotonic() + self.delay)


def atomic_bytes(path, data):
    temporary = path.with_suffix(path.suffix + '.tmp')
    temporary.write_bytes(data)
    temporary.replace(path)


def dates(start, end):
    first, last = date.fromisoformat(start), date.fromisoformat(end)
    return [(first + timedelta(days=n)).isoformat() for n in range((last - first).days + 1)]


def kworb_url(provider, country, period):
    return f'https://kworb.net/{KWORB[provider]}/{country.lower()}_{period}.html'


def status(source, country, start, day, period, url, result, reason):
    return dict(source=source, country=country, period_type=period, requested_start=start,
                requested_period=day, source_url=url, verified_source_period=None,
                valid_records=0, snapshot_complete=False, kafka_status='NOT_SENT',
                hdfs_status='NOT_INGESTED', status=result, reason=reason)


def top_twenty(rows):
    top = sorted((row for row in rows if type(row.get('rank')) is int and 1 <= row['rank'] <= TOP),
                 key=lambda row: row['rank'])
    ids = {r.get('platform_id') or r.get('track_key') for r in top}
    if (len(top) != TOP or [r['rank'] for r in top] != list(range(1, TOP + 1))
            or len(ids) != TOP or not all(ids) or not all(r.get('title') for r in top)):
        raise ValueError('Expected ranks 1 through 20 with distinct track IDs and titles')
    return top


def write_capture(out, result, top):
    provider, country = result['source'], result['country']
    period, day = result['period_type'], result['verified_source_period']
    file = out / provider / f'{country}-{period}-{day}.jsonl'
    file.parent.mkdir(parents=True, exist_ok=True)
    payload = ''.join(json.dumps(dict(topic='music.country-charts', key=row['track_key'],
                                      value=dict(row, chart_size=TOP, historical_backfill=True,
                                                 source_chart_size=row['chart_size'])),
                                 ensure_ascii=False, allow_nan=False) + '\n' for row in top).encode()
    atomic_bytes(file, payload)
    result.update(file=file.relative_to(out).as_posix(), sha256=sha256(payload).hexdigest())


def register(entries, rows, complete, hdfs_state, kafka_state, out=None, *, markets):
    first = rows[0]
    country = first.get('country_code') or first.get('chart_scope')
    provider = first.get('data_provider') or first.get('source')
    period, day = first.get('period_type'), first.get('source_period')
    if country not in markets or provider not in (*KWORB, *DAILY_FEEDS) or not day:
        return
    if period == 'daily':
        if not START <= day <= END:
            return
        start = day
    elif period == 'weekly' and provider == 'spotify_kworb':
        start = dict((end, start) for start, end in WEEKS).get(day)
        if not start:
            return
    else:
        return
    url = kworb_url(provider, country, period) if provider in KWORB else DAILY_FEEDS[provider].format(market=country.lower())
    result = status(provider, country, start, day, period, url, 'FAILED',
                    'Existing capture does not establish a complete Top 20.')
    result.update(verified_source_period=day, hdfs_status=hdfs_state, kafka_status=kafka_state,
                  valid_records=len({r['rank'] for r in rows if type(r.get('rank')) is int and 1 <= r['rank'] <= TOP}))
    try:
        top = top_twenty(rows)
        if complete:
            result.update(status='SUCCESS', snapshot_complete=True, valid_records=TOP,
                          reason='Top 20 verified in a dated capture.')
    except ValueError:
        pass
    key = provider, country, period, day
    previous = entries.get(key)
    if previous and previous['status'] == 'SUCCESS':
        if result['status'] != 'SUCCESS' or previous['hdfs_status'] == 'PRESENT':
            return
    if result['status'] == 'SUCCESS' and out is not None:
        write_capture(out, result, top)
    entries[key] = result


def inventory(hdfs_export, local_archives, out=None, selected_markets=(), min_day=START, *, markets):
    entries = {}

    def register_capture(rows, complete, hdfs_state, kafka_state):
        first = rows[0]
        country = first.get('country_code') or first.get('chart_scope')
        day = first.get('source_period')
        eligible = country in selected_markets and day and (
            first.get('period_type') == 'weekly' or min_day <= day <= END)
        register(entries, rows, complete, hdfs_state, kafka_state, out if eligible else None, markets=markets)

    if hdfs_export:
        data = json.loads(hdfs_export.read_text(encoding='utf-8-sig'))
        if (data.get('_shards', {}).get('failed', 0) or
                data['hits']['total']['value'] != len(data['hits']['hits'])):
            raise ValueError('HDFS-derived capture inventory is incomplete')
        for hit in data['hits']['hits']:
            for capture in json.loads(hit['_source']['payload']):
                if capture['rows'] and capture['period']:
                    register_capture(capture['rows'], capture['complete'],
                                     'PRESENT', 'PARTITION_OFFSET_NOT_RECHECKED')
    for archive in local_archives:
        captures = defaultdict(list)
        for path in sorted(archive.rglob('*.jsonl')):
            for line in path.read_text(encoding='utf-8-sig').splitlines():
                row = json.loads(line)
                row = row.get('value', row)
                if row.get('data_provider') not in (*KWORB, *DAILY_FEEDS):
                    continue
                if row.get('source_period') and row.get('rank') and row.get('chart_id'):
                    key = (row['data_provider'], row['chart_id'], row['source_period'],
                           row.get('snapshot_id'), row.get('crawled_ms'))
                    captures[key].append(row)
        for rows in captures.values():
            sizes = {r.get('chart_size') for r in rows}
            register_capture(rows, sizes == {len(rows)}, 'NOT_INGESTED', 'NOT_SENT')
    return entries


def spotify_page(html, country, period, crawled_ms):
    heading = re.search(r'<span class="pagetitle">Spotify (Daily|Weekly) Chart - ([^<]+?) - (20\d\d/\d\d/\d\d)(?:\s*\|[^\r\n]*)?</span>', html)
    totals_link = f'href="{country.lower()}_{period}_totals.html"'
    if not heading or heading[1].lower() != period or totals_link not in heading[0]:
        raise ValueError('Spotify/Kworb chart heading did not verify the market, edition and date')
    day = date.fromisoformat(heading[3].replace('/', '-')).isoformat()
    source = kworb_url('spotify_kworb', country, period)
    chart_id = f'spotify_{period}_streams_{country.lower()}_top20'
    table = re.search(r'<tbody[^>]*>(.*?)</tbody>', html, re.S)
    if not table:
        raise ValueError('Spotify/Kworb chart table missing')
    rows = []
    for raw in re.findall(r'<tr\b[^>]*>(.*?)</tr>', table[1], re.S | re.I):
        cells = re.findall(r'<td\b[^>]*>(.*?)</td>', raw, re.S | re.I)
        if not cells or not cells[0].strip().isdigit():
            continue
        rank = int(cells[0])
        track = re.search(r'href="\.\./track/([A-Za-z0-9]{22})\.html">([^<]+)</a>', raw)
        if rank > TOP:
            continue
        if len(cells) < 7 or not track:
            raise ValueError(f'Missing required chart fields at rank {rank}')
        identifier, title = track.groups()
        artists = re.findall(r'href="\.\./artist/[^"]+">([^<]+)</a>', raw)
        streams = int(re.sub('<[^>]+>', '', cells[6]).replace(',', ''))
        if streams < 0:
            raise ValueError(f'Negative stream count at rank {rank}')
        rows.append(dict(record_type='chart_entry', source='spotify', data_provider='spotify_kworb',
                         chart_id=chart_id, chart_scope=country, country_code=country, chart_size=TOP,
                         rank=rank, source_period=day, period_type=period, source_url=source,
                         crawled_ms=crawled_ms, snapshot_id=f'{chart_id}@{day}', platform_id=identifier,
                         track_key=f'spotify:{identifier}', title=unescape(title),
                         artists=[unescape(artist) for artist in artists], url=f'https://open.spotify.com/track/{identifier}',
                         metric_name='streams', metric_value=streams))
    return top_twenty(rows)


def make_plan(index, markets=None):
    markets = all_markets() if markets is None else markets
    rows = []
    for country in markets:
        for day in dates(START, END):
            sources = {provider: (kworb_url(provider, country, 'daily'), 'MISSING',
                                  'No complete dated Top 20 in the inventory; the current page is a single edition.')
                       for provider in KWORB}
            sources.update({provider: (url.format(market=country.lower()), 'UNSUPPORTED',
                                        'No dated Top 20 archive verified for the current storefront feed.')
                            for provider, url in DAILY_FEEDS.items()})
            for name, (url, state, reason) in sources.items():
                rows.append(index.get((name, country, 'daily', day)) or
                            status(name, country, day, day, 'daily', url, state, reason))
        for start, end in WEEKS:
            key = 'spotify_kworb', country, 'weekly', end
            rows.append(index.get(key) or status(*key[:2], start, end, 'weekly',
                                                 kworb_url('spotify_kworb', country, 'weekly'), 'MISSING',
                                                 'No complete archived chart for this Spotify week.'))
        rows.append(status('youtube_charts', country, None, None, 'weekly', 'https://charts.youtube.com/',
                           'UNSUPPORTED', 'No official weekly dates with verified downloadable rankings in the audit.'))
    if 'VN' in markets:
        for period, url in (('weekly', 'https://zingmp3.vn/zing-chart-tuan/Bai-hat-Viet-Nam/IWZ9Z08I.html'),
                            ('realtime', 'https://zingmp3.vn/zing-chart')):
            rows.append(status('zing', 'VN', None, None, period, url, 'UNSUPPORTED',
                               'Existing captures lack source_period; no public dated archive verified.'))
    return rows


def verify_gate(path, stage):
    previous = json.loads(path.read_text(encoding='utf8'))
    expected = 'pilot' if stage == 'full-vn' else 'full-vn'
    allowed = dates(PILOT if expected == 'pilot' else START, END)
    if (previous.get('verified_stage') != expected or not previous.get('spark_version')
            or previous.get('requested_vn_days') != allowed or not previous.get('complete_vn_daily_series')):
        raise ValueError(f'Complete the Spark validation for {expected} before continuing')


def country_coverage(markets, rows):
    verified = {row['country'] for row in rows if row['status'] == 'SUCCESS'}
    collected = {row['country'] for row in rows
                 if row['status'] == 'SUCCESS' and row.get('file')}
    return {'configured': len(markets), 'with_verified_requested_periods': len(verified),
            'with_local_captures': len(collected), 'markets': list(markets),
            'verified_markets': sorted(verified), 'local_capture_markets': sorted(collected)}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--stage', choices=['audit', 'pilot', 'full-vn', 'expand'], default='audit')
    parser.add_argument('--hdfs-export', type=Path)
    parser.add_argument('--archive', action='append', type=Path, default=[])
    parser.add_argument('--verify-kworb', action='store_true')
    parser.add_argument('--validation', type=Path)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--max-requests', type=int, default=24)
    parser.add_argument('--market-offset', type=int, default=0)
    parser.add_argument('--market-limit', type=int, default=8)
    parser.add_argument('--dry-run', action='store_true')
    args = parser.parse_args()
    if not 1 <= args.max_requests <= 40:
        parser.error('Request budget must be between 1 and 40')
    if args.stage in ('full-vn', 'expand') and not args.dry_run:
        if not args.validation:
            parser.error('A verified Spark result from the preceding stage is required')
        verify_gate(args.validation, args.stage)
    configured = all_markets()
    if args.market_offset < 0 or not 1 <= args.market_limit <= 20:
        parser.error('Invalid market batch bounds')
    if args.stage in ('pilot', 'full-vn') and 'VN' not in configured:
        parser.error('VN must be configured for the Vietnam pilot')
    output = None if args.dry_run else args.output
    markets = ('VN',) if args.stage in ('pilot', 'full-vn') else ()
    if args.stage == 'expand':
        remaining = [country for country in configured if country != 'VN']
        markets = remaining[args.market_offset:args.market_offset + args.market_limit]
        if not markets and remaining:
            parser.error('Market batch offset is outside the configured list')
    min_day = PILOT if args.stage == 'pilot' else START
    index = inventory(args.hdfs_export, args.archive, output, markets, min_day, markets=configured)
    observations = []
    fetch = Fetch(args.max_requests, 1.2)
    deferred = False
    if args.verify_kworb and output and args.stage != 'audit':
        source_dir = output / 'source'
        source_dir.mkdir(parents=True, exist_ok=True)
        for country in markets:
            for period in ('daily', 'weekly'):
                url = kworb_url('spotify_kworb', country, period)
                observation = {'url': url, 'country': country, 'period_type': period}
                try:
                    content = fetch(url)
                    file = source_dir / f'{country}-{period}.html'
                    atomic_bytes(file, content)
                    now = int(datetime.now(timezone.utc).timestamp() * 1000)
                    rows = spotify_page(content.decode('utf8'), country, period, now)
                    day = rows[0]['source_period']
                    observation.update(verified_source_period=day, valid_records=len(rows), status='SUCCESS',
                                       file=file.relative_to(output).as_posix(), sha256=sha256(content).hexdigest())
                    if (period == 'daily' and min_day <= day <= END) or (period == 'weekly' and day in dict((end, start) for start, end in WEEKS)):
                        register(index, rows, True, 'NOT_INGESTED', 'NOT_SENT', output, markets=configured)
                except (HTTPError, URLError, TimeoutError, ValueError, RuntimeError, OSError) as error:
                    observation.update(status='FAILED', reason=str(error))
                    deferred = getattr(error, 'code', None) in (403,429) or 'deferred' in str(error)
                observations.append(observation)
                if deferred or fetch.requests >= args.max_requests:
                    break
            if deferred or fetch.requests >= args.max_requests:
                break
    rows = make_plan(index, configured)
    totals = defaultdict(Counter)
    for row in rows:
        if row['requested_period'] is not None:
            totals[row['source'], row['country'], row['period_type']][row['status']] += 1
    summary = [{'source': k[0], 'country': k[1], 'period_type': k[2], 'requested': sum(v.values()),
                **dict(v)} for k, v in sorted(totals.items())]
    plan = {'stage': args.stage, 'start': START, 'pilot_start': PILOT, 'end': END,
            'top': TOP, 'requests': fetch.requests, 'source_deferred': deferred,
            'summary': summary, 'entries': rows,
            'source_checks': observations, 'selected_markets': list(markets),
            'country_coverage': country_coverage(configured, rows)}
    if output:
        output.mkdir(parents=True, exist_ok=True)
        atomic_bytes(output / 'manifest.json', json.dumps(plan, indent=2, ensure_ascii=False).encode())
    print(json.dumps({'stage': args.stage, 'requests': fetch.requests, 'source_checks': observations,
                      'country_coverage': plan['country_coverage'],
                      'success': [row for row in summary if row.get('SUCCESS')]}, indent=2))


if __name__ == '__main__':
    main()
