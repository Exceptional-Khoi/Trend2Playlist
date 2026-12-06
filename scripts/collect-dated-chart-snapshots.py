#!/usr/bin/env python3
"""Collect dated country editions in a local, idempotent SQLite archive."""
import argparse
from datetime import date, datetime, timedelta, timezone
from hashlib import sha256
import json
from pathlib import Path
import runpy
import sqlite3

HISTORY = runpy.run_path(str(Path(__file__).with_name('backfill-dashboard-history.py')))
from src_country_public import market_youtube

FEEDS = (('spotify_kworb', 'daily'), ('spotify_kworb', 'weekly'), ('youtube_kworb', 'daily'))


class DownloadedPage:
    def __init__(self, url, content):
        self.url = url
        self.text = content.decode('utf8')

    def get(self, url, **kwargs):
        if url != self.url:
            raise ValueError('Country crawler requested an unexpected URL')
        return self

    def raise_for_status(self):
        pass


def open_archive(path):
    database = sqlite3.connect(path, timeout=15)
    database.execute("""CREATE TABLE IF NOT EXISTS snapshots (
        provider TEXT, country TEXT, edition TEXT, source_period TEXT, crawled_ms INTEGER,
        url TEXT, source_sha256 TEXT, source BLOB, rows TEXT, signature TEXT,
        PRIMARY KEY (provider, country, edition, source_period))""")
    return database


def save_edition(database, provider, country, edition, url, content, at_ms):
    if provider == 'spotify_kworb':
        rows = HISTORY['spotify_page'](content.decode('utf8'), country, edition, at_ms)
    else:
        rows = HISTORY['top_twenty']([row for _, _, row in
                   market_youtube(DownloadedPage(url, content), at_ms, country.lower())])
    periods = {row['source_period'] for row in rows}
    if len(periods) != 1:
        raise ValueError('Mixed source periods')
    period = date.fromisoformat(periods.pop()).isoformat()
    signature = json.dumps([(r['rank'], r.get('platform_id') or r['track_key'], r.get('metric_value'))
                            for r in rows], separators=(',', ':'))
    key = (provider, country, edition, period)
    digest = sha256(content).hexdigest()
    with database:
        cursor = database.execute('INSERT OR IGNORE INTO snapshots VALUES (?,?,?,?,?,?,?,?,?,?)',
                                  (*key, at_ms, url, digest, content, json.dumps(rows, ensure_ascii=False), signature))
        previous = database.execute('''SELECT signature FROM snapshots WHERE
                                     provider=? AND country=? AND edition=? AND source_period=?''', key).fetchone()[0]
    state = 'STORED' if cursor.rowcount else ('UNCHANGED' if previous == signature else 'SOURCE_CHANGED')
    return {'provider':provider, 'country':country, 'edition':edition, 'source_period':period,
            'crawled_ms':at_ms, 'url':url, 'source_sha256':digest, 'status':state}


def coverage(database, countries, feeds, start, end):
    calendar_days = HISTORY['dates'](start.isoformat(), end.isoformat())
    availability = []
    for country in countries:
        for provider, edition in feeds:
            present = {row[0] for row in database.execute(
                '''SELECT source_period FROM snapshots WHERE provider=? AND country=?
                   AND edition=? AND source_period BETWEEN ? AND ?''',
                (provider,country,edition,start.isoformat(),end.isoformat()))}
            expected = (calendar_days if edition == 'daily' else
                        [day for day in calendar_days if date.fromisoformat(day).weekday() == 3])
            availability.append({'provider':provider, 'country':country, 'edition':edition,
                                 'available':sorted(present), 'expected':len(expected),
                                 'missing':sorted(set(expected)-present)})
    return availability


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--archive', required=True, type=Path)
    parser.add_argument('--country', action='append', help='Configured country, may be repeated')
    parser.add_argument('--market-offset', type=int, default=0)
    parser.add_argument('--market-limit', type=int, default=8)
    parser.add_argument('--max-requests', type=int, default=30)
    parser.add_argument('--coverage-days', type=int, default=14)
    parser.add_argument('--coverage-only', action='store_true')
    parser.add_argument('--export', type=Path, help='Export archived editions in the selected coverage window')
    args = parser.parse_args()
    markets = HISTORY['all_markets']()
    selected = (tuple(dict.fromkeys(code.upper() for code in args.country)) if args.country
                else markets[args.market_offset:args.market_offset+args.market_limit])
    if (not selected or not set(selected) <= set(markets) or len(selected)>20
            or args.market_offset < 0 or not 1<=args.market_limit<=20 or
            not 1<=args.max_requests<=90 or not 1<=args.coverage_days<=365):
        parser.error('Select configured markets and keep the collection and coverage within bounds')
    args.archive.parent.mkdir(parents=True, exist_ok=True)
    fetch = HISTORY['Fetch'](args.max_requests, 1.5)
    database = open_archive(args.archive)
    attempts = []
    try:
        for country, provider, edition in (() if args.coverage_only else
                                           ((c,p,e) for c in selected for p,e in FEEDS)):
            url = HISTORY['kworb_url'](provider, country, edition)
            try:
                page = fetch(url)
                attempts.append(save_edition(database, provider, country, edition, url, page,
                                            int(datetime.now(timezone.utc).timestamp()*1000)))
            except (ValueError, TypeError, KeyError, OSError, RuntimeError) as exc:
                attempts.append({'country':country, 'provider':provider, 'edition':edition,
                                 'url':url, 'status':'FAILED', 'reason':str(exc)})
                if fetch.requests >= args.max_requests or getattr(exc, 'code', None) == 429 or 'deferred' in str(exc):
                    break
        latest = datetime.now(timezone.utc).date()-timedelta(days=1)
        first = latest-timedelta(days=args.coverage_days-1)
        available = coverage(database, selected, FEEDS, first, latest)
        exported = []
        if args.export:
            for feed in available:
                provider, country, edition = (feed[key] for key in ('provider', 'country', 'edition'))
                for period in feed['available']:
                    rows, url = database.execute(
                        '''SELECT rows, url FROM snapshots WHERE provider=? AND country=?
                           AND edition=? AND source_period=?''', (provider,country,edition,period)).fetchone()
                    begin = (date.fromisoformat(period)-timedelta(days=6)).isoformat() if edition=='weekly' else period
                    result = HISTORY['status'](provider,country,begin,period,edition,url,'SUCCESS','Stored dated edition.')
                    result.update(valid_records=HISTORY['TOP'], snapshot_complete=True, verified_source_period=period)
                    HISTORY['write_capture'](args.export,result,json.loads(rows))
                    exported.append(result)
            HISTORY['atomic_bytes'](args.export/'manifest.json',
                                    json.dumps({'entries':exported},ensure_ascii=False,indent=2).encode())
        print(json.dumps({'configured_markets':len(markets), 'selected_markets':selected,
                          'requests':fetch.requests, 'attempts':attempts,
                          'coverage':available, 'exported':len(exported)}, ensure_ascii=False))
    finally:
        database.close()


if __name__ == '__main__':
    main()
