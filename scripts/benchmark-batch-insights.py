#!/usr/bin/env python3
"""Bounded, sequential HTTP comparison of raw-history and materialized serving."""
import argparse
from collections import Counter
from datetime import date, timedelta
from hashlib import sha256
import json
from pathlib import Path
from time import perf_counter
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode, urlsplit
from urllib.request import urlopen


FEATURES = ('lifecycle', 'countries', 'playlists')


def percentiles(values):
    if not values:
        return {}
    samples = sorted(values)
    output = {}
    for percentile in (50, 95, 99):
        offset = (len(samples) - 1) * percentile / 100
        left = int(offset)
        right = min(left + 1, len(samples) - 1)
        output[f'p{percentile}_ms'] = round(samples[left] + (samples[right] - samples[left]) * (offset - left), 3)
    return output


def canonical(value):
    return json.dumps(value, sort_keys=True, ensure_ascii=False, separators=(',', ':'))


def for_comparison(body, feature):
    rows = []
    for original in body['items']:
        item = dict(original)
        if feature == 'countries':
            item['score'] = round(item['score'], 10)
            item['charts'] = sorted(item['charts'], key=canonical)
        rows.append(canonical(item))
    return dict(Counter(rows))


def issue(base, feature, query):
    url = f'{base.rstrip("/")}/api/insights/{feature}?{urlencode(query)}'
    start = perf_counter()
    try:
        with urlopen(url, timeout=60) as response:
            payload = response.read(40 * 1024 * 1024 + 1)
            elapsed = (perf_counter() - start) * 1000
            if len(payload) > 40 * 1024 * 1024:
                raise ValueError('Response exceeds the benchmark read limit')
            return {'status': response.status, 'ms': elapsed, 'bytes': len(payload)}, json.loads(payload)
    except HTTPError as exc:
        return {'status': exc.code, 'ms': (perf_counter() - start) * 1000}, None
    except (OSError, URLError, ValueError):
        return {'status': 'unavailable', 'ms': (perf_counter() - start) * 1000}, None


def loopback_url(value):
    parts = urlsplit(value)
    if parts.scheme != 'http' or parts.hostname not in ('127.0.0.1', 'localhost', '::1') or parts.username:
        raise argparse.ArgumentTypeError('Use a local, explicitly scoped HTTP port-forward')
    return value


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--raw-url', type=loopback_url, required=True)
    parser.add_argument('--batch-url', type=loopback_url, required=True)
    parser.add_argument('--as-of', type=date.fromisoformat, required=True)
    parser.add_argument('--days', nargs='+', type=int, default=[1, 7])
    parser.add_argument('--cold', type=int, default=2)
    parser.add_argument('--warm', type=int, default=2)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    if (not 1 <= len(args.days) <= 5 or any(not 1 <= days <= 365 for days in args.days)
            or not 1 <= args.cold <= 5 or not 1 <= args.warm <= 5):
        parser.error('Exceeded window or repetition budget')
    if len(args.days) * len(FEATURES) * 2 * args.cold * (1 + args.warm) > 120:
        parser.error('Exceeded 120-request budget')
    report = {'as_of': args.as_of.isoformat(), 'rows': [], 'method': 'sequential HTTP via local port-forward'}
    failed = False
    for days in args.days:
        for feature in FEATURES:
            summary = {}
            results = {}
            for mode, url in (('raw', args.raw_url), ('materialized', args.batch_url)):
                observations = {'cold': [], 'warm': []}
                for repetition in range(args.cold):
                    # chart_date is accepted and unused by these current feature implementations.
                    # It varies the cache key without changing source data or waiting for cache expiry.
                    stamp = args.as_of - timedelta(days=60 + repetition)
                    query = {'as_of': args.as_of.isoformat(), 'days': days, 'chart_date': stamp.isoformat()}
                    for phase in ['cold'] + ['warm'] * args.warm:
                        timing, data = issue(url, feature, query)
                        observations[phase].append(timing)
                        if data is not None:
                            results[mode] = data
                statuses = [t['status'] for times in observations.values() for t in times]
                failed |= any(status != 200 for status in statuses)
                summary[mode] = {phase: {'samples': len(times), **percentiles([
                    t['ms'] for t in times if t['status'] == 200])} for phase, times in observations.items()}
                summary[mode]['statuses'] = statuses
                if mode in results:
                    body = results[mode]
                    summarized = for_comparison(body, feature)
                    summary[mode].update(input_records=body['input_records'], items=len(body['items']),
                                         signature=sha256(canonical(summarized).encode()).hexdigest(),
                                         response_bytes=observations['warm'][-1].get('bytes'),
                                         mode=body['data']['mode'], version=body['data'].get('version'))
            parity = None
            if len(results) == 2:
                raw = for_comparison(results['raw'], feature)
                batch = for_comparison(results['materialized'], feature)
                parity = {
                    'same_items': raw == batch,
                    'raw_only_rows': sum(max(0, n - batch.get(k, 0)) for k, n in raw.items()),
                    'batch_only_rows': sum(max(0, n - raw.get(k, 0)) for k, n in batch.items()),
                    'same_input_count': results['raw']['input_records'] == results['materialized']['input_records'],
                }
            report['rows'].append({'feature': feature, 'days': days, 'metrics': summary, 'parity': parity})
            print(f'{feature} / {days}d: {summary}', flush=True)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(report, indent=2), encoding='utf8')
    return int(failed)


if __name__ == '__main__':
    raise SystemExit(main())
