#!/usr/bin/env python3
"""Plot observed values only. Use the watcher JSONL and read-only snapshots."""
import argparse
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path

import matplotlib
matplotlib.use('Agg')
import matplotlib.dates as mdates
import matplotlib.pyplot as plt

TZ = timezone(timedelta(hours=7))
MIB = 1024 ** 2


def instant(value):
    return datetime.fromisoformat(value)


def load_samples(path):
    rows = []
    for line in path.read_bytes().splitlines():
        try:
            row = json.loads(line)
        except ValueError:
            continue
        if row.get('kind') == 'sample':
            rows.append(row)
    return rows


def chart(output, title, units, series, guides=()):
    usable = {name: sorted(points) for name, points in series.items() if points}
    if not usable:
        return False
    fig, ax = plt.subplots(figsize=(10, 4.8), layout='constrained')
    for name, points in usable.items():
        x, y = zip(*points)
        ax.plot(x, y, label=name, marker='.' if len(points) > 1 else 'o', markersize=4, linewidth=1.4)
    for value, label in guides:
        ax.axhline(value, label=label, color='#a12b31', linestyle='--', linewidth=1)
    ax.set_title(title)
    ax.set_ylabel(units)
    ax.set_xlabel('Giờ Việt Nam (UTC+7)')
    ax.xaxis.set_major_formatter(mdates.DateFormatter('%H:%M', tz=TZ))
    ax.grid(alpha=.2)
    ax.legend(loc='best', fontsize=8, frameon=False, ncol=2)
    fig.savefig(output, dpi=155)
    plt.close(fig)
    return True


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--watch', type=Path, required=True)
    parser.add_argument('--before', type=Path, help='Measured Cloud Monitoring sample series')
    parser.add_argument('--baseline', type=Path, action='append', default=[], help='Additional observer snapshot')
    parser.add_argument('--out', type=Path, required=True)
    args = parser.parse_args()
    args.out.mkdir(parents=True, exist_ok=True)
    rows = load_samples(args.watch)
    memory = {s['ts_ms']: s for row in rows for s in row.get('memory', []) if 'ts_ms' in s}

    def memory_points(key):
        return [(datetime.fromtimestamp(t / 1000, timezone.utc), s[key] / MIB)
                for t, s in memory.items() if s.get(key) is not None]

    peaks = memory_points('peak_bytes')
    total = memory_points('current_bytes')
    limits = sorted({s['limit_bytes'] / MIB for s in memory.values() if s.get('limit_bytes')})
    guides = [(limit, f'Giới hạn {limit:g} MiB') for limit in limits]
    charts = [
        ('01-container.png', 'RAM container sau triển khai', 'MiB',
         {'cgroup current': total, 'cgroup peak': peaks}, guides),
        ('02-components.png', 'Bộ nhớ theo thành phần', 'MiB', {
            'JVM heap used': memory_points('jvm_heap_used_bytes'),
            'JVM heap committed': memory_points('jvm_heap_committed_bytes'),
            'JVM non-heap used': memory_points('jvm_non_heap_used_bytes'),
            'Python RSS': memory_points('python_rss_bytes'),
            'File cache': memory_points('file_bytes'),
        }, ()),
    ]
    if args.before:
        baseline = json.loads(args.before.read_bytes())
        previous = [(instant(s['utc']), s['total_mib']) for s in baseline['samples']]
        charts.append(('03-before-after.png', 'RAM quan sát trước và sau thay đổi', 'MiB',
                       {'Cloud Monitoring trước thay đổi': previous,
                        'cgroup current sau thay đổi': total}, guides))
    batches = {}
    for row in rows:
        for sample in row.get('progress', []):
            if sample.get('timestamp') and sample['duration_ms'].get('triggerExecution') is not None:
                key = sample['query'], sample['run_id'], sample['batch_id'], sample['timestamp']
                batches[key] = sample
    active = {}
    for sample in batches.values():
        point = instant(sample['timestamp']), sample['duration_ms']['triggerExecution'] / 1000
        active.setdefault(sample['query'], []).append(point)
    charts.append(('04-triggers.png', 'Thời gian thực thi trigger theo query', 'Giây', active, ()))
    snapshots = [json.loads(file.read_bytes()) for file in args.baseline]
    snapshots += [row['snapshot'] for row in rows if 'snapshot' in row]
    lag = {'Tổng lag': [], 'music.events': [], 'Hai topic chart': []}
    for snapshot in snapshots:
        when = instant(snapshot['utc'])
        parts = snapshot['kafka_lag']
        lag['Tổng lag'].append((when, sum(part['lag'] for part in parts)))
        lag['music.events'].append((when, sum(part['lag'] for part in parts if part['topic'] == 'music.events')))
        lag['Hai topic chart'].append((when, sum(part['lag'] for part in parts
                                               if part['topic'] in ('music.charts', 'music.country-charts'))))
    charts.append(('05-kafka-lag.png', 'Lag Kafka theo end offset và checkpoint đã commit', 'Offsets', lag, ()))
    for filename, title, units, series, guides in charts:
        if chart(args.out / filename, title, units, series, guides):
            print(filename)


if __name__ == '__main__':
    main()
