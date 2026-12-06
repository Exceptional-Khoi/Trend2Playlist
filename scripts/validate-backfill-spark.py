#!/usr/bin/env python3
"""Check verified local historical captures through the production Spark projection."""
import argparse
from collections import defaultdict
from datetime import date, timedelta
from hashlib import sha256
import json
import os
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
MODULE_DIRS = tuple(ROOT / name for name in ('spark', 'serving', 'shared'))
sys.path[:0] = [str(path) for path in MODULE_DIRS]
os.environ['PYTHONPATH'] = os.pathsep.join([*(str(path) for path in MODULE_DIRS),
                                           os.environ.get('PYTHONPATH', '')])
os.environ['PYSPARK_PYTHON'] = sys.executable
os.environ.setdefault('SPARK_LOCAL_IP', '127.0.0.1')

from pyspark.sql import SparkSession

from batch_insight_views import lifecycle_group
from batch_insights import decode_record, project_views


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('manifest', type=Path)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    plan = json.loads(args.manifest.read_text(encoding='utf8'))
    start = plan['pilot_start'] if plan['stage'] == 'pilot' else plan['start']
    first, last = date.fromisoformat(start), date.fromisoformat(plan['end'])
    target = [(first + timedelta(days=i)).isoformat() for i in range((last - first).days + 1)]
    weekly_last = {row['requested_period'] for row in plan['entries']
                   if row['source']=='spotify_kworb' and row['period_type']=='weekly'}
    records = []
    expected = set()
    for entry in plan['entries']:
        country = entry['country']
        period = entry['requested_period']
        provider = entry['source']
        period_scope = weekly_last if entry['period_type']=='weekly' else target
        if entry['status'] != 'SUCCESS' or not entry.get('file') or period not in period_scope:
            continue
        if (plan['stage'] == 'expand') == (country == 'VN'):
            continue
        root = args.manifest.parent.resolve()
        file = (root / entry['file']).resolve()
        if provider not in {'spotify_kworb', 'youtube_kworb', 'itunes_rss', 'apple_music_rss'} or file.parent != root / provider:
            raise ValueError('Capture outside the fixed archive directory')
        content = file.read_bytes()
        if sha256(content).hexdigest() != entry['sha256']:
            raise ValueError('Capture checksum disagrees with the manifest')
        records.extend(decode_record(line) for line in content.decode().splitlines())
        expected.add((provider, country, entry['period_type'], period))
    if not expected or any(state != 'valid' for state, _ in records):
        raise ValueError('There are no valid captures for this stage')
    spark = (SparkSession.builder.master('local[2]').appName('verified-backfill')
             .config('spark.driver.host', '127.0.0.1').config('spark.ui.enabled', False)
             .config('spark.sql.shuffle.partitions', '2').getOrCreate())
    captures = None
    try:
        frame, captures = project_views(spark, spark.sparkContext.parallelize(records, 2), 2)
        docs = frame.collect()
        complete = set()
        lifecycle = defaultdict(list)
        for row in docs:
            if row.kind != 'lifecycle':
                continue
            for capture in json.loads(row.payload):
                assert capture['complete'] and len(capture['rows']) == 20
                first_row = capture['rows'][0]
                complete.add((first_row['data_provider'], first_row['country_code'],
                              first_row['period_type'], capture['period']))
                lifecycle[row.group_id].append(capture)
        if complete != expected:
            raise ValueError('Spark output does not contain the manifest periods')
        vn_daily = defaultdict(set)
        for provider, country, period_type, period in complete:
            if country == 'VN' and period_type == 'daily':
                vn_daily[provider].add(period)
        complete_series = sorted(provider for provider, days in vn_daily.items() if days == set(target))
        report = {'spark_version': spark.version, 'verified_stage': plan['stage'],
                  'requested_vn_days': target, 'verified_periods': sorted(complete),
                  'records': len(records), 'view_docs': len(docs),
                  'complete_vn_daily_series': complete_series,
                  'tracks_with_three_periods': sum(item['periods'] >= 3 for group in lifecycle.values()
                                                   for item in lifecycle_group(group))}
        args.output.write_text(json.dumps(report, indent=2), encoding='utf8')
        print(json.dumps(report))
    finally:
        if captures is not None:
            captures.unpersist()
        spark.stop()


if __name__ == '__main__':
    main()
