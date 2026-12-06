"""Build and validate immutable dashboard views before publishing their Elasticsearch alias."""
import argparse
from contextlib import nullcontext
from datetime import datetime, timezone
import json
import os
import re
import time
from urllib.error import HTTPError
from urllib.parse import quote
import uuid

from pyspark import StorageLevel
from pyspark.sql import functions as F

from batch_insight_views import (
    DEFAULT_ALIAS, SCHEMA_VERSION, capture_key, chart_captures, country_date, country_day_versions,
    day_of, document, effective_us, namespace, observed_us, ordered_country_captures, playlist_capture,
)
from batch_retention import DashboardStore, MARKER, RUN_ID
from insights import identity, normalize
from jobs_common import LAKE, VIEWS, TOPICS, _es_request, es_write, get_spark, path_size_bytes


ROW_SCHEMA = ('doc_id string, kind string, group_id string, country string, day string, '
              'observed_us long, valid_from string, valid_to string, payload string')
INDEX_MAPPING = {'properties': {
    **{key: {'type': 'keyword'} for key in ('doc_id', 'kind', 'group_id', 'country', 'day',
                                            'valid_from', 'valid_to')},
    'observed_us': {'type': 'long'},
    'payload': {'type': 'keyword', 'index': False, 'doc_values': False},
}}


def decode_record(value):
    try:
        row = normalize(json.loads(value))
        if row.get('record_type') not in ('chart_entry', 'playlist_item'):
            return 'ignored', None
        if observed_us(row) is None or effective_us(row) is None:
            return 'invalid', None
        if any(row.get(field) is not None and not isinstance(row[field], str) for field in (
                'source', 'chart_id', 'chart_scope', 'country_code', 'period_type', 'source_period',
                'snapshot_id', 'data_provider', 'playlist_id')):
            return 'invalid', None
        return 'valid', row
    except (ValueError, TypeError, OverflowError, OSError, AttributeError):
        return 'invalid', None


def read_input(spark, path):
    # Parse the committed Parquet JSON envelope directly. CHART_SCHEMA in jobs_common
    # is the legacy batch projection and omits country and source-period fields.
    raw = spark.read.parquet(path).where(
        F.col('topic').isin(TOPICS['charts'], TOPICS['countries'], TOPICS['playlists']))
    if {'partition', 'offset'} <= set(raw.columns):
        known = F.col('partition').isNotNull() & (F.col('offset') >= 0)
        dedup = raw.where(known).dropDuplicates(['topic', 'partition', 'offset']).select('value')
        return dedup.unionByName(raw.where(~F.coalesce(known, F.lit(False))).select('value'))
    return raw.select('value')


def count_key(row):
    kind = 'chart_count' if row['record_type'] == 'chart_entry' else 'playlist_count'
    return (kind, day_of(effective_us(row))), (effective_us(row), row.get('source_period'))


def count_document(key, counts):
    kind, day = key
    return document(kind, day, [[when, period, count] for (when, period), count in counts], day=day)


def project_views(spark, decoded, partitions):
    records = decoded.filter(lambda pair: pair[0] == 'valid').values()
    charts = records.filter(lambda row: row['record_type'] == 'chart_entry' and identity(row))
    captures = (charts.keyBy(capture_key).groupByKey(partitions)
                .map(lambda pair: chart_captures(*pair)).persist(StorageLevel.DISK_ONLY))
    lifecycle = captures.keys().filter(lambda doc: doc['payload'] != '[]')
    countries = (captures.values().flatMap(lambda captures: captures)
                 .filter(lambda rows: country_date(rows) is not None)
                 .keyBy(lambda rows: observed_us(rows[0])).groupByKey(partitions)
                 .flatMap(lambda pair: ordered_country_captures(*pair)).groupByKey(partitions)
                 .flatMap(lambda pair: country_day_versions(*pair)))
    playlists = (records.filter(lambda row: row['record_type'] == 'playlist_item'
                                and row.get('playlist_id') and identity(row))
                 .keyBy(lambda row: (row.get('source'), row['playlist_id'], observed_us(row)))
                 .groupByKey(partitions).map(lambda pair: playlist_capture(*pair)))
    counts = (records.map(lambda row: (count_key(row), 1)).reduceByKey(lambda a, b: a + b, partitions)
              .map(lambda pair: (pair[0][0], (pair[0][1], pair[1])))
              .groupByKey(partitions).map(lambda pair: count_document(*pair)))
    rows = lifecycle.union(countries).union(playlists).union(counts)
    return spark.createDataFrame(rows, ROW_SCHEMA), captures


def alias_target(alias):
    try:
        indices = _es_request('GET', '/_alias/' + quote(alias, safe=''))
    except HTTPError as exc:
        if exc.code == 404:
            return None
        raise
    if not isinstance(indices, dict) or len(indices) != 1:
        raise RuntimeError('Expected exactly one active generation')
    index = next(iter(indices))
    if not index.startswith(alias + '-v-'):
        raise RuntimeError('Active alias points outside its managed generation prefix')
    return index


def activate(alias, index, previous):
    actions = []
    if previous:
        actions.append({'remove': {'index': previous, 'alias': alias, 'must_exist': True}})
    actions.append({'add': {'index': index, 'alias': alias, 'is_write_index': True}})
    response = _es_request('POST', '/_aliases', {'actions': actions})
    if not response.get('acknowledged') or response.get('errors'):
        raise RuntimeError('Elasticsearch did not confirm an atomic alias switch')
    if alias_target(alias) != index:
        raise RuntimeError('Alias does not point at the expected generation after the switch')


def write_generation(spark, frame, args, raw_counts, elapsed, store=None):
    alias = namespace(args.alias)
    index = f'{alias}-v-{args.run_id}'
    staged = getattr(args, 'stage', False)
    previous = alias_target(alias) if args.publish or staged else None
    if staged and previous is None:
        raise RuntimeError('Staging requires a previous active generation')
    path = f"{args.output_root.rstrip('/')}/{alias}/run_id={args.run_id}"
    frame.write.mode('errorifexists').partitionBy('kind').parquet(path)
    stored = spark.read.parquet(path)
    view_counts = {row['kind']: row['count'] for row in stored.groupBy('kind').count().collect()}
    total = sum(view_counts.values())
    if stored.select('doc_id').distinct().count() != total:
        raise RuntimeError('Materialized documents have duplicate IDs; publication canceled')
    if not any(view_counts.get(k) for k in ('lifecycle', 'country', 'playlist')) and not args.allow_empty:
        raise RuntimeError('No actionable dashboard views. Keeping the previous generation active.')
    metrics = {
        'schema_version': SCHEMA_VERSION, 'run_id': args.run_id, 'index': index, 'previous_index': previous,
        'published_at': datetime.now(timezone.utc).isoformat(), 'raw_counts': raw_counts,
        'view_counts': view_counts, 'hdfs_bytes': path_size_bytes(spark, path),
        'hdfs_path': path, 'materialize_seconds': round(time.monotonic() - elapsed, 3),
    }
    if staged:
        metrics['staged'] = True
        metrics['staged_at'] = metrics['published_at']
    if args.publish or staged:
        _es_request('PUT', '/' + index, {'mappings': INDEX_MAPPING,
                                          'settings': {'index.number_of_shards': 1}})
        es_write(stored, index, 'doc_id')
        _es_request('PUT', f'/{index}/_doc/manifest', {'kind': 'manifest', 'payload': json.dumps(metrics)})
        _es_request('PUT', f'/{index}/_settings', {'index.blocks.write': True})
        _es_request('POST', f'/{index}/_refresh')
        indexed = _es_request('POST', f'/{index}/_count')
        if indexed.get('count') != total + 1 or indexed.get('_shards', {}).get('failed', 0):
            raise RuntimeError(f'ES has {indexed.get("count")} of {total + 1} expected generation documents')
    if args.publish:
        activate(alias, index, previous)
        if store:
            store.mark_published(args.run_id)
            store.mark_retired(previous)
            store.clean(args.retention, args.keep_generations, args.grace_hours, args.protect_index)
    metrics['elapsed_seconds'] = round(time.monotonic() - elapsed, 3)
    metrics['activated'] = args.publish
    print('BATCH INSIGHTS DONE ' + json.dumps(metrics, sort_keys=True), flush=True)


def activate_staged(store, args):
    index, previous = args.activate_staged, args.expected_active
    pattern = re.escape(args.alias) + '-v-' + RUN_ID
    if not previous or previous == index or not all(re.fullmatch(pattern, x) for x in (index, previous)):
        raise RuntimeError('Activation requires two generations belonging to this alias')
    if store.current() != previous:
        raise RuntimeError('Active generation changed since review')
    current = store.manifest(previous)
    manifest = store.manifest(index)
    for target, metadata in ((previous,current),(index,manifest)):
        run = metadata.get('run_id','')
        if (metadata.get('schema_version') != SCHEMA_VERSION or metadata.get('index') != target
                or not re.fullmatch(RUN_ID,run) or target != args.alias+'-v-'+run
                or metadata.get('hdfs_path') != str(store.run_path(run))
                or not store.fs.exists(store.path_class(store.run_path(run), '_SUCCESS'))):
            raise RuntimeError('Generation lacks a compatible manifest or committed Parquet')
    if not manifest.get('staged') or manifest.get('previous_index') != previous:
        raise RuntimeError('Candidate was not staged against the reviewed active generation')
    if store.fs.exists(store.path_class(store.run_path(manifest['run_id']), MARKER)):
        raise RuntimeError('Candidate was already activated; use the verified rollback operation')
    settings = _es_request('GET',f'/{index}/_settings')[index]['settings']['index']
    if str(settings.get('blocks',{}).get('write')).lower() != 'true':
        raise RuntimeError('Staged index is no longer immutable')
    count = _es_request('POST',f'/{index}/_count')
    if count.get('_shards',{}).get('failed',0) or count.get('count') != sum(manifest['view_counts'].values())+1:
        raise RuntimeError('Staged index no longer has the validated document count')
    activate(args.alias,index,previous)
    store.mark_published(manifest['run_id'])
    store.mark_retired(previous)
    store.clean(args.retention,args.keep_generations,args.grace_hours,args.protect_index)
    print('BATCH ACTIVATED '+index,flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--input', default=LAKE + '/raw')
    parser.add_argument('--output-root', default=VIEWS + '/dashboard')
    parser.add_argument('--alias', default=os.getenv('INSIGHT_VIEW_ALIAS', DEFAULT_ALIAS))
    parser.add_argument('--run-id', default=datetime.now(timezone.utc).strftime('%Y%m%d%H%M%S')
                        + '-' + uuid.uuid4().hex[:8])
    parser.add_argument('--partitions', type=int, default=6)
    operations = parser.add_mutually_exclusive_group()
    operations.add_argument('--publish', action='store_true')
    operations.add_argument('--stage', action='store_true')
    operations.add_argument('--activate-staged')
    operations.add_argument('--rollback-to')
    operations.add_argument('--retention-only', action='store_true',
                            help='Observe or clean existing owned generations without a new publish')
    parser.add_argument('--expected-active')
    parser.add_argument('--allow-empty', action='store_true')
    parser.add_argument('--retention', choices=['off', 'dry-run', 'apply'], default='off')
    parser.add_argument('--keep-generations', type=int, default=3)
    parser.add_argument('--grace-hours', type=int, default=24)
    parser.add_argument('--max-generation-count', type=int, default=24)
    parser.add_argument('--max-generation-mib', type=int, default=2048)
    parser.add_argument('--min-free-mib', type=int, default=256)
    parser.add_argument('--protect-index', action='append', default=[])
    args = parser.parse_args()
    namespace(args.alias)
    if not re.fullmatch(RUN_ID, args.run_id):
        parser.error('Invalid run ID')
    if not 1 <= args.partitions <= 256:
        parser.error('partitions must be between 1 and 256')
    if args.publish or args.stage or args.activate_staged or args.rollback_to or args.retention != 'off':
        if not os.getenv('ES_NODES'):
            parser.error('Elasticsearch operations require ES_NODES')
    if ((args.retention != 'off' and not (args.publish or args.stage or args.activate_staged or args.retention_only))
            or (args.retention_only and args.retention == 'off')
            or ((args.stage or args.activate_staged) and args.retention == 'apply')
            or (bool(args.activate_staged) != bool(args.expected_active))
            or not 2 <= args.keep_generations < args.max_generation_count
            or args.grace_hours < 24 or args.min_free_mib < 1 or args.max_generation_mib < 1):
        parser.error('Invalid dashboard retention configuration')
    start = time.monotonic()
    spark = get_spark('music-batch-insights')
    decoded = None
    captures = None
    try:
        use_store = (args.retention != 'off' or args.rollback_to or args.stage or args.activate_staged
                     or args.output_root.rstrip('/').endswith('/views/dashboard'))
        store = DashboardStore(spark, args.output_root, args.alias, _es_request) if (use_store and
            (args.publish or args.stage or args.activate_staged or args.rollback_to or args.retention_only)) else None
        with store.lock() if store else nullcontext():
            if args.retention_only:
                store.clean(args.retention, args.keep_generations, args.grace_hours, args.protect_index)
                return
            if args.activate_staged:
                activate_staged(store,args)
                return
            if args.rollback_to:
                active = store.current()
                if not active or not re.fullmatch(args.alias + '-v-' + RUN_ID,
                                                   args.rollback_to):
                    raise RuntimeError('Rollback target is outside the managed generation prefix')
                if args.rollback_to == active:
                    return
                manifest = store.manifest(args.rollback_to)
                previous = store.manifest(active).get('previous_index')
                candidates = {item.index for item in store.inventory() if item.marker_ms is not None and item.has_index}
                if (manifest.get('schema_version') != SCHEMA_VERSION or manifest.get('index') != args.rollback_to
                        or (args.rollback_to != previous and args.rollback_to not in candidates)
                        or not store.fs.exists(store.path_class(store.run_path(manifest['run_id']), '_SUCCESS'))):
                    raise RuntimeError('Rollback target lacks a validated generation')
                activate(args.alias, args.rollback_to, active)
                store.mark_retired(active)
                print('BATCH ROLLBACK ' + args.rollback_to, flush=True)
                return
            if store and (args.retention != 'off' or args.stage):
                if args.retention == 'apply' and store.current():
                    store.clean('apply', args.keep_generations, args.grace_hours, args.protect_index)
                store.enforce_budget(args.max_generation_mib * 1024**2, args.max_generation_count,
                                     args.min_free_mib * 1024**2)
            decoded = (read_input(spark, args.input).rdd.map(lambda row: decode_record(row.value))
                       .persist(StorageLevel.DISK_ONLY))
            raw_counts = dict(decoded.keys().countByValue())
            if raw_counts.get('invalid') and not raw_counts.get('valid'):
                raise RuntimeError('Every chart or playlist record is invalid')
            frame, captures = project_views(spark, decoded, args.partitions)
            write_generation(spark, frame, args, raw_counts, start, store)
    finally:
        if captures is not None:
            captures.unpersist()
        if decoded is not None:
            decoded.unpersist()
        spark.stop()


if __name__ == '__main__':
    main()
