"""GKE-only retention proof. Runs against the disposable namespace and its resources."""
from dataclasses import asdict
from datetime import datetime, timedelta, timezone
from pathlib import PurePosixPath
from types import SimpleNamespace
from urllib.parse import urlsplit
import json
import os
import re
import time

from batch_insights import ROW_SCHEMA, write_generation
from batch_retention import DashboardStore
from jobs_common import VIEWS, _es_request, get_spark


def main():
    run = os.environ['QA_RUN_ID']
    namespace = os.environ['QA_NAMESPACE']
    hdfs = urlsplit(VIEWS)
    if (not re.fullmatch(r'[a-z0-9][a-z0-9-]{7,44}', run) or namespace != 'music-e2e-' + run
            or hdfs.hostname != f'hdfs-namenode.{namespace}.svc.cluster.local'
            or PurePosixPath(hdfs.path) != PurePosixPath('/qa', run, 'views')
            or os.environ.get('ES_NODES') != 'es-gate'):
        raise RuntimeError('Retention test requires the owned QA namespace and its private stores')
    alias = 'music-qa-retention-active'
    path = VIEWS + '/dashboard'
    spark = get_spark('qa-retention-proof')
    try:
        store = DashboardStore(spark, path, alias, _es_request)
        frame = spark.createDataFrame([
            ('retention-fixture', 'lifecycle', 'fixture', 'VN', '2026-12-04', 1, None, None, '[]')
        ], ROW_SCHEMA)
        with store.lock():
            assert not store.inventory() and store.current() is None
            for generation in ('qa-gena', 'qa-genb', 'qa-genc'):
                opts = SimpleNamespace(alias=alias, run_id=generation, output_root=path,
                                       allow_empty=False, publish=True, retention='off',
                                       keep_generations=2, grace_hours=24, protect_index=[])
                write_generation(spark, frame, opts, {'valid': 1}, time.monotonic(), store)
            before = {item.run_id:item for item in store.inventory()}
            assert set(before) == {'qa-gena', 'qa-genb', 'qa-genc'}
            assert all(item.has_index and item.has_parquet and item.hdfs_bytes > 0 for item in before.values())
            active = store.current()
            previous = store.manifest(active)['previous_index']
            assert active == alias + '-v-qa-genc' and previous == alias + '-v-qa-genb'
            future = datetime.now(timezone.utc) + timedelta(hours=48)
            store.clean('dry-run', 2, 24, [], now=future)
            assert set(item.run_id for item in store.inventory()) == set(before)
            store.clean('apply', 2, 24, [before['qa-gena'].index], now=future)
            assert set(item.run_id for item in store.inventory()) == set(before)
            store.clean('apply', 2, 24, [], now=future)
            after = {item.run_id:item for item in store.inventory()}
            assert set(after) == {'qa-genb', 'qa-genc'} and store.current() == active
            assert all(item.has_index and item.has_parquet for item in after.values())
            assert not store.fs.exists(store.run_path('qa-gena'))
            assert store.get('/'+before['qa-gena'].index+'/_doc/manifest', None) is None
            store.clean('apply', 2, 24, [], now=future)
            assert {item.run_id for item in store.inventory()} == set(after)
            assert store.current() == active
            print('QA RETENTION RESULT '+json.dumps({'namespace': namespace, 'active': active, 'rollback': previous,
                  'before':[asdict(v) for v in before.values()], 'after':[asdict(v) for v in after.values()],
                  'removed_hdfs_path':str(store.run_path('qa-gena')), 'removed_index':before['qa-gena'].index,
                  'removed_hdfs_bytes':before['qa-gena'].hdfs_bytes, 'removed_es_bytes':before['qa-gena'].es_bytes,
                  'pinned_protected':True, 'repeated_cleanup_unchanged':True}), flush=True)
    finally:
        spark.stop()


if __name__ == '__main__':
    main()
