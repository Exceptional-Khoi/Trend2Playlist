import importlib.util
import json
from pathlib import Path
import runpy
import subprocess
import sys

import pytest

ROOT = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location('driver_telemetry', ROOT / 'spark/driver_telemetry.py')
telemetry = importlib.util.module_from_spec(spec)
spec.loader.exec_module(telemetry)
packing = runpy.run_path(str(ROOT / 'scripts/package-streaming-telemetry.py'))
observer = runpy.run_path(str(ROOT / 'scripts/watch-streaming-telemetry.py'))


def test_cgroup_v2_keeps_overlapping_categories_separate(tmp_path):
    (tmp_path / 'memory.current').write_text('900')
    (tmp_path / 'memory.max').write_text('max')
    (tmp_path / 'memory.stat').write_text('anon 750\nfile 100\nshmem 25\nkernel 50\nmalformed\n')
    (tmp_path / 'memory.events').write_text('oom 2\noom_kill 1\n')
    assert telemetry.cgroup_memory(tmp_path) == {
        'cgroup_version': 2, 'current_bytes': 900, 'anon_bytes': 750, 'file_bytes': 100,
        'shared_bytes': 25, 'kernel_bytes': 50, 'cgroup_events': {'oom': 2, 'oom_kill': 1},
    }


def test_cgroup_v1_uses_hierarchy_counters(tmp_path):
    base = tmp_path / 'memory'
    base.mkdir()
    (base / 'memory.usage_in_bytes').write_text('1800')
    (base / 'memory.failcnt').write_text('3')
    (base / 'memory.stat').write_text('rss 2\ntotal_rss 1400\ntotal_cache 200\n')
    assert telemetry.cgroup_memory(tmp_path) == {
        'cgroup_version': 1, 'current_bytes': 1800, 'anon_bytes': 1400, 'file_bytes': 200,
        'cgroup_events': {'failcnt': 3},
    }
    assert telemetry.process_rss(tmp_path / 'absent') is None


def test_progress_preserves_batch_identity_duration_and_watermark():
    sample = telemetry.progress_sample({
        'name': 'recommend', 'id': 'checkpoint', 'runId': 'instance', 'batchId': 9,
        'durationMs': {'triggerExecution': 350, 'addBatch': 290},
        'eventTime': {'watermark': '2026-12-06T00:00:00Z'},
        'stateOperators': [{'numRowsTotal': 11, 'memoryUsedBytes': 30},
                           {'numRowsTotal': None, 'memoryUsedBytes': 7}],
        'sources': [{'metrics': {'maxOffsetsBehindLatest': '6', 'unsafe': 'excluded'}}],
    })
    assert sample['query_id'] == 'checkpoint' and sample['batch_id'] == 9
    assert sample['duration_ms']['addBatch'] == 290
    assert (sample['state_rows'], sample['state_bytes']) == (11, 37)
    assert sample['watermark'] == '2026-12-06T00:00:00Z'
    assert sample['source_lag_metrics'] == [{'maxOffsetsBehindLatest': '6'}]


def test_package_fails_for_changed_checkpoint_and_verifies_mounted_files(tmp_path):
    src = tmp_path / 'spark'
    src.mkdir()
    base = 'def report_progress():\n    print(1)\npath = "/checkpoints/ingest"\n'
    candidate = 'from driver_telemetry import emit_memory, emit_progress\n' + base.replace(
        '    print', '    emit_memory(spark)\n    print')
    launch = 'exec spark-submit \\\n  --conf spark.sql.streaming.minBatchesToRetain=20 \\\n  run.py\n'
    live = {'metadata': {'namespace': 'music', 'name': 'spark-code', 'uid': 'snapshot'},
            'data': {'submit.sh': launch, 'speed_layer.py': base, 'jobs_common.py': 'x=1',
                     'provinces.py': 'y=1', 'textnorm.py': 'z=1'}}
    (src / 'speed_layer.py').write_text(candidate.replace('/checkpoints/ingest', '/checkpoints/other'))
    (src / 'driver_telemetry.py').write_text('pass')
    with pytest.raises(ValueError, match='query topology'):
        packing['build'](live, tmp_path)
    (src / 'speed_layer.py').write_text(candidate)
    bundle = packing['build'](live, tmp_path)
    assert bundle['immutable'] and bundle['data']['jobs_common.py'] == live['data']['jobs_common.py']
    assert 'spark.ui.retainedJobs=100' in bundle['data']['submit.sh']
    for name, code in bundle['data'].items():
        (tmp_path / name).write_bytes(code.encode())
    command = [sys.executable, str(tmp_path / 'verify_streaming_bundle.py'),
               bundle['metadata']['annotations']['trend2playlist.io/code-sha256']]
    assert subprocess.run(command, capture_output=True, check=True).stdout.startswith(b'STREAM_ARTIFACT ')
    (tmp_path / 'jobs_common.py').write_text('x=2')
    rejected = subprocess.run(command, capture_output=True)
    assert rejected.returncode and b'jobs_common.py' in rejected.stderr


def test_observer_reads_committed_batches_and_ids(monkeypatch):
    read = observer['checkpoints']
    bases = {name: '/checkpoints/' + slug for name, slug in observer['CHECKPOINTS'].items()}
    listing = '\n'.join(f'-rw 1 user user 4 2026-12-06 00:00 {base}/commits/{n}'
                        for base in bases.values() for n in (9, 10))
    metadata = ''.join(json.dumps({'id': name}) for name in bases)
    offsets = ''.join('v1\n{}\n' + json.dumps({'music.charts': {'0': 14}}) for _ in bases)
    results = iter([listing, metadata, offsets])
    monkeypatch.setitem(read.__globals__, 'hdfs', lambda *_: next(results))
    assert read()['ingest_raw'] == {'path': '/checkpoints/ingest', 'query_id': 'ingest_raw',
                                    'batch': 10, 'offsets': {'music.charts': {'0': 14}}}
