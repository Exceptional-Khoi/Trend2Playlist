"""Bounded observations made by the existing driver progress loop."""
import json
from pathlib import Path
import time


def read_counter(path):
    try:
        value = path.read_text().strip()
        return int(value) if value.isdecimal() else None
    except OSError:
        return None


def read_fields(path):
    try:
        lines = path.read_text().splitlines()
    except OSError:
        return {}
    fields = {}
    for line in lines:
        parts = line.split()
        if len(parts) == 2 and parts[1].isdecimal():
            fields[parts[0]] = int(parts[1])
    return fields


def cgroup_memory(root):
    fields = {
        'current_bytes': 'memory.current',
        'peak_bytes': 'memory.peak',
        'limit_bytes': 'memory.max',
    }
    if (root / 'memory.current').is_file():
        version = 2
        events = read_fields(root / 'memory.events')
        stat = read_fields(root / 'memory.stat')
        components = {
            'anon_bytes': stat.get('anon'), 'file_bytes': stat.get('file'),
            'kernel_bytes': stat.get('kernel'), 'shared_bytes': stat.get('shmem'),
        }
    else:
        root = root / 'memory'
        version = 1
        fields = {
            'current_bytes': 'memory.usage_in_bytes',
            'peak_bytes': 'memory.max_usage_in_bytes',
            'limit_bytes': 'memory.limit_in_bytes',
        }
        events = read_fields(root / 'memory.oom_control')
        events['failcnt'] = read_counter(root / 'memory.failcnt')
        stat = read_fields(root / 'memory.stat')
        components = {
            'anon_bytes': stat.get('total_rss'), 'file_bytes': stat.get('total_cache'),
            'shared_bytes': stat.get('total_shmem'),
            'kernel_bytes': read_counter(root / 'memory.kmem.usage_in_bytes'),
        }
    counters = {metric: read_counter(root / filename) for metric, filename in fields.items()}
    sample = {key: value for key, value in {**components, **counters}.items() if value is not None}
    if sample:
        sample['cgroup_version'] = version
        sample['cgroup_events'] = {key: value for key, value in events.items() if value is not None}
    return sample


def process_rss(status):
    try:
        for line in status.read_text().splitlines():
            fields = line.split()
            if len(fields) == 3 and fields[0] == 'VmRSS:' and fields[2] == 'kB':
                return int(fields[1]) * 1024
    except (OSError, ValueError):
        pass
    return None


def memory_sample(jvm, cgroup=Path('/sys/fs/cgroup'), proc=Path('/proc')):
    sample = cgroup_memory(cgroup)
    sample['ts_ms'] = time.time_ns() // 1_000_000
    factory = jvm.java.lang.management.ManagementFactory
    py_rss = process_rss(proc / 'self/status')
    java_pid = factory.getRuntimeMXBean().getPid()
    java_rss = process_rss(proc / str(java_pid) / 'status')
    sample.update(python_rss_bytes=py_rss, jvm_rss_bytes=java_rss)
    # RSS is reported per process. A sum could double-count shared pages.
    try:
        processes = list(proc.iterdir())
    except OSError:
        processes = []
    python_processes = {}
    for entry in processes:
        if not entry.name.isdecimal():
            continue
        try:
            name = (entry / 'comm').read_text().strip()
        except OSError:
            continue
        if name.startswith('python'):
            rss = process_rss(entry / 'status')
            if rss is not None:
                python_processes[entry.name] = rss
    sample['python_process_rss_bytes'] = python_processes
    memory = factory.getMemoryMXBean()
    for name, usage in (('jvm_heap', memory.getHeapMemoryUsage()),
                        ('jvm_non_heap', memory.getNonHeapMemoryUsage())):
        sample[name + '_used_bytes'] = usage.getUsed()
        sample[name + '_committed_bytes'] = usage.getCommitted()
        if usage.getMax() >= 0:
            sample[name + '_max_bytes'] = usage.getMax()
    for pool in factory.getMemoryPoolMXBeans():
        if pool.getName() == 'Metaspace':
            sample['jvm_metaspace_bytes'] = pool.getUsage().getUsed()
    buffer_type = jvm.java.lang.Class.forName('java.lang.management.BufferPoolMXBean')
    sample['jvm_buffer_pools'] = {
        pool.getName(): {'used_bytes': pool.getMemoryUsed(), 'capacity_bytes': pool.getTotalCapacity(),
                         'count': pool.getCount()}
        for pool in factory.getPlatformMXBeans(buffer_type)
    }
    collectors = factory.getGarbageCollectorMXBeans()
    sample['jvm_gc_count'] = sum(max(0, bean.getCollectionCount()) for bean in collectors)
    sample['jvm_gc_ms'] = sum(max(0, bean.getCollectionTime()) for bean in collectors)
    return sample


def progress_sample(progress):
    operators = progress.get('stateOperators') or []
    sources = []
    for source in progress.get('sources') or []:
        metrics = source.get('metrics') or {}
        sources.append({key: metrics[key] for key in (
            'minOffsetsBehindLatest', 'maxOffsetsBehindLatest', 'avgOffsetsBehindLatest',
        ) if key in metrics})
    return {
        'query': progress.get('name'), 'query_id': progress.get('id'),
        'run_id': progress.get('runId'), 'batch_id': progress.get('batchId'),
        'timestamp': progress.get('timestamp'), 'input_rows': progress.get('numInputRows'),
        'input_rps': progress.get('inputRowsPerSecond'),
        'processed_rps': progress.get('processedRowsPerSecond'),
        'duration_ms': progress.get('durationMs') or {},
        'watermark': (progress.get('eventTime') or {}).get('watermark'),
        'state_rows': sum(op.get('numRowsTotal') or 0 for op in operators),
        'state_bytes': sum(op.get('memoryUsedBytes') or 0 for op in operators),
        'source_lag_metrics': sources,
    }


def emit_memory(spark):
    try:
        sample = memory_sample(spark.sparkContext._jvm)
        print('DRIVER_MEMORY ' + json.dumps(sample, sort_keys=True), flush=True)
    except Exception as exc:
        print('Driver memory sample unavailable:', type(exc).__name__, flush=True)


def emit_progress(progress):
    print('STREAM_PROGRESS ' + json.dumps(progress_sample(progress), sort_keys=True), flush=True)
