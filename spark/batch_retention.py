"""Own only versioned dashboard data and serialize alias changes with retention."""
from contextlib import contextmanager
from dataclasses import asdict, dataclass
from datetime import datetime, timedelta, timezone
import json
import re
from urllib.error import HTTPError
from urllib.parse import urlsplit

RUN_ID = r'[a-z0-9]{1,32}(?:-[a-z0-9]{1,32})?'
MARKER = '_PUBLISHED'
RETIRED = '_RETIRED'


@dataclass(frozen=True)
class Generation:
    run_id: str
    index: str
    aliases: tuple
    hdfs_bytes: int
    es_bytes: int
    marker_ms: int | None
    has_index: bool
    has_parquet: bool
    retired_ms: int | None


def select_retention(generations, active, previous, protected, keep, cutoff_ms):
    """Keep the current generation, its predecessor and the newest proven copies."""
    published = [g for g in generations if g.marker_ms is not None]
    recoverable = [g for g in published if g.has_index and g.has_parquet]
    recent = sorted(recoverable, key=lambda g: (g.marker_ms, g.index), reverse=True)[:keep]
    retained = {active, previous, *protected, *(g.index for g in recent)}
    # Stop pruning until at least one recoverable copy independent from active exists.
    has_rollback = any(g.has_index and g.has_parquet and g.index != active and
                       (g.index == previous or g in recent) for g in generations)
    return [g for g in published if has_rollback and g.index not in retained
            and not g.aliases and g.retired_ms is not None and g.retired_ms < cutoff_ms]


class DashboardStore:
    def __init__(self, spark, root, alias, request):
        parsed = urlsplit(root)
        if parsed.scheme != 'hdfs' or not parsed.netloc or not parsed.path.rstrip('/').endswith('/views/dashboard'):
            raise ValueError('Retention requires the dedicated HDFS views/dashboard directory')
        if parsed.query or parsed.fragment or '..' in parsed.path.split('/'):
            raise ValueError('Invalid HDFS dashboard root')
        context = spark.sparkContext
        self.path_class = context._jvm.org.apache.hadoop.fs.Path
        self.base = self.path_class(root.rstrip('/') + '/' + alias)
        self.fs = self.base.getFileSystem(context._jsc.hadoopConfiguration())
        self.alias = alias
        self.request = request

    def run_path(self, run_id):
        if not re.fullmatch(RUN_ID, run_id):
            raise ValueError('Invalid owned run ID')
        return self.path_class(self.base, 'run_id=' + run_id)

    @contextmanager
    def lock(self):
        self.fs.mkdirs(self.base)
        lock = self.path_class(self.base, '.publish-lock')
        # HDFS create(overwrite=False) arbitrates independently of pod/controller.
        with_stream = self.fs.create(lock, False)
        try:
            with_stream.close()
            yield
        finally:
            if not self.fs.delete(lock, False):
                raise RuntimeError('Could not release dashboard generation lock')

    def mark_published(self, run_id):
        marker = self.path_class(self.run_path(run_id), MARKER)
        self.fs.create(marker, False).close()

    def mark_retired(self, index):
        if not index:
            return
        prefix = self.alias + '-v-'
        if not index.startswith(prefix):
            raise RuntimeError('Cannot retire a foreign generation')
        path = self.run_path(index.removeprefix(prefix))
        if self.fs.exists(path):
            self.fs.create(self.path_class(path, RETIRED), True).close()

    def get(self, resource, missing):
        try:
            return self.request('GET', resource)
        except HTTPError as exc:
            if exc.code == 404:
                return missing
            raise

    def current(self):
        data = self.get('/_alias/' + self.alias, {})
        if len(data) > 1:
            raise RuntimeError('More than one dashboard generation is active')
        active = next(iter(data), None)
        if active and re.fullmatch(self.alias + '-v-' + RUN_ID, active) is None:
            raise RuntimeError('Active alias is outside its generation prefix')
        return active

    def manifest(self, index):
        data = self.get(f'/{index}/_doc/manifest', {})
        return json.loads(data['_source']['payload']) if data else {}

    def inventory(self):
        prefix = self.alias + '-v-'
        result = {}
        indices = self.get(f'/_cat/indices/{prefix}*?format=json&bytes=b&h=index,store.size', [])
        for status in self.fs.listStatus(self.base):
            match = re.fullmatch('run_id=(' + RUN_ID + ')', status.getPath().getName())
            if not status.isDirectory() or not match:
                continue
            run_id = match[1]
            path = self.run_path(run_id)
            marker = self.path_class(path, MARKER)
            committed = self.fs.exists(self.path_class(path, '_SUCCESS'))
            marked_at = self.fs.getFileStatus(marker).getModificationTime() if committed and self.fs.exists(marker) else None
            retired = self.path_class(path, RETIRED)
            retired_at = self.fs.getFileStatus(retired).getModificationTime() if self.fs.exists(retired) else None
            result[run_id] = Generation(run_id, prefix + run_id, (),
                                        self.fs.getContentSummary(path).getSpaceConsumed(), 0, marked_at,
                                        False, committed, retired_at)
        for entry in indices:
            index = entry['index']
            if not re.fullmatch(prefix + RUN_ID, index):
                continue
            run_id = index.removeprefix(prefix)
            references = self.get(f'/{index}/_alias', {})
            hdfs = result.get(run_id)
            result[run_id] = Generation(run_id, index, aliases=tuple(references.get(index, {}).get('aliases', {})),
                                        hdfs_bytes=hdfs.hdfs_bytes if hdfs else 0, es_bytes=int(entry['store.size']),
                                        marker_ms=hdfs.marker_ms if hdfs else None, has_index=True,
                                        has_parquet=hdfs.has_parquet if hdfs else False,
                                        retired_ms=hdfs.retired_ms if hdfs else None)
        return list(result.values())

    def enforce_budget(self, max_bytes, max_generations, min_free_bytes):
        inventory = self.inventory()
        used = sum(g.hdfs_bytes + g.es_bytes for g in inventory)
        available = self.fs.getStatus(self.base).getRemaining()
        stats = self.request('GET', '/_nodes/stats/fs?filter_path=_nodes.failed,nodes.*.fs.total.available_in_bytes')
        es_free = [node['fs']['total']['available_in_bytes'] for node in stats.get('nodes', {}).values()]
        state = dict(managed_bytes=used, generations=len(inventory), hdfs_available_bytes=available,
                     es_min_available_bytes=min(es_free) if es_free else None)
        print('BATCH STORAGE ' + json.dumps(state, sort_keys=True), flush=True)
        if (used >= max_bytes or len(inventory) >= max_generations or available < min_free_bytes
                or not es_free or min(es_free) < min_free_bytes or stats.get('_nodes', {}).get('failed', 0)):
            raise RuntimeError('Dashboard storage budget unavailable or exhausted')

    def clean(self, mode, keep, grace_hours, protected, *, now=None):
        if mode == 'off':
            return
        active = self.current()
        if not active:
            raise RuntimeError('Retention requires a readable active generation')
        previous = self.manifest(active).get('previous_index')
        now = datetime.now(timezone.utc) if now is None else now
        cutoff = int((now - timedelta(hours=grace_hours)).timestamp() * 1000)
        inventory = self.inventory()
        candidates = select_retention(inventory, active, previous, protected, keep, cutoff)
        print('BATCH RETENTION ' + json.dumps(dict(mode=mode, active=active, previous=previous,
              inventory=[asdict(item) for item in inventory],
              candidates=[item.index for item in candidates]), sort_keys=True), flush=True)
        if mode == 'dry-run':
            return
        for item in candidates:
            if self.current() != active:
                raise RuntimeError('Active alias changed while retention held the lock')
            latest = self.get(f'/{item.index}/_alias', {})
            if latest.get(item.index, {}).get('aliases'):
                continue
            if latest:
                self.request('DELETE', '/' + item.index)
            path = self.run_path(item.run_id)
            if self.fs.exists(path) and not self.fs.delete(path, True):
                raise RuntimeError('Failed to delete the planned owned Parquet generation')
