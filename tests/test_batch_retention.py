"""Retention decisions independent of HDFS or Elasticsearch clients."""
from dataclasses import replace
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'spark'))
from batch_retention import Generation, select_retention


def generation(name, marker, retired, aliases=(), has_index=True, has_parquet=True):
    return Generation(name, 'music-test-v-' + name, aliases, 100, 200, marker,
                      has_index, has_parquet, retired)


def test_retention_protects_references_predecessor_and_unfinished_publication():
    active = generation('current', 600, None, ('music-test',))
    previous = generation('previous', None, 500)
    recovery = generation('recovery', 300, 510)
    expired = generation('expired', 100, 200)
    external = generation('external', 100, 200, ('another-alias',))
    manually_pinned = generation('pinned', 95, 200)
    pending = generation('incomplete', None, None)
    fresh_reader = generation('recently-retired', 50, 490)
    remaining = [active, previous, expired, external, manually_pinned, pending, fresh_reader, recovery]
    assert select_retention(remaining, active.index, previous.index, [manually_pinned.index], 2, 400) == [expired]


def test_cleanup_uses_retirement_and_requires_recoverable_version():
    active = generation('active', 600, None)
    expired = generation('expired', 100, 200, has_index=False)
    missing_parquet = generation('broken', 500, 200, has_parquet=False)
    assert select_retention([active, expired, missing_parquet], active.index, missing_parquet.index, [], 2, 400) == []
    healed = replace(missing_parquet, has_parquet=True)
    assert select_retention([active, expired, healed], active.index, healed.index, [], 2, 400) == [expired]
