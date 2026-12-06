from pathlib import Path
import runpy
import sqlite3
from types import SimpleNamespace

import pytest

TOOL = runpy.run_path(str(Path(__file__).resolve().parents[1] / 'scripts/publish-dashboard-backfill.py'))


def chart(period_type):
    return {'data_provider': 'spotify_kworb', 'country_code': 'VN', 'chart_id': 'weekly',
            'period_type': period_type, 'source_period': '2026-12-03', 'platform_id': 'track-id'}


def test_delivery_acknowledged_once_and_unknown_is_not_resent():
    class Broker:
        count = 0

        def send(self, topic, key, value):
            self.count += 1
            if self.count == 2:
                raise TimeoutError('broker outcome unknown')
            return SimpleNamespace(get=lambda timeout: SimpleNamespace(partition=0, offset=14))

    kafka = Broker()
    with sqlite3.connect(':memory:') as database:
        write = TOOL['publish']
        first = [[{'value': chart('daily')}]]
        second = [[{'value': chart('weekly')}]]
        assert list(write(kafka, database, 'scope', first))[0]['offset'] == 14
        assert list(write(kafka, database, 'scope', first)) == []
        with pytest.raises(TimeoutError):
            list(write(kafka, database, 'scope', second))
        with pytest.raises(RuntimeError, match='Unresolved Kafka delivery'):
            list(write(kafka, database, 'scope', second))
    assert kafka.count == 2
