"""Versioned dashboard views shared by the Spark publisher and FastAPI reader."""
from collections import Counter, defaultdict
from datetime import date, datetime, time, timedelta, timezone
import hashlib
from math import isfinite
import re

from insights import (
    COUNTRY_NOTE, LIFECYCLE_NOTE, PLAYLIST_NOTE, canonical, chart_group, chart_snapshots,
    complete, identity, lifecycle_from_snapshots, playlist_link, song_info, song_key, timestamp, winner_by_score,
)


SCHEMA_VERSION = 2
DEFAULT_ALIAS = 'music-insights-batch-active'
NAMESPACE_PATTERN = re.compile(r'music-[a-z0-9]+(?:-[a-z0-9]+)*')
EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
MICROSECOND = timedelta(microseconds=1)
CHART_FIELDS = (
    'source', 'data_provider', 'chart_id', 'country_code', 'chart_scope', 'period_type',
    'source_period', 'snapshot_id', 'platform_id', 'track_key', 'track_id', 'rank', 'chart_size',
    'title', 'artists', 'url', 'thumbnail', 'ts_ms', 'crawled_ms', 'crawled_at', 'event_time',
    '_snapshot_incomplete',
)


def namespace(value):
    if not NAMESPACE_PATTERN.fullmatch(value) or len(value) > 90:
        raise ValueError('Batch alias must be a bounded music-* index name')
    return value


def micros(value):
    return (value - EPOCH) // MICROSECOND


def day_of(value):
    return (EPOCH + value * MICROSECOND).date().isoformat()


def observed_us(row):
    value = timestamp(row)
    return micros(value) if value is not None else None


def effective_us(row):
    """An explicitly verified historical capture enters the window on its source date."""
    period = row.get('source_period')
    if row.get('historical_backfill') is True and period:
        return micros(datetime.combine(date.fromisoformat(period), time.min, timezone.utc))
    return observed_us(row)


def window_bounds(days, as_of, now=None):
    if as_of:
        last_day = date.fromisoformat(as_of)
        end = datetime.combine(last_day, time.min, timezone.utc) + timedelta(days=1)
    else:
        end = now or datetime.now(timezone.utc)
        last_day = end.date()
    return micros(end - timedelta(days=days)), micros(end), (
        last_day - timedelta(days=days - 1)).isoformat(), last_day.isoformat()


def document(kind, key, payload, *, group_id='', country='', day='', when=0,
             valid_from='', valid_to=''):
    return {
        'doc_id': hashlib.sha256(canonical([kind, key]).encode()).hexdigest(),
        'kind': kind, 'group_id': group_id, 'country': country, 'day': day, 'observed_us': when,
        'valid_from': valid_from, 'valid_to': valid_to, 'payload': canonical(payload),
    }


def capture_key(row):
    return chart_group(row), effective_us(row)


def chart_captures(key, rows):
    """Choose equivalent-time captures in Spark and never join partial captures."""
    group, when = key
    group_id = hashlib.sha256(canonical(group).encode()).hexdigest()
    snapshots = chart_snapshots(rows)
    captures = []
    for index, snapshot in enumerate(snapshots):
        first = snapshot[0]
        captures.append({
            'rows': [{name: row[name] for name in CHART_FIELDS if name in row} for row in snapshot],
            'period': first.get('source_period'), 'complete': complete(snapshot),
            'order': [observed_us(first), index],
            'key': [first.get('source_period'), first.get('snapshot_id'), observed_us(first)],
        })
    life = document('lifecycle', key, captures, group_id=group_id, day=day_of(when), when=when)
    return life, snapshots


def lifecycle_group(captures, track=None):
    selected = {}
    undated = []
    for capture in captures:
        if not capture['period']:
            undated.append(capture)
            continue
        known = selected.get(capture['period'])
        if known is None or capture['order'] > known['order']:
            selected[capture['period']] = capture
    ordered = sorted([*selected.values(), *undated], key=lambda item: item['order'])
    return lifecycle_from_snapshots([item['rows'] for item in ordered], track)['items']


def country_date(rows):
    row = rows[0]
    country = row.get('country_code') or row.get('chart_scope')
    if not re.fullmatch('[A-Z]{2}', country or '') or row.get('chart_id') in (
            'youtube_geo_search', 'zing_new_release'):
        return None
    period = row.get('source_period') or day_of(observed_us(row))
    if not isinstance(period, str) or not re.fullmatch(r'\d{4}-\d{2}-\d{2}', period):
        return None
    return country, period


def ordered_country_captures(when, captures):
    # Assign a global order across country/period groups before partitioning by day.
    for seq, rows in enumerate(sorted(captures, key=canonical)):
        yield country_date(rows), ((when, seq), rows)


def _day_votes(selected):
    charts = {}
    rejected = 0
    for order, rows in sorted(selected, key=lambda pair: pair[0]):
        if complete(rows):
            row = rows[0]
            key = row.get('source'), row.get('chart_id')
            first = charts[key][0] if key in charts else order
            charts[key] = first, rows
        else:
            rejected += 1
    scores = defaultdict(dict)
    details = {}
    songs = {}
    invalid_metric = False
    for (source, _), (order, rows) in charts.items():
        top = min(rows, key=lambda row: row['rank'])
        detail = dict(song_info(top), rank=top['rank'], chart_id=top.get('chart_id'),
                      chart_url=top.get('source_url'))
        details[source] = [observed_us(top), detail]
        votes = scores[source]
        for row in rows:
            metric = row.get('metric_value')
            invalid_metric |= isinstance(metric, float) and not isfinite(metric)
            song = song_key(row)
            votes[song] = max(votes.get(song, 0), (row['chart_size'] - row['rank'] + 1) / row['chart_size'])
            songs[song] = [order, song_info(row)]
    daily = Counter()
    for votes in scores.values():
        daily.update({song: score / len(scores) for song, score in votes.items()})
    return {
        'scores': [[song, score, *songs[song]] for song, score in sorted(daily.items())],
        'charts': list(details.values()), 'rejected': rejected, 'valid': len(charts),
        'invalid_metric': invalid_metric,
    }


def country_day_versions(key, captures):
    """Build intervals so later crawls cannot alter a past as_of lookup."""
    country, day = key
    by_available_day = defaultdict(list)
    for order, rows in captures:
        by_available_day[day_of(effective_us(rows[0]))].append((order, rows))
    dates = sorted(by_available_day)
    selected = {}
    for index, available in enumerate(dates):
        for order, rows in by_available_day[available]:
            row = rows[0]
            period = row.get('source_period')
            key = (chart_group(row), period or (row.get('snapshot_id'), observed_us(row)))
            old = selected.get(key)
            if old is None or order > old[0]:
                selected[key] = order, rows
        valid_to = dates[index + 1] if index + 1 < len(dates) else '9999-12-31'
        payload = _day_votes(selected.values())
        yield document('country', (country, day, available), payload, country=country, day=day,
                       valid_from=available, valid_to=valid_to)


class CountryResults:
    """Reduce compact daily scores one country at a time."""
    def __init__(self):
        self.days = 0
        self.score = Counter()
        self.songs = {}
        self.sources = {}
        self.latest = ''
        self.valid = 0
        self.rejected = 0

    def add(self, day, data):
        if data['invalid_metric']:
            raise ValueError('Non-finite chart metric')
        self.valid += data['valid']
        self.rejected += data['rejected']
        if not data['charts']:
            return
        self.days += 1
        self.latest = max(self.latest, day)
        for key, score, order, song in data['scores']:
            key = tuple(key)
            self.score[key] += score
            old = self.songs.get(key)
            order = tuple(order)
            if old is None or order >= old[0]:
                self.songs[key] = (order, song)
        for order, chart in data['charts']:
            source = chart['source']
            old = self.sources.get(source)
            if old is None or (day, order) >= old[0]:
                self.sources[source] = ((day, order), dict(chart, date=day))

    def result(self, country):
        if not self.score:
            return None
        winner = winner_by_score(self.score)
        return dict(self.songs[winner][1], country=country, score=self.score[winner] / self.days,
                    sources=sorted(self.sources), source_count=len(self.sources), observed_days=self.days,
                    chart_date=self.latest, charts=[v[1] for v in self.sources.values()])


def playlist_capture(key, rows):
    source, playlist, when = key
    rows = list(rows)
    size = max((r['playlist_size'] for r in rows if type(r.get('playlist_size')) is int),
               default=0) or len({identity(r) for r in rows})
    entries = {}
    links = []
    seen_at = timestamp(rows[0]).isoformat()
    for row in sorted(rows, key=canonical):
        pos = row.get('position')
        link = playlist_link(row)
        if link:
            links.append(link)
        entry = dict(id=playlist, name=row.get('playlist_name') or playlist, source=source,
                     url=link, type=row.get('playlist_type') or 'unknown',
                     position=pos if type(pos) is int and pos > 0 else None,
                     size=size, last_seen=seen_at)
        song = song_key(row)
        info = song_info(row)
        if song in entries:
            info = max(info, entries[song][1], key=canonical)
        entries[song] = [entry, info]
    return document('playlist', key, [source, playlist, links[-1] if links else None,
                                     [[key, *value] for key, value in entries.items()]],
                    day=day_of(when), when=when)


class PlaylistResults:
    def __init__(self):
        self.memberships = defaultdict(dict)
        self.songs = {}
        self.links = {}
        self.retained_bytes = 0

    def add(self, when, data):
        source, playlist, link, entries = data
        pair = (source, playlist)
        if link and (pair not in self.links or when >= self.links[pair][0]):
            self.links[pair] = (when, link)
        for key, entry, song in entries:
            key = tuple(key)
            old = self.memberships[key].get(pair)
            if old is None or when >= old[0]:
                entry_bytes = len(canonical(entry).encode()) + 256
                self.retained_bytes += entry_bytes - (old[2] if old else 0)
                self.memberships[key][pair] = (when, entry, entry_bytes)
            previous = self.songs.get(key)
            order = (when, canonical(song))
            if previous is None or order >= previous[0]:
                self.songs[key] = (order, song)

    def result(self):
        items = []
        for key in sorted(self.songs, key=lambda k: (-len(self.memberships[k]), k)):
            entries = []
            for pair, (_, entry, _) in self.memberships[key].items():
                url = entry['url'] or self.links.get(pair, (0, None))[1]
                entries.append(dict(entry, url=url))
            entries.sort(key=lambda item: (item['source'] or '', item['name'], item['id']))
            items.append(dict(self.songs[key][1], playlist_count=len(entries), playlists=entries))
        return {'items': items, 'unique_playlists': len({p for v in self.memberships.values() for p in v}),
                'note': PLAYLIST_NOTE}
