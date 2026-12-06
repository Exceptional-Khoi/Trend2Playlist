"""Read one immutable dashboard view generation with bounded Elasticsearch requests."""
import asyncio
import json
import os

import httpx

from batch_insight_views import (
    COUNTRY_NOTE, DEFAULT_ALIAS, LIFECYCLE_NOTE, SCHEMA_VERSION, CountryResults,
    PlaylistResults, day_of, lifecycle_group, namespace, window_bounds,
)


PAGE_SIZE = 48
MAX_RESPONSE_BYTES = 32 * 1024 * 1024
MAX_GROUP_BYTES = 16 * 1024 * 1024


class BatchUnavailable(RuntimeError):
    """The serving alias or a complete, compatible generation is unavailable."""


class BatchResultTooLarge(ValueError):
    """The requested result exceeded the API process memory budget."""


def alias_name():
    return namespace(os.getenv('INSIGHT_VIEW_ALIAS', DEFAULT_ALIAS))


async def read_generation(client):
    alias = alias_name()
    response = await client.get(f'/_alias/{alias}')
    response.raise_for_status()
    indices = response.json()
    if not isinstance(indices, dict) or len(indices) != 1:
        raise BatchUnavailable('Expected exactly one dashboard generation')
    index = next(iter(indices))
    if not index.startswith(alias + '-v-'):
        raise BatchUnavailable('Unexpected dashboard index')
    return index


async def pages(client, index, filters, order=('doc_id',)):
    after = None
    query = {'size': PAGE_SIZE, 'sort': list(order), 'track_total_hits': False,
             'query': {'bool': {'filter': filters}}, 'timeout': '8s'}
    while True:
        if after is not None:
            query['search_after'] = after
        response = await client.post(f'/{index}/_search', params={'allow_partial_search_results': 'false'},
                                     json=query)
        response.raise_for_status()
        body = response.json()
        if body.get('timed_out') or body.get('_shards', {}).get('failed', 0):
            raise BatchUnavailable('Partial search response from the dashboard index')
        hits = body['hits']['hits']
        for hit in hits:
            yield hit['_source']
        if len(hits) < PAGE_SIZE:
            break
        cursor = hits[-1]['sort']
        if cursor == after:
            raise BatchUnavailable('Dashboard view pagination did not advance')
        after = cursor


async def manifest(client, index):
    response = await client.get(f'/{index}/_doc/manifest')
    response.raise_for_status()
    data = json.loads(response.json()['_source']['payload'])
    if data.get('schema_version') != SCHEMA_VERSION or data.get('index') != index:
        raise BatchUnavailable('Incompatible dashboard generation')
    return data


def term(key, value):
    return {'term': {key: value}}


def interval(key, **bounds):
    return {'range': {key: bounds}}


def decoded_size(value):
    return len(value.encode('utf8'))


def check_response_size(items, remaining):
    remaining -= sum(len(json.dumps(item, ensure_ascii=False).encode('utf8')) for item in items)
    if remaining < 0:
        raise BatchResultTooLarge('Output exceeds the response budget')
    return remaining


async def lifecycle(client, index, start, end, track):
    group = None
    captures = []
    results = []
    group_bytes = 0
    remaining = MAX_RESPONSE_BYTES
    filters = [term('kind', 'lifecycle'), interval('observed_us', gte=start, lt=end)]
    async for row in pages(client, index, filters, ('group_id', 'observed_us', 'doc_id')):
        if group is not None and group != row['group_id']:
            items = await asyncio.to_thread(lifecycle_group, captures, track)
            remaining = check_response_size(items, remaining)
            results.extend(items)
            captures = []
            group_bytes = 0
        group = row['group_id']
        group_bytes += decoded_size(row['payload'])
        if group_bytes > MAX_GROUP_BYTES:
            raise BatchResultTooLarge('Chart history exceeds the per-chart memory budget')
        captures.extend(json.loads(row['payload']))
    if captures:
        items = await asyncio.to_thread(lifecycle_group, captures, track)
        check_response_size(items, remaining)
        results.extend(items)
    return {'items': results, 'note': LIFECYCLE_NOTE}


async def playlists(client, index, start, end):
    results = PlaylistResults()
    filters = [term('kind', 'playlist'), interval('observed_us', gte=start, lt=end)]
    async for row in pages(client, index, filters, ('observed_us', 'doc_id')):
        results.add(row['observed_us'], json.loads(row['payload']))
        if results.retained_bytes > MAX_RESPONSE_BYTES:
            raise BatchResultTooLarge('Playlist result exceeds the memory budget')
    result = await asyncio.to_thread(results.result)
    check_response_size(result['items'], MAX_RESPONSE_BYTES)
    return result


async def countries(client, index, first_day, last_day, filters):
    selected = set(filters or [])
    items = []
    available = []
    sources = set()
    quality = {}
    country = None
    reduction = CountryResults()
    group_bytes = 0

    def finish(code):
        winner = reduction.result(code)
        if winner:
            available.append(code)
            sources.update(winner['sources'])
            if not selected or code in selected:
                items.append(winner)
        quality[code] = {
            'valid_snapshots': reduction.valid, 'rejected_snapshots': reduction.rejected,
            'observed_days': reduction.days, 'source_count': len(reduction.sources),
            'latest_period': reduction.latest or None,
        }

    conditions = [term('kind', 'country'), interval('day', gte=first_day, lte=last_day),
                  interval('valid_from', lte=last_day), interval('valid_to', gt=last_day)]
    async for row in pages(client, index, conditions, ('country', 'day', 'doc_id')):
        if country and country != row['country']:
            finish(country)
            reduction = CountryResults()
            group_bytes = 0
        country = row['country']
        group_bytes += decoded_size(row['payload'])
        if group_bytes > MAX_GROUP_BYTES:
            raise BatchResultTooLarge('Daily scores exceed the per-country memory budget')
        reduction.add(row['day'], json.loads(row['payload']))
    if country:
        finish(country)
    return {'items': items, 'available_countries': available, 'sources': sorted(sources),
            'note': COUNTRY_NOTE}, quality


async def input_count(client, index, feature, start, end, first_day, last_day):
    total = 0
    kind = 'playlist_count' if feature == 'playlists' else 'chart_count'
    filters = [term('kind', kind), interval('day', gte=day_of(start), lte=day_of(end - 1))]
    async for row in pages(client, index, filters):
        for when, period, count in json.loads(row['payload']):
            if start <= when < end and (
                    feature != 'countries' or not period or first_day <= period <= last_day):
                total += count
    return total


async def read(client, index, feature, days, as_of, track, country_filter):
    start, end, first_day, last_day = window_bounds(days, as_of)
    async with asyncio.timeout(55):
        version = await manifest(client, index)
        quality = None
        if feature == 'lifecycle':
            result = await lifecycle(client, index, start, end, track)
        elif feature == 'playlists':
            result = await playlists(client, index, start, end)
        else:
            result, quality = await countries(client, index, first_day, last_day, country_filter)
        count = await input_count(client, index, feature, start, end, first_day, last_day)
    metadata = {'mode': 'materialized', 'version': version['run_id'], 'published_at': version['published_at'],
                'note': 'Dữ liệu tổng hợp theo phiên bản từ Spark Batch.'}
    if quality is not None:
        metadata['quality'] = quality
    invalid = version.get('raw_counts', {}).get('invalid', 0)
    if invalid:
        metadata['excluded_invalid_inputs_in_run'] = invalid
    result.update(window_days=days, as_of=as_of or last_day, input_records=count, data=metadata)
    return result
