"""Summarize a complete local evaluator benchmark after successful teardown."""
import json
import math
from pathlib import Path
from statistics import mean
import sys


PHASES = ('publish', 'retry', 'import', 'warm', 'plan', 'plan-retry', 'execute')
OFFLINE_PHASES = ('offline', 'offline-retry')
SHAPES = ('repeated', 'distinct')
METHODS = {'GET', 'HEAD', 'PUT', 'DELETE', 'POST'}
CLIENTS = 4
MAX_WAVE_BYTES = 8192


def require(condition, message):
    if not condition:
        raise ValueError(message)


def unique_keys(pairs):
    obj = dict(pairs)
    require(len(obj) == len(pairs), 'duplicate JSON key')
    return obj


def integer(value, minimum=0):
    return type(value) is int and minimum <= value < 2 ** 64


def validate_objects(objects, phase, preflight):
    require(isinstance(objects, dict) and all(integer(v) for v in objects.values()),
            'invalid object counters')
    if phase in ('retry', 'warm', 'offline-retry'):
        require(not objects, 'unexpected object traffic on replay')
        return
    require({'sent', 'received'} <= objects.keys(), 'missing object byte counters')
    statuses = objects.keys() - METHODS - {'sent', 'received', 'wasm_writes'}
    require(all(len(k) == 3 and k.isascii() and k.isdigit() and
                (200 <= int(k) < 300 or k in ('404', '412')) for k in statuses),
            'unexpected object status or counter')
    requests = sum(objects.get(k, 0) for k in METHODS)
    require(requests > 0 and requests == sum(objects[k] for k in statuses),
            'inconsistent object request and response counts')
    puts = objects.get('PUT', 0)
    if phase in ('publish', 'import', 'offline'):
        require(puts > 0, 'missing publication PUT')
    # Cold preflight can include historical ownership conflicts. The current
    # runner independently enforces the exact one-then-three staging sequence.
    writes = objects.get('wasm_writes', 0)
    require(writes <= puts and (not writes or (preflight and phase == 'plan')),
            'unexpected Wasm staging')


def validate_wave(row, memory, preflight):
    times = row.get('latency_ns')
    wall = row.get('wall_ns')
    require(integer(wall, 1) and isinstance(times, list) and len(times) == CLIENTS
            and all(integer(t, 1) and t <= wall for t in times), 'invalid wave or client duration')
    rss = row.get('rss_kib')
    require(isinstance(rss, list) and len(rss) == CLIENTS
            and all(integer(v, 12 * 1024 + 1) if memory else v is None for v in rss),
            'invalid client RSS for campaign mode')
    sql = row.get('sql')
    require(isinstance(sql, dict) and sql.keys() == {'calls', 'rows', 'registry', 'evicted'}
            and all(integer(v) for v in sql.values()) and sql['calls'] > 0
            and sql['registry'] <= sql['calls'] and sql['evicted'] == 0, 'invalid SQL counters or eviction')
    require(row['phase'] != 'execute' or not sql['registry'], 'worker release or publisher-key query')
    validate_objects(row.get('objects'), row['phase'], preflight)


def read_waves(path, blocks, phases, memory):
    """Check the complete inventory before yielding any report statistics."""
    pending = {(i, shape, phase) for i in blocks for shape in SHAPES for phase in phases}
    rows = []
    require(path.is_file(), f'missing {path.name}')
    with path.open('rb') as stream:
        # Each wave contains only four clients and aggregate counters.
        while line := stream.readline(MAX_WAVE_BYTES + 1):
            try:
                require(len(line) <= MAX_WAVE_BYTES, 'oversized wave')
                row = json.loads(line, object_pairs_hook=unique_keys)
                require(isinstance(row, dict) and integer(row.get('block'))
                        and row.get('shape') in SHAPES and row.get('phase') in phases, 'invalid wave identity')
                key = row['block'], row['shape'], row['phase']
                require(key in pending, f'unexpected or duplicate wave {key}')
                pending.remove(key)
                validate_wave(row, memory, row['block'] == 0)
                rows.append(row)
            except (ValueError, RecursionError) as error:
                raise ValueError(f'{path.name} line {len(rows) + 1}: {error}') from error
    require(not pending, f'incomplete {path.name}, missing {len(pending)} waves')
    return rows


def read_metadata(path, limit):
    with path.open('rb') as stream:
        data = stream.read(limit + 1)
    require(len(data) <= limit, f'oversized {path.name}')
    return data.decode('utf-8')


def summarize(path):
    project = read_metadata(path / 'cleanup.ok', 256).strip()
    require(project == 'vigilo-' + path.name.lower(), 'wrong project cleanup')
    inputs = json.loads(read_metadata(path / 'inputs.json', 65536), object_pairs_hook=unique_keys)
    require(isinstance(inputs, dict) and inputs.get('workload') in ('fresh-registries', 'fresh-template-clones'),
            'unknown campaign workload')
    rounds, mode = inputs.get('rounds'), inputs.get('mode')
    require(integer(rounds, 1) and rounds <= 25, 'expected 1..25 measured rounds')
    require(mode in ('timing', 'memory', 'offline', 'offline-memory'), 'invalid measurement mode')
    memory = mode in ('memory', 'offline-memory')
    phases = OFFLINE_PHASES if mode.startswith('offline') else PHASES
    read_waves(path / 'preflight.jsonl', [0], phases, memory)
    samples = read_waves(path / 'samples.jsonl', range(1, rounds + 1), phases, memory)
    for phase in phases:
        for shape in SHAPES:
            group = [r for r in samples if r['phase'] == phase and r['shape'] == shape]
            latencies = sorted(n / 1e6 for r in group for n in r['latency_ns'])

            def quantile(q):
                if memory:
                    return None
                return round(latencies[math.ceil(q * len(latencies)) - 1], 2)

            def bounds(values):
                return [min(values), round(mean(values), 2), max(values)]

            peak = max(max(r['rss_kib']) for r in group) if memory else None
            yield dict(
                phase=phase, shape=shape, clients=len(latencies),
                per_second=None if memory else round(len(latencies) * 1e9 / sum(r['wall_ns'] for r in group), 2),
                p50_ms=quantile(.5), p95_ms=quantile(.95), p99_ms=quantile(.99),
                peak_mib=round(peak / 1024, 2) if memory else None,
                sql=bounds([r['sql']['calls'] for r in group]),
                registry=bounds([r['sql']['registry'] for r in group]),
                requests=bounds([sum(v for k, v in r['objects'].items() if k in METHODS) for r in group]),
                bytes=bounds([r['objects'].get('sent', 0) + r['objects'].get('received', 0) for r in group]),
            )


if __name__ == '__main__':
    try:
        print(json.dumps(list(summarize(Path(sys.argv[1]))), indent=2))
    except (OSError, ValueError, RecursionError) as error:
        sys.exit(f'invalid benchmark evidence: {error}')
