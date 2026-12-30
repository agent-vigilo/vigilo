"""Summarize a complete local evaluator benchmark after successful teardown."""
from collections import Counter
import json
import math
from pathlib import Path
from statistics import mean
import sys


def summarize(path):
    project = (path / 'cleanup.ok').read_text().strip()
    inputs = json.loads((path / 'inputs.json').read_text())
    rounds = inputs['rounds']
    memory = inputs.get('mode') in ('memory', 'offline-memory')
    samples = [json.loads(line) for line in (path / 'samples.jsonl').read_text().splitlines()]
    phases = ('publish', 'retry', 'import', 'warm', 'plan', 'plan-retry', 'execute')
    if inputs.get('mode', '').startswith('offline'):
        phases = ('offline', 'offline-retry')
    shapes = ('repeated', 'distinct')
    expected = Counter((i, s, p) for i in range(1, rounds + 1) for s in shapes for p in phases)
    if project != 'vigilo-' + path.name.lower() or expected != Counter(
        (r['block'], r['shape'], r['phase']) for r in samples
    ):
        raise ValueError('incomplete campaign or cleanup')
    for phase in phases:
        for shape in shapes:
            group = [r for r in samples if r['phase'] == phase and r['shape'] == shape]
            latencies = sorted(n / 1e6 for r in group for n in r['latency_ns'])
            if any(len(r['latency_ns']) != 4 or len(r['rss_kib']) != 4 for r in group):
                raise ValueError('wrong client count')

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
                requests=bounds([sum(v for k, v in r['objects'].items() if k.isupper()) for r in group]),
                bytes=bounds([r['objects'].get('sent', 0) + r['objects'].get('received', 0) for r in group]),
            )


if __name__ == '__main__':
    print(json.dumps(list(summarize(Path(sys.argv[1]))), indent=2))
