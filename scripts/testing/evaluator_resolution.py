"""Local benchmark of prepared metadata and HTTP policy reads. Run via evaluator-resolution.sh."""
import ctypes as c
import json
import math
import os
from pathlib import Path
import random
import re
import statistics
import subprocess
import sys
from time import perf_counter_ns
from uuid import UUID


def require(ok, detail):
    if not ok:
        raise RuntimeError(detail)


# libpq collects the complete result before returning. Keep Python conversion
# and the correctness oracle outside each measured request.
pq = c.CDLL('libpq.so')
ptr, string, integer = c.c_void_p, c.c_char_p, c.c_int


def bind(name, result, *args):
    fn = getattr(pq, 'PQ' + name)
    fn.argtypes, fn.restype = args, result
    return fn


connect = bind('connectdb', ptr, string)
finish = bind('finish', None, ptr)
execute = bind('exec', ptr, ptr, string)
prepared = bind('execPrepared', ptr, ptr, string, integer, ptr, ptr, ptr, integer)
error = bind('errorMessage', string, ptr)
status = bind('resultStatus', integer, ptr)
clear = bind('clear', None, ptr)
count = bind('ntuples', integer, ptr)
columns = bind('nfields', integer, ptr)
value = bind('getvalue', string, ptr, integer, integer)


def request(sql, args=None):
    name = sql.encode()
    if args is not None:
        params = (string * len(args))(*[a.encode() for a in args])
    start = perf_counter_ns()
    result = (execute(db, name) if args is None else
              prepared(db, name, len(args), params, None, None, 0))
    elapsed = (perf_counter_ns() - start) / 1000
    try:
        if not result or status(result) not in (1, 2):
            raise RuntimeError(error(db))
        fields = range(columns(result))
        return elapsed, [tuple(value(result, i, j).decode() for j in fields)
                         for i in range(count(result))]
    finally:
        clear(result)


def query(sql):
    return request(sql)[1]


def array(items):
    return '{' + ','.join(items) + '}'


def setup():
    data = json.loads((out / 'inputs.json').read_text())
    require(len(data['packages']) == 4, 'need four frozen inputs')
    updates = []
    for i, item in enumerate(data['packages'], 1):
        pin, digest = item['pin'], item['artifact_blake3']
        require(re.fullmatch('v1:[a-f0-9]{64}', pin) and re.fullmatch('[a-f0-9]{64}', digest)
                and (item['name'], item['version']) == ('sentiment-basic-en', f'0.2.{i-1}'), item)
        updates.append(f"UPDATE seed SET pin='{pin}', digest='{digest}' WHERE i={i};")
    updates.append("UPDATE seed SET pin=(SELECT pin FROM seed WHERE i=1), "
                   "digest=(SELECT digest FROM seed WHERE i=1) WHERE i BETWEEN 257 AND 512;")
    sql = Path(__file__).with_suffix('.sql').read_text().replace('-- FROZEN', '\n'.join(updates))
    subprocess.run(['psql', '-Xq', '-v', 'ON_ERROR_STOP=1', url], input=sql.encode(), check=True)
    print(query('SHOW server_version'), data['fixture'], rounds)
    print(query("SELECT relname,pg_total_relation_size(oid) FROM pg_class "
                "WHERE relname IN ('direct','bindings','evaluators')"))
    return data['packages']


def statements():
    # Use the repository's tuple lookup and policy projection verbatim.
    tables = Path('vigilo/src/db/tables')
    src = (tables / 'evaluators.rs').read_text().split('fn select_evaluator_runtime_metadata_by_identities', 1)[1]
    baseline = src.split('r#"', 1)[1].split('"#', 1)[0].strip()
    policy = (tables / 'evaluator_http_policies.rs').read_text().split('"SELECT evaluator_id, ', 1)[1]
    yield 'policy', 'SELECT evaluator_id, ' + policy.split('"', 1)[0]
    yield 'baseline', baseline
    projection = baseline.split(')\n        SELECT', 1)[1].split('FROM requested', 1)[0]
    projection = projection.replace('e.namespace', 'r.namespace')
    for table in ('direct', 'bindings'):
        for mode in ('', '_bare', '_mixed'):
            # Keep equality predicates indexable even for generic plans.
            # The two mutually exclusive branches never retry a missing pin.
            selector = ', $4::text[]' if mode != '_bare' else ''
            field = ', pin' if selector else ''
            lookup = f"""
                SELECT a.*, m.publication_id FROM {table} m
                JOIN evaluators a ON a.id=m.evaluator_id AND a.name=m.name AND a.version=m.version
                WHERE m.namespace=r.namespace AND m.name=r.name AND m.version=r.version"""
            pinned = lookup + ' AND m.publication_id=r.pin'
            if mode == '_mixed':
                lookup = (pinned + " AND r.pin IS NOT NULL UNION ALL " + lookup + " AND r.pin IS NULL")
            elif not mode:
                lookup = pinned
            yield table + mode, f"""
                SELECT {projection}, e.publication_id
                FROM unnest($1::text[], $2::text[], $3::text[]{selector})
                    AS r(namespace,name,version{field})
                CROSS JOIN LATERAL ({lookup} LIMIT 2) e"""


def fixture(i, alias=None):
    ns = ('vigilo' if i <= 4 else 'catalog' if i <= 256 else f'alias{i}' if i <= 512
          else f'source{i}' if i <= 768 else f'other{i%256}')
    k = 1 if 257 <= i <= 512 else i
    item = packages[k-1] if k <= 4 else {}
    pin = item.get('pin', f'v1:{k:064x}')
    digest = item.get('artifact_blake3', f'{k:064x}')
    return (alias or ns, 'sentiment-basic-en', f'0.2.{0 if 257 <= i <= 768 else i-1}',
            str(UUID(int=i)), 'disabled' if i == 769 else 'active', 'vigilo:evaluator/evaluator',
            '1.0.0', 'evaluator', digest, '65536', 'a'*64, 'vigilo-evaluator-v1@1',
            'wasmtime', 'fixture', 'b'*64, pin)


def params(method, rows):
    indices = (0, 1, 2) if method == 'baseline' or method.endswith('_bare') else (0, 1, 2, -1)
    return [array('NULL' if i == -1 and method.endswith('_mixed') and j % 2 else row[i]
                  for j, row in enumerate(rows)) for i in indices]


def measure(method, rows):
    elapsed, actual = request(method, params(method, rows))
    expected = [r[:-1] for r in rows] if method == 'baseline' else rows
    require(sorted(actual) == sorted(expected), (method, actual[:1], expected[:1]))
    ids = sorted({r[3] for r in actual})
    policy_time, policies = request('policy', [array(ids)])
    require(policies == [(uid, f'https://example.invalid/{UUID(uid).int}', 'GET', 'allow', '{}')
                         for uid in ids], ('policy', policies[:1]))
    return elapsed, policy_time


def controls(role):
    require(query("SELECT current_user, row_security_active('evaluators')") == [(role, 't')], role)
    for method in methods:
        measure(method, [fixture(1)])
        if role == 'limited':
            for i in (257, 513):
                require(not request(method, params(method, [fixture(i)]))[1], 'hidden release')
        disabled = request(method, params(method, [fixture(769)]))[1]
        require(len(disabled) == 1 and disabled[0][4] == 'disabled', 'lost lifecycle state')
    for method in ('direct', 'bindings', 'direct_mixed', 'bindings_mixed'):
        for wrong in (fixture(513)[-1], 'v1:' + '0'*64):
            bad = fixture(1)[:-1] + (wrong,)
            require(request(method, params(method, [bad, fixture(2)]))[1] == [fixture(2)], 'fallback')
    measure('bindings', [fixture(1, 'renamed'), fixture(1)])
    if role == 'limited':
        require(not request('bindings', params('bindings', [fixture(513, 'conflict')]))[1],
                'visible alias bypassed underlying release policy')
    require(not request('direct', params('direct', [fixture(1, 'renamed')]))[1], 'implicit rename')
    require(len(request('bindings_bare', params('bindings_bare', [fixture(514, 'overlap')]))[1]) == 2,
            'unbounded ambiguity')
    got = request('bindings_bare', params('bindings_bare', [fixture(1, 'conflict')]))[1]
    allowed = [fixture(1, 'conflict')] + ([fixture(513, 'conflict')] if role == 'reader' else [])
    require(sorted(got) == sorted(allowed), 'wrong visible candidates')
    require(not request('bindings', params('bindings', [fixture(1, 'unmapped')]))[1], 'pin leaked')


def cases(role):
    for n in (1, 4, 256):
        yield 'distinct', [fixture(i) for i in range(1, n+1)], methods
        if n > 1:
            yield 'mixed', [fixture(i) for i in range(1, n+1)], ['direct_mixed', 'bindings_mixed']
            start = 257 if role == 'reader' else 258
            shared = [fixture(i) for i in range(start, min(513, start+n))]
            if len(shared) < n:
                shared.append(fixture(1))
            yield 'shared', shared, methods
            start = 513 if role == 'reader' else 514
            overlap = [fixture(i, 'overlap') for i in range(start, min(769, start+n))]
            if len(overlap) < n:
                overlap.append(fixture(1, 'overlap'))
            yield 'overlap', overlap, ['bindings']
            yield 'scattered', [fixture(i) for i in random.Random(256).sample(range(770, 65537), n)], methods


def explain(method, args):
    values = ','.join("'" + a + "'" for a in args)
    return json.loads(query(f'EXPLAIN (ANALYZE,BUFFERS,FORMAT JSON,TIMING OFF) EXECUTE {method}({values})')[0][0])[0]


def run():
    for name, statement in statements():
        query(f'PREPARE {name} AS {statement}')
    roles = ('reader', 'limited')
    for role in roles:
        query('SET ROLE ' + role)
        controls(role)
        for _, rows, selected in cases(role):
            for method in selected:
                measure(method, rows)
        query('RESET ROLE')
    print('preflight passed')
    plans = {}
    samples = []
    rng = random.Random(403)
    for role in roles:
        query("SELECT pg_stat_statements_reset()")
        query('SET ROLE ' + role)
        before = len(samples)
        for shape, rows, selected in cases(role):
            for _ in range(5):
                for method in selected:
                    measure(method, rows)
            for _ in range(rounds):
                for method in rng.sample(selected, len(selected)):
                    meta, policy = measure(method, rows)
                    samples.append((role, shape, len(rows), method, meta, policy))
        query('RESET ROLE')
        calls = query(f"""SELECT calls,query FROM pg_stat_statements
                          WHERE userid='{role}'::regrole AND query ILIKE 'PREPARE %'""")
        (out / f'{role}-calls.json').write_text(json.dumps(calls, indent=2))
        expected = (len(samples)-before) // rounds * (rounds+5)
        require(sum(int(n) for n, _ in calls) == 2*expected and
                sum(int(n) for n, q in calls if q.startswith('PREPARE policy ')) == expected, calls)
        print(role, 'verified metadata + policy pairs', expected)
        query('SET ROLE ' + role)
        for shape, rows, selected in cases(role):
            for method in selected:
                plans[f'{role}-{shape}-{len(rows)}-{method}'] = explain(method, params(method, rows))
            plans[f'{role}-policy-{len(rows)}'] = explain('policy', [array(r[3] for r in rows)])
        query('RESET ROLE')
    (out / 'plans.json').write_text(json.dumps(plans, indent=2))
    (out / 'samples.json').write_text(json.dumps(samples))
    print(query('SELECT name,generic_plans,custom_plans FROM pg_prepared_statements'))
    print('role shape count query median_us p95_us metadata_median_us')
    for key in dict.fromkeys(s[:4] for s in samples):
        pairs = [(a,b) for *k,a,b in samples if tuple(k) == key]
        times = sorted(a+b for a,b in pairs)
        print(*key, *(round(t, 1) for t in (statistics.median(times),
              times[math.ceil(.95*rounds)-1],statistics.median(a for a,_ in pairs))))


if __name__ == '__main__':
    out, rounds = Path(sys.argv[1]), int(sys.argv[2])
    url = os.environ['DATABASE_URL']
    require(1 <= rounds <= 250 and url.startswith('postgresql://postgres:password@127.0.0.1:'), 'local only')
    methods = ['baseline', 'direct', 'bindings', 'direct_bare', 'bindings_bare']
    db = connect(url.encode())
    try:
        require(db and query("SELECT to_regclass('direct') IS NULL AND NOT EXISTS "
                             " (SELECT FROM evaluators)") == [('t',)], 'expected empty registry')
        packages = setup()
        query("SET statement_timeout='5s'")
        run()
    finally:
        finish(db)
