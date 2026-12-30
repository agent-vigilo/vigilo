"""Warm local read benchmark for registry-unique releases. Use evaluator-resolution.sh."""
import json
import math
import os
from pathlib import Path
import random
import re
from statistics import median
import subprocess
import sys
from uuid import UUID

import evaluator_indexes
import evaluator_resolution as pq
from evaluator_resolution import array, explain, query, request, require

SIZE = 65536


def hashes(lines):
    result = subprocess.run([out / 'keys'], input=''.join(s + '\n' for s in lines),
                            capture_output=True, check=True, text=True)
    return result.stdout.splitlines()


def setup():
    data = json.loads((out / 'inputs.json').read_text())
    packages = data['packages']
    require(len(packages) == 4 and data['mode'] == 'qualify', 'need qualified inputs')
    rows = {}
    synthetic = hashes(f'fixture-{i}' for i in range(SIZE))
    for i in range(1, SIZE + 1):
        ns = ('vigilo' if i <= 4 else 'catalog' if i <= 256 else
              'hidden_catalog' if i == 257 else 'hidden_release' if i == 258 else
              f'origin{i}' if i <= 514 else 'shared' if i <= 32768 else 'varied')
        name = 'sentiment-basic-en' if i <= 32768 else f'eval-{i:05}'
        version = f'0.2.{0 if 257 <= i <= 514 else i-1}'
        pin, digest = 'v1:' + synthetic[i-1], f'{i:064x}'
        if i <= 4:
            item = packages[i-1]
            pin, digest = item['publication_id'], item['artifact_blake3']
            require(re.fullmatch('v1:[a-f0-9]{64}', pin) and re.fullmatch('[a-f0-9]{64}', digest)
                    and (item['name'], item['version']) == (name, version), item)
        rows[i] = (ns, name, version, str(UUID(int=i)), 'disabled' if i == 769 else 'active',
                   'vigilo:evaluator/evaluator', '1.0.0', 'evaluator', digest, '65536', 'a'*64,
                   'vigilo-evaluator-v1@1', 'wasmtime', 'fixture', 'b'*64, pin)
    keys = dict(enumerate(hashes(f'{r[1]}:{r[2]}' for r in rows.values()), 1))
    lines = ['\t'.join([str(i), *r[:3], r[-1], r[8], keys[i]]) for i, r in rows.items()]
    sql = Path(__file__).with_suffix('.sql').read_text().replace('-- ROWS', '\n'.join(lines))
    subprocess.run(['psql', '-Xq', '-v', 'ON_ERROR_STOP=1', url], input=sql.encode(), check=True)
    print(query('SHOW server_version'), query('SELECT datcollate FROM pg_database WHERE datname=current_database()'), data['fixture'], rounds)
    require(query('SELECT count(*) FROM evaluator_publisher_versions') == [(str(SIZE),)], 'owners')
    return rows, keys


def prepare():
    for name, sql in pq.statements():
        query(f'PREPARE {name} AS {sql}')
        if name == 'baseline':
            break
    fields = sql.split(')\n        SELECT', 1)[1].split('FROM requested', 1)[0]
    for method in ('tuple_ref', 'bounded', 'inline_hex'):
        bare = ('m.name=r.name AND m.version=r.version' if method == 'tuple_ref'
                else "m.lookup=r.key" if method == 'bounded' else "m.lookup=decode(r.key,'hex')")
        key = {'tuple_ref': '', 'bounded': ', $5::bytea[]', 'inline_hex': ', $5::text[]'}[method]
        alias = ', key' if key else ''
        # Resolve the unique row before exact verification, including for hash hits.
        query(f"""PREPARE {method} AS SELECT {fields}, m.publication_id, r.ord
          FROM unnest($1::text[], $2::text[], $3::text[], $4::text[]{key})
               WITH ORDINALITY AS r(namespace,name,version,pin{alias},ord)
          CROSS JOIN LATERAL (
             SELECT attempt_id,namespace,name,version,publication_id FROM evaluator_package_releases m
             WHERE r.pin IS NOT NULL AND m.publication_id=r.pin
             UNION ALL
             SELECT attempt_id,namespace,name,version,publication_id FROM evaluator_package_releases m
             WHERE r.pin IS NULL AND m.namespace=r.namespace AND {bare}
             LIMIT 1
          ) m
          JOIN evaluators e ON e.id=m.attempt_id AND (e.namespace,e.name,e.version)=(m.namespace,m.name,m.version)
          WHERE m.name=r.name AND m.version=r.version""")


def binary(key):
    # Escape the bytea prefix once for libpq text array input.
    return r'\\x' + key


def case(method, inputs):
    # Each selector has an expected local release, authored handle and pin flag.
    expected = []
    params = [[] for _ in range({'baseline': 3, 'tuple_ref': 4, 'bounded': 5}[method])]
    for pos, (i, handle, pinned) in enumerate(inputs, 1):
        row = rows[i]
        values = (handle, *row[1:3], row[-1] if pinned else 'NULL', binary(keys[i]) if not pinned else 'NULL')
        for column, item in zip(params, values):
            column.append(item)
        expected.append(row[:-1] if method == 'baseline' else (*row, str(pos)))
    ids = sorted({r[3] for r in expected})
    policies = [(uid, f'https://example.invalid/{UUID(uid).int}', 'GET', 'allow', '{}') for uid in ids]
    return method, list(map(array, params)), sorted(expected), [array(ids)], policies


def measure(spec):
    method, args, expected, policy_args, policies = spec
    meta, actual = request(method, args)
    require(sorted(actual) == expected, (method, actual[:1], expected[:1]))
    ids = sorted({row[3] for row in actual})
    require([array(ids)] == policy_args, 'policy deduplication')
    elapsed, got = request('policy', [array(ids)])
    require(got == policies, 'policy snapshot')
    snapshots = {p[0]: p for p in got}
    require(all(snapshots[r[3]][1] == f'https://example.invalid/{UUID(r[3]).int}' for r in actual),
            'binding policy reuse')
    return meta, elapsed


def cases():
    for n in (1, 4, 256):
        for shape in ['bare', 'pinned', 'mixed', 'scattered', 'overlap', 'converge']:
            if n == 1 and shape not in ('bare', 'pinned'):
                continue
            ids = list(range(1, n+1))
            if shape == 'scattered':
                ids = random.Random(256).sample(range(770, SIZE+1), n)
            if shape == 'overlap':
                ids = range(259, 259+n)
            if shape == 'converge':
                ids = [1]*n
            inputs = []
            for j, i in enumerate(ids):
                pin = shape in ('overlap', 'pinned') or (shape != 'bare' and j % 2 == 0)
                handle = ('vigilo' if shape == 'overlap' else
                          f'hint{j}' if shape == 'converge' and j else rows[i][0])
                inputs.append((i, handle, pin or shape == 'converge' and j > 0))
            methods = ['tuple_ref', 'bounded']
            if shape == 'bare':
                methods.insert(0, 'baseline')
            yield shape, n, [case(m, inputs) for m in methods]


def controls(role):
    require(query("SELECT current_user,row_security_active('evaluators'),"
                  "row_security_active('evaluator_package_releases')") == [(role, 't', 't')], role)
    for method in ('tuple_ref', 'bounded'):
        for i in (257, 258):
            for pinned in (True, False):
                spec = case(method, [(i, 'vigilo' if pinned else rows[i][0], pinned)])
                if role == 'limited':
                    require(not request(method, spec[1])[1], 'visibility bypass')
                else:
                    measure(spec)
        measure(case(method, [(769, 'shared', True), (1, 'renamed', True), (1, 'vigilo', False)]))
        for col, bad in [(3, 'v1:'+'0'*64), (1, 'other'), (2, '0.2.1'), (0, 'renamed')]:
            spec = case(method, [(1, 'vigilo', col != 0), (2, 'vigilo', False)])
            spec[1][col] = array([bad, 'NULL' if col == 3 else rows[2][col]])
            require(request(method, spec[1])[1] == [(*rows[2], '2')], 'fallback or mismatch')
    collision = case('bounded', [(1, 'vigilo', False)])
    collision[1][4] = array([binary(keys[2])])
    require(not request('bounded', collision[1])[1], 'hash hit without exact match')


def race():
    # Separate autocommit writer with a deterministic boundary between reads.
    target = rows[1][3]
    spec = case('bounded', [(1, 'vigilo', True)])
    def write(sql):
        subprocess.run(['psql', '-Xq', '-v', 'ON_ERROR_STOP=1', url, '-c', sql], check=True)
    query('SET ROLE limited')
    for isolation in ('READ COMMITTED', 'REPEATABLE READ'):
        query('BEGIN ISOLATION LEVEL ' + isolation)
        require(request('bounded', spec[1])[1] == spec[2], 'initial authority')
        write(f"INSERT INTO blocked VALUES ('{target}')")
        require(request('policy', spec[3])[1] == spec[4], 'UUID policy lookup')
        visible = request('bounded', spec[1])[1]
        require(visible == (spec[2] if isolation == 'REPEATABLE READ' else []), isolation)
        query('COMMIT')
        require(not request('bounded', spec[1])[1], 'revocation missed')
        write(f"DELETE FROM blocked WHERE id='{target}'")
    query('RESET ROLE')
    require(query('SELECT count(*) FROM blocked') == [('0',)], 'cleanup')
    print('revocation between reads verified')


def summary(samples):
    for key in dict.fromkeys(s[:-2] for s in samples):
        times = sorted(s[-2]+s[-1] for s in samples if s[:-2] == key)
        print(*key, round(median(times), 1), round(times[math.ceil(.95*len(times))-1], 1))


def check_catalog_lookup(plans):
    """Reject repeated full scans under either policy on the large fixture."""
    def nodes(plan):
        yield plan
        for child in plan.get('Plans', []):
            yield from nodes(child)
    for role in ('reader', 'limited'):
        plan = plans[f'{role}-bare-256-baseline']['Plan']
        for node in nodes(plan):
            if node.get('Relation Name') == 'evaluators' and node['Node Type'] == 'Seq Scan':
                require(node['Actual Loops'] <= 1, (role, 'repeated catalog scans', node['Actual Loops']))


def run():
    prepare()
    race()
    batches = list(cases())
    roles = ['reader', 'limited']
    for role in roles:
        query('SET ROLE ' + role)
        controls(role)
        for _, _, specs in batches:
            for spec in specs:
                measure(spec)
        query('RESET ROLE')
    query('SET ROLE masked')
    denied = case('bounded', [(i, 'vigilo', True) for i in range(259,515)])
    require(not request('bounded', denied[1])[1], 'hidden pin revealed or substituted')
    hidden = explain('bounded', denied[1])
    query('RESET ROLE')
    print('preflight passed')
    samples, plans = [], {'masked-256': hidden}
    rng = random.Random(403)
    for role in roles:
        query('SELECT pg_stat_statements_reset()')
        query('SET ROLE ' + role)
        for shape, n, specs in batches:
            for _ in range(5):
                for spec in specs:
                    measure(spec)
            for _ in range(rounds):
                for spec in rng.sample(specs, len(specs)):
                    samples.append((role, shape, n, spec[0], *measure(spec)))
        query('RESET ROLE')
        calls = query(f"""SELECT calls,query FROM pg_stat_statements
                          WHERE userid='{role}'::regrole AND query ILIKE 'PREPARE %'""")
        (out / f'{role}-calls.json').write_text(json.dumps(calls, indent=2))
        expected = sum(len(specs) for _, _, specs in batches)*(rounds+5)
        require(sum(int(n) for n, _ in calls) == 2*expected and
                sum(int(n) for n, q in calls if q.startswith('PREPARE policy ')) == expected, calls)
        print(role, 'verified pairs', expected)
        query('SET ROLE ' + role)
        for shape, n, specs in batches:
            for method, args, _, policies, _ in specs:
                plans[f'{role}-{shape}-{n}-{method}'] = explain(method, args)
            if n == 256 and shape == 'scattered':
                encoded = args[:-1]+[args[-1].replace(binary(''), '')]
                require(sorted(request('inline_hex',encoded)[1]) == specs[-1][2], 'hex control')
                plans[f'{role}-inline_hex'] = explain('inline_hex',encoded)
            plans[f'{role}-{shape}-{n}-policy'] = explain('policy', policies)
        query('RESET ROLE')
    (out / 'plans.json').write_text(json.dumps(plans))
    check_catalog_lookup(plans)
    (out / 'samples.json').write_text(json.dumps(samples))
    print('role shape count method median_us p95_us')
    summary(samples)


def selector_plans(out):
    """Check the production SQL on mixed requests and both row policies."""
    source = Path('vigilo/src/db/tables/evaluators.rs').read_text()
    sql = source.split('fn select_releases', 1)[1].split('r#"', 1)[1].split('"#', 1)[0]
    # Read by field name as SQLx does, projecting the independent fixture's column order.
    query(f"""PREPARE scoped_selectors AS SELECT namespace,name,version,id,state,
        interface_name,interface_version,wit_world,content_hash,wasm_size_bytes,abi_contract_hash,
        abi_adapter,runtime,runtime_version,runtime_fingerprint,publication_id,ordinal FROM ({sql}) t""")
    plans = {}
    for role in ('reader', 'limited'):
        query('SET ROLE ' + role)
        for shape, n, specs in cases():
            _, args, expected, policy_args, policies = next(s for s in specs if s[0] == 'tuple_ref')
            namespaces, names, versions, pins = [column[1:-1].split(',') for column in args]
            references = array(f'{ns}/{name}:{v}' for ns, name, v in zip(namespaces, names, versions))
            params = [references, array(pins)]
            wanted = sorted(expected, key=lambda r: int(r[-1]))
            actual = request('scoped_selectors', params)[1]
            require(actual == wanted, (role, shape, n))
            require([array(sorted({row[3] for row in actual}))] == policy_args, 'selected UUID set')
            require(request('policy', policy_args)[1] == policies, 'policy snapshot')
            plans[f'{role}-{shape}-{n}'] = explain('scoped_selectors', params)
        if role == 'limited':
            for i in (257, 258):
                ns, name, version = rows[i][:3]
                for pin in ('NULL', rows[i][-1]):
                    require(not request('scoped_selectors', [array([f'{ns}/{name}:{version}']),
                                                            array([pin])])[1], 'hidden release')
        query('RESET ROLE')
    (out / 'selectors.json').write_text(json.dumps(plans))
    print('verified scoped selector batches', len(plans))


def catalog_pages(out):
    """Check production seeks against full-value ordering after the timed fixture."""
    directory = Path('vigilo/src/operations/evaluators')
    descriptor = (directory / 'db.rs').read_text().split('const DESCRIPTOR: &str = r#"', 1)[1].split('"#', 1)[0]
    page = (directory / 'page.sql').read_text().replace('{descriptor}', descriptor)
    # Mix one large group with many adjacent groups. Only the independent
    # oracle uses OFFSET. These synthetic catalog rows have no release.
    query("""INSERT INTO evaluators(id,namespace,name,version,content_hash,wasm_size_bytes,
             interface_name,interface_version,wit_world,abi_contract_hash,abi_adapter,
             runtime,runtime_version,runtime_fingerprint)
        SELECT lpad(to_hex(65536+i),32,'0')::uuid,'wide',
               CASE WHEN i<=2048 THEN repeat('n',2048) || lpad(i::text,4,'0')
                    ELSE 'z' || lpad(i::text,4,'0') || repeat('x',2048) END,
               '1.0.0',lpad(to_hex(65536+i),64,'0'),1,'fixture','1','world','hash',
               'adapter','wasmtime','fixture','fixture'
        FROM generate_series(1,2112) i""")
    query('ANALYZE evaluators')
    query('PREPARE catalog_page(text,text,text,text,bigint,bigint) AS ' + page)
    plans = {}
    for role in ('reader', 'limited'):
        query('SET ROLE ' + role)
        for ns, offset in [('shared', 0), ('shared', 32000), ('varied', 32000),
                           ('wide', 0), ('wide', 2047), ('wide', 2070)]:
            oracle = query(f"""SELECT name,version,id FROM evaluators
                WHERE namespace='{ns}' AND state <> 'removed'
                ORDER BY name COLLATE "C",version COLLATE "C" DESC
                OFFSET {max(0, offset-1)} LIMIT {21 + int(offset>0)}""")
            cursor = oracle.pop(0)[:2] if offset else None
            position = ','.join("'" + s + "'" for s in cursor) if cursor else 'NULL,NULL'
            call = f"EXECUTE catalog_page('{ns}',NULL,{position},21,8388608)"
            rows = query(call)
            require(len(oracle) == 21 and
                    [(n, v, json.loads(d)['id']) for n, v, d in rows] == oracle, (role, ns, offset))
            plan = query('EXPLAIN (ANALYZE,BUFFERS,FORMAT JSON,TIMING OFF) ' + call)
            plans[f'{role}-{ns}-{offset}'] = json.loads(plan[0][0])[0]
        query('RESET ROLE')
    (out / 'catalog-pages.json').write_text(json.dumps(plans))
    print('verified catalog pages', len(plans))


if __name__ == '__main__':
    out, rounds = Path(sys.argv[1]), int(sys.argv[2])
    url = os.environ['DATABASE_URL']
    require(1 <= rounds <= 250 and url.startswith('postgresql://postgres:password@127.0.0.1:'), 'local only')
    pq.db = pq.connect(url.encode())
    try:
        require(pq.db and query('SELECT NOT EXISTS (SELECT FROM evaluators)') == [('t',)], 'empty registry')
        rows, keys = setup()
        query("SET statement_timeout='5s'")
        run()
        evaluator_indexes.probe(out, rounds, hashes, summary)
        selector_plans(out)
        catalog_pages(out)
    finally:
        pq.finish(pq.db)
