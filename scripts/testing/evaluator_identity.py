"""Linux CLI benchmark for signed evaluator attribution on disposable local services.

Run through evaluator-identity.sh. Each block uses four concurrent processes.
Counters are scoped to one wave. Proof verification, SQL oracles and queue
preparation happen outside it. Qualification runs only the preflight waves
and checks registry-local containment without producing timing samples.
"""
import base64
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import http.client
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import io
import json
import tarfile
import tomllib
import os
from pathlib import Path
import signal
import select
import subprocess
import sys
import tempfile
import threading
import time
import uuid


BINARY, OUT, SOURCE, TARGET, CEPH, BROKER, FIXTURE, ROUNDS, MODE = sys.argv[1:]
# Fork from a small single-threaded interpreter in the separate memory pass.
# Linux vfork can otherwise attribute the HTTP runner's peak RSS to the CLI.
MEMORY_PROBE = """
import os, sys
pid = os.fork()
if not pid:
    os.execv(sys.argv[1], sys.argv[1:])
_, status, usage = os.wait4(pid, 0)
print("rss_kib", usage.ru_maxrss, flush=True)
sys.exit(os.waitstatus_to_exitcode(status))
"""
OUT, FIXTURE = Path(OUT), Path(FIXTURE).resolve()
ROUNDS = int(ROUNDS)
HOST = '127.0.0.1'
VERSION = '0.2.'
NAME = 'sentiment-basic-en'
CLIENTS = 4
CASES = 8
OBJECTS = Counter()
LOCK = threading.Lock()
AGENT_CALLS = 0
ENV = {**os.environ, 'AWS_EC2_METADATA_DISABLED': 'true',
       'MESSAGING_URL': f'amqp://guest:guest@{HOST}:{int(BROKER)}/%2f'}


def require(ok, detail):
    if not ok:
        raise RuntimeError(detail)


def command(*args, data=None, cwd=None):
    return subprocess.run(args, input=data, stdout=subprocess.PIPE, check=True,
                          cwd = cwd, timeout=90).stdout


def digest(data, *options):
    return command('b3sum', '--no-names', *options, data=data).decode().strip()


class Handler(BaseHTTPRequestHandler):
    """The only HTTP destinations are a deterministic agent and the test RGW."""
    protocol_version = 'HTTP/1.1'
    disable_nagle_algorithm = True

    def log_message(self, *args):
        pass

    def dispatch(self):
        global AGENT_CALLS
        n = int(self.headers.get('Content-Length', 0))
        require(0 <= n <= 8 << 20 and not self.headers.get('Transfer-Encoding'), 'unexpected framing')
        body = self.rfile.read(n)
        if self.path == '/invoke':
            require(self.command == 'POST', 'agent method')
            with LOCK:
                AGENT_CALLS += 1
            payload = b'{"text":"good excellent helpful"}'
            self.send_response(200)
            self.send_header('Content-Type', 'application/json')
            self.send_header('Content-Length', str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)
            return
        upstream = http.client.HTTPConnection(HOST, int(CEPH), timeout=30)
        try:
            upstream.request(self.command, self.path, body, dict(self.headers))
            response = upstream.getresponse()
            data = response.read((8 << 20) + 1)
            require(len(data) <= 8 << 20, 'unexpected object size')
            with LOCK:
                if self.command == 'PUT' and '/vigilo/evaluators/' in self.path:
                    OBJECTS['wasm_writes'] += 1
                OBJECTS[self.command] += 1
                OBJECTS['sent'] += len(body)
                OBJECTS['received'] += len(data)
                OBJECTS[str(response.status)] += 1
            self.send_response_only(response.status)
            for key, value in response.getheaders():
                if key.lower() not in ('connection', 'transfer-encoding', 'content-length'):
                    self.send_header(key, value)
            length = response.getheader('Content-Length', '0') if self.command == 'HEAD' else str(len(data))
            self.send_header('Content-Length', length)
            self.end_headers()
            self.wfile.write(data)
        finally:
            upstream.close()

    do_HEAD = do_GET = do_PUT = do_DELETE = do_POST = dispatch


def database(port):
    port, name = port if isinstance(port, tuple) else (port, 'agent_vigilo')
    return (f'postgresql://postgres:password@{HOST}:{int(port)}/{name}'
            '?options=-c%20vigilo.tenant_id%3D00000000-0000-0000-0000-000000000000')


def sql(port, query):
    return command('psql', '-XqAt', '-v', 'ON_ERROR_STOP=1', database(port), '-c', query).decode().strip()


def invoke(port, args, barrier=None, reject=False):
    env = dict(ENV, DATABASE_URL=database(port))
    with tempfile.TemporaryFile() as log:
        if barrier:
            barrier.wait(30)
        start = time.monotonic_ns()
        probe = MODE in ('memory', 'offline-memory') and barrier is not None
        prefix = [sys.executable, '-S', '-c', MEMORY_PROBE] if probe else []
        with subprocess.Popen([*prefix, BINARY, '-q', *args], env=env, stdout=log,
                              stderr=log, start_new_session=probe) as child:
            try:
                fd = os.pidfd_open(child.pid)
                try:
                    require(select.select([fd], [], [], 120)[0], 'CLI timeout')
                finally:
                    os.close(fd)
                _, status, usage = os.wait4(child.pid, 0)
                child.returncode = os.waitstatus_to_exitcode(status)
            except BaseException:
                if probe:
                    os.killpg(child.pid, signal.SIGKILL)
                else:
                    child.kill()
                raise
        end = time.monotonic_ns()
        log.seek(0)
        output = log.read(65536).decode(errors='replace')
        require(child.returncode == int(reject), (args[:3], child.returncode, output[-1800:]))
        peak = None
        if probe:
            value = output.splitlines()[-1].split()
            require(len(value) == 2 and value[0] == 'rss_kib', 'missing RSS')
            peak = int(value[1])
            require(peak > 12 * 1024, 'inconclusive RSS')
        job = dict(start=start, end=end, rss_kib=peak)
        if args[:2] in (['evaluator', 'import'], ['evaluator', 'export']):
            report = output.rsplit('rss_kib ', 1)[0] if probe else output
            job['receipt'] = json.loads(report)['data']
        return job


def wave(port, phase, operations):
    sql(port, 'SELECT pg_stat_statements_reset()')
    with LOCK:
        OBJECTS.clear()
    barrier = threading.Barrier(CLIENTS)
    require(len(operations) == CLIENTS, 'concurrency mismatch')
    with ThreadPoolExecutor(CLIENTS) as pool:
        jobs = list(pool.map(lambda args: invoke(port, args, barrier), operations))
    with LOCK:
        counts = dict(OBJECTS)
    require(all(int(k) < 300 or k in ('404', '412') for k in counts if k.isdigit()), counts)
    if phase in ('offline', 'offline-retry'):
        unique = len({args[-1] for args in operations}) if phase == 'offline' else 0
        expected = Counter({(1, 0): unique, (0, 1): CLIENTS - unique})
        require(Counter((j['receipt']['installed'], j['receipt']['reused']) for j in jobs) == expected,
                'wrong offline install/reuse counts')
    if phase in ('publish', 'import', 'offline'):
        require(counts.get('PUT', 0) > 0, counts)
    if phase in ('retry', 'warm', 'offline-retry'):
        require(not counts, ('unexpected storage traffic on verified replay', phase, counts))
    totals = sql(port, """SELECT json_build_object('calls',sum(calls),'rows',sum(rows),
        'registry',coalesce(sum(calls) FILTER (WHERE query ~* 'evaluator_package_releases|evaluator_publisher_keys|vigilo_lock_evaluator_publisher_key'),0),
        'evicted',(SELECT dealloc FROM pg_stat_statements_info))
        FROM pg_stat_statements WHERE dbid=(SELECT oid FROM pg_database WHERE datname=current_database())
        AND query NOT LIKE '%pg_stat_statements%'""")
    counters = json.loads(totals)
    require(counters['calls'] > 0 and counters['evicted'] == 0, counters)
    return dict(phase=phase, wall_ns=max(j['end'] for j in jobs) - min(j['start'] for j in jobs),
                latency_ns=[j['end'] - j['start'] for j in jobs], rss_kib=[j['rss_kib'] for j in jobs],
                sql=counters, objects=counts)


def ref(ns, i):
    return f'{ns}/{NAME}:{VERSION}{i}'


def publication_id(archive):
    """Independent encoding for the documented sentiment benchmark packages."""
    with tarfile.open(fileobj=io.BytesIO(archive), mode='r:gz') as package:
        data = package.extractfile('Vigilo.toml').read(1048577)
    require(len(data) <= 1048576, 'oversized fixture manifest')
    manifest = tomllib.loads(data.decode())
    require(set(manifest) == {'format', 'package', 'artifact', 'wit', 'files'}, 'unexpected fixture layout')
    package, artifact, wit = (manifest[name] for name in ('package', 'artifact', 'wit'))

    def count(n):
        return n.to_bytes(4, 'big')

    def text(value):
        encoded = value.encode()
        return count(len(encoded)) + encoded

    def mapping(values, encode):
        return count(len(values)) + b''.join(text(k) + encode(values[k]) for k in sorted(values))

    frame = (b'\x01' + text(manifest['format']) + text(package['name']) + text(package['version'])
             + b'\x01' + text(package['description']) + count(len(package['tags']))
             + b''.join(map(text, package['tags']))
             + mapping(package['metadata'], lambda value: b'\x01' + text(value))
             + text(artifact['path']) + bytes.fromhex(artifact['blake3'])
             + b''.join(text(wit[k]) for k in ('package', 'world', 'interface', 'version'))
             + bytes.fromhex(wit['contract_hash']) + mapping(manifest['files'], bytes.fromhex) + b'\x00')
    return 'v1:' + digest(frame, '--derive-key', 'vigilo evaluator package fingerprint v1')


def verify_release(port, ns, indices, fixtures, key):
    rows = sql(port, f"""SELECT json_build_object('id',e.id,'version',e.version,'wasm',e.content_hash,
        'archive',r.descriptor#>>'{{archive,blake3}}','proof',r.descriptor->'publication_evidence',
        'key',r.publisher_key_id,'pin',r.publication_id,
        'owner',k.owner_id,'root_owner',root.owner_id,'binding',v.publication_id,
        'origin',v.first_attempt_id)
        FROM evaluators e JOIN evaluator_package_releases r ON r.attempt_id=e.id
        JOIN evaluator_publisher_keys k ON k.namespace=r.namespace AND k.key_id=r.publisher_key_id
        JOIN evaluator_publisher_keys root ON root.namespace='vigilo' AND root.key_id=k.key_id
        JOIN evaluator_publisher_versions v ON v.owner_id=k.owner_id AND v.key_id=k.key_id
            AND (v.name,v.version)=(r.name,r.version) AND v.archive_blake3=r.descriptor#>>'{{archive,blake3}}'
        WHERE e.namespace='{ns}' AND e.name='{NAME}' ORDER BY e.version""")
    records = [json.loads(line) for line in rows.splitlines()]
    require(len(records) == len(set(indices)), 'wrong release count')
    for i, record in zip(sorted(set(indices)), records, strict=True):
        info = fixtures[i]
        proof = record['proof']
        require(record['version'] == VERSION + str(i) and record['wasm'] == info['artifact_blake3']
                and record['archive'] == info['archive']
                and record['key'] == proof['key_id'] == key and proof['kind'] == 'publisher', 'release mismatch')
        payload = f"vigilo/evaluator-publication/v2\n{ref(ns, i)}\n{info['archive']}\n".encode()
        require(base64.b64decode(proof['payload'], validate=True) == payload, 'signed reference mismatch')
        signature = FIXTURE / f'{ns}-{i}.sig'
        require(base64.b64decode(proof['signature'], validate=True) == signature.read_bytes(), 'signature mismatch')
        with tempfile.NamedTemporaryFile() as msg:
            msg.write(payload)
            msg.flush()
            command('openssl', 'pkeyutl', '-verify', '-rawin', '-pubin', '-inkey', FIXTURE / 'public.pem',
                    '-sigfile', signature, '-in', msg.name)
        require(record['pin'] == record['binding'] == info['publication_id'], 'wrong portable pin or owner binding')
        require(record['owner'] == record['root_owner'] and record['origin'] == record['id'],
                'wrong alias owner or original release')
    return {r['version']: r['id'] for r in records}


def register(port, ns, owner=None):
    args = ['evaluator', 'publisher-key', '--namespace', ns, 'register', FIXTURE / 'public.pem']
    if ns != 'vigilo':
        if owner is None:
            owner = sql(port, f"SELECT owner_id FROM evaluator_publisher_keys WHERE namespace='vigilo' AND key_id='{KEY}'")
        args.extend(['--owner-id', owner])
    invoke(port, args)


def publish(ns, i):
    return ['evaluator', 'publish', FIXTURE / f'{i}.tar.gz', '--namespace', ns,
            '--publisher-key', KEY, '--signature', FIXTURE / f'{ns}-{i}.sig']


@contextmanager
def fresh_database(port):
    # A new namespace cannot make an already published package fresh.
    # Run setup outside the wave so even the registry UUID is independent.
    name = 'identity_' + uuid.uuid4().hex
    db = (port, name)
    sql(port, f'CREATE DATABASE {name} TEMPLATE template0')
    try:
        yield db
    finally:
        sql(port, f'DROP DATABASE {name}')


def setup(db):
    sql(db, 'CREATE EXTENSION pg_stat_statements')
    invoke(db, ['setup', '--skip-evaluators'])


def setup_pair(source, target):
    with ThreadPoolExecutor(2) as pool:
        list(pool.map(setup, (source, target)))


def publication(source, target, indices):
    ns = 'vigilo'
    for port in [source, target]:
        register(port, ns)
    args = [publish(ns, i) for i in indices]
    fresh = wave(source, 'publish', args)
    ids = verify_release(source, ns, indices, FIXTURES, KEY)
    retry = wave(source, 'retry', args)
    require(ids == verify_release(source, ns, indices, FIXTURES, KEY), 'replay changed IDs')
    imported = wave(target, 'import', args)
    other = verify_release(target, ns, indices, FIXTURES, KEY)
    require(set(ids.values()).isdisjoint(other.values()), 'expected independent registry IDs')
    warm = wave(target, 'warm', args)
    require(other == verify_release(target, ns, indices, FIXTURES, KEY), 'import replay changed IDs')
    return [fresh, retry, imported, warm], ids


def qualify_ownership(source, target):
    # Only version zero exists after the repeated shape. Use new versions
    # for positive controls so a duplicate cannot mask failed containment.
    aliases = [f'trial{i:02}' for i in range(52)]
    owners = set()
    for port in (source, target):
        owner = sql(port, f"SELECT owner_id FROM evaluator_publisher_keys WHERE namespace='vigilo' AND key_id='{KEY}'")
        owners.add(uuid.UUID(owner))
        with ThreadPoolExecutor(CLIENTS) as pool:
            list(pool.map(lambda ns: register(port, ns, owner), aliases))
        grants = sql(port, f"""SELECT namespace FROM evaluator_publisher_keys
            WHERE key_id='{KEY}' AND owner_id='{owner}' AND revoked_at IS NULL""")
        require(sorted(grants.splitlines()) == aliases + ['vigilo'], 'incorrect authorized aliases')
    require(len(owners) == 2, 'registries must assign independent owners')

    original = verify_release(source, 'vigilo', [0], FIXTURES, KEY)
    invoke(source, ['evaluator', 'publisher-key', KEY, '--namespace', 'vigilo', 'revoke'])
    invoke(source, publish('trial02', 0), reject=True)
    require(sql(source, 'SELECT count(*) FROM evaluator_package_releases') == '1',
            'a second grant duplicated an existing publication')
    invoke(source, publish('trial02', 1))
    verify_release(source, 'trial02', [1], FIXTURES, KEY)
    invoke(source, ['evaluator', 'signing-key', KEY, 'contain-compromise', '--reason', 'local fixture'])
    invoke(source, publish('trial03', 2), reject=True)
    require(sql(source, "SELECT count(*) FROM evaluator_package_releases WHERE namespace='trial03'") == '0',
            'contained key admitted a new release')
    invoke(target, publish('trial03', 2))
    verify_release(target, 'trial03', [2], FIXTURES, KEY)
    wave(source, 'retry', [publish('vigilo', 0)] * CLIENTS)
    require(original == verify_release(source, 'vigilo', [0], FIXTURES, KEY),
            'containment changed historical releases')
    print('verified 52 aliases per registry, independent containment and historical replay')


def profile(indices, url):
    evaluators = [dict(id=f'sentiment-{k:02}', ref=ref('vigilo', i), required=True, dimension='quality',
                      normalization=dict(method='ordinal', values=dict(positive=1.0, neutral=0.5, negative=0.0)),
                      weight=1.0, pass_threshold=0.5, blocking=True) for k, i in enumerate(indices)]
    return dict(profile_id=f'identity-{len(set(indices))}', profile_version='1.0.0',
                description='Deterministic performance fixture.',
                defaults=dict(max_attempts=1, request_timeout_secs=30, fail_on_any_blocking_failure=True,
                              min_execution_score=0.5),
                agent=dict(provider='vigilo-performance', name='deterministic-agent', version='1.0.0'),
                harness=dict(kind='direct_probe', completion=dict(kind='inline'), response=dict(source='text'),
                             http=dict(url=url + '/invoke')),
                persistence=dict(mode='full', persist_raw_outputs='all', persist_evaluator_evidence=True),
                case_groups=[dict(id='sentiment', description='Sentiment', applies_to=dict(task_type='classification'),
                                  evaluators=evaluators, aggregation=dict(dimensions=dict(
                                      quality=dict(method='min_score', blocking=True, weight=1.0))))])


def stable(text):
    return str(uuid.uuid5(uuid.NAMESPACE_URL, 'vigilo.identity.fixture/' + text))


def runtime(block, shape, indices, url, ids):
    path = OUT / f'{shape}.json'
    path.write_text(json.dumps(profile(indices, url)))
    runs = [stable(f'{block}/{shape}/{j}') for j in range(CLIENTS)]
    selected = ','.join(f"'{run}'" for run in runs)
    create = [['run', 'create', '--profile-file', path, '--dataset-file', OUT / 'cases.json', '--run-id', run] for run in runs]
    # Preflight stages version zero first, then the three remaining versions.
    # A retry would hide concurrent first-use failures from the correctness gate.
    plans = wave(SOURCE, 'plan', create)
    expected_writes = (1 if shape == 'repeated' else CLIENTS - 1) if not block else 0
    require(plans['objects'].get('wasm_writes', 0) == expected_writes, plans)
    if not block:
        print('cold staging', shape, 'Wasm PUTs', expected_writes)

    def verify_plans():
        rows = sql(SOURCE, f"""SELECT execution_plan->'evaluators' FROM run_plans
                     WHERE status='ready' AND run_id IN ({selected})""").splitlines()
        require(len(rows) == CLIENTS, 'missing run plan')
        expected = sorted((ref('vigilo', i), ids[VERSION + str(i)], FIXTURES[i]['artifact_blake3'],
                           FIXTURES[i]['publication_id']) for i in set(indices))
        for row in rows:
            actual = sorted((e['evaluator_ref'], e['evaluator_id'], e['content_hash'], e['publication_id'])
                            for e in json.loads(row))
            require(actual == expected, ('wrong attribution', actual))
    verify_plans()
    replay = wave(SOURCE, 'plan-retry', create)
    require(not replay['objects'].get('wasm_writes'), replay)
    verify_plans()
    invoke(SOURCE, ['coordinator', 'once'])
    before = AGENT_CALLS
    workers = wave(SOURCE, 'execute', [['worker', 'once']] * CLIENTS)
    require(AGENT_CALLS - before == CLIENTS * CASES, ('wrong agent call count', AGENT_CALLS - before))
    rows = sql(SOURCE, f"""SELECT run_id,execution_id,binding_id,evaluator_id,evaluator_ref,evaluator_version,
                publication_id,raw_ordinal,judgment,normalized_score,outcome,error_code,error_message FROM evaluator_results
                WHERE run_id IN ({selected})""").splitlines()
    actual = Counter()
    for row in rows:
        run, case, binding, eid, reference, version, pin, label, state, score, outcome, code, message = row.split("|", 12)
        require(outcome == "completed" and score, row)
        k = int(binding.split('-')[-1])
        i = indices[k]
        require((binding, eid, reference, version, label, state, float(score)) ==
                (f'sentiment-{k:02}', ids[VERSION + str(i)], ref('vigilo', i), VERSION + str(i), 'positive', 'passed', 1.0), row)
        require(pin == FIXTURES[i]['publication_id'] and not code and not message, row)
        actual[run, case, k] += 1
    cases = sql(SOURCE, f"SELECT run_id,id FROM executions WHERE run_id IN ({selected}) AND status='completed'").splitlines()
    require(Counter(x.split('|')[0] for x in cases) == Counter({r: CASES for r in runs}), 'incomplete executions')
    require(actual == Counter((*x.split('|'), k) for x in cases for k in range(len(indices))), 'result set differs')
    require(sql(SOURCE, f"SELECT count(*) FROM run_chunks WHERE run_id IN ({selected}) AND status='completed'") == str(CLIENTS), 'chunks')
    manifests = sql(SOURCE, f"""SELECT run_id,id,evaluator_manifest FROM executions
                      WHERE run_id IN ({selected})""").splitlines()
    expected = sorted((f'sentiment-{k:02}', ref('vigilo', i), FIXTURES[i]['publication_id'])
                      for k, i in enumerate(indices))
    require(len(manifests) == len(cases), 'missing execution manifest')
    for row in manifests:
        run, execution, data = row.split('|', 2)
        require(f'{run}|{execution}' in cases and
                sorted((b['id'], b['ref'], b['publication_id']) for b in json.loads(data)) == expected,
                'execution manifest attribution differs')
    return [plans, replay, workers]


def check_selectors(port):
    # A bare release exists. Invalid pins must never resolve through that release.
    pin = FIXTURES[0]['publication_id']
    for selector, reject in [(ref('vigilo', 0) + '@' + pin, False),
                             (ref('vigilo', 0) + '@v1:' + '0' * 64, True),
                             (ref('vigilo', 1) + '@' + pin, True)]:
        invoke(port, ['evaluator', selector, 'show'], reject=reject)


def export_packages(url):
    # One signed publication per command preserves the four-client workload.
    commands = []
    for i, info in enumerate(FIXTURES):
        locked = profile([i], url)
        binding = locked['case_groups'][0]['evaluators'][0]
        binding['ref'] += '@' + info['publication_id']
        path = OUT / f'export-{i}'
        job = invoke(SOURCE, ['evaluator', 'export', '--profile', json.dumps(locked), '--to-dir', path])
        checksum = digest((path / 'inventory.json').read_bytes())
        require(job['receipt'] == {'digest': checksum}, 'incorrect export receipt')
        require((path / '000/package.tar.gz').read_bytes() == (FIXTURE / f'{i}.tar.gz').read_bytes(),
                'export changed signed archive')
        commands.append(['evaluator', 'import', '--from-dir', path, '--expected-digest', checksum])
    return commands


def offline_wave(target, indices, commands):
    register(target, 'vigilo')
    args = [commands[i] for i in indices]
    first = wave(target, 'offline', args)
    ids = verify_release(target, 'vigilo', indices, FIXTURES, KEY)
    replay = wave(target, 'offline-retry', args)
    require(ids == verify_release(target, 'vigilo', indices, FIXTURES, KEY), 'offline retry changed IDs')
    return [first, replay]


def campaign(url):
    setup_pair(SOURCE, TARGET)
    dataset = dict(dataset_id=stable('dataset'), dataset_version='1.0.0',
                   cases=[dict(id=stable(f'case-{j}'), task_type='classification', tags=['performance'],
                               input=dict(user_message=f'case {j}: good reliable input', payload='x' * 1024),
                               expected=dict(label='positive'), metadata=dict(ordinal=j)) for j in range(CASES)])
    (OUT / 'cases.json').write_text(json.dumps(dataset))
    register(SOURCE, 'vigilo')
    bad = publish('vigilo', 0)
    bad[-1] = FIXTURE / 'vigilo-1.sig'
    invoke(SOURCE, bad, reject=True)
    require(sql(SOURCE, 'SELECT count(*) FROM evaluator_package_releases') == '0', 'wrong signature admitted')
    _, ids = publication(SOURCE, TARGET, list(range(CLIENTS)))
    check_selectors(SOURCE)
    print('signed setup and negative control passed')
    transfers = export_packages(url) if MODE.startswith('offline') else None
    shapes = [('repeated', [0] * CLIENTS), ('distinct', list(range(CLIENTS)))]
    for block in range(ROUNDS + 1):
        for shape, indices in shapes:
            if transfers:
                with fresh_database(TARGET) as target:
                    setup(target)
                    results = offline_wave(target, indices, transfers)
            else:
                with fresh_database(SOURCE) as source, fresh_database(TARGET) as target:
                    setup_pair(source, target)
                    results, _ = publication(source, target, indices)
                    if MODE == 'qualify' and shape == 'repeated':
                        qualify_ownership(source, target)
                results.extend(runtime(block, shape, indices, url, ids))
            if not block:
                with (OUT / 'preflight.jsonl').open('a') as report:
                    for row in results:
                        print(json.dumps(dict(block=block, shape=shape, **row)), file=report)
            print(block, shape, [(r['phase'], r['sql']['calls'], r['objects'].get('GET', 0)) for r in results])
            if block:
                with (OUT / 'samples.jsonl').open('a') as report:
                    for row in results:
                        print(json.dumps(dict(block=block, shape=shape, **row)), file=report)
        shapes.reverse()


if __name__ == '__main__':
    require(MODE in ('timing', 'memory', 'qualify', 'offline', 'offline-memory'), 'invalid mode')
    require(ROUNDS == 0 if MODE == 'qualify' else 1 <= ROUNDS <= 25,
            'expected 0 rounds for qualification or 1..25 for measurement')
    command('b3sum', '--check', 'BLAKE3SUMS', cwd=FIXTURE)
    KEY = digest(command('openssl', 'pkey', '-pubin', '-in', FIXTURE / 'public.pem', '-outform', 'DER'))
    FIXTURES = []
    for i in range(CLIENTS):
        info = json.loads((FIXTURE / f'{i}.json').read_text())['data']
        archive = (FIXTURE / f'{i}.tar.gz').read_bytes()
        require((info['name'], info['version']) == (NAME, VERSION + str(i)), 'fixture mismatch')
        checksum = digest(archive)
        pin = publication_id(archive)
        local = json.loads(command(BINARY, '-q', 'evaluator', 'verify', FIXTURE / f'{i}.tar.gz'))['data']
        require(local['publication_id'] == pin and local['archive_blake3'] == checksum
                and local['artifact_blake3'] == info['artifact_blake3'], 'incorrect package identity')
        FIXTURES.append(dict(name=NAME, version=info['version'], artifact_blake3=info['artifact_blake3'],
                             archive=checksum, archive_size=len(archive), publication_id=pin))
    require(len({r['publication_id'] for r in FIXTURES}) == CLIENTS, 'wrong pin cardinality')
    (OUT / 'inputs.json').write_text(json.dumps(dict(rounds=ROUNDS, mode=MODE, workload="fresh-registries", fixture=FIXTURE.name, key=KEY, packages=FIXTURES,
            binary=command('b3sum', '--no-names', BINARY).decode().strip(), fixture_digest=digest((FIXTURE / 'BLAKE3SUMS').read_bytes())), indent=2))
    ThreadingHTTPServer.request_queue_size = 128
    with ThreadingHTTPServer((HOST, 0), Handler) as server:
        url = f'http://{HOST}:{server.server_port}'
        for var in ['VIGILO_S3_OWNER_ENDPOINT', 'VIGILO_S3_READ_ENDPOINT', 'VIGILO_S3_RESPONSE_ENDPOINT',
                    'VIGILO_EVALUATOR_REGISTRY_ENDPOINT']:
            ENV[var] = url
        ENV['VIGILO_SYSTEM_CONFIG'] = str(Path('System.toml').resolve())
        threading.Thread(target=server.serve_forever, daemon=True).start()
        try:
            campaign(url)
        finally:
            server.shutdown()
