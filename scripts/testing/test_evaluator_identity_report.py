"""Service-free regression tests for the local signed evaluator benchmark report."""
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

from evaluator_identity_report import summarize


def waves(block, mode):
    phases = ('publish', 'retry', 'import', 'warm', 'plan', 'plan-retry', 'execute')
    if mode.startswith('offline'):
        phases = ('offline', 'offline-retry')
    for shape in ('repeated', 'distinct'):
        for phase in phases:
            objects = {}
            if phase not in ('retry', 'warm', 'offline-retry'):
                objects = {'GET': 1, 'PUT': 4, '200': 5, 'sent': 50, 'received': 100}
                if block == 0 and phase == 'plan':
                    objects['wasm_writes'] = 1 if shape == 'repeated' else 3
            yield dict(block=block, phase=phase, shape=shape, wall_ns=4_000_000,
                       latency_ns=[1_000_000, 2_000_000, 3_000_000, 4_000_000],
                       rss_kib=[16384 if 'memory' in mode else None] * 4,
                       sql=dict(calls=8, rows=4, registry=0, evicted=0), objects=objects)


class ReportTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        (self.root / 'cleanup.ok').write_text('vigilo-' + self.root.name.lower())
        self.prepare('timing')

    def prepare(self, mode):
        self.inputs = dict(mode=mode, rounds=1, workload='fresh-registries')
        self.preflight = list(waves(0, mode))
        self.samples = list(waves(1, mode))

    def report(self):
        (self.root / 'inputs.json').write_text(json.dumps(self.inputs))
        for name, rows in [('preflight', self.preflight), ('samples', self.samples)]:
            if rows is not None:
                (self.root / (name + '.jsonl')).write_text(''.join(json.dumps(r) + '\n' for r in rows))
        return list(summarize(self.root))

    def sample(self, phase):
        return next(r for r in self.samples if r['phase'] == phase)

    def reject(self):
        with self.assertRaises(ValueError):
            self.report()

    def test_all_modes_exclude_preflight(self):
        for mode in ('timing', 'memory', 'offline', 'offline-memory'):
            with self.subTest(mode=mode):
                self.prepare(mode)
                self.preflight[0]['sql']['calls'] = 99
                result = self.report()
                self.assertEqual(len(result), 4 if mode.startswith('offline') else 14)
                self.assertEqual(result[0]['clients'], 4)
                self.assertEqual(result[0]['sql'], [8, 8, 8])
                self.assertEqual(result[0]['requests'], [5, 5, 5])
                self.assertEqual(result[0]['bytes'], [150, 150, 150])
                self.assertEqual(result[0]['peak_mib'], 16 if 'memory' in mode else None)
                self.assertEqual(result[0]['p50_ms'], None if 'memory' in mode else 2)

    def test_missing_preflight(self):
        self.preflight = None
        self.reject()

    def test_incomplete_preflight(self):
        self.preflight.pop()
        self.reject()

    def test_invalid_preflight(self):
        self.preflight[0]['sql']['evicted'] = 1
        self.reject()

    def test_unknown_mode(self):
        self.inputs['mode'] = 'offline-typo'
        self.samples = list(waves(1, 'offline'))
        self.preflight = list(waves(0, 'offline'))
        self.reject()

    def test_zero_client_latency(self):
        self.samples[0]['latency_ns'][0] = 0
        self.reject()

    def test_impossible_wall_time(self):
        self.samples[0]['wall_ns'] -= 1
        self.reject()

    def test_evicted_sql(self):
        self.samples[0]['sql']['evicted'] = 1
        self.reject()

    def test_retry_traffic(self):
        for mode, phase in [('timing', 'retry'), ('memory', 'warm'), ('offline', 'offline-retry')]:
            with self.subTest(phase=phase):
                self.prepare(mode)
                self.sample(phase)['objects'] = {'GET': 1, '200': 1, 'sent': 0, 'received': 1}
                self.reject()

    def test_worker_registry_read(self):
        self.sample('execute')['sql']['registry'] = 1
        self.reject()

    def test_measured_staging(self):
        self.sample('plan')['objects']['wasm_writes'] = 1
        self.reject()

    def test_invalid_memory(self):
        self.prepare('offline-memory')
        self.samples[0]['rss_kib'][0] = 12 * 1024
        self.reject()

    def test_malformed_samples(self):
        for field, value in [('block', True), ('latency_ns', [1] * 3), ('rss_kib', [16384] * 4)]:
            with self.subTest(field=field):
                self.prepare('timing')
                self.samples[0][field] = value
                self.reject()

    def test_bad_counters(self):
        for field, key, value in [('sql', 'registry', 9), ('sql', 'calls', 0), ('sql', 'rows', False),
                                  ('objects', 'sent', -1), ('objects', '200', 4),
                                  ('objects', '500', 1), ('objects', 'PUT', 0)]:
            with self.subTest(field=field, key=key):
                self.prepare('timing')
                self.samples[0][field][key] = value
                self.reject()

    def test_wrong_project(self):
        (self.root / 'cleanup.ok').write_text('other')
        self.reject()

    def test_missing_or_duplicate_wave(self):
        self.samples.pop()
        self.reject()
        self.samples.append(self.samples[0])
        self.reject()

    def test_invalid_inputs(self):
        for key, value in [('rounds', True), ('rounds', 26), ('mode', None), ('mode', 'qualify'),
                           ('workload', 'unknown')]:
            with self.subTest(key=key, value=value):
                self.prepare('timing')
                self.inputs[key] = value
                self.reject()

    def test_missing_counters(self):
        for field, key in [('sql', 'evicted'), ('objects', 'received')]:
            with self.subTest(field=field):
                self.prepare('timing')
                del self.samples[0][field][key]
                self.reject()

    def test_wrong_preflight_block(self):
        self.preflight[-1]['block'] = 1
        self.reject()

    def test_duplicate_json_key(self):
        self.report()
        path = self.root / 'samples.jsonl'
        path.write_text(path.read_text().replace('{"block": 1', '{"block": 0, "block": 1', 1))
        with self.assertRaises(ValueError):
            list(summarize(self.root))

    def test_cli_rejects_last_wave_without_partial_output(self):
        self.samples[-1]['sql']['registry'] = 1
        self.reject()
        command = Path(__file__).with_name('evaluator_identity_report.py')
        result = subprocess.run([sys.executable, '-B', command, self.root], capture_output=True, timeout=10)
        self.assertEqual(result.returncode, 1)
        self.assertEqual(result.stdout, b'')
        self.assertIn(b'samples.jsonl line 14', result.stderr)
        self.assertNotIn(b'Traceback', result.stderr)

    def test_oversized_wave(self):
        self.samples[0]['extra'] = 'x' * 8192
        self.reject()

    def test_unrepresentable_counter(self):
        for value in (2 ** 64, 10 ** 400):
            with self.subTest(value=value):
                self.samples[0]['wall_ns'] = value
                self.reject()

    def test_bounded_metadata(self):
        self.inputs['extra'] = 'x' * 65536
        self.reject()
        self.prepare('timing')
        (self.root / 'cleanup.ok').write_text('vigilo-' + self.root.name.lower() + ' ' * 256)
        self.reject()
