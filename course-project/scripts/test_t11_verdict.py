"""Regression checks against the archived experiment, including missing-evidence cases."""
import json
import unittest
from pathlib import Path

from t11_verdict import compare, evaluate

ARCHIVE = Path(__file__).resolve().parents[1] / 'experiments/t11/2026-12-21'


def evidence(mode):
    return json.loads((ARCHIVE / f'{mode}-evidence.json').read_text())


class T11VerdictTest(unittest.TestCase):
    def test_recorded_runs_and_comparison(self):
        for mode, verdict in [('short', 'NOT_TRIGGERED'), ('long', 'PRESENT'), ('repair', 'PROTECTED')]:
            with self.subTest(mode=mode):
                result = evaluate(evidence(mode))
                self.assertEqual(verdict, result['verdict'], result)
                self.assertEqual(result, json.loads((ARCHIVE / f'{mode}-summary.json').read_text()))
        self.assertEqual('REPAIR_SUPPORTED', compare(evidence('long'), evidence('repair')))

    def test_timeout_alone_is_not_a_terminal_failure(self):
        d = evidence('long')
        d['events'] = [e for e in d['events'] if not e.get('message', '').startswith('Failed to write message:')]
        self.assertEqual('INCONCLUSIVE', evaluate(d)['verdict'])

    def test_partial_scan_cannot_prove_loss(self):
        d = evidence('long')
        del d['final']['broker']['records'][1]
        self.assertEqual('INCONCLUSIVE', evaluate(d)['verdict'])

    def test_wrong_payment_for_one_trace(self):
        d = evidence('long')
        trace = next(o['traceId'] for o in d['orders'] if o['phase'] == 'fault')
        next(p for p in d['payments'] if p['traceId'] == trace)['transactionId'] = 'other'
        self.assertEqual('INCONCLUSIVE', evaluate(d)['verdict'])

    def test_consumer_unavailable_or_cleanup_failed(self):
        for key, value in [('group', ''), ('cleanupStatus', 'FAILED')]:
            self.assertEqual('INCONCLUSIVE', evaluate(dict(evidence('long'), **{key: value}))['verdict'])

    def test_delivery_without_ack_is_not_a_repair(self):
        d = evidence('repair')
        d['events'] = [e for e in d['events'] if not e.get('message', '').startswith('T11 acked ')]
        self.assertEqual('INCONCLUSIVE', evaluate(d)['verdict'])
        self.assertEqual('NOT_COMPARABLE', compare(evidence('long'), d))

    def test_short_challenge_is_not_a_repair_baseline(self):
        self.assertEqual('NOT_COMPARABLE', compare(evidence('short'), evidence('repair')))


if __name__ == '__main__':
    unittest.main()
