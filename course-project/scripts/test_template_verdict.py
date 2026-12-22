"""Exercise each archived oracle and counterexamples that must not count as positives."""
import unittest
from template_verdict import BATCH, evaluate, load, report


class TemplateVerdictTest(unittest.TestCase):
    def test_five_templates_and_repair(self):
        result = report()
        self.assertEqual(result, load(BATCH / 'summary.json'))
        self.assertEqual(result['T11']['comparison'], 'REPAIR_SUPPORTED')
        self.assertEqual(result['T10']['verdict'], 'PROTECTED')
        for key in ['T03', 'T12', 'T13']:
            self.assertEqual(result[key]['verdict'], 'PRESENT')

    def test_restart_does_not_establish_redelivery(self):
        d = load(BATCH / 't10.json')
        d['messages'][1]['receivedAfter'] = []
        self.assertEqual(evaluate(d)['verdict'], 'INCONCLUSIVE')

    def test_second_business_effect_overrides_guard_log(self):
        d = load(BATCH / 't10.json')
        d['messages'][3]['final'][2] = 2
        self.assertEqual(evaluate(d)['verdict'], 'PRESENT')

    def test_two_publications_are_not_one_redelivery(self):
        d = load(BATCH / 't10.json')
        d['scan'].append(d['scan'][1])
        self.assertEqual(evaluate(d)['verdict'], 'INCONCLUSIVE')

    def test_readiness_events_alone_are_insufficient(self):
        d = load(BATCH / 't12.json')
        d['events'] = [e for e in d['events'] if 'Readiness' in e['message']]
        self.assertEqual(evaluate(d)['verdict'], 'INCONCLUSIVE')

    def test_restarts_without_prolonged_outage(self):
        d = load(BATCH / 't12.json')
        for s in d['samples']:
            s['external'] = s['local']
        self.assertEqual(evaluate(d)['verdict'], 'INCONCLUSIVE')

    def test_slow_node_must_remain_ready(self):
        d = load(BATCH / 't13.json')
        d['during'][150]['ready'][0] = False
        self.assertEqual(evaluate(d)['verdict'], 'INCONCLUSIVE')

    def test_only_first_minute_slow(self):
        d = load(BATCH / 't13.json')
        for sample in d['during'][60:]:
            sample['ms'][0] = 1
        self.assertEqual(evaluate(d)['verdict'], 'INCONCLUSIVE')

    def test_wrong_trace_or_no_additional_occupancy(self):
        d = load(BATCH / 't03.json')
        row = next(r for r in d['rows'].values() if r['phase'] == 'during')
        row['calleeTrace'] = '0' * 32
        self.assertEqual(evaluate(d)['verdict'], 'INCONCLUSIVE')
        d = load(BATCH / 't03.json')
        d['occupancy']['during']['busy'] = 0
        self.assertEqual(evaluate(d)['verdict'], 'INCONCLUSIVE')

    def test_unconfirmed_cleanup_is_never_success(self):
        for key in ['t03', 't10', 't12', 't13']:
            d = load(BATCH / (key + '.json'))
            d['cleaned'] = False
            self.assertEqual(evaluate(d)['verdict'], 'INCONCLUSIVE')
