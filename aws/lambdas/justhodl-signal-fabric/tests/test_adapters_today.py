"""Fabric 2.4 - three adapters read what their source publishes TODAY (2026-12-03, ops 7214 / 7215).

The fabric rolls up what the signal engines say about a ticker. Its sources had changed shape and the adapters had
not followed: insider-clusters, magic-formula and opportunities contributed nothing, so the "fabric" was in effect
one engine. The rules are unchanged (two or more insiders, top thirty, a score of sixty); only where each rule
finds its number is. What a row states stays authoritative; nothing is inferred that the document does not carry."""
from pathlib import Path
import contextlib
import io
import json
import sys
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[4]
sys.path[:0] = [str(ROOT / 'aws/shared'), str(ROOT / 'aws/shared/tests')]
from ciss_vintage_test_support import load  # noqa: E402
from fabric_numeric import stance, ordinals, digest as m_digest  # noqa: E402


class Storage:
    def __init__(self, objects):
        self.objects, self.writes = dict(objects), {}

    def get_object(self, **kw):
        raw = json.dumps(self.objects.get(kw['Key'], {})).encode('utf-8')
        return {'Body': io.BytesIO(raw), 'ContentLength': len(raw)}

    def put_object(self, **kw):
        self.writes[kw['Key']] = json.loads(kw['Body'])


def fabric(objects):
    m, db = load('justhodl-signal-fabric'), Storage(objects)
    with patch.object(m, 's3', db), contextlib.redirect_stdout(io.StringIO()):
        m.lambda_handler({}, None)
    return db.writes['data/signal-fabric.json'], db.writes['data/feature-bus.json']


PEOPLE = [{'name': 'A', 'role': 'CEO'}, {'name': 'B', 'role': 'CFO'}, {'name': 'C', 'role': 'Director'}]
TODAY = {
    'data/insider-clusters.json': {'clusters': [
        {'ticker': 'QAONLY', 'n_insiders': 3, 'insiders': PEOPLE, 'total_value': 1.0e6},
        {'ticker': 'QBONLY', 'n_insiders': 1, 'insiders': PEOPLE[:1]}], 'all_ticker_buys': [{'ticker': 'ZZZ'}]},
    'data/magic-formula.json': {'top_30': [
        {'ticker': 'QAONLY', 'magic_rank': 16, 'rank_earnings_yield': 7, 'rank_roic': 9},
        {'ticker': 'QCONLY', 'magic_rank': 41}, {'ticker': 'QDONLY', 'magic_rank': 41}],
        'all_eligible': [{'ticker': 'QEONLY', 'magic_rank': 2204}], 'bottom_30': [{'ticker': 'QFONLY', 'magic_rank': 2204}]},
    'data/opportunities.json': {'all': [
        {'ticker': 'QAONLY', 'opportunity_score': 87.7, 'verdict': 'STRONG OPPORTUNITY'},
        {'ticker': 'QBONLY', 'opportunity_score': 59.9, 'verdict': 'HOLD / NEUTRAL'},
        {'ticker': 'QGONLY', 'opportunity_score': 24.8, 'verdict': 'HIGH RISK'}], 'top_opportunities': [{'ticker': 'QAONLY', 'opportunity_score': 87.7}]},
    'data/trend-reversal.json': {'rows': [{'ticker': 'QAONLY', 'reversal_score': 30, 'direction': 'BOTTOM_FORMING'}]},
}


class Rules(unittest.TestCase):
    def test_insider_count_is_read_from_its_own_field_when_insiders_is_the_list_of_people(self):
        self.assertEqual(stance('insider-clusters', {'insiders': PEOPLE, 'n_insiders': 3}), ('insider-cluster', '3 insiders', 'UP', 0.6))
        self.assertEqual(stance('insider-clusters', {'insiders': PEOPLE, 'n_insiders': 9})[3], 1)
        self.assertIsNone(stance('insider-clusters', {'insiders': PEOPLE[:1], 'n_insiders': 1}))          # one insider is not a cluster
        self.assertIsNone(stance('insider-clusters', {'insiders': PEOPLE}))                                # a list is never counted for the document
        self.assertIsNone(stance('insider-clusters', {'insiders': PEOPLE, 'n_insiders': 2.5}))
        self.assertIsNone(stance('insider-clusters', {'insiders': PEOPLE, 'n_insiders': '3'}))
        # what a row states stays authoritative: a malformed count is not stepped over, a legacy count still reads
        self.assertIsNone(stance('insider-clusters', {'insiders': True, 'n_insiders': 9}))
        self.assertIsNone(stance('insider-clusters', {'insiders': None, 'n_insiders': 9}))
        self.assertEqual(stance('insider-clusters', {'insiders': 4})[1], '4 insiders')
        self.assertEqual(stance('insider-clusters', {'n_insiders': 2})[1], '2 insiders')

    def test_opportunity_score_is_the_score_and_an_older_field_that_is_present_still_rules(self):
        self.assertEqual(stance('opportunities', {'opportunity_score': 87.7}), ('opportunity', 'score 87.7', 'UP', 0.877))
        self.assertEqual(stance('opportunities', {'opportunity_score': 60})[3], 0.6)
        for value in (59.9, 0, -1, 100.5, '90', None, True):
            self.assertIsNone(stance('opportunities', {'opportunity_score': value}), value)
        self.assertIsNone(stance('opportunities', {'go_score': None, 'opportunity_score': 95}))
        self.assertEqual(stance('opportunities', {'score': 61, 'opportunity_score': 10})[1], 'score 61')
        self.assertIsNone(stance('opportunities', {'scores': {'value': 90}, 'verdict': 'STRONG OPPORTUNITY'}))   # words are not a score

    def test_a_position_is_taken_from_the_published_list_only_when_its_order_can_be_checked(self):
        rows = TODAY['data/magic-formula.json']['top_30']
        self.assertEqual(ordinals('magic-formula', 'top_30', rows), [1, 2, 3])                 # ties keep the list's order
        # the list is this document's ranking, yet its order cannot be checked: every position is 0 = no rank
        self.assertEqual(ordinals('magic-formula', 'top_30', rows[::-1] + rows[:1]), [0, 0, 0, 0])   # not best-first
        self.assertEqual(ordinals('magic-formula', 'top_30', rows + [{'ticker': 'X'}]), [0, 0, 0, 0])  # a row without its sum
        self.assertEqual(ordinals('magic-formula', 'top_30', rows + ['x']), [0, 0, 0, 0])
        self.assertIsNone(ordinals('magic-formula', 'top_30', []))
        self.assertIsNone(stance('magic-formula', {'magic_rank': 16}, ordinal=0))                # ... and the sum is not read as one
        for engine, key in (('magic-formula', 'all_eligible'), ('magic-formula', 'bottom_30'), ('magic-formula', 'rows'), ('opportunities', 'top_30')):
            self.assertIsNone(ordinals(engine, key, rows), (engine, key))

    def test_magic_formula_rank_is_the_row_rank_then_the_checked_position_then_the_legacy_field(self):
        self.assertEqual(stance('magic-formula', {'magic_rank': 161}, ordinal=5), ('value-rank', 'MF #5', 'UP', 0.875))
        self.assertEqual(stance('magic-formula', {'magic_rank': 221}, ordinal=30)[3], 0.3)
        self.assertIsNone(stance('magic-formula', {'magic_rank': 16}, ordinal=31))
        # a row's own rank stays authoritative, valid or not
        self.assertEqual(stance('magic-formula', {'rank': 2, 'magic_rank': 999}, ordinal=9)[1], 'MF #2')
        for bad in (0, 1.5, None, '1'):
            self.assertIsNone(stance('magic-formula', {'rank': bad, 'magic_rank': 16}, ordinal=1), bad)
        # no position stated: the legacy reading, exactly as before
        self.assertEqual(stance('magic-formula', {'magic_rank': 16})[1], 'MF #16')
        self.assertIsNone(stance('magic-formula', {'magic_rank': 161}))
        self.assertIsNone(stance('magic-formula', {'rank': None, 'magic_rank': 1}))


class Whole(unittest.TestCase):
    def test_todays_documents_put_four_engines_on_a_ticker_where_2_3_saw_one(self):
        fab, bus = fabric(TODAY)
        self.assertEqual(fab['version'], '2.4')
        self.assertEqual({k: v for k, v in fab['source_stats'].items() if v}, {'trend-reversal': 1, 'magic-formula': 3, 'opportunities': 1, 'insider-clusters': 1})
        row = next(t for t in fab['tickers'] if t['ticker'] == 'QAONLY')
        self.assertEqual([e['engine'] for e in row['engines']], ['insider-clusters', 'magic-formula', 'opportunities', 'trend-reversal'])
        self.assertEqual({e['engine']: e['value'] for e in row['engines']},
                         {'insider-clusters': '3 insiders', 'magic-formula': 'MF #1', 'opportunities': 'score 87.7', 'trend-reversal': 'BOTTOM_FORMING 30'})
        self.assertEqual((row['n_engines'], row['net_direction'], row['agreement_pct']), (4, 'UP', 100))
        self.assertEqual(sorted(t['ticker'] for t in fab['tickers']), ['QAONLY', 'QCONLY', 'QDONLY'])      # no stance, no row: one insider, 59.9, HIGH RISK
        self.assertEqual(bus['tickers']['QAONLY']['n_engines'], 4)
        self.assertEqual(bus['tickers']['QAONLY']['insider'], '3 insiders')
        # what was read, and on what basis, is on the record
        ctx = fab['source_context']
        self.assertEqual((ctx['magic-formula']['collection'], ctx['opportunities']['collection'], ctx['insider-clusters']['collection']), ('top_30', 'all', 'clusters'))
        self.assertIn('position in the published list', ctx['magic-formula']['row_rank_basis'])
        self.assertNotIn('row_rank_basis', ctx['opportunities'])
        self.assertEqual((ctx['opportunities']['selected_count'], ctx['opportunities']['candidate_count']), (3, 1))
        self.assertEqual([o['status'] for o in ctx['insider-clusters']['occurrences']], ['descriptive_candidate', 'not_selected_or_invalid_adapter'])
        # a stance names the row it was read from; the row itself is published once, whole
        for e in row['engines'] + row['all_occurrences']:
            self.assertNotIn('record', e['provenance'])
            engine, n = e['provenance']['record_at'].split('/')[1], int(e['provenance']['record_at'].rsplit('/', 1)[1])
            at = ctx[engine]['occurrences'][n]
            self.assertEqual((at['pointer'], at['evidence_id'], at['symbol']), (e['provenance']['pointer'], e['evidence_id'], 'QAONLY'))
            self.assertEqual(m_digest(at['record']), e['provenance']['parsed_record_sha256'])
        self.assertEqual(ctx['opportunities']['occurrences'][2]['record'], TODAY['data/opportunities.json']['all'][2])     # a row with no stance is whole too
        self.assertEqual(bus['tickers']['QAONLY']['research_evidence']['engines'], row['engines'])
        # still research context only
        for doc in (fab, bus):
            for flag in ('calls_eligible', 'sizing_eligible', 'forecast_qualified', 'current_vote_eligible'):
                self.assertIs(doc[flag], False)
        self.assertTrue(all(e['independence_eligible'] is False and e['calls_eligible'] is False for e in row['engines']))

    def test_a_collection_under_its_old_name_still_wins_and_an_unordered_list_ranks_nothing(self):
        both = dict(TODAY)
        both['data/opportunities.json'] = {'rows': [{'ticker': 'QHONLY', 'score': 70}], 'all': TODAY['data/opportunities.json']['all']}
        both['data/magic-formula.json'] = {'top_30': TODAY['data/magic-formula.json']['top_30'][::-1]}
        fab, _ = fabric(both)
        self.assertEqual(fab['source_context']['opportunities']['collection'], 'rows')
        self.assertIn('QHONLY', [t['ticker'] for t in fab['tickers']])
        self.assertEqual(fab['source_stats']['magic-formula'], 0)
        self.assertEqual(fab['source_context']['magic-formula']['row_rank_basis'], 'the published list is not in magic_rank order: no rank read')
        self.assertEqual(fab['source_context']['magic-formula']['selected_count'], 3)        # the rows are still all on the record

    def test_an_empty_or_absent_collection_stays_what_it_is(self):
        fab, _ = fabric({'data/trend-reversal.json': TODAY['data/trend-reversal.json'],
                         'data/magic-formula.json': {'all_eligible': [{'ticker': 'QAONLY', 'magic_rank': 16}]},
                         'data/opportunities.json': {'top_opportunities': [{'ticker': 'QAONLY', 'opportunity_score': 99}]},
                         'data/squeeze-fuel.json': {'rows': [], 'issues': [{'cusip': 'not read'}]}})
        ctx = fab['source_context']
        self.assertEqual((ctx['magic-formula']['status'], ctx['opportunities']['status']), ('collection_absent', 'collection_absent'))
        self.assertEqual((ctx['squeeze-fuel']['status'], ctx['squeeze-fuel']['selected_count']), ('received', 0))
        self.assertEqual({k: v for k, v in fab['source_stats'].items() if v}, {'trend-reversal': 1})


if __name__ == '__main__':
    unittest.main(verbosity=2)
