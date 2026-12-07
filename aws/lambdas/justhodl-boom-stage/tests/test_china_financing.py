"""The China pair's value leg from the People's Bank's own financing tables (engine 1.9.0, 2026-12-07).

The owner, 2026-12-06: "Continue with these: What I'd add, in order" - 3. China money and credit (a repair). The
CN-broad pair had no value leg: the liquidity engine's reading of the bank's release holds no flow figure. When that
is so, the leg is China's new financing over twelve months against the twelve before, read from the published China
money reading through the shared reader. Every pinned function is as it was; the handler is the only one changed."""
from pathlib import Path
from unittest.mock import patch
import gzip
import json
import sys
import unittest

ROOT = Path(__file__).resolve().parents[4]
sys.path.insert(0, str(Path(__file__).resolve().parent))
sys.path.insert(0, str(ROOT/'aws'/'shared'))
import boom_history as h  # noqa: E402
import run_tests as T  # noqa: E402
import china_money_read  # noqa: E402

NO_FLOW = {'tsf': {'pboc_cn': {'body_head': 'a regional quarterly table', 'research_status': 'retained_legacy_extraction_unqualified'}}}


def reading(made=None, **changes):
    doc = json.loads(gzip.decompress((ROOT/'tests/fixtures/china-money.json.gz').read_bytes()))
    doc['generated_at'] = (made or T.NOW.isoformat())[:19] + 'Z'
    doc['financing'].update({'flow_12m_yoy_pct': -7.7, 'flow_12m_trn': 33.31})
    doc.update(changes)
    return doc


def run(liquidity=None, money=None, reader=china_money_read, ports=-13.5):
    mem = T.Memory()
    if liquidity is not None:
        mem.data['data/china-liquidity.json'] = json.dumps(liquidity).encode()
    if money is not None:
        mem.data['data/china-money.json'] = json.dumps(money).encode()
    if ports is not None:
        mem.data['data/portwatch.json'] = json.dumps({'exporters': [{'country': 'China', 'avg_vs_baseline_pct': ports, 'avg_z': -0.56, 'n_ports': 5}]}).encode()
    mod = T.native(mem)
    mod.china_money_read = reader
    with patch('urllib.request.urlopen', side_effect=AssertionError('No provider calls in fixture')):
        mod.lambda_handler()
    out = h.decode(mem.data[h.HEAD])
    return mem, out, next(p for p in out['pairs'] if p['id'] == 'CN-broad')


class ChinaFinancing(unittest.TestCase):
    def test_without_a_flow_from_the_release_the_value_leg_is_the_banks_new_financing(self):
        doc = reading()
        mem, out, cn = run(liquidity=NO_FLOW, money=doc)
        self.assertEqual(cn['value']['yoy_pct'], -7.7)
        self.assertEqual((cn['value']['flow_trn_cny'], cn['value']['period']), (33.31, doc['month']))
        self.assertEqual(cn['value']['src'], "China's new financing over 12 months against the 12 before, %s (People's Bank of China tables)" % doc['month'])
        self.assertEqual(cn['stage'], 'CONTRACTION')                             # -7.7% with gateway ports 13.5% under their baseline
        ctx = cn['context']['china_financing']
        self.assertEqual((ctx['month'], ctx['new_financing_12m_yoy_pct'], ctx['new_financing_12m_trn']), (doc['month'], -7.7, 33.31))
        self.assertEqual((ctx['financing_outstanding_yoy_pct'], ctx['m2_yoy_pct']), (doc['financing']['stock_yoy_pct'], doc['money']['m2']['yoy_pct']))
        self.assertEqual(ctx['page'], '/china-money.html')
        self.assertEqual(out['version'], '1.10.0')
        self.assertEqual(len(out['pairs']), 20)                                  # the population is as it was
        day = h.decode(mem.data[h.HISTORY])['days'][T.NOW.date().isoformat()]['CN-broad']
        self.assertEqual((day['v'], day['stage']), (-7.7, 'CONTRACTION'))        # the head and the history carry the same figure
        self.assertTrue(all(out[key] is False for key in h.FLAGS))

    def test_a_flow_figure_from_the_release_still_takes_the_leg(self):
        liquidity = {'tsf': {'pboc_cn': {'flow_trn_cny': 30.0, 'yoy_delta_trn': 3.0, 'period': '2026-08'}}}
        mem, out, cn = run(liquidity=liquidity, money=reading())
        self.assertEqual(cn['value'], {'src': 'PBoC TSF flow (credit impulse)', 'yoy_pct': 11.1, 'flow_trn_cny': 30.0, 'period': '2026-08'})
        self.assertEqual(cn['context']['china_financing']['new_financing_12m_yoy_pct'], -7.7)       # the reading is still beside it, as context

    def test_without_a_usable_reading_the_pair_stands_as_it_stood(self):
        for money, reader in ((None, china_money_read), (reading('2026-08-01T00:00:00+00:00'), china_money_read), ({'schema': 'other'}, china_money_read),
                              (reading(), None), (reading(stale=True, months_behind=5), china_money_read)):
            mem, out, cn = run(liquidity=NO_FLOW, money=money, reader=reader)
            self.assertEqual(cn['value'], {'src': 'PBoC TSF flow (credit impulse)', 'yoy_pct': None, 'flow_trn_cny': None, 'period': None})
            self.assertEqual((cn['stage'], cn['why']), ('NA', 'missing leg'))
            block = cn['context']['china_financing']
            self.assertTrue(block.get('why') or block.get('month'))
        mem, out, cn = run(liquidity=NO_FLOW, money=reading(stale=True, months_behind=5))
        self.assertEqual(cn['context']['china_financing']['months_behind'], 5)   # an old month is shown beside the pair, never used for it

    def test_a_month_without_the_twelve_month_figure_leaves_the_leg_empty(self):
        doc = reading()
        doc['financing']['flow_12m_yoy_pct'] = None
        mem, out, cn = run(liquidity=NO_FLOW, money=doc)
        self.assertIsNone(cn['value']['yoy_pct'])
        self.assertEqual(cn['stage'], 'NA')

    def test_the_reading_is_only_read_never_written_and_the_other_pairs_do_not_see_it(self):
        mem, out, cn = run(liquidity=NO_FLOW, money=reading())
        self.assertEqual(mem.public_writes, [h.HISTORY, h.HEAD])
        self.assertEqual(mem.reads.count('data/china-money.json'), 1)
        self.assertEqual([p['id'] for p in out['pairs'] if 'china_financing' in (p.get('context') or {})], ['CN-broad'])


if __name__ == '__main__':
    unittest.main()
