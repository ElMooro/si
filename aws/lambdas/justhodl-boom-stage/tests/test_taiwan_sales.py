"""The Taiwan pair's value leg from Taiwan's monthly company sales (engine 1.8.0, 2026-12-07).

The owner, of the Taiwan monthly-sales bank: "Now add them to the corresponding engines", then "First work on this" of
the engines left alone. When the orders series has no year-on-year print, the TW-semis pair's value leg is what
Taiwan's chip companies billed last month, read from the published reading through the shared reader. Every pinned
function is as it was; the handler is the only one changed."""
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
import taiwan_read  # noqa: E402


def reading(made=None):
    doc = json.loads(gzip.decompress((ROOT/'tests/fixtures/taiwan-revenue.json.gz').read_bytes()))
    doc['generated_at'] = made or T.NOW.isoformat()
    return doc


def run(asia=None, taiwan=None, reader=taiwan_read):
    mem = T.Memory()
    if asia is not None:
        mem.data['data/asia-leads.json'] = json.dumps(asia).encode()
    if taiwan is not None:
        mem.data['data/taiwan-revenue.json'] = json.dumps(taiwan).encode()
    mod = T.native(mem)
    mod.taiwan_read = reader
    with patch('urllib.request.urlopen', side_effect=AssertionError('No provider calls in fixture')):
        mod.lambda_handler()
    out = h.decode(mem.data[h.HEAD])
    return mem, out, next(p for p in out['pairs'] if p['id'] == 'TW-semis')


class TaiwanSales(unittest.TestCase):
    def test_without_an_orders_print_the_value_leg_is_the_chip_companies_monthly_sales(self):
        doc = reading()
        book = taiwan_read.parse(doc, today=T.NOW.date())
        semis = taiwan_read.roles(book, ['Foundry', 'Chip design', 'Memory', 'Packaging and test'])
        mem, out, tw = run(asia={'taiwan_orders': {'levels_cached': 2}, 'taiwan_exports': {'yoy_pct': 7.5}}, taiwan=doc)
        self.assertEqual(tw['value']['yoy_pct'], semis['yoy'])
        self.assertIn("Taiwan chip companies' monthly sales on the year, 2026-10", tw['value']['src'])
        ctx = tw['context']['taiwan_company_sales']
        self.assertEqual((ctx['month'], ctx['chip_companies_yoy_pct'], ctx['chip_companies']), ('2026-10', semis['yoy'], semis['companies']))
        self.assertEqual(ctx['hardware_chain_yoy_pct'], doc['chain']['all']['yoy'])
        self.assertNotIn('chain', ctx['being_filed'])
        self.assertEqual(out['version'], '1.11.0')
        self.assertEqual(len(out['pairs']), 20)                                  # the population is as it was
        day = h.decode(mem.data[h.HISTORY])['days'][T.NOW.date().isoformat()]['TW-semis']
        self.assertEqual((day['v'], day['stage']), (tw['value']['yoy_pct'], tw['stage']))    # the head and the history carry the same figure
        self.assertTrue(all(out[key] is False for key in h.FLAGS))

    def test_a_true_orders_print_still_takes_the_leg(self):
        mem, out, tw = run(asia={'taiwan_orders': {'yoy_pct': 12.5}, 'taiwan_exports': {'yoy_pct': 7.5}}, taiwan=reading())
        self.assertEqual(tw['value']['yoy_pct'], 12.5)
        self.assertEqual(tw['value']['src'], 'asia-leads TW export orders (MOEA)')
        self.assertEqual(tw['context']['taiwan_company_sales']['month'], '2026-10')     # the reading is still beside it, as context

    def test_without_a_usable_reading_the_pair_stands_on_what_it_stood_on_before(self):
        asia = {'taiwan_orders': {}, 'taiwan_exports': {'yoy_pct': 7.5}}
        for taiwan, reader in ((None, taiwan_read), (reading('2026-08-01T00:00:00+00:00'), taiwan_read), ({'schema': 'other'}, taiwan_read), (reading(), None)):
            mem, out, tw = run(asia=asia, taiwan=taiwan, reader=reader)
            self.assertEqual(tw['value']['yoy_pct'], 7.5)
            self.assertTrue(tw['value']['src'].startswith('asia-leads TW goods exports yoy'))
            self.assertTrue(tw['context']['taiwan_company_sales'].get('why'))
            self.assertNotIn('chip_companies_yoy_pct', tw['context']['taiwan_company_sales'])
        mem, out, tw = run(asia={}, taiwan=None)
        self.assertIsNone(tw['value']['yoy_pct'])
        self.assertEqual(tw['stage'], 'NA')

    def test_the_reading_is_only_read_never_written_and_the_other_pairs_do_not_see_it(self):
        mem, out, tw = run(asia={'taiwan_exports': {'yoy_pct': 7.5}}, taiwan=reading())
        self.assertEqual(mem.public_writes, [h.HISTORY, h.HEAD])
        self.assertEqual(mem.reads.count('data/taiwan-revenue.json'), 1)
        self.assertEqual([p['id'] for p in out['pairs'] if 'taiwan_company_sales' in (p.get('context') or {})], ['TW-semis'])


if __name__ == '__main__':
    unittest.main()
