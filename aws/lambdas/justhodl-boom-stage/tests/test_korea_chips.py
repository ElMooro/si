"""The Korea pair's value leg from the trade ministry's own semiconductor figure (engine 1.11.0, 2026-12-07).

The owner, 2026-12-07: "Korea chip pair: on the same boom-stage table, this pair has no sales reading and no stage. I
have not looked into why. Do this". The pair is the chip pair, so its value leg is first of all Korea's exports of
semiconductors on the year, as the trade ministry releases them on the 1st of each month (justhodl-korea-trade banks
the release; the reading is built here by the bank's own code from a real release). The news tape's first-20-days
figure and the whole-month figure follow, in that order, when the bank has no current month. Every other pair, and
every pinned function, is as it was."""
from pathlib import Path
from unittest.mock import patch
import gzip
import json
import sys
import unittest

ROOT = Path(__file__).resolve().parents[4]
BANK = ROOT/'aws'/'lambdas'/'justhodl-korea-trade'
sys.path.insert(0, str(Path(__file__).resolve().parent))
sys.path.insert(0, str(ROOT/'aws'/'shared'))
sys.path.insert(0, str(BANK/'source'))
import boom_history as h  # noqa: E402
import run_tests as T  # noqa: E402
import korea_trade_read  # noqa: E402
import korea_release  # noqa: E402
import korea_trade  # noqa: E402
import test_korea_exports as whole  # noqa: E402

LINES = json.loads(gzip.decompress((BANK/'tests'/'fixtures'/'release-lines.json.gz').read_bytes()))['lines']
SOURCE = "Korea's semiconductor exports on the year, %s (trade ministry's monthly release)"


def reading(month=None, made=None, **changes):
    """The bank's reading, built by the bank from the real November 2026 release, dated as if it were `month`."""
    month = month or whole.months_back(1)
    rel = json.loads(json.dumps(korea_release.read(LINES['2026-11 page'], '2026-11')))
    rel.update(month=month, article='172476', title='the monthly release', registered=T.NOW.date().isoformat(), read_from="the release's page")
    doc = korea_trade.build({month: rel}, T.NOW.date(), (made or T.NOW.isoformat())[:19] + 'Z')
    doc.update(changes)
    return doc


def run(money=None, asia=None, reader=korea_trade_read, ports=-5.1):
    mem = T.Memory()
    if money is not None:
        mem.data['data/korea-trade.json'] = json.dumps(money).encode()
    if asia is not None:
        mem.data['data/asia-leads.json'] = json.dumps(asia).encode()
    mem.data['data/portwatch.json'] = json.dumps({'exporters': [{'country': 'Korea', 'avg_vs_baseline_pct': ports, 'avg_z': -0.3, 'n_ports': 4}]}).encode()
    mod = T.native(mem)
    mod.korea_trade_read = reader
    with patch('urllib.request.urlopen', side_effect=AssertionError('No provider calls in fixture')):
        mod.lambda_handler()
    out = h.decode(mem.data[h.HEAD])
    return mem, out, next(p for p in out['pairs'] if p['id'] == 'KR-semis')


class KoreaChips(unittest.TestCase):
    def test_the_value_leg_is_the_ministrys_semiconductor_exports(self):
        doc = reading()
        mem, out, kr = run(money=doc, asia={'korea_flash_tape': whole.tape(), 'korea_exports': whole.exports()})
        self.assertEqual(kr['value'], {'src': SOURCE % doc['month'], 'yoy_pct': 264.9, 'note': "the product's own exports as released"})
        self.assertEqual(kr['stage'], 'EARLY_PRICE_LED')                         # +264.9% with gateway ports 5.1% under their baseline
        ctx = kr['context']['korea_chips']
        self.assertEqual((ctx['month'], ctx['months_behind'], ctx['chips_exports_usd_bn'], ctx['chips_yoy_pct'], ctx['chips_share_pct']), (doc['month'], 1, 62.98, 264.9, 51.78))
        self.assertEqual((ctx['all_exports_usd_bn'], ctx['all_exports_yoy_pct'], ctx['exports_less_chips_yoy_pct']), (121.64, 100.2, 34.85))
        self.assertEqual((ctx['memory_prices']['dram']['usd'], ctx['page']), (51.0, '/korea-trade.html'))
        self.assertEqual(kr['context']['korea_exports']['exports_yoy_pct'], 58.44)                     # the whole-month figure is still beside it
        self.assertEqual((out['version'], len(out['pairs'])), ('1.11.0', 20))
        day = h.decode(mem.data[h.HISTORY])['days'][T.NOW.date().isoformat()]['KR-semis']
        self.assertEqual((day['v'], day['stage']), (264.9, 'EARLY_PRICE_LED'))
        self.assertTrue(all(out[key] is False for key in h.FLAGS))

    def test_the_ministrys_figure_leads_even_when_the_tape_has_a_first_20_days_figure(self):
        flash = {'yoy_pct': 105.4, 'period': 'x', 'headline': 'Korea exports rose 105.4 percent in the first 20 days', 'published': '2026-11-21', 'via': 'gnews'}
        mem, out, kr = run(money=reading(), asia={'korea_flash_tape': whole.tape(flash)})
        self.assertEqual((kr['value']['yoy_pct'], kr['value']['note']), (264.9, "the product's own exports as released; the news tape's first-20-days figure for all goods is 105.4%"))

    def test_without_a_current_reading_the_pair_falls_to_the_tape_then_the_whole_month(self):
        asia = {'korea_flash_tape': whole.tape(), 'korea_exports': whole.exports()}
        for money, reader in ((None, korea_trade_read), (reading(made='2026-08-01T00:00:00+00:00'), korea_trade_read), ({'schema': 'other'}, korea_trade_read),
                              (reading(), None), (reading(month=whole.months_back(4)), korea_trade_read), (reading(ok=False, why='no monthly release has been read'), korea_trade_read)):
            mem, out, kr = run(money=money, asia=asia, reader=reader)
            self.assertEqual((kr['value']['src'], kr['value']['yoy_pct'], kr['stage']), (whole.SOURCE, 58.4, 'EARLY_PRICE_LED'), money and money.get('month'))
            block = kr['context']['korea_chips']
            self.assertTrue(block.get('why') or block.get('month'))
        mem, out, kr = run(money=reading(month=whole.months_back(4)), asia=asia)
        self.assertEqual(kr['context']['korea_chips']['months_behind'], 4)       # an old month is shown beside the pair, never used for it
        flash = {'yoy_pct': 8.2, 'headline': 'first 20 days'}
        mem, out, kr = run(money=None, asia={'korea_flash_tape': whole.tape(flash), 'korea_exports': whole.exports()})
        self.assertEqual((kr['value']['src'], kr['value']['yoy_pct']), (whole.TAPE_SOURCE, 8.2))
        mem, out, kr = run(money=None, asia=None)
        self.assertEqual((kr['stage'], kr['why']), ('NA', 'missing leg'))

    def test_the_reading_is_only_read_never_written_and_the_other_pairs_do_not_see_it(self):
        mem, out, kr = run(money=reading())
        self.assertEqual(mem.public_writes, [h.HISTORY, h.HEAD])
        self.assertEqual(mem.reads.count('data/korea-trade.json'), 1)
        self.assertEqual([p['id'] for p in out['pairs'] if 'korea_chips' in (p.get('context') or {})], ['KR-semis'])


if __name__ == '__main__':
    unittest.main()
