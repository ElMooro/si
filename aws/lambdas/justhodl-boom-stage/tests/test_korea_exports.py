"""The Korea pair's value leg when the news tape holds no first-20-days figure (engine 1.10.0, 2026-12-07).

The owner, 2026-12-07: "Korea chip pair: on the same boom-stage table, this pair has no sales reading and no stage. I
have not looked into why. Do this". The pair's value leg was one thing only: a first-20-days export figure that the
Asia leads engine picks out of news headlines. That search held nothing (67 headlines read, none matched; its kept
file empty), so the pair had no stage. When the tape holds nothing, the leg is Korea's whole-month goods exports on
the year, which the Asia leads document already carries - labelled as what it is, and left out when too old. A figure
from the tape still takes the leg. Every other pair, and every pinned function, is as it was."""
from pathlib import Path
from unittest.mock import patch
import json
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parent))
import boom_history as h  # noqa: E402
import run_tests as T  # noqa: E402

def months_back(n):
    total = T.NOW.year * 12 + T.NOW.month - 1 - n
    return '%04d-%02d' % (total // 12, total % 12 + 1)


MONTH = months_back(3)                                                           # three months back: the oldest the pair takes
SOURCE = "Korea's goods exports on the year, %s (whole month, all goods; OECD figures via FRED)" % MONTH
TAPE_SOURCE = 'asia-leads KR 1-20 flash (news-tape)'


def exports(month=MONTH, yoy=58.44, **changes):
    block = {'label': 'Korea merchandise exports (monthly, NSA)', 'source_id': 'XTEXVA01KRM667N', 'frequency': 'M', 'last_period': month + '-01',
             'last_value': 104420000000.0, 'yoy_pct': yoy, 'chg_3m_pct': 18.725, 'error': 'no observations', 'measurement_status': 'reviewed'}
    block.update(changes)
    return block


def tape(latest=None):
    return {'label': 'Korea 1-20 day exports (news-tape parse)', 'method': 'news-tape', 'latest': latest, 'validated_sample': None,
            'articles_scanned': 67, 'sources': [{'gnews': 67}, {'newsapi': 0}, {'fmp': 0}], 'error': None if latest else 'no matching flash headline on tape yet'}


def run(asia, ports=-5.1):
    mem = T.Memory()
    if asia is not None:
        mem.data['data/asia-leads.json'] = json.dumps(asia).encode()
    if ports is not None:
        mem.data['data/portwatch.json'] = json.dumps({'exporters': [{'country': 'Korea', 'avg_vs_baseline_pct': ports, 'avg_z': -0.3, 'n_ports': 4}]}).encode()
    mod = T.native(mem)
    with patch('urllib.request.urlopen', side_effect=AssertionError('No provider calls in fixture')):
        mod.lambda_handler()
    out = h.decode(mem.data[h.HEAD])
    return mem, out, next(p for p in out['pairs'] if p['id'] == 'KR-semis')


class KoreaExports(unittest.TestCase):
    def test_with_nothing_on_the_tape_the_value_leg_is_the_whole_months_exports(self):
        mem, out, kr = run({'korea_flash_tape': tape(), 'korea_exports': exports()})
        self.assertEqual(kr['value'], {'src': SOURCE, 'yoy_pct': 58.4, 'note': 'no first-20-days figure on the news tape; the whole-month figure stands in'})
        self.assertEqual((kr['stage'], kr['volume']['vs_baseline_pct']), ('EARLY_PRICE_LED', -5.1))      # +58.4% with gateway ports 5.1% under their baseline
        ctx = kr['context']['korea_exports']
        self.assertEqual((ctx['month'], ctx['months_behind'], ctx['exports_yoy_pct'], ctx['exports_usd_bn'], ctx['three_month_change_pct']), (MONTH, 3, 58.44, 104.42, 18.73))
        self.assertEqual(ctx['covers'], 'all goods exports of the whole month, not chips alone')
        self.assertIn('XTEXVA01KRM667N', ctx['source'])
        self.assertEqual(out['version'], '1.10.0')
        self.assertEqual(len(out['pairs']), 20)                                  # the population is as it was
        day = h.decode(mem.data[h.HISTORY])['days'][T.NOW.date().isoformat()]['KR-semis']
        self.assertEqual((day['v'], day['stage']), (58.4, 'EARLY_PRICE_LED'))    # the head and the history carry the same figure
        self.assertTrue(all(out[key] is False for key in h.FLAGS))

    def test_a_first_20_days_figure_on_the_tape_still_takes_the_leg(self):
        flash = {'yoy_pct': 8.2, 'semis_yoy_pct': 26.5, 'period': MONTH + '-01..20', 'headline': 'Korea exports rose 8.2 percent in the first 20 days', 'published': '2026-11-21', 'via': 'gnews'}
        mem, out, kr = run({'korea_flash_tape': tape(flash), 'korea_exports': exports()})
        self.assertEqual(kr['value'], {'src': TAPE_SOURCE, 'yoy_pct': 8.2, 'note': 'Korea exports rose 8.2 percent in the first 20 days'})
        self.assertEqual(kr['stage'], 'MIXED')                                   # +8.2% with ports 5.1% under: as the rule had it before
        self.assertEqual(kr['context']['korea_exports']['exports_yoy_pct'], 58.44)                      # the whole-month figure is still beside it, as context

    def test_a_month_too_old_or_not_there_leaves_the_pair_as_it_stood(self):
        cases = ({'korea_flash_tape': tape()},                                                           # no monthly block at all
                 {'korea_flash_tape': tape(), 'korea_exports': exports(month=months_back(4))},           # four months back
                 {'korea_flash_tape': tape(), 'korea_exports': exports(month=months_back(-1))},          # a month that has not happened
                 {'korea_flash_tape': tape(), 'korea_exports': exports(yoy=None)},
                 {'korea_flash_tape': tape(), 'korea_exports': exports(yoy=True)},
                 {'korea_flash_tape': tape(), 'korea_exports': exports(last_period=None)},
                 {'korea_flash_tape': tape(), 'korea_exports': exports(last_period='the newest')},
                 {'korea_flash_tape': tape(), 'korea_exports': 'unavailable'},
                 None)                                                                                   # no Asia leads document
        for asia in cases:
            mem, out, kr = run(asia)
            self.assertEqual(kr['value'], {'src': TAPE_SOURCE, 'yoy_pct': None, 'note': ''}, asia)
            self.assertEqual((kr['stage'], kr['why']), ('NA', 'missing leg'))
            block = kr['context']['korea_exports']
            self.assertTrue(block.get('why') or block.get('month'))
        mem, out, kr = run({'korea_flash_tape': tape(), 'korea_exports': exports(month=months_back(4))})
        self.assertEqual(kr['context']['korea_exports']['months_behind'], 4)     # an old month is shown beside the pair, never used for it

    def test_every_month_the_pair_takes_is_named_in_its_label(self):
        for back in (0, 1, 2, 3):
            mem, out, kr = run({'korea_flash_tape': tape(), 'korea_exports': exports(month=months_back(back), yoy=-12.34)}, ports=-9.0)
            self.assertEqual((kr['value']['yoy_pct'], kr['stage']), (-12.3, 'CONTRACTION'))
            self.assertIn(months_back(back), kr['value']['src'])
            self.assertEqual(kr['context']['korea_exports']['months_behind'], back)

    def test_the_document_is_only_read_and_the_other_pairs_do_not_see_it(self):
        mem, out, kr = run({'korea_flash_tape': tape(), 'korea_exports': exports()})
        self.assertEqual(mem.public_writes, [h.HISTORY, h.HEAD])
        self.assertEqual(mem.reads.count('data/asia-leads.json'), 1)
        self.assertEqual([p['id'] for p in out['pairs'] if 'korea_exports' in (p.get('context') or {})], ['KR-semis'])


if __name__ == '__main__':
    unittest.main()
