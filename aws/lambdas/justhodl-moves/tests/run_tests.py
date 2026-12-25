"""justhodl-moves: the one rule, on made-up series whose answer is known. No network."""
import random
import sys
import unittest
from datetime import date, timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "source"))
import lambda_function as F  # noqa: E402
import mv_core as C  # noqa: E402
import mv_list as L  # noqa: E402
import mv_money as Y  # noqa: E402

DAYS = [(date(2000, 1, 3) + timedelta(days=i)).isoformat() for i in range(6000)]


def walk(seed=1, n=6000, sd=1.0):
    r, v, out = random.Random(seed), 100.0, []
    for i in range(n):
        v *= 1 + r.gauss(0.02, sd) / 100
        out.append((DAYS[i], v))
    return out


class Rule(unittest.TestCase):
    def test_count_is_the_count(self):
        ch = list(enumerate([1, -2, 3, -4, 5, -6, 7, 4]))
        r = C.rarity(ch, 7)
        self.assertEqual((r["as_big"], r["last"], r["one_in"]), (2, 6, 8 / 3))
        self.assertEqual(C.rarity(ch, 5)["as_big"], 0)
        self.assertIsNone(C.rarity(list(enumerate([0, 1])), 0))

    def test_a_fall_of_twelve_per_cent_is_found_and_dated(self):
        w = walk()
        w = [(d, v * (0.88 if i >= 5998 else 1)) for i, (d, v) in enumerate(w)]
        w[3000:] = [(d, v * 0.86) for d, v in w[3000:]]
        got = C.find({"id": "a", "kind": "pct", "horizons": [(1, "day")], "bar": 500}, w, [DAYS[5990]], C.After(walk(2)))
        self.assertEqual([(m["day"], m["up"], m["last"]) for m in got], [(DAYS[5998], False, DAYS[3000])])
        self.assertAlmostEqual(got[0]["one_in"], 5999 / 2)

    def test_ordinary_days_show_nothing_most_of_the_time(self):
        spec = {"id": "a", "kind": "pct", "horizons": L.D, "bar": 150}
        n = sum(bool(C.find(spec, walk(s, 3000), [DAYS[2999]], None)) for s in range(200))
        self.assertLess(n, 8)

    def test_several_spans_pay_for_looking_more_often(self):
        w = walk(3)
        one = C.find({"id": "a", "kind": "pct", "horizons": [(1, "day")], "bar": 1}, w, [DAYS[5999]], None)[0]
        three = C.find({"id": "a", "kind": "pct", "horizons": [(1, "day")] * 3, "bar": 0.1}, w, [DAYS[5999]], None)[0]
        self.assertAlmostEqual(one["one_in"], three["one_in"] * 3)

    def test_events_close_together_count_once(self):
        self.assertEqual(C.apart([1, 2, 3, 30, 31, 60], 21), [1, 30, 60])


class Records(unittest.TestCase):
    def test_first_high_in_years_once(self):
        v = [100 + (i % 50) * 0.1 for i in range(3000)]
        v[500], v[2990:] = 120, [121 + i for i in range(10)]
        rows = list(zip(DAYS, v))
        got = C.records({"id": "a"}, rows, DAYS[2985], None, 252)
        self.assertEqual([(m["day"], m["up"], m["last"], m["one_in"]) for m in got], [(DAYS[2990], True, None, 2991)])
        v[500] = 125
        got = C.records({"id": "a"}, list(zip(DAYS, v)), DAYS[2985], None, 252)
        self.assertEqual([(m["day"], m["last"], m["one_in"]) for m in got], [(DAYS[2990], DAYS[500], 2490)])

    def test_a_slow_check_agrees(self):
        w = walk(12, 3000)
        v = [x[1] for x in w]
        want = []
        for up in (True, False):
            hit = [i for i in range(756, 3000) if all((v[j] < v[i] if up else v[j] > v[i]) for j in range(i - 756 + 1, i))]
            want += [w[i][0] for k, i in enumerate(hit) if not k or i - hit[k - 1] >= 63]
        self.assertEqual([m["day"] for m in C.records({"id": "a"}, w, DAYS[0], None, 252)], want)


class Afterwards(unittest.TestCase):
    def test_no_pattern_in_noise(self):
        r, w = random.Random(9), walk(4)
        a = C.After(w)
        hold = sum(bool(a.of(sorted(r.sample(DAYS[:5900], 40))).get("holds")) for _ in range(150))
        self.assertLess(hold, 6)

    def test_too_few_is_said(self):
        self.assertEqual(C.After(walk(4)).of(DAYS[100:300:50]), {"n": 4})

    def test_a_real_pattern_is_seen(self):
        w, v, out, ev = walk(5), 100.0, [], DAYS[50:5900:120]
        for i, (d, _) in enumerate(w):
            v *= 1 + (0.004 if (i - 50) % 120 in range(1, 22) and i > 50 else 0.0) + (w[i][1] / w[i - 1][1] - 1 if i else 0) * 0.4
            out.append((d, v))
        self.assertTrue(C.After(out).of(ev)["holds"])


class Whole(unittest.TestCase):
    def src(self):
        s = {"markets": {m[0]: walk(i, sd=0.8) for i, m in enumerate(L.MARKETS)}, "stocks": {}, "fred": {}, "auctions": [], "releases": [], "funds": []}
        r = random.Random(7)
        w = [(d, v, 1e6 * r.uniform(0.7, 1.4)) for d, v in walk(70, sd=1.4)]
        w[-1] = (w[-1][0], w[-2][1] * 0.8, 9e6)
        s["stocks"]["AAA"] = w
        s["fred"]["DGS10"] = [(d, 4 + 0.001 * (i % 7)) for i, d in enumerate(DAYS[:-1])] + [(DAYS[-1], 4.6)]
        rows = [{"auction_date": DAYS[i * 28], "security_type": "Note", "security_term": "10-Year", "original_security_term": "10-Year", "bid_to_cover_ratio": str(2.5 + 0.1 * r.random()), "primary_dealer_accepted": str(2e9 + 1e8 * r.random()), "comp_accepted": "3e10", "total_accepted": "3.1e10"} for i in range(200)]
        rows.append({**rows[0], "auction_date": DAYS[-2], "bid_to_cover_ratio": "2.0"})
        s["auctions"] = F.auction_measures(F.sales(rows))
        s["sales"] = F.sales(rows)
        s["releases"] = F.release_measures({"CPI": [[DAYS[i * 30], 3 + 0.1 * (i % 3), 3.1, 3] for i in range(190)] + [[DAYS[-1], 4.4, 3.1, 3]], "10-Year Note Auction": [[DAYS[i], 4, 4] for i in range(90)]})
        return s

    def test_cards(self):
        d = F.build(self.src(), log=lambda *a: None)
        by = {m["id"]: m for m in d["moves"]}
        self.assertEqual((by["stk:AAA"]["tone"], by["stk:AAA"]["span"]), (-1, "day"))
        self.assertGreater(by["vol:AAA"]["x"], 5)
        self.assertLess(by["vol:AAA"]["note"], -19)
        self.assertEqual(by["fred:DGS10"]["unit"], "bp")
        self.assertNotIn("tone", by["fred:DGS10"])
        self.assertEqual((by["auc:10-Year:btc"]["tone"], by["auc:10-Year:btc"]["note"]["got"]), (-1, 2.0))
        self.assertEqual(by["rel:CPI"]["est"], (4.4, 3.1))
        self.assertNotIn("rel:10-Year Note Auction", by)
        self.assertEqual(d["moves"], sorted(d["moves"], key=lambda m: m["day"], reverse=True))

    def test_few_cards_per_kind_and_day(self):
        s = self.src()
        for k in range(30):
            w = walk(200 + k, sd=1.2)
            w[-1] = (w[-1][0], w[-2][1] * 0.8)
            s["stocks"]["S%d" % k] = w
        d = F.build(s, log=lambda *a: None)
        self.assertEqual(sum(m["grp"] == "Stocks" and m["day"] == DAYS[-1] for m in d["moves"]), L.MOST["Stocks"])

    def test_money(self):
        m = Y.build({**self.src(), "upcoming": [], "buyers": {"fed_weekly": [{"week": "b", "bought_in_operations_bn": 2, "change_bn": 1}, {"week": "a", "bought_in_operations_bn": 3, "change_bn": 1}]}})
        a = m["auctions"]["recent"][0]
        self.assertEqual((a["t"], a["btc"], a["rank"]), ("10-Year", 2.0, 2))
        self.assertAlmostEqual(a["btc0"], 2.55, delta=0.06)
        self.assertEqual([w[0] for w in m["fed"]["weeks"]], ["a", "b"])
        self.assertEqual(len(m["auctions"]["terms"]["10-Year"]["btc"]), 60)

    def test_desk_fills_what_the_data_set_lacks(self):
        desk = {"auctions": [{"auction_date": "2026-12-08", "type": "Note", "term": "9-Year 11-Month", "original_term": "10-Year", "tips": False, "floating_rate": False, "btc": 2.64, "pd": 1.5e9, "indirect": 28.5e9, "competitive_accepted": 38.8e9, "total_accepted": 39e9, "high_yield": 4.977},
                             {"auction_date": "2026-12-23", "type": "Note", "term": "4-Year 10-Month", "original_term": "5-Year", "tips": True, "btc": 2.62}]}
        by = F.sales(F.desk_rows(desk))
        self.assertEqual(list(by), ["10-Year"])
        self.assertEqual((by["10-Year"]["2026-12-08"]["btc"], round(by["10-Year"]["2026-12-08"]["pd"])), (2.64, 4))

    def test_stale(self):
        d = [((date(2026, 11, 1) - timedelta(days=i)).isoformat(), 1) for i in range(60)][::-1]
        self.assertTrue(F.stale(d, "2026-12-24"))
        self.assertFalse(F.stale(d, "2026-11-10"))

    def test_usual_day(self):
        u = F.usual(self.src())
        self.assertEqual(u[0]["sym"], "^GSPC")
        self.assertTrue(all(0 < x["sd"] < 12 for x in u))

    def test_expiry_days(self):
        self.assertEqual([F.expiry(d) for d in ("2026-12-18", "2026-12-17", "2026-11-20", "2026-09-18")], [True, False, False, True])

    def test_money_passing_through_a_fund_is_no_move(self):
        def days(a, n):
            out, x = [], date.fromisoformat(a)
            while len(out) < n:
                if x.weekday() < 5:
                    out.append(x.isoformat())
                x += timedelta(days=1)
            return out

        def week(flows):
            return [(flows[i][0], sum(r[1] for r in flows[i - 4:i + 1])) for i in range(4, len(flows))]
        ds = days("2026-06-22", 130)
        quiet = [[d, 0.1] for d in ds]
        june = {"2026-06-23": 3, "2026-06-24": 3}
        dec = {"2026-12-17": 3, "2026-12-18": 3.2}
        roll = [[d, june.get(d, dec.get(d, 0.1))] for d in ds]           # as large every quarter's end
        self.assertIn("2026-12-18", F.passing(week(roll), roll))
        new = [[d, dec.get(d, 0.1) if d > "2026-07-10" else 0.1] for d in ds]     # never before
        self.assertNotIn("2026-12-18", F.passing(week(new), new))
        back = [[d, {"2026-10-20": -4, "2026-10-30": 5}.get(d, 0)] for d in ds]   # comes back within four weeks
        self.assertIn("2026-10-30", F.passing(week(back), back))
        self.assertNotIn("2026-10-20", F.passing(week(back), back))
        self.assertEqual(F.passing(week(quiet), quiet) & {"2026-10-20", "2026-11-20"}, set())
        self.assertEqual([F.turn(d) for d in ("2026-12-09", "2026-12-10", "2027-01-05", "2026-10-07", "2026-10-08")], [None, "2026-4", "2026-4", "2026-3", None])

    def test_the_file_is_plain_json(self):
        import json
        json.dumps(F.build(self.src(), log=lambda *a: None), allow_nan=False)


if __name__ == "__main__":
    unittest.main()
