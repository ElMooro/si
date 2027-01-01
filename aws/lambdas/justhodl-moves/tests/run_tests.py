"""justhodl-moves: the one rule, on made-up series whose answer is known. No network."""
import random
import sys
import unittest
from datetime import date, timedelta
from pathlib import Path

sys.path[:0] = [str(Path(__file__).resolve().parents[1] / "source"), str(Path(__file__).resolve().parents[3] / "shared")]
import lambda_function as F  # noqa: E402
import mv_board as B  # noqa: E402
import mv_core as C  # noqa: E402
import mv_maps as H  # noqa: E402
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


class Board(unittest.TestCase):
    @staticmethod
    def month(i):
        return f"{1995 + i // 12}-{i % 12 + 1:02d}-01"

    def test_a_year_change_uses_the_same_month(self):
        rows = [(self.month(i), 100 * 1.02 ** (i / 12)) for i in range(60) if i != 40]                # one month never came
        got = dict(B.yoy(rows))
        self.assertAlmostEqual(got[self.month(30)], 2.0, 6)
        self.assertNotIn(self.month(52), got)                                                       # nothing to hold it against
        self.assertEqual(B.back([("2024-01-01", 1), ("2025-01-01", 2), ("2026-01-01", 3)], "2026-01-01"), 2)
        self.assertIsNone(B.back([("2020-01-01", 1), ("2026-01-01", 3)], "2026-01-01"))

    def test_net_liquidity_takes_each_day_as_it_was(self):
        f = {"WALCL": [("2020-01-01", 4e6), ("2020-01-08", 5e6)], "WTREGEN": [("2020-01-01", 4e5), ("2020-01-08", 5e5)], "RRPONTSYD": [("2020-01-02", 200.0), ("2020-01-09", 900.0)]}
        self.assertEqual([(d, round(v, 3)) for d, v in B.netliq(f)], [("2020-01-01", 3.6), ("2020-01-08", 4.3)])

    def test_the_place_in_its_record(self):
        days = [(DAYS[i], float(i % 100)) for i in range(1000)] + [(DAYS[1000], 98.5)]
        b, long = B.build({"VIXCLS": days}, {}, DAYS[1000])
        r = b["rows"][0]
        self.assertEqual((r["id"], r["v"], r["rank"], r["s"]), ("vix", 98.5, 99, "d"))
        self.assertEqual(r["chg"], round(98.5 - 95, 2))
        self.assertLessEqual(len(r["sp"]), 60)
        self.assertEqual(long["series"]["vix"][0], "2000-01")
        self.assertIn("Unemployment rate", b["missing"])

    def test_months_without_a_reading_stay_empty(self):
        self.assertEqual(B.monthly([("1995-12-31", 9), ("1996-01-31", 1), ("1996-04-30", 4)]), ["1996-01", [1, None, None, 4]])
        self.assertEqual([B.end_of(m) for m in ("2026-02", "2026-12", "2028-02")], ["2026-02-28", "2026-12-31", "2028-02-29"])
        self.assertEqual(B.mmf({"cols": {"m": ["m", "all", "a_all"]}, "m": [["2026-10", 1, 7900], ["2026-11", 2, 8000]]}), [("2026-10-31", 7.9), ("2026-11-30", 8.0)])

    def test_the_crisis_score_is_held_against_its_own_kind(self):
        docs = {"crisis": {"score": 77.0, "as_of": "2020-03-13", "without_lists": {"score": 70.0}}, "crisis_history": {"weeks": ["2020-02-07", "2020-02-14", "2020-02-21", "2020-02-28", "2020-03-06"], "crisis_score": [50, 55, 60, 65, 68]}}
        r = B.build({}, docs, "2020-03-13")[0]["rows"][0]
        self.assertEqual((r["v"], r["chg"], r["sp"][-1]), (77.0, 2.0, 70.0))

    def test_market_days_of_the_next_weeks(self):
        e = [{"date": d, "kind": k, "title": "t", "sub": "s"} for d, k in (("2026-12-30", "opex_m"), ("2026-12-31", "quarter_end"), ("2027-01-29", "month_end"), ("2027-01-15", "opex_m"), ("2027-03-19", "opex_q"))]
        self.assertEqual([x[0] for x in B.dates({"events": e}, "2026-12-31")], ["2026-12-31", "2027-01-15"])

    def test_every_row_is_whole(self):
        ids = [r[0] for r in B.ROWS]
        self.assertEqual(len(ids), len(set(ids)))
        for r in B.ROWS:
            self.assertIn(r[1], B.GROUPS)
            self.assertTrue(r[10].endswith("."), r[0])
            self.assertIn(r[7], (-1, 0, 1))


class Maps(unittest.TestCase):
    def test_what_is_missing_is_left_out(self):
        self.assertEqual(H.build({})["maps"], {})
        self.assertEqual(len(H.build({})["missing"]), 6)

    def test_the_index_itself_stands_for_the_fund(self):
        fund = lambda t, d: {"t": t, "n": t, "grp": "us_sector", "d": "2026-12-30", "r": {"d": d, "w": 1, "m": 2, "q": 3, "h": 4, "y": 5}}          # noqa: E731
        risk = {"map": {"tiles": [fund("SPY", -0.89)] + [fund(s, 1.0) for s, _ in H.SECTORS]}}
        us = {"sym": "^GSPC", "name": "United States", "date": "2026-12-30", "ch": {"1D": -0.8, "1W": 0, "1M": 0, "3M": 0, "6M": 0, "1Y": 0}}
        got = H.build({"risk": risk, "world": {"markets": [us]}})["maps"]["sectors"]
        self.assertEqual(got["first"][:2] + got["first"][4:5], ["^GSPC", "S&P 500", -0.8])
        self.assertEqual(len(got["t"][0]), 4 + len(got["win"]))

    def test_company_names_without_their_legal_tail(self):
        for a, b in (("Apple Inc. Common Stock", "Apple"), ("Alphabet Inc. Class A Common Stock", "Alphabet"), ("Alcoa Corporation", "Alcoa"), ("Agilent Technologies, Inc.", "Agilent Technologies"), ("Eli Lilly and Company", "Eli Lilly"), ("The Coca-Cola Company", "Coca-Cola"), ("Johnson & Johnson", "Johnson & Johnson"), ("Berkshire Hathaway Inc.", "Berkshire Hathaway"), (None, "")):
            self.assertEqual(H.plain(a), b)

    def test_coins_pegged_to_a_dollar_are_no_market(self):
        c = [{"t": f"C{i}", "n": f"Coin {i}", "sz": 1e9 * (20 - i), "c": 1, "w": 1, "m1": 5, "m3": 5} for i in range(12)] + [{"t": "USDT", "n": "Tether", "sz": 9e11, "c": 0, "w": 0, "m1": 0, "m3": 0}, {"t": "USDX", "n": "New dollar", "sz": 9e11, "c": 0, "w": 0, "m1": 0.01, "m3": 0}]
        self.assertEqual([t[0] for t in H.coins({"tiles": c})["t"]][:2], ["C0-USD", "C1-USD"])
        self.assertEqual(len(H.coins({"tiles": c})["t"]), 12)

    def test_money_in_and_out_of_funds(self):
        l = [{"t": f"F{i}", "n": "f", "g": "Equity" if i % 2 else "Fixed Income", "sz": 1e9, "f5": i - 150} for i in range(300)]
        f = H.flows({"tiles": l, "as_of": "2026-12-30"})
        self.assertEqual((f["in"][0][:3], f["out"][0][:3]), (["F299", "f", 149], ["F0", "f", -150]))
        self.assertEqual(sum(k[1] for k in f["kinds"]), sum(x["f5"] for x in l))


class Markets(unittest.TestCase):
    """The Markets screen of the phone app (mv_assets, mv_world, mv_credit, mv_inflows)."""
    def days(self, n, step=lambda i: 0.0, start=100.0):
        from datetime import date, timedelta
        d, out, v = date(2025, 1, 1), [], start
        while len(out) < n:
            if d.weekday() < 5:
                v *= 1 + step(len(out))
                out.append([d.isoformat(), v])
            d += timedelta(days=1)
        return out

    def test_the_fall_is_counted_from_the_highest_close(self):
        import mv_assets as A
        spx = [tuple(r) for r in self.days(300, lambda i: 0.001 if i < 250 else -0.01 if i < 265 else 0.002)]
        f = A.fall(spx)
        self.assertEqual(f["high"][0], spx[249][0])
        self.assertEqual(f["low"][0], spx[264][0])
        self.assertTrue(f["on"] and f["low"][2] < -13 and f["now"][2] > f["low"][2] and len(f["worst"]) == 15)
        up = [(d, 50 + i * 0.1) for i, (d, _) in enumerate(spx)]
        x = A.during(up, f)
        self.assertTrue(x["now"] > x["low"] > 0 and x["dip"] == 0 and x["rose"] == x["of"] == 15)
        self.assertIsNone(A.during(up[260:], f))                                   # did not trade at the high: no figure, not a wrong one
        self.assertFalse(A.fall([(d, 100 + i) for i, (d, _) in enumerate(spx)])["on"])

    def test_a_currency_is_its_own_value_in_dollars(self):
        import mv_assets as A
        self.assertEqual(A.turned("USDJPY", [["2026-01-01", 200.0], ["2026-01-02", 100.0]]), [("2026-01-01", 0.005), ("2026-01-02", 0.01)])
        self.assertEqual([A.chart(s) for s in ("USDJPY", "EURUSD", "BTCUSD", "GCUSD", "SPY", "TLT")], ["JPYUSD=X", "EURUSD=X", "BTC-USD", "GC=F", "^GSPC", "TLT"])

    def test_years_leave_gaps_out(self):
        import mv_assets as A
        self.assertEqual(A.years([["1995-12", 100], ["1996-06", 90], ["1996-12", 110], ["1997-12", 121], ["1998-03", 60.5]]), [1996, [10.0, 10.0, -50.0]])
        self.assertIsNone(A.years([["2026-12", 1]]))
        self.assertEqual(A.yearly([("2016-12-30", 100.0), ("2026-12-31", 200.0)], 10), 7.18)

    def test_names_of_the_bond_indexes(self):
        import mv_credit as K
        self.assertEqual([K.name(n) for n in ("US Corporate", "BBB US Corporate", "1-3 Year US Corporate", "CCC & Lower US High Yield", "High Yield US EM Liquid Corporate Plus", "AAA-A EM Corporate Plus", "US EM Corporate Plus")], ["US investment grade", "BBB", "1 to 3 years", "CCC and lower", "Junk", "AAA to A", "In dollars"])
        self.assertEqual(K.line([["2026-10", 1], ["2026-12", 3]]), ["2026-10", [1, None, 3]])

    def test_purchases_filed_one_by_one_are_one(self):
        import mv_inflows as I
        x = I.added([{"t": "DAL", "insider": "B", "usd": 10, "txn_date": "2026-12-01"}, {"t": "KO", "insider": "C", "usd": 15, "txn_date": "2026-12-02"}, {"t": "DAL", "insider": "B", "usd": 20, "txn_date": "2026-12-05"}])
        self.assertEqual([(r["t"], r["usd"], r["txn_date"]) for r in x], [("DAL", 30, "2026-12-05"), ("KO", 15, "2026-12-02")])
        self.assertEqual(I.who("BERKSHIRE HATHAWAY INC"), "Berkshire Hathaway Inc")
        self.assertEqual(I.m(12_340_000), 12)
        self.assertEqual(I.build({})[1], None)

    def test_stocks_funds_and_economies(self):
        import mv_stocks as S
        screen = [{"symbol": "BRK-B" if i == 0 else f"S{i}", "name": "Name", "sector": "Energy", "industry": "Oil", "price": 110, "sma200": 100, "forwardPE": 10 + i if i else -3, "siShares": 5, "floatShares": 100, "upgrades30d": 3, "downgrades30d": 1, "insiderNet90dUsd": -2e6} for i in range(401)]
        tiles = [{"t": "BRK.B" if i == 0 else f"S{i}", "mc": 1e12 - i * 1e9, "c": 1.0, "m1": -2.5} for i in range(401)]
        d = S.stocks({"screen": {"stocks": screen, "generated_at": "2026-12-31T10:00:00Z"}, "stocks": {"tiles": tiles, "as_of_session": "2026-12-31"}, "sp": {"forward": {"pe_fwd": {"agg": 21.3}}}})
        r = dict(zip(d["cols"], d["rows"][0][6:]))
        self.assertEqual((d["rows"][0][0], r["fpe"], r["short"], r["votes"], r["ins"], r["line"], r["m"]), ("BRK.B", None, 5.0, 2, -2.0, 10.0, -2.5))      # a loss has no price to earnings
        self.assertEqual((d["whole"], len(d["mid"])), ({"fpe": 21.3}, len(S.COLS)))
        self.assertIsNone(S.stocks({}))
        self.assertIsNone(S.funds({}))
        self.assertIsNone(S.economies({}))
        self.assertEqual([S.middle([3, None, 1]), S.middle([1, 2]), S.middle([])], [2.0, 1.5, None])
        self.assertEqual([S.short("SPDR Gold Trust"), S.short("Vanguard S&P 500 ETF")], ["SPDR Gold", "Vanguard S&P 500"])
        self.assertEqual([S.key("Korea"), S.key("Türkiye"), S.key("Czech Republic"), S.key("Czechia")], ["south korea", "turkey", "czech republic", "czech republic"])

    def test_a_missing_document_leaves_its_part_out(self):
        import mv_assets as A
        import mv_credit as K
        import mv_world as W
        self.assertIsNone(W.build(None))
        self.assertEqual(K.build(None), (None, {}))
        self.assertIsNone(A.hide({}))
        self.assertIsNone(A.assets({}, {}))


class Yields(unittest.TestCase):
    """Khalid, 2027-01-01: "Also add us treasury auctions and us treasury yields to my app"."""
    def line(self, v, n=900, step=0.0):
        return [(d, round(v + i * step, 4)) for i, d in enumerate((date(2026, 12, 31) - timedelta(days=n - 1 - i)).isoformat() for i in range(n))]

    def test_the_newest_day_comes_from_its_own_publisher(self):
        import mv_yields as T
        days = [f"2026-12-{d:02d}" for d in range(14, 31)]
        flat = lambda v, more=None: {**{d: v for d in days}, **({"2026-12-31": more} if more else {})}          # noqa: E731
        fr = {"DGS2": list(flat(4.83).items()), "DGS10": list(flat(5.06).items()), "T10Y2Y": list(flat(0.23).items()), "T10YIE": list(flat(2.5).items()), "VIXCLS": list(flat(16.8).items()), "DGS30": []}
        got = T.fresher(fr, {"2Y": flat(4.83, 4.98), "10Y": flat(5.06, 5.21), "30Y": flat(5.4, 5.5)}, {"R10": flat(2.1, 2.2)}, list(flat(16.8, 17.694).items()))
        self.assertEqual((fr["DGS2"][-1], fr["DGS10"][-1], fr["T10Y2Y"][-1], fr["VIXCLS"][-1]), (("2026-12-31", 4.98), ("2026-12-31", 5.21), ("2026-12-31", 0.23), ("2026-12-31", 17.69)))
        self.assertEqual(fr["T10YIE"][-1], ("2026-12-30", 2.5))                                # does not agree with the one worked out (2.96): left alone
        self.assertEqual((got, fr["DGS30"]), ({"DGS2": 1, "DGS10": 1, "T10Y2Y": 1, "VIXCLS": 1}, []))
        self.assertEqual(T.fresher({"DGS10": [("2026-12-30", 5.0)]}, {}, {}), {})

    def test_the_treasurys_file_is_read_by_its_headings(self):
        import mv_yields as T
        csv = 'Date,"1 Mo","2 Yr","10 Yr"\n12/31/2026,4.37,4.98,5.21\n12/30/2026,4.33,,5.06\n'
        self.assertEqual(T.table(csv, {"2Y": "2 Yr", "10Y": "10 Yr", "7Y": "7 Yr"}), {"2Y": {"2026-12-31": 4.98}, "10Y": {"2026-12-31": 5.21, "2026-12-30": 5.06}})
        self.assertEqual(T.table("<html>busy</html>", {"2Y": "2 Yr"}), {})

    def test_moves_are_in_hundredths_against_the_day_that_stood(self):
        import mv_yields as T
        r = self.line(4.0, step=0.001)
        self.assertEqual(T.moves(r)[:3], [0, 1, 3])
        self.assertIsNone(T.moves(r)[6])                                                 # five years are not there
        self.assertIsNone(T.at([("2026-01-05", 4.0)], "2026-06-30"))                     # a reading long gone is no reading
        self.assertEqual(T.months([("1995-12-29", 1.0), ("1996-01-30", 2.0), ("1996-03-29", 3.0)]), ["1996-01", [2.0, None, 3.0]])

    def test_the_document_and_a_series_that_stopped(self):
        import mv_yields as T
        f = {m[2]: self.line(3 + i / 10) for i, m in enumerate(T.MAT)}
        f["DFII10"] = self.line(1.5)
        f["DFII30"] = self.line(2.0)[:-60]
        d = T.build(f, {"10Y": {"2026-12-31": 3.0}}, {})
        self.assertEqual([r["k"] for r in d["rows"]], [m[0] for m in T.MAT])
        self.assertEqual([r["k"] for r in d["real"] + d["hope"]], ["R10", "E10"])
        g = d["gaps"][0]
        self.assertEqual((g["v"], g["since"], g["ch"][0]), (-0.4, "2026-12-31", -80))
        self.assertEqual((d["curve"]["now"][8], d["curve"]["1M"][8]), (3.0, 3.8))
        self.assertIsNone(T.build({}, {}, {}))

    def test_bids_per_dollar_before_the_ratio_was_published(self):
        r = {"security_type": "Note", "original_security_term": "5-Year", "auction_date": "1998-02-25", "total_tendered": "32603343000", "total_accepted": "13656043000", "offering_amt": "11000000000", "bid_to_cover_ratio": "9.9", "high_yield": "5.605"}
        self.assertEqual(F.sales([r])["5-Year"]["1998-02-25"]["btc"], 2.72)
        self.assertEqual(F.sales([{**r, "auction_date": "2026-02-25"}])["5-Year"]["2026-02-25"]["btc"], 9.9)
        self.assertEqual(F.sales([{**r, "total_tendered": "null"}]), {})

    def test_sales_by_quarter(self):
        import mv_yields as T
        q = T.quarters({"1995-11-01": {"btc": 9}, "2000-01-05": {"btc": 2.0, "pd": None, "y": 6.0}, "2000-03-05": {"btc": 3.0, "pd": 40, "y": 7.0}, "2000-04-01": {"btc": 1.0}})
        self.assertEqual(q, [["2000-Q1", 2.5, 40.0, 6.5], ["2000-Q2", 1.0, None, None]])


class Rolled(unittest.TestCase):
    """What the Fed takes at auctions and what the Treasury buys back, and the gaps between bond indexes (Khalid, 2027-01-01)."""

    def test_taken_at_auctions_by_day_and_never_twice(self):
        import mv_rolled as O
        days = [(date(2024, 1, 1) + timedelta(days=i)).isoformat() for i in range(600)]
        rows = [{"auction_date": d, "security_type": "Bill", "security_term": "4-Week", "soma_accepted": "2000000000"} for d in days]
        desk = [{"auction_date": days[-1], "security_type": "Bill", "security_term": "4-Week", "soma_accepted": 3e9}, {"auction_date": days[-1], "security_type": "Note", "security_term": "10-Year", "inflation_index_security": "Yes", "soma_accepted": 1e9},
                {"auction_date": "2030-01-01", "security_type": "Bill", "security_term": "4-Week", "soma_accepted": 9e9}, {"auction_date": days[5], "security_type": "Bill", "security_term": "8-Week", "soma_accepted": None}]
        ops = [{"operation_date": "2025-01-07", "accepted": 2e9, "offered": 9e9, "maturity_bucket": "1Y to 3Y"}, {"operation_date": "2025-02-04", "accepted": 1e9}, {"operation_date": "2030-01-01", "accepted": None}]
        d = O.build(rows + desk, ops, "2026-01-01")
        self.assertEqual((d["days"][0][:2], d["days"][0][2]), ([days[-1], 4.0], [("4-Week", 3.0), ("10-Year TIPS", 1.0)]))
        self.assertEqual(sum(y[1] for y in d["years"]), 2.0 * 599 + 4.0)
        self.assertEqual((d["buyback"]["total"], d["buyback"]["n"], d["buyback"]["days"][0][:2], d["buyback"]["years"]), (3.0, 2, ["2025-02-04", 1.0], [["2025", 3.0, 2]]))
        self.assertIsNone(O.build(desk, ops))

    def test_a_gap_between_two_indexes(self):
        import mv_credit as K
        h = [[f"{y}-{m:02d}", 10 * (y - 2000) + m] for y in range(2001, 2008) for m in range(1, 13)]
        a, b = {"oas": {"date": "2007-12-28", "lvl": 200, "chg": {"m1": 10, "y1": None}}, "h": [[d, v + 100] for d, v in h]}, {"oas": {"date": "2007-12-27", "lvl": 80, "chg": {"m1": 4, "y1": 3}}, "h": h[:-1]}
        g, m = K.gap(a, b)
        self.assertEqual((g["oas"][:2], g["oas"][2 + K.SPANS.index("m1")], g["oas"][2 + K.SPANS.index("y1")], g["hi"][1], g["lo"][1], g["rank"], g["from"], len(m)), (["2007-12-27", 120], 6, None, 120, 100, 100.0, "2001", 83))
        self.assertIsNone(K.gap(a, None))
        self.assertIsNone(K.gap(a, {**b, "h": h[:20]}))


if __name__ == "__main__":
    unittest.main()
