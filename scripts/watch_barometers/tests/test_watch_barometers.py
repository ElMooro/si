"""The barometers' own tests: no look-ahead, a judge that finds a planted signal and refuses noise, and writes that stay in place."""
import json
import unittest
from pathlib import Path

import numpy as np

import breadth
import daily
import docs
import edge
import feeds
import grid as G
import model as M
import names as N
import record as R
import sizes
import stands
import store as ST

HERE = Path(__file__).resolve().parents[1]
CAT = json.loads((HERE / "catalog.json").read_text(encoding="utf-8"))
rng = np.random.default_rng(7)


def walk(n, sd=.02, drift=.001):
    return 100 * np.exp(np.cumsum(rng.normal(drift, sd, n)))


class Grid(unittest.TestCase):
    def test_a_reading_counts_only_once_it_is_out(self):
        g = G.Grid(today="2026-12-25")
        d = np.array([G.dn("%d-%02d-01" % (y, m)) for y in range(2000, 2010) for m in range(1, 13)])
        x, sp = G.onto(g, d, np.arange(len(d), dtype=float))
        self.assertTrue(28 <= sp <= 31)
        i = g.at("2005-02-21")                                  # 2005-01-01's figure is out 52 days later, on Feb 22
        self.assertEqual(x[i - 1], 59)
        self.assertEqual(x[i + 1], 60)
        self.assertTrue(np.isnan(x[-1]))                        # and a dead series does not stand for ever

    def test_z_and_rank_never_look_ahead(self):
        a = rng.normal(size=1500).astype(np.float32)
        b = a.copy()
        b[1000:] += 50
        np.testing.assert_array_equal(G.z(a[None])[0][:1000], G.z(b[None])[0][:1000])
        np.testing.assert_array_equal(M.rank(a.astype(float))[:1000], M.rank(b.astype(float))[:1000])

    def test_signs_come_from_earlier_years(self):
        g = G.Grid(start="1990-01-05", today="2026-12-25")
        Z, y = rng.normal(size=(3, g.n)), rng.normal(size=g.n)
        S = M.signs(g, Z, y)
        y2 = y.copy()
        y2[g.year >= 2010] = 9 * rng.normal(size=(g.year >= 2010).sum())
        S2 = M.signs(g, Z, y2)
        np.testing.assert_allclose(S[:, g.year <= 2010], S2[:, g.year <= 2010], atol=1e-6)
        self.assertFalse(np.allclose(S[:, g.year == 2012], S2[:, g.year == 2012]))

    def test_changes(self):
        d = np.array([G.dn("%d-%02d-01" % (y, m)) for y in range(2000, 2004) for m in range(1, 13)])
        v = np.arange(48.) + 100
        a, r = G.changed(d, v, "yoy")
        self.assertAlmostEqual(r[0], 12.0)
        self.assertEqual(G.iso(a[0]), "2001-01-01")
        self.assertAlmostEqual(G.changed(d, v, "mom")[1][0], 1.0)

    def test_spreads(self):
        e = G.parse("(FRED:A-FRED:B)/FRED:C")
        self.assertEqual(G.legs(e), ["FRED:A", "FRED:B", "FRED:C"])
        self.assertAlmostEqual(G.ev(e, lambda k: {"FRED:A": 5., "FRED:B": 2., "FRED:C": 4.}[k]), .75)
        self.assertTrue(G.is_expr("TVC:DE10Y-TVC:US10Y"))
        self.assertFalse(G.is_expr("CME_MINI:ES1!"))


class Judge(unittest.TestCase):
    """The judge on made-up markets: a gauge that knows the next quarter in both halves, one that knew it only before 2011, and noise."""

    @classmethod
    def setUpClass(cls):
        g = cls.g = G.Grid(today="2026-12-25")
        k = np.convolve(rng.normal(size=g.n + 60), np.ones(26) / 26, "same")[:g.n]
        r = rng.normal(0, .015, g.n)
        r[1:] += .06 * k[:-1]
        base = {s: np.cumsum(rng.normal(0, .02, g.n)) for s in M.SUBJECTS}
        base["spx"] = np.cumsum(r)
        cls.T, cls.rec = base, np.zeros(g.n)
        half = np.where(g.days < G.dn("2011-01-01"), k, np.convolve(rng.normal(size=g.n + 60), np.ones(26) / 26, "same")[:g.n])
        comps = {"true": {"q": k}, "half": {"q": half}, "stocks": {"q": k}}
        comps.update({"n%d" % i: {"q": np.convolve(rng.normal(size=g.n + 60), np.ones(26) / 26, "same")[:g.n]} for i in range(40)})
        cat = {l: {"k": "s" if l == "stocks" else "b", "s": "spx", "f": "s", "g": "ST" if l == "stocks" else "MX"} for l in comps}
        cls.out, cls.n = R.build(g, None, base, cls.rec, comps, cat, [])

    def test_a_planted_signal_is_found(self):
        self.assertEqual(self.out["true"]["verdict"], "before")
        self.assertIn("spx", self.out["true"]["on"])

    def test_a_signal_that_stopped_is_refused(self):
        self.assertNotEqual(self.out["half"]["verdict"], "before")

    def test_a_list_of_picked_stocks_never_counts(self):
        self.assertNotEqual(self.out["stocks"]["verdict"], "before")
        self.assertEqual(self.out["stocks"]["hind"], 1)

    def test_noise_does_not_pass(self):
        self.assertLessEqual(sum(self.out["n%d" % i]["verdict"] == "before" for i in range(40)), 1)

    def test_an_unfinished_window_is_left_out(self):
        Y = R.outcomes(self.g, self.T, self.rec)
        self.assertTrue(np.isnan(Y["spx"][0][-13:]).all() and np.isfinite(Y["spx"][0][-14]))
        self.assertTrue(np.isnan(Y["fall"][0][-26:]).all())


class Whole(unittest.TestCase):
    """The whole computation on a small made-up bank: every list gets its document and its icon row, whatever its rows hold."""

    @classmethod
    def setUpClass(cls):
        b = feeds.Bank()
        d = np.arange(G.dn("1975-01-03"), G.dn("2026-12-25"), 7)
        mth = np.array([G.dn("%d-%02d-01" % (y, m)) for y in range(1970, 2026) for m in range(1, 13)])
        for s in M.CORE:
            if s in ("FRED:USREC", "FRED:CPIAUCSL", "FRED:HOUST", "FRED:USPHCI", "FRED:PCOPPUSDM"):
                v = (np.arange(len(mth)) % 120 < 10).astype(float) if s == "FRED:USREC" else walk(len(mth), .005, .002)
                b.h[s] = mth.astype(np.int32), v
            elif s in ("FRED:DGS2", "FRED:DGS10", "FRED:BAA10Y"):
                b.h[s] = d.astype(np.int32), 5 + np.cumsum(rng.normal(0, .05, len(d)))
            else:
                b.h[s] = d.astype(np.int32), walk(len(d))
            b.m[s] = {"name": s, "p": "fred" if s.startswith("FRED:") else "vendor"}
        lists = {"1": ("Black Swan", ["TVC:DXY", "FRED:BAA10Y", "SPCFD:SPX", "NONE:X"]), "2": ("Two rows", ["FRED:DGS10-FRED:DGS2"]), "3": ("Nothing", ["NONE:Y"]),
                 "4": ("Cut", ["TVC:GOLD"] + ["NONE:%d" % i for i in range(499)])}
        cat = {k: M.guess(k, v[0], v[1], set()) for k, v in lists.items()}
        cat["1"].update(f="a", s="spx")
        cls.day = G.dn("2026-12-24")
        cls.t, cls.fz, cls.out, cls.index, cls.market, cls.fresh = daily.compute(b, lists, cat, {}, [{"kind": "top", "d": "2007-10-09", "name": "2007", "fall": -57}], cls.day, "2026-12")
        cls.again = daily.compute(b, lists, cat, json.loads(json.dumps(cls.fz)), [], cls.day, "2026-12")

    def test_every_list_has_a_place(self):
        self.assertEqual({x["id"] for x in self.index}, set(self.out))
        for x in self.index[:2]:
            self.assertIsNotNone(x["v"])
            self.assertTrue(0 <= x["v"] <= 100)
        row = {x["id"]: x for x in self.index}
        self.assertEqual(row["3"]["vd"], "blank")
        self.assertEqual(row["1"]["m"], 4)                            # a list is counted whole
        self.assertEqual(self.out["1"]["blank"], ["NONE:X"])

    def test_it_can_be_written(self):
        json.dumps([self.out, self.index, {k: v for k, v in self.market.items() if k not in ("edge", "topics", "plug", "reads")}, self.fz], allow_nan=False)

    def test_licensed_values_stay_home(self):
        for r in self.out["1"]["rows"]:
            self.assertEqual("v" in r, r["s"].startswith("FRED:"), r["s"])

    def test_the_record_stays_frozen_within_a_month(self):
        self.assertTrue(self.fresh)
        self.assertFalse(self.again[5])
        self.assertEqual(self.again[1]["lists"], json.loads(json.dumps(self.fz["lists"])))

    def test_a_few_votes_are_enough_to_read(self):
        Z = rng.normal(size=(40, 200)).astype(np.float32)
        S = np.zeros((40, 200), np.float32)
        S[0] = .5
        self.assertTrue(np.isfinite(M.composite(Z, S)[0]).all())
        self.assertTrue(np.isnan(M.composite(Z, S * 0)[0]).all())


    def test_every_row_has_its_history_and_the_list_one_call(self):
        d = self.out["1"]
        s, d0, n = d["strip"] if len(d["strip"]) == 3 else (None, *d["strip"])
        for r in d["rows"]:
            self.assertEqual(len(r["h"]), n)
            self.assertRegex(r["h"], "^[a-m.]+$")
        c = d["call"]
        self.assertIn(c["d"], (-1, 0, 1))
        self.assertLessEqual(c["up"] + c["dn"] + c["mid"], d["live"])
        for side in ("up", "down"):
            for p in c["past"][side]:
                self.assertEqual(len(p), 6)
        self.assertEqual(G.iso(d0)[:7], "1996-03")

    def test_ten_codes_for_one_thing_are_one_vote(self):
        b = feeds.Bank()
        d = np.arange(G.dn("1990-01-05"), G.dn("2026-12-25"), 7).astype(np.int32)
        for s in M.CORE + ("AMEX:EEM", "AMEX:TLT"):
            b.h[s], b.m[s] = (d, walk(len(d))), {"name": s, "p": "vendor"}
        L = {"a": ("One", ["AMEX:EEM", "AMEX:TLT"]), "b": ("Many", ["AMEX:EEM", "AMEX:TLT", "ICEUS:MME1!", "ICEUS:MMN2!"])}
        cat = {k: dict(M.guess(k, v[0], v[1], set()), k="s") for k, v in L.items()}
        _, _, out, _, market, _ = daily.compute(b, L, cat, {}, [], G.dn("2026-12-24"), "2026-12")
        self.assertEqual(out["a"]["hist"], out["b"]["hist"])
        self.assertEqual([r.get("how") for r in out["b"]["rows"]], [None, None, "fund", "fund"])
        self.assertEqual([r["p"] for r in out["b"]["rows"]][2:], [0, 0])
        self.assertEqual(market["how"]["fund"], 2)


class Stands(unittest.TestCase):
    def test_every_line_reads(self):
        T = stands.table(["FTSE:E3X10", "DJ:D067746T", "ICE:NY2LNVDA", "FTSE:UB3010.TR"])
        self.assertGreater(len(T), 1100)
        for row, (how, src) in T.items():
            self.assertIn(how, stands.HOW, row)
            L = stands.legs(src, G)
            self.assertTrue(L and row not in L, row)
            for k in L:
                self.assertRegex(k, r"^[A-Z0-9_]+:[A-Z0-9._!&]+$", row)
        self.assertEqual(T["FTSE:UB3010.TR"], ("near", "XETR:EXV1"))

    def test_a_bond_at_its_coupon_is_worth_par(self):
        self.assertAlmostEqual(float(stands.price(6.0, 10)), 100)
        self.assertAlmostEqual(float(stands.price(4.0, 10)), 116.35, 2)
        self.assertGreater(float(stands.price(-.2, 10)), 160)

    def test_a_row_with_its_own_history_keeps_it(self):
        g = G.Grid(today="2026-12-25")
        d = np.arange(1000, 20000, 7)
        S = {k: (d, np.full(len(d), v), None, k, None) for k, v in {"TVC:DXY": 100., "ICE:NYICDX": 7.}.items()}
        out, how = stands.fill(S, ["ICE:NYICDX", "ICEUS:DX1!", "ICE:MOVE"], g, G)
        self.assertEqual(set(out), {"ICEUS:DX1!"})
        self.assertEqual(how["ICEUS:DX1!"], ("same", "TVC:DXY"))


class Sizes(unittest.TestCase):
    def test_plan(self):
        p = sizes.plan(["ICE:ICE5TC", "ICE:ICE1CMTT", "ICE:ICEUS2KT", "SP:SP500AIRL", "FTSE:FN15", "ICE:ICESEMI", "SP:SP500MUP"])
        self.assertEqual(set(p), {"ICE:ICE5TC", "ICE:ICE1CMTT", "ICE:ICEUS2KT", "SP:SP500AIRL", "FTSE:FN15"})
        self.assertEqual(p["ICE:ICE1CMTT"][:5], (0, 1000, "SB", None, True))

    def test_a_company_that_fails_stays_in_until_its_last_close(self):
        days = list(range(G.dn("2020-01-01"), G.dn("2020-03-01")))
        P = np.full((3, len(days)), 10., np.float32)
        P[0, 40:] = 20                                                  # doubles in the second month
        P[1, 45:] = np.nan                                              # stops trading at 10
        P[2] = 5
        pl = sizes.plan(["ICE:ICEUS1K"])
        W = sizes.weights(pl, np.array([50., 50., np.nan]), np.array(["", "", ""]), {}, np.ones(3, bool))
        self.assertEqual(W.tolist(), [[.5, .5, 0]])
        cols, lv, L = sizes.chain(P, days, [(30, W)], pl)
        self.assertAlmostEqual(float(L[0]), 150)
        self.assertTrue(np.isfinite(lv).all())

    def test_no_company_above_a_tenth(self):
        w = sizes.capped(np.array([[60., 10, 5, 5, 4, 4, 3, 3, 2, 2, 1, 1]]))
        self.assertLessEqual(w.max(), .1001)
        self.assertAlmostEqual(w.sum(), 1)


class Catalog(unittest.TestCase):
    def test_every_list_is_sorted_once(self):
        tags = [x["t"] for x in CAT["lists"].values()]
        self.assertEqual(len(tags), len(set(tags)))
        groups = {g[0] for g in CAT["groups"]}
        for i, x in CAT["lists"].items():
            self.assertIn(x["g"], groups, i)
            self.assertIn(x["k"], "bwsp", i)
            self.assertIn(x["f"], "as", i)
            self.assertTrue(x["l"] and len(x["t"]) <= 6, i)

    def test_a_new_list_gets_a_free_sign(self):
        a = M.guess("9", "Black Swan", ["TVC:DXY"], {"BS"})
        self.assertNotEqual(a["t"], "BS")


class Feeds(unittest.TestCase):
    def test_wrong_matches_are_refused(self):
        W = feeds.ways({"map": {"ECONOMICS:GBCBBS": {"source": "WORLDBANK", "id": "GBR|FM.LBL.BMNY.CN"}, "TVC:IT05Y": {"source": "FRED", "id": "IRLTLT01ITM156N"}}})
        self.assertNotIn("FM.LBL.BMNY.CN", str(W.get("ECONOMICS:GBCBBS")))
        self.assertNotIn("IRLTLT01", str(W.get("TVC:IT05Y")))

    def test_a_ticker_is_not_a_statistic_that_shares_its_letters(self):
        self.assertTrue(feeds.stranger("AMEX:IDNA", "All Employees: Total Nonfarm in Idaho", "fred"))
        self.assertTrue(feeds.stranger("CBOE:NEAR", "Near (NEAR/USD)", "equity"))
        self.assertFalse(feeds.stranger("CBOE:AMBOR30", "30-Day Moving Average AMERIBOR Benchmark Interest Rate", "fred"))
        self.assertFalse(feeds.stranger("NASDAQ:AAPL", "Apple Inc", "tv"))

    def test_shiller_rows(self):
        R = ["Date,SP500,Dividend,Real Price,Real Dividend,Real Earnings"] + ["%d-%02d-01,100,2,150,%s,%d" % (y, m, 3 if y < 2021 else 0, 10 + y - 2018) for y in (2018, 2019, 2020, 2021) for m in range(1, 13)]
        d = feeds.shiller("\n".join(R))
        self.assertEqual(max(d["MULTPL:SP500_DIV_MONTH"][0]), "2020-12")   # a nought is a figure not out yet
        self.assertAlmostEqual(d["MULTPL:SP500_REAL_EARNINGS_GROWTH_YEAR"][0]["2019-01"], 10)
        self.assertEqual(d["MULTPL:SP500_DIV_YIELD_QUARTER"][0]["2019-Q4"], 2)

    def test_a_shorter_answer_never_replaces_a_longer_one(self):
        b = feeds.Bank()
        d = np.arange(1000, 8000, 7)
        b.h["X"], b.m["X"] = (d, np.linspace(1, 2, len(d))), {"mode": None}
        self.assertEqual(feeds.merge(b, "X", d[-100:-2], np.linspace(1.9, 2, 98), {"mode": None}), 0)
        feeds.merge(b, "X", np.append(d[-100:], 8006), np.append(b.h["X"][1][-100:], 2.01), {"mode": None})
        self.assertEqual([len(b.h["X"][0]), b.h["X"][1][-1]], [len(d) + 1, 2.01])

    def test_a_change_is_never_changed_again(self):
        b, d = feeds.Bank(), np.arange(0, 3000, 30)
        up = np.linspace(80, 120, len(d))
        for k, m, v in (("ECONOMICS:AAIPYY", {"unit": "Growth rate same period previous Yr."}, up), ("ECONOMICS:BBIRYY", {"via": "fred:CPALTT01BRM659N"}, up),
                        ("ECONOMICS:CCIPYY", {"via": "fred:JPNPRINTO01GYSAM"}, up), ("ECONOMICS:DDGDPYY", {"via": "x"}, up - 100), ("ECONOMICS:EEIPYY", {"via": "fred:INDPRO", "unit": "Index 2017=100"}, up)):
            b.h[k], b.m[k] = (d, v), dict(m, mode="yoy")
        self.assertEqual([x[2] for x in b.series().values()], [None] * 4 + ["yoy"])

    def test_a_name_that_gives_the_mismatch_away(self):
        for s, n, bad in (("ECONOMICS:GBBR", "Lending interest rate (%)", 1), ("ECONOMICS:USINBR", "Reserves of Depository Institutions: Total", 1),
                          ("ECONOMICS:DEINTR", "Interest Rates: Long-Term Government Bond Yields", 1), ("ECONOMICS:KRINBR", "Interest Rates: 3-Month", 0), ("FRED:TOTRESNS", "Reserves", 0)):
            self.assertEqual(feeds.another_thing(s, n), bool(bad), s)

    def test_the_bank_survives_a_round_trip(self):
        b, c = feeds.Bank(), feeds.Bank()
        b.h["A:B"], b.m["A:B"], b.state = (np.array([1, 8]), np.array([1., 2.])), {"name": "x"}, {"day": 3}
        c.read(b.bytes())
        self.assertEqual([list(c.h["A:B"][1]), c.m, c.state], [[1., 2.], b.m, b.state])


class Breadth(unittest.TestCase):
    def test_against_a_plain_count(self):
        n, T = 160, 420
        C = walk(n * T, .03, 0).reshape(n, T).astype(np.float32) / 5 + 3
        C[rng.random((n, T)) < .002] = np.nan
        ex, mem = np.array(["NY"] * 80 + ["NQ"] * 80), np.ones((n, T), bool)
        o = breadth.count(C, ex, mem, np.array([""] * n))
        t = T - 1
        w = C[:, t - 49:t + 1]
        ok = np.isfinite(C[:, t]) & (np.isfinite(w).sum(1) >= 49)
        self.assertAlmostEqual(o["INDEX:S5FI"][t], 100 * np.mean(C[ok, t] > np.nanmean(w[ok].astype(float), 1)), places=6)
        np.testing.assert_allclose(breadth.rolling(C[:, :], 252)[:, t], np.nanmax(C[:, t - 251:t + 1], 1))


class Yields(unittest.TestCase):
    def test_a_banked_curve_fills_a_blank_yield_and_its_closes_carry_it_on(self):
        days = [G.iso(G.dn("2020-01-03") + 7 * i) for i in range(300)]
        bank = {"world-curves-bank/v1/bundesbank.json.gz": {"v": {"D02": [[d, 2.0, "D"] for d in days], "M02": [["2019-11-30", 1.9, "E"], ["2024-01-31", 9.9, "E"]]}},
                "data/warm/official-yields/de-2y-tv.json": {"observations": [{"date": G.iso(G.dn(days[-1]) + 7), "value": 2.1}]},
                "data/warm/official-yields/de-1y-tv.json": {"observations": [{"date": days[-1], "value": 3.0}]}}
        keep, ST.get = ST.get, lambda k, *a, **kw: bank.get(k)
        try:
            b, today = feeds.Bank(), G.dn(days[-1]) + 8
            b.state["yields"] = today                           # nothing is asked outside in a test
            feeds.yields(b, ["TVC:DE02Y", "TVC:DE01Y"], today)
        finally:
            ST.get = keep
        d, v = b.h["TVC:DE02Y"]
        self.assertEqual((v[0], v[-1], v.max()), (1.9, 2.1, 2.1))   # older months in front, never on top; the newest close at the end
        self.assertNotIn("TVC:DE01Y", b.h)                          # one close is no history
        self.assertFalse([s for s, _ in feeds.due(b, ["TVC:DE02Y"], today + 60)])

    def test_an_auction_stands_until_the_next_and_closes_ask_a_blank_row_again(self):
        self.assertEqual(feeds.standing([["2020-01-01", 1.0], ["2020-01-20", 2.0]]), [("2020-01-01", 1.0), ("2020-01-08", 1.0), ("2020-01-15", 1.0), ("2020-01-20", 2.0)])
        self.assertEqual(len(feeds.standing([["2020-01-01", 1.0], ["2022-01-01", 2.0]])), 29)                     # half a year, not two
        first = G.dn("2015-01-05")
        obs = [[G.iso(first + 180 * i), 1 + i / 100] for i in range(20)]
        bank = {"data/warm/world-curves/series.json.gz": {"series": [{"id": "TW02Y", "obs": obs}, {"id": "TW3M10Y", "obs": obs}]},
                "data/warm/official-yields/ph-2y-tv.json": {"observations": [{"date": G.iso(first + i), "value": 7.0} for i in range(8)]}}
        keep, ST.get = ST.get, lambda k, *a, **kw: bank.get(k)
        try:
            b, today = feeds.Bank(), first + 180 * 19 + 1
            b.state["yields"], b.m["TVC:PH02Y"] = today, {"tried": today}
            feeds.yields(b, ["TVC:TW02Y", "TVC:PH02Y"], today)
        finally:
            ST.get = keep
        self.assertEqual((b.h["TVC:TW02Y"][1][-1], b.m["TVC:TW02Y"]["sp"]), (1.19, 7.0))
        self.assertEqual(b.m["TVC:PH02Y"], {"closes": 1})


class Lean(unittest.TestCase):
    def test_a_shared_list_leaves_aws_once_a_run(self):
        import io
        asked = []

        def get(**kw):
            asked.append(kw["Key"])
            return {"Body": io.BytesIO(b'{"map":{}}'), "ContentLength": 10, "LastModified": 1}
        read, kept = feeds.lean(get, {}), "data/symbol-map.json"
        for _ in range(500):
            o = read(Bucket="b", Key=kept)
            self.assertEqual((o["Body"].read(), o["LastModified"]), (b'{"map":{}}', 1))
        self.assertEqual(asked, [kept])
        for k in ("data/warm/tv-bars/x.json", "data/series-cache/a1/x.json"):      # a row's own history is read as before
            read(Bucket="b", Key=k), read(Bucket="b", Key=k)
        read(Bucket="b", Key=kept, Range="bytes=0-3")
        self.assertEqual(len(asked), 6)


class Store(unittest.TestCase):
    def test_it_writes_nowhere_else(self):
        for k, b, w in (("data/watch-barometers.json", ST.BUCKET, 1), ("data/watch-barometers/l/1.json", ST.BUCKET, 1), ("watch-barometers/v1/bank.npz", ST.PRIVATE, 1),
                        ("watch-barometers/v1/bank.npz", ST.BUCKET, 0), ("data/tv-watchlists.json", ST.BUCKET, 0), ("data/watch-barometers.json", ST.PRIVATE, 0)):
            self.assertEqual(bool(ST.allowed(k, b)), bool(w), k)



class Edge(unittest.TestCase):
    def test_reads_a_column_beside_its_dates_and_dated_rows(self):
        d, v = edge.pick({"weeks": ["2020-01-03", "2020-01-10"], "blocks": {"a": {"score": [1, None]}}}, "blocks.a.score")
        self.assertEqual((d.tolist(), v.tolist()), ([G.dn("2020-01-03")], [1.0]))
        self.assertEqual(edge.pick({"rows": [["2020-02", 5, 7]]}, "rows[].2")[1].tolist(), [7.0])
        self.assertEqual(edge.pick({"r": {"x": {"2020-01": 1, "2020-02": 2}}}, "r.x")[0].tolist(), [G.dn("2020-01-28"), G.dn("2020-02-28")])

    def test_only_a_score_that_helps_in_both_periods_is_told_to_an_engine(self):
        g = G.Grid(today="2026-12-26")
        z = np.random.default_rng(3)
        slow = lambda: np.convolve(z.normal(0, 1, g.n + 60), np.ones(30) / 5.5, "same")[:g.n]
        e, c, noise = slow(), slow(), slow()
        y = .4 * e + .9 * c + z.normal(0, 1, g.n)
        self.assertTrue(edge.test(g, e, c, y, 13, (-99, 99))["adds"])
        self.assertFalse(edge.test(g, e, noise, y, 13, (-99, 99))["adds"])


class Names(unittest.TestCase):
    def doc(self, rows, tv, ident=None, live=()):
        return N.library({"1": ("a", rows), "2": ("b", rows[:1])}, tv, ident or {}, feeds.Bank(), set(live), {}, "2026-12-26")

    def test_the_s_and_p_500_leads_and_every_row_says_where_its_name_is_from(self):
        d = self.doc(["ECONOMICS:DECIR", "SP:SPX", "ECONOMICS:FRMPMI", "TVC:DE10Y-TVC:US10Y", "NYSE:ZZQQX"],
                     {"ECONOMICS:DECIR": "Germany Core Inflation Rate", "SP:SPX": "S&P 500", "TVC:DE10Y": "Germany 10 Year Government Bonds Yield", "TVC:US10Y": "United States 10 Year Government Bonds Yield"}, live=["SP:SPX"])
        r = {x[0]: x for x in d["rows"]}
        self.assertEqual(d["rows"][0][0], "SP:SPX")
        self.assertEqual((r["ECONOMICS:FRMPMI"][1], r["ECONOMICS:FRMPMI"][2]), ("France Manufacturing PMI", 3))
        self.assertIn("Germany 10 Year Government Bonds Yield - United States 10 Year", r["TVC:DE10Y-TVC:US10Y"][1])
        self.assertEqual((r["NYSE:ZZQQX"][1], r["NYSE:ZZQQX"][2]), ("", -1))                     # no name: it says so, nothing is made up
        self.assertEqual((d["n"], d["named"], d["live"]), (5, 4, 1))
        self.assertEqual(d["places"][r["ECONOMICS:DECIR"][4]][1], "Germany")
        self.assertEqual(r["ECONOMICS:DECIR"][8], 2)

    def test_a_country_code_follows_tradingviews_own_rule_only_when_others_prove_it(self):
        tv = {"ECONOMICS:DEXYZ": "Germany Paper Output", "ECONOMICS:FRXYZ": "France Paper Output"}
        self.assertEqual(self.doc(["ECONOMICS:ITXYZ"], tv)["rows"][0][1:3], ["Italy Paper Output", 3])
        self.assertEqual(self.doc(["ECONOMICS:ITXYZ"], {"ECONOMICS:DEXYZ": "Germany Paper Output"})["rows"][0][1], "")

    def test_a_wrong_or_empty_name_is_refused(self):
        self.assertTrue(N.wrong("Northern Trust iBoxx 5-Year Target Duration TIPS ETF", "ICE:ICEUSM8"))
        self.assertTrue(N.wrong("GREI (AMEX)", "AMEX:GREI") and N.wrong("abc", "NYSE:ABC") and N.wrong("", "NYSE:ABC"))
        self.assertFalse(N.wrong("Northern Trust Corporation", "NASDAQ:NTRS"))

    def test_codes_in_other_databases(self):
        self.assertEqual(N.elsewhere("NYSE:BRK.B", {}, "Stock", ""), ["Yahoo BRK-B"])
        self.assertEqual(N.elsewhere("LSE:VUSA", {}, "Fund or ETF", "IE00B3XXRP09"), ["Yahoo VUSA.L", "ISIN IE00B3XXRP09"])
        self.assertEqual(N.elsewhere("ECONOMICS:DECIR", {"via": "worldbank:FP.CPI.TOTL.ZG:DE"}, "Economic figure", ""), ["World Bank FP.CPI.TOTL.ZG (DE)"])
        self.assertEqual(N.elsewhere("TVC:VIX", {"via": "TVC:VIX"}, "Index", ""), ["Yahoo ^VIX", "FRED VIXCLS"])
        self.assertEqual(N.elsewhere("TVC:US10Y", {"via": "TVC:US10Y"}, "Bond or yield", "", "FRED:DGS10"), ["FRED DGS10"])
        self.assertEqual(N.elsewhere("ECONOMICS:DEIRYY", {"via": "oecd:DF_PRICES_ALL,1.0:DEIRYY"}, "Economic figure", ""), ["OECD DF_PRICES_ALL"])
        self.assertEqual(N.elsewhere("FX:EURUSD", {}, "Currency", ""), ["Yahoo EURUSD=X"])


class Sources(unittest.TestCase):
    def test_a_matched_country_series_goes_before_the_world_banks_yearly_points(self):
        a = next(k for k, v in feeds.nations().items() if v[0].startswith("lib:ns-imf-gdp/"))
        w = feeds.ways({"map": {a: {"source": "WORLDBANK", "id": "US|X.Y"}}})
        self.assertEqual(w[a][0], feeds.nations()[a][0])

    def test_japans_weekly_securities_table(self):
        line = ["2026.12.27\uff5e2027.1.2"] + ["1"] * 14
        line[feeds.JAPAN_ROWS["ECONOMICS:JPFBI"][0]] = "-13,617"
        d = feeds.japan_weeks(",".join('"%s"' % x for x in line) + "\nnotes,1,2\n")
        self.assertEqual(d["ECONOMICS:JPFBI"], [("2027-01-02", -13617e8)])


class Colors(unittest.TestCase):
    """His words, 2026-12-27: "sort tradingview by color tag and that should be the first icons in there"."""
    def test_a_color_is_read_from_tradingviews_own_flag_and_from_nothing_else(self):
        tv = {"lists": [{"id": 9, "name": "9", "color": "pink", "symbols": ["A:B", "###Part", "A:B", "C:D"]}, {"id": 1, "name": "Red list", "color": "red", "symbols": ["E:F"]},
                        {"id": 2, "name": "Green energy", "color": None, "symbols": ["G:H"]}, {"id": 3, "name": "x", "color": "teal", "symbols": ["I:J"]}]}
        self.assertEqual(daily.colors(tv), {"red": {"id": "1", "s": ["E:F"]}, "pink": {"id": "9", "s": ["A:B", "C:D"]}})
        self.assertEqual(list(daily.colors(tv)), ["red", "pink"])

    def test_the_seven_colors_have_a_place_of_their_own_at_the_front(self):
        self.assertEqual(CAT["groups"][0][0], "CO")
        self.assertEqual(sorted(x["t"] for x in CAT["lists"].values() if x["g"] == "CO"), ["BLUE", "CYAN", "GREEN", "ORNG", "PINK", "PURP"])


if __name__ == "__main__":
    unittest.main()
