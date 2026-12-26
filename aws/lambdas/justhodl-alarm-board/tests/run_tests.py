"""Tests for justhodl-alarm-board: the ranking and band arithmetic, the auction demand score, the curve turn, the four
blocks on made-up inputs shaped like the fleet's documents, and the handler end to end on an in-memory bucket.
Deployed first on 2026-12-13. Run: python run_tests.py"""
import json
import os
import random
import sys
import unittest
from datetime import date, timedelta, datetime, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "source"))
import ab_core as C  # noqa: E402
import lambda_function as L  # noqa: E402


def series(start, n, step_days, fn):
    d = date.fromisoformat(start)
    out = []
    for i in range(n):
        out.append([(d + timedelta(days=i * step_days)).isoformat(), fn(i)])
    return out


def walk(start, n, step_days, v0, sd, seed, floor=None):
    rnd = random.Random(seed)
    v, out = v0, []
    for i in range(n):
        v += rnd.gauss(0, sd)
        if floor is not None:
            v = max(floor, v)
        out.append([(date.fromisoformat(start) + timedelta(days=i * step_days)).isoformat(), v])
    return out


def lending_path():
    """Fed loans and term auction credit ($ millions, Wednesdays) shaped like the real record at the turning points."""
    loans, taf = [], []
    d = date(2002, 12, 18)
    marks = [("2002-12-18", 60), ("2007-08-01", 60), ("2007-09-12", 7400), ("2007-12-12", 4000), ("2008-03-05", 3000),
             ("2008-04-02", 35000), ("2008-09-10", 30000), ("2008-10-15", 441000), ("2009-06-03", 50000), ("2010-06-02", 200),
             ("2019-08-07", 100), ("2019-10-02", 110), ("2020-03-04", 20), ("2020-04-08", 129600), ("2020-12-30", 2000),
             ("2023-02-22", 5000), ("2023-03-22", 354000), ("2023-12-27", 170000), ("2024-06-05", 120000), ("2025-04-02", 6000),
             ("2026-09-02", 6000), ("2026-10-14", 11000), ("2026-12-09", 8900)]
    tmarks = [("2007-12-19", 0), ("2007-12-26", 20000), ("2008-03-05", 60000), ("2008-10-15", 300000), ("2009-03-04", 493000),
              ("2010-04-07", 3000)]

    def interp(ms, day):
        for (a, va), (b, vb) in zip(ms, ms[1:]):
            if a <= day <= b:
                da, db = date.fromisoformat(a), date.fromisoformat(b)
                t = (date.fromisoformat(day) - da).days / max((db - da).days, 1)
                return va + (vb - va) * t
        return None

    while d <= date(2026, 12, 9):
        day = d.isoformat()
        loans.append([day, interp(marks, day)])
        t = interp(tmarks, day)
        if t is not None:
            taf.append([day, t])
        d += timedelta(days=7)
    return loans, taf


def fake_inputs(spike=False):
    days = (date(2026, 12, 11) - date(1996, 12, 31)).days
    weeks = days // 7
    f = {
        "TREAST": walk("2002-12-18", 1250, 7, 600000, 4000, 1, 1e5),
        "WALCL": walk("2002-12-18", 1250, 7, 800000, 6000, 2, 1e5),
        "WTREGEN": walk("2002-12-18", 1250, 7, 100000, 5000, 3, 1e3),
        "RRPONTSYD": walk("2003-01-02", 8000, 1, 100, 5, 4, 0),
        "WRESBAL": walk("2003-01-01", 1250, 7, 400000, 6000, 5, 1e4),
        "VIXCLS": walk("1990-01-02", 13500, 1, 18, 0.6, 6, 9),
        "BAMLH0A0HYM2": walk("1996-12-31", days, 1, 4, 0.03, 7, 2),
        "BAMLC0A0CM": walk("1996-12-31", days, 1, 1.2, 0.01, 8, 0.4),
        "NFCI": walk("1971-01-08", 2900, 7, 0, 0.04, 9),
        "STLFSI4": walk("1993-12-31", 1700, 7, 0, 0.08, 10),
        "T10Y3M": walk("1982-01-04", 16000, 1, 1, 0.03, 11),
        "WLCFLL": lending_path()[0],
        "TERAUCT": lending_path()[1],
    }
    if spike:
        f["BAMLH0A0HYM2"][-1][1] = 30.0
        f["VIXCLS"][-1][1] = 200.0
    hy = walk("1996-12-31", days, 1, 8, 0.03, 12, 3)
    btp = walk("1991-03-01", 9000, 1, 150, 3, 13, 0)
    gauges = [
        {"id": "hy_ytw", "short": "HY yield to worst", "unit": "%", "places": 2, "stress": "higher", "publisher": "ICE BofA", "now": {"level": "normal"},
         "dates": [r[0] for r in hy], "values": [r[1] for r in hy]},
        {"id": "ig_ytw", "short": "IG yield to worst", "unit": "%", "places": 2, "stress": "higher", "publisher": "ICE BofA", "now": {"level": "normal"},
         "dates": [r[0] for r in hy], "values": [r[1] / 2 for r in hy]},
        {"id": "ccc_ytw", "short": "CCC yield to worst", "unit": "%", "places": 2, "stress": "higher", "publisher": "ICE BofA", "now": {"level": "high"},
         "dates": [r[0] for r in hy], "values": [r[1] * 2 for r in hy]},
        {"id": "btp_bund", "short": "BTP-Bund spread", "unit": "bp", "places": 0, "stress": "higher", "publisher": "Bundesbank", "now": {"level": "high"},
         "dates": [r[0] for r in btp], "values": [r[1] for r in btp]},
        {"id": "repo_spike", "short": "Repo spike", "unit": "bp", "places": 0, "stress": "higher", "publisher": "NY Fed", "now": {"level": "normal"},
         "dates": [r[0] for r in btp], "values": [r[1] / 10 for r in btp]},
    ]
    fails = walk("2013-04-03", 700, 7, 300, 20, 14, 50)
    ciss = {"series": {}}
    for i, k in enumerate(("SOV_IT", "SOV_FR", "SOV_DE", "CISS_US")):
        w = walk("2000-01-07", 1400, 7, 0.1, 0.01, 20 + i, 0.0)
        ciss["series"][k] = {"d": [r[0] for r in w], "v": [r[1] for r in w]}
    auctions = []
    rnd = random.Random(30)
    d = date(1999, 1, 5)
    i = 0
    while d < date(2026, 12, 10):
        term = ("2-Year", "5-Year", "10-Year", "30-Year")[i % 4]
        auctions.append({"auction_date": d.isoformat(), "cusip": "X%06d" % i, "security_type": "Bond" if term == "30-Year" else "Note",
                         "original_security_term": term, "inflation_index_security": "No", "floating_rate": "No",
                         "bid_to_cover_ratio": str(2.5 + rnd.gauss(0, 0.2)), "primary_dealer_accepted": str(30 + rnd.gauss(0, 5)),
                         "direct_bidder_accepted": "15", "indirect_bidder_accepted": str(55 + rnd.gauss(0, 5)),
                         "high_yield": "4.0", "median_yield": str(4.0 - abs(rnd.gauss(0, 0.01)))})
        d += timedelta(days=7)
        i += 1
    return {
        "fred": f, "auctions": auctions,
        "auction_desk": {"alerts": {"items": [{"severity": "watch", "date": "2026-12-10", "text": "8-week bill: dealers took 51%"}]}, "auctions": []},
        "plumbing": {"gauges": gauges},
        "fails": {"treasury": {"gross": fails}, "totals": {"ftd": fails, "ftr": fails}},
        "sec_ftd": {"dates": [r[0] for r in fails], "measured": {"usd": {"x": [1.0] * len(fails)}}},
        "ciss": ciss,
        "crisis": {"score": 84, "band": "ELEVATED", "as_of": "2026-12-11"},
        "canary": {"master": {"band": "WATCH", "early_warning_0_100": 27, "n_firing": 133, "n_canaries": 268}},
        "early": {"counts": {"alert": 0, "warn": 2}, "flags": [{"level": "warn", "text": "bank failures up"}, {"level": "warn", "text": "crude exports down"}]},
    }


class Core(unittest.TestCase):
    def test_bands(self):
        self.assertEqual(C.band_of(10), "CALM")
        self.assertEqual(C.band_of(85), "WATCH")
        self.assertEqual(C.band_of(93), "ELEVATED")
        self.assertEqual(C.band_of(98), "STRESSED")
        self.assertEqual(C.band_of(99.7), "CRISIS")
        self.assertIsNone(C.band_of(None))

    def test_ranks_point_in_time(self):
        rows = series("2000-01-01", 2000, 1, lambda i: float(i))
        r = C.point_in_time_ranks(rows)
        self.assertIsNone(r[100][1])           # not three years of record yet
        self.assertAlmostEqual(r[-1][1], 100.0, places=3)   # a new high beats everything before it
        down = C.point_in_time_ranks(series("2000-01-01", 2000, 1, lambda i: -float(i)))
        self.assertAlmostEqual(down[-1][1], 0.0, places=3)

    def test_change_and_drawdown(self):
        rows = series("2020-01-01", 400, 1, lambda i: 100.0 + i)
        ch = C.change(rows, 91)
        self.assertAlmostEqual(ch[-1][1], 100.0 * (499.0 / 408.0 - 1), places=3)
        dd = C.drawdown(series("2020-01-01", 100, 1, lambda i: 100.0 if i < 50 else 80.0))
        self.assertAlmostEqual(dd[-1][1], 20.0)

    def test_measure_and_episodes(self):
        rows = series("1996-01-01", 11000, 1, lambda i: 1.0 + (5.0 if "2008-09-15" <= (date(1996, 1, 1) + timedelta(days=i)).isoformat() <= "2008-10-30" else 0.0))
        m = C.measure("x", "Test", rows, "%", "higher", 2)
        self.assertEqual(m["band"], "CALM")
        self.assertIn("lehman2008", m["episodes"])
        self.assertEqual(m["episodes"]["lehman2008"]["value"], 6.0)
        self.assertIn("Lehman 2008", m["why"])
        self.assertTrue(m["why"].endswith("."))

    def test_tenor(self):
        self.assertEqual(C.tenor_of("29-Year 11-Month"), 30)
        self.assertEqual(C.tenor_of("10-Year"), 10)
        self.assertIsNone(C.tenor_of("8-Week"))
        self.assertIsNone(C.tenor_of("4-Year"))

    def test_auction_weakness_sign(self):
        base = [{"d": "2020-01-%02d" % (i + 1), "tenor": 10, "btc": 2.5 + 0.01 * (i % 3), "pd": 30 + (i % 3), "ind": 60 - (i % 3), "spread": 0.5} for i in range(12)]
        weak = {"d": "2020-01-20", "tenor": 10, "btc": 2.0, "pd": 45, "ind": 45, "spread": 2.0}
        strong = {"d": "2020-01-21", "tenor": 10, "btc": 3.0, "pd": 20, "ind": 70, "spread": 0.0}
        s = C.auction_weakness(base + [weak])
        self.assertGreater(s[-1]["weak"], 2)
        s2 = C.auction_weakness(base + [strong])
        self.assertLess(s2[-1]["weak"], 0)

    def test_auction_rows_filters(self):
        rows = C.auction_rows([
            {"auction_date": "2020-01-02", "security_type": "Note", "original_security_term": "10-Year", "bid_to_cover_ratio": "2.4",
             "primary_dealer_accepted": "30", "direct_bidder_accepted": "10", "indirect_bidder_accepted": "60", "high_yield": "1.8", "median_yield": "1.79"},
            {"auction_date": "2020-01-02", "security_type": "Note", "original_security_term": "10-Year", "inflation_index_security": "Yes", "bid_to_cover_ratio": "2.4"},
            {"auction_date": "2020-01-02", "security_type": "Bill", "original_security_term": "4-Week", "bid_to_cover_ratio": "2.4"},
        ])
        self.assertEqual(len(rows), 1)
        self.assertAlmostEqual(rows[0]["pd"], 30.0)
        self.assertAlmostEqual(rows[0]["spread"], 1.0, places=6)

    def test_watchlist_sign(self):
        from datetime import date
        today = date.today().toordinal() - date(1970, 1, 1).toordinal()
        doc = {"fall": {"now": 91.4, "usual": .18, "lists": [["1", "CHIL", "Chile, early warning"], ["2", "KOR", "South Korea"]],
                        "fifths": [{}, {"q": [[.03, 90], [.06, 190], [.14, 210], [.2, 160], [.46, 140]]}], "hist": {"d0": today - 21, "v": [10, None, 85, 91]}}}
        x = L.watchlist_sign(doc)
        self.assertEqual((x["level"], [r[1] for r in x["_state"]]), (2, [0, 1, 2]))
        self.assertIn("Chile and South Korea lists read 91 of 100; from there a 10% S&P 500 fall followed within 26 weeks 46% of the time since 2011, against 18% usually", x["why"])
        doc["fall"]["hist"]["d0"] = today - 90
        self.assertIsNone(L.watchlist_sign(doc))
        self.assertIsNone(L.watchlist_sign({}))

    def test_reinversion(self):
        rows = series("2018-01-01", 900, 1, lambda i: -0.5 if i < 700 else 0.3)
        st = C.reinversion(rows)
        self.assertEqual(st[400][1], 0)
        self.assertGreaterEqual(st[-1][1], 1)

    def test_merge_desk(self):
        bank = [{"auction_date": "2026-10-22", "cusip": "A"}]
        desk = [{"auction_date": "2026-10-22", "cusip": "A", "type": "Note"},
                {"auction_date": "2026-12-09", "cusip": "B", "type": "Note", "term": "10-Year", "btc": 2.5, "pd": 1, "direct": 1, "indirect": 1,
                 "high_yield": 4.1, "high_minus_median_bp": 2.0, "tips": False}]
        out = L.merge_desk_auctions(bank, desk)
        self.assertEqual(len(out), 2)
        self.assertAlmostEqual(out[1]["median_yield"], 4.08)
        self.assertEqual(out[1]["inflation_index_security"], "No")


class Blocks(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.doc, cls.hist = L.build(fake_inputs(), now=datetime(2026, 12, 13, 15, tzinfo=timezone.utc))
        cls.hot, _ = L.build(fake_inputs(spike=True), now=datetime(2026, 12, 13, 15, tzinfo=timezone.utc))

    def test_four_blocks(self):
        self.assertEqual([b["id"] for b in self.doc["blocks"]], ["auctions", "liquidity", "stress", "black_swan"])
        for b in self.doc["blocks"]:
            self.assertIn(b["band"], C.BAND_NAMES)
            self.assertTrue(b["why"])
            self.assertTrue(b["measures"])
            for m in b["measures"]:
                self.assertFalse(any(k.startswith("_") for k in m))

    def test_parts(self):
        ids = {m["id"] for b in self.doc["blocks"] for m in b["measures"]}
        for want in ("auction_weakness", "fed_treasuries", "fed_balance", "net_liquidity", "reserves_drop", "hy_ytw_liq", "tsy_fails",
                     "fails_deliver", "fails_receive", "ccc_ytw", "btp_bund", "ciss_us", "vix", "nfci", "curve_turn",
                     "fed_lending_rise", "fed_lending"):
            self.assertIn(want, ids)
        stress = self.doc["blocks"][2]
        self.assertEqual(len(stress["countries"]), 4)

    def test_spike_flashes(self):
        stress = self.hot["blocks"][2]
        self.assertGreaterEqual(stress["level"], 3)
        self.assertIn("ICE BofA high yield spread", " ".join(stress["why"]))
        self.assertIn("flashing", self.hot["headline"])

    def test_black_swan_counts_fleet(self):
        bs = self.doc["blocks"][3]
        ids = {f["id"] for f in bs["fleet"]}
        self.assertEqual(ids, {"crisis_score", "canaries", "early_warning", "plumbing"})
        self.assertGreaterEqual(bs["flagged"], 3)       # crisis score, canaries, early warning
        self.assertGreaterEqual(bs["level"], 2)

    def test_history(self):
        h = self.hist
        n = len(h["weeks"])
        self.assertEqual(h["weeks"][0], "1996-01-05")
        for bid in ("auctions", "liquidity", "stress"):
            self.assertEqual(len(h["blocks"][bid]["score"]), n)
        self.assertEqual(len(h["blocks"]["black_swan"]["signs_on"]), n)
        json.dumps(self.doc, allow_nan=False)
        json.dumps(h, allow_nan=False)


class FedLending(unittest.TestCase):
    """Khalid, 2026-12-14: banks' borrowing from the Fed going exponential came with 2008 and the other crises."""
    @classmethod
    def setUpClass(cls):
        loans, taf = lending_path()
        cls.rows = C.fed_lending(loans, taf)
        cls.rise = {d: band for d, _m, _r, _l, band, _s in C.lending_rise(cls.rows)}
        cls.m = C.lending_measure(cls.rows)

    def band_near(self, day):
        return max((b for d, b in self.rise.items() if abs((date.fromisoformat(d) - date.fromisoformat(day)).days) <= 21),
                   key=C.level_of)

    def test_taf_added(self):
        got = dict(self.rows)
        self.assertGreater(got["2007-12-26"], 20)
        self.assertGreater(got["2009-03-04"], 400)

    def test_episodes(self):
        self.assertEqual(self.band_near("2007-09-05"), "WATCH")        # $0.06bn to $7.4bn: fast but small
        self.assertEqual(self.band_near("2008-01-23"), "STRESSED")     # term auction credit piles in
        self.assertEqual(self.band_near("2008-10-15"), "CRISIS")
        self.assertEqual(self.band_near("2020-04-01"), "CRISIS")
        self.assertEqual(self.band_near("2023-03-22"), "CRISIS")
        self.assertEqual(self.band_near("2019-09-18"), "CALM")         # the 2019 stress was in repo, not Fed loans

    def test_now_calm(self):
        self.assertEqual(self.m["band"], "CALM")
        self.assertLess(self.m["rank"], 85)
        self.assertIn("no exponential rise", self.m["why"])
        self.assertIn("Lehman", self.m["why"])
        self.assertIn("2019", self.m["why"])

    def test_rule_needs_size(self):
        self.assertEqual(C.lending_band(10.0, 2.0), "CALM")     # a tenfold rise from almost nothing is not a crisis
        self.assertEqual(C.lending_band(1.6, 6.0), "WATCH")
        self.assertEqual(C.lending_band(9.0, 60.0), "CRISIS")
        self.assertEqual(C.lending_band(2.5, 435.0), "CRISIS")     # Lehman on top of an already big book
        self.assertEqual(C.lending_band(1.3, 300.0), "CALM")


class Handler(unittest.TestCase):
    def test_end_to_end(self):
        inputs = fake_inputs()
        store = {}

        class Body:
            def __init__(self, b):
                self.b = b

            def read(self):
                return self.b

        class S3:
            def get_object(self, Bucket, Key):
                for name, key in L.DOCS.items():
                    if key == Key:
                        return {"Body": Body(json.dumps(inputs[name]).encode())}
                if Key == L.AUCTION_BANK:
                    return {"Body": Body(json.dumps({"rows": {str(i): r for i, r in enumerate(inputs["auctions"])}}).encode())}
                raise KeyError(Key)

            def put_object(self, Bucket, Key, Body, **kw):
                store[Key] = Body

        s3 = S3()
        got, missing = L.gather(s3, serve=lambda sid: inputs["fred"][sid] if sid in inputs["fred"] else (_ for _ in ()).throw(KeyError(sid)), log=lambda *a: None)
        self.assertEqual(missing, ["data/watch-barometers/edge.json (KeyError)", "FRED WSHOSHO (KeyError)"])
        doc, hist = L.build(got)
        self.assertEqual(len(doc["blocks"]), 4)


if __name__ == "__main__":
    unittest.main(verbosity=1)
