"""python3 run_tests.py - options arithmetic, funds, funding, Ether, mood and yields of justhodl-crypto-markets on small made-up inputs."""
import math
import os
import random
import sys
import unittest
from datetime import date, datetime, timedelta, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path[:0] = [os.path.join(HERE, "..", "source"), os.path.join(HERE, "..", "..", "..", "shared")]
import cm_build as B  # noqa: E402
import cm_dump as P  # noqa: E402
import cm_options as O  # noqa: E402
import crypto_study as S  # noqa: E402

DAYS = S.days_between("2015-01-01", "2026-12-30")
R = random.Random(3)


def walk(x, sd=.03):
    out = []
    for _ in DAYS:
        x *= math.exp(R.gauss(0, sd))
        out.append(x)
    return out


PX = {"BTC": walk(1000.0), "ETH": walk(100.0)}


def option(k, c, oi, iv=60.0, f=50000.0, e="29JAN27"):
    return {"instrument_name": "BTC-%s-%d-%s" % (e, k, "C" if c else "P"), "open_interest": oi, "mark_iv": iv, "underlying_price": f, "volume_usd": 10.0}


class Markets(unittest.TestCase):
    def test_dump_risk_counts_what_followed(self):
        self.assertEqual([None if v is None else round(v, 3) for v in P.lows([100.0, 90.0, 70.0, 120.0], 2)], [-.3, -.222, None, None])
        n = len(DAYS)
        m = {"mvrv": [1 + i % 7 / 7 for i in range(n)], "in": [10.0] * n, "out": [9.0] * n, "supply": [1e6] * n, "hash": [float(i + 1) for i in range(n)]}
        d = P.doc(DAYS, PX["BTC"], m, None)
        self.assertEqual((len(d["signs"]), d["window"], d["inside"]), (12, [480, 850], False))
        self.assertTrue(0 <= d["score"] <= 100 and d["on"] == sum(1 for x in d["signs"] if x["on"]))
        self.assertIn("usual %d" % d["usual"], d["line"])
        # a price that never falls has no fall after any sign
        up = P.doc(DAYS, [100.0 * 1.001 ** i for i in range(n)], m, None)
        self.assertEqual((up["score"], up["usual"]), (0, 0))

    def test_black_holds_put_call_parity(self):
        c, p = (O.black(100.0, 90.0, .5, .6, x) for x in (True, False))
        self.assertAlmostEqual(c - p, 10.0, places=6)
        self.assertEqual(O.black(100.0, 90.0, 0, .6, True), 10.0)

    def test_pain_is_where_options_pay_least(self):
        now = datetime(2026, 12, 31, tzinfo=timezone.utc)
        rs = O.parse([option(40000, False, 100), option(50000, True, 1), option(50000, False, 1), option(60000, True, 100)], now)
        self.assertEqual(O.pain(rs), 50000.0)
        x = O.book(rs, 50000.0)[0]
        self.assertAlmostEqual(x["move"], .6 * math.sqrt(x["days"] / 365) * .7979, delta=.003)   # the at-the-money rule of thumb
        self.assertAlmostEqual(x["skew"], 0.0, places=6)
        self.assertEqual(O.parse([option(40000, False, 100, e="25DEC26")], now), [])   # over

    def test_insurance_costs_more_for_a_smaller_fall(self):
        now = datetime(2026, 12, 31, tzinfo=timezone.utc)
        rs = O.parse([option(k, c, 5) for k in range(20000, 90000, 5000) for c in (True, False)], now)
        x = O.insure(rs, O.book(rs, 50000.0), 50000.0)[0]
        self.assertTrue(x["p10"] > x["p20"] > x["p30"] > 0)

    def test_funds_sum_and_streak(self):
        ds = [d for d in DAYS if d >= "2024-01-11" and date.fromisoformat(d).weekday() < 5]
        rows = [[d, 10.0, -4.0 if i % 2 else None] for i, d in enumerate(ds)]
        doc = B.funds_doc(DAYS, {"coins": {"BTC": {"funds": ["AAA", "BBB"], "rows": rows + [["2026-12-31", None, None]]}}}, {"btc_etf": {"funds": [{"etf": "AAA", "name": "A fund", "aum_usd": 5}]}}, None,
                          {"coins": {"BTC": {"price_usd": 100.0}}, "companies": {"XX": {"name": "X", "holdings": {"BTC": 10}, "value_usd": 1000, "cost_usd": 2000, "gain_pct": -50.0, "supply_pct": {"BTC": .1}}}}, None, PX)
        x = doc["coins"]["BTC"]
        self.assertEqual((x["last"], x["run"]), (ds[-1], len(ds)))
        self.assertAlmostEqual(x["all"], sum(10.0 - (4.0 if i % 2 else 0) for i in range(len(ds))), delta=.2)
        self.assertEqual(x["funds"][0]["n"], "A fund")
        self.assertEqual(doc["companies"]["under"], 1)
        self.assertEqual(doc["companies"]["rows"][0]["avg"], 200.0)

    def test_funding_weighs_by_open_bets_and_leaves_shares_out(self):
        m = [["A", "perp", "USDT", 1, 1, 3e6, 10.0], ["A", "perp", "USDC", 1, 1, 1e6, 30.0], ["B", "perp", "USDT", 1, 1, 9e6, -5.0], ["C", "spot", "USDT", 1, 1, None, None]]
        c = {"s": "BTC", "n": "Bitcoin", "oi": 3e7, "fund": 2.0, "m": m}
        d = B.funding_doc(DAYS, {"coins": [c, dict(c, s="NVDA", n="NVIDIA Tokenized Stock (Robinhood)")]}, {"BTC": {x: .0001 for x in DAYS if x > "2020-01-01"}}, PX, {})
        self.assertEqual(len(d["rows"]), 1)
        self.assertEqual(d["rows"][0]["x"], {"A": 15.0, "B": -5.0})
        self.assertEqual(d["rows"][0]["gap"], 20.0)
        self.assertAlmostEqual(d["now"]["BTC"]["v"], 10.9, delta=.1)   # 0.01% every eight hours

    def test_ether_keeps_its_own_staking_days(self):
        k = {n: [float(q)] * len(DAYS) for n, q in (("AdrActCnt", 5), ("FeeTotNtv", 2), ("SplyExNtv", 10), ("SplyCur", 100), ("CapMVRVCur", 1))}
        old = [{"date": "2025-12-01", "staked_percent": 29.0}, {"date": "2026-10-25", "staked_percent": 35.0, "entry_queue": 7}]
        d = B.ether_doc(DAYS, k, PX, None, old, [], {}, None, {"date": "2026-12-31", "own": 1, "staked_percent": 36.0}, {"2026-12-30": {"own": 1, "staked_percent": 35.9}})
        self.assertEqual(d["now"]["staked"], 36.0)
        self.assertEqual(d["now"]["staked_y"], 7.0)
        self.assertEqual(sorted(d["own"]), ["2026-12-30", "2026-12-31"])
        self.assertEqual(d["series"]["staked"]["v"][-2:], [35.9, 36.0])

    def test_odds_keep_open_questions_in_order(self):
        e = {"id": 1, "title": "What price will Bitcoin hit in 2027?", "endDate": "2028-01-01T00:00:00Z", "volume": 9, "liquidity": 9e5, "markets": [
            {"groupItemTitle": "↑ 100,000", "outcomePrices": '["0.2","0.8"]'}, {"groupItemTitle": "↓ 30,000", "outcomePrices": '["0.3","0.7"]'}, {"groupItemTitle": "↑ 70,000", "outcomePrices": '["0.5","0.5"]'}, {"groupItemTitle": "↑ 60,000", "outcomePrices": '["1","0"]', "closed": True}]}
        o = B.odds([e, dict(e), dict(e, id=2, title="Bitcoin Up or Down - 5:20PM")], "2026-12-31")
        self.assertEqual(len(o), 1)
        self.assertEqual([r[0] for r in o[0]["rows"]], ["↑ 70,000", "↑ 100,000", "↓ 30,000"])
        self.assertLess(B.order(["by March 31, 2027", .1]), B.order(["by June 30, 2027", .2]))

    def test_mood_counts_the_days_of_fear(self):
        fg = {d: 60 for d in DAYS if d >= "2018-02-01"}
        fg.update({d: 10 for d in DAYS[-9:]})
        d = B.mood_doc(DAYS, fg, {}, PX["BTC"], [], {}, "2026-12-31")
        self.assertEqual((d["now"]["fg"], d["now"]["run"], d["now"]["low"]), (10, 9, True))
        self.assertIn("9 days", d["line"])

    def test_yields_and_hacks(self):
        p = {"chain": "Ethereum", "project": "aave-v3", "symbol": "USDC", "tvlUsd": 1e8, "apy": 5.0, "apyMean30d": 4.0, "stablecoin": True, "ilRisk": "no", "exposure": "single", "count": 100}
        t = int((date(2026, 11, 1) - date(1970, 1, 1)).days) * 86400
        d = B.yields_doc([p, dict(p, project="unknown-farm", apy=50.0), dict(p, tvlUsd=1e5), dict(p, outlier=True)], [{"date": t, "name": "X", "amount": 100, "returnedFunds": 40, "classification": "Key"}, {"date": t - 86400 * 800, "name": "Y", "amount": 7}], 4.1, "2026-12-31")
        self.assertEqual((d["n"], d["avg"], d["hacks"]["year"], d["hacks"]["year_back"], d["hacks"]["count"]), (1, 4.0, 100, 40, 1))

    def test_the_days_option_trades(self):
        import cm_options as O
        now = datetime(2026, 12, 31, 14, tzinfo=timezone.utc)
        t = lambda i, d, a, p, b=None, k=0: dict({"instrument_name": i, "direction": d, "amount": a, "price": p, "index_price": 50000, "trade_id": "%s%s%s" % (i, d, k), "iv": 50, "timestamp": 1}, **({"block_trade_id": b} if b else {}))   # noqa: E731
        o = O.tape([t("BTC-8JAN27-60000-C", "buy", 100, .01, "B1"), t("BTC-8JAN27-60000-C", "buy", 100, .01, "B1", 1), t("BTC-8JAN27-40000-P", "sell", 10, .02), t("ODD", "buy", 1, 1)], 50000, now, {"2026-12-30": [1, 2, 3, 4]})
        self.assertEqual((o["n"], o["cb"], o["ps"], o["block"]), (2, 100000, 10000, 91))   # one block in two fills is one trade
        self.assertEqual((o["big"][0]["n"], o["big"][0]["days"], o["big"][0]["away"]), (200, 8, .2))
        self.assertEqual(o["keep"]["2026-12-31"], [100000, 0, 0, 10000])
        self.assertIsNone(O.tape([], 50000, now))


if __name__ == "__main__":
    unittest.main()
