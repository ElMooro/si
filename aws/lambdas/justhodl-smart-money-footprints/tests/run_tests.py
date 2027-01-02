"""justhodl-smart-money-footprints tests: every leg against hand-worked inputs, the footprint's weighting and bands, the
build over fake source documents (stale sources left out, a missing tape refuses to publish), the boards, the
published files and the signal picks. No network, no AWS."""
from __future__ import annotations

import io
import json
import os
import sys
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

HERE = os.path.dirname(os.path.abspath(__file__))
SRC = os.path.join(HERE, "..", "source")
sys.path[:0] = [SRC]
BEGUN, LOGGED = [], []
sys.modules["chain_guard"] = SimpleNamespace(begin=lambda event, context=None: BEGUN.append(event) or 0)
sys.modules["signals_emit"] = SimpleNamespace(log_signal=lambda table, st, t, d, w, px, **kw: LOGGED.append((st, t, d, tuple(w), px)) or True)
for name in ("boto3", "botocore", "botocore.config"):
    if name not in sys.modules:
        try:
            __import__(name)
        except ImportError:
            sys.modules[name] = SimpleNamespace(client=lambda *a, **k: None, resource=lambda *a, **k: None, Config=lambda **k: None)
BOOK = []
BORROW = {"ok": True, "rows": {}}
sys.modules["bank_enrich"] = SimpleNamespace(rows=lambda fields=None, where=None, limit=None: [dict(r) for r in BOOK])
sys.modules["borrow_read"] = SimpleNamespace(load=lambda s3: BORROW, look=lambda book, t: ({"fee": book["rows"][t][0]} if t in book.get("rows", {}) else None))

import fp_assets as A            # noqa: E402
import fp_build as B             # noqa: E402
import lambda_function as LF     # noqa: E402

LF.MIN_STOCKS = 10               # the fixtures hold 40 stocks

PASSED = []
NOW = datetime(2026, 12, 11, 22, 50, tzinfo=timezone.utc)


def ok(name, cond, detail=""):
    if not cond:
        raise AssertionError("%s %s" % (name, detail))
    PASSED.append(name)


class FakeS3:
    def __init__(self):
        self.store, self.puts = {}, []

    def get_object(self, Bucket, Key):
        if Key not in self.store:
            exc = Exception("NoSuchKey")
            exc.response = {"Error": {"Code": "NoSuchKey"}}
            raise exc
        return {"Body": io.BytesIO(self.store[Key])}

    def put_object(self, Bucket, Key, Body, **kw):
        self.puts.append(Key)
        self.store[Key] = Body

    def put(self, key, doc):
        self.store[key] = json.dumps(doc).encode()


# ---------------------------------------------------------------------------------------------------------------- legs
def test_legs_by_hand():
    s, why = B.leg_tape({"score": 64.0, "label": "STRONG ACCUMULATION", "delta_21": 12})
    ok("tape: the score over 100", s == 0.64 and "+64" in why and "+12 in 21 sessions" in why, why)
    s, why = B.leg_inst13f({"net": 2.5e9, "val": 100e9, "h": 1080, "hb": 1000})
    ok("13F: 60% of net/5% (2.5% -> 0.5) plus 40% of holders/8% (8% -> 1)", abs(s - (0.6 * 0.5 + 0.4 * 1.0)) < 1e-9 and "1080 hold it (+80)" in why, why)
    ok("13F needs at least 5 holders before", B.leg_inst13f({"net": 1e6, "val": 1e7, "h": 4, "hb": 3}) is None)
    s, _ = B.leg_inst13f({"net": -20e9, "val": 100e9, "h": 900, "hb": 1000})
    ok("13F selling is clipped at -1", s == -1.0)
    s, _ = B.leg_funds({"net": 1e9, "val": 50e9, "val_b": 40e9, "funds": 200, "funds_b": 200})
    ok("funds: net against the stake before, holders flat", abs(s - 0.6 * (1e9 / 40e9 / 0.05)) < 1e-9)
    s, why = B.leg_insiders({"buyers": 2, "sellers": 0, "bought": 3e6, "sold": 0})
    ok("insiders: two buyers and no seller is full buying", s == 1.0 and "2 bought $3.0M" in why, why)
    s, _ = B.leg_insiders({"buyers": 0, "sellers": 4, "bought": 0, "sold": 9e7})
    ok("insiders: four sellers weigh as one buyer the other way", s == -0.5)
    ok("insiders: no trades is no leg", B.leg_insiders({"buyers": 0, "sellers": 0}) is None and B.leg_insiders(None) is None)
    s, why = B.leg_stakes({"stake_filings": 3, "new_stakes": 1, "raised": 0, "cut": 0, "activist": 1})
    ok("stakes: an activist counts twice", s == 1.0 and "1 activist" in why, why)
    s, _ = B.leg_marks([{"mark": "DIST", "status": "BELOW", "date": "2026-12-01"}])
    ok("marks: a distribution under its bar", s == -0.8)
    s, _ = B.leg_marks([{"mark": "BOTTOM", "status": "HELD"}, {"mark": "ACCUM", "status": "ABOVE"}])
    ok("marks: a held bottom and a live accumulation add, clipped", s == 1.0)
    s, why = B.leg_etf({"lt20": 5e8}, 1e11)
    ok("ETF: 0.5% of the company created over 20 sessions is half", abs(s - 0.5) < 1e-9 and "+0.50%" in why, why)
    s, why = B.leg_short({"si": 13e6, "si_prev": 10e6, "spf": 8.0})
    ok("short: shares short up 30% is full selling", abs(s + 1.0) < 1e-9 and "+30%" in why, why)
    s, _ = B.leg_short({"si": 13e6, "si_prev": 10e6, "spf": 1.0})
    ok("short: damped when 1% of the float is short", abs(s + 0.5) < 1e-9)
    s, _ = B.leg_buyback({"sh_yoy_pct": -2.0, "read": "SHRINKING"})
    ok("buyback: a 2% smaller share count is half buying", s == 0.5)
    ok("buyback: a suspect filing is no leg", B.leg_buyback({"sh_yoy_pct": -9, "data_suspect": True}) is None)


def test_footprint_weights_and_bands():
    fp = B.footprint({"tape": {"score": 100}, "inst13f": {"net": 5e9, "val": 100e9, "h": 1080, "hb": 1000}, "own": {"buyers": 2, "sellers": 0, "stake_filings": 0}})
    ok("three full legs score +100", fp["score"] == 100.0 and fp["verdict"] == "STRONG BUYING" and fp["n_legs"] == 3 and fp["buying"] == ["insiders", "inst13f", "tape"])
    fp = B.footprint({"tape": {"score": 100}, "inst13f": {"net": -5e9, "val": 100e9, "h": 920, "hb": 1000}, "own": {"buyers": 0, "sellers": 8}})
    want = 100 * (0.22 * 1 - 0.18 * 1 - 0.12 * 1) / (0.22 + 0.18 + 0.12)
    ok("a missing leg's weight is shared", abs(fp["score"] - round(want, 1)) < 1e-9 and fp["verdict"] == "SELLING", json.dumps(fp))
    fp = B.footprint({"tape": {"score": 50}, "own": {"buyers": 1, "sellers": 0}})
    ok("two legs are not enough", fp["score"] is None and fp["verdict"] is None and fp["n_legs"] == 2)
    ok("bands", [B.band(x) for x in (40, 39.9, 15, 0, -15, -15.1, -40, -40.1)] == ["STRONG BUYING", "BUYING", "BUYING", "MIXED", "MIXED", "SELLING", "SELLING", "STRONG SELLING"])
    ok("weights sum to one", abs(sum(B.WEIGHTS.values()) - 1.0) < 1e-9 and set(B.WEIGHTS) == set(B.LEG_LABELS))


def test_table_reader():
    ok("columnar round trip", B.table(B.columnar([{"t": "aa", "x": 1}], ["t", "x"])) == {"AA": {"t": "aa", "x": 1}})
    ok("cols key", B.table({"cols": ["ticker", "y"], "rows": [["B", 2], ["C"]]}, cols_key="cols") == {"B": {"ticker": "B", "y": 2}})
    ok("not a table", B.table(None) == {} and B.table({"columns": "x"}) == {})


# --------------------------------------------------------------------------------------------------------------- build
def iso(days_ago=0.2):
    return (NOW - timedelta(days=days_ago)).isoformat()


def world(n=40, tape_age=0.3, funds_age=60):
    s3 = FakeS3()
    del BOOK[:]
    tape, inst, own, etf, flows = [], [], [], [], []
    for i in range(n):
        t = "S%02d" % i
        sign = 1 if i % 2 == 0 else -1
        BOOK.append({"symbol": t, "name": t + " Inc", "sector": "Technology" if i < 20 else "Energy", "industry": "X", "is_common": True, "is_etf": False, "is_fund": False,
                     "is_otc": False, "mcap": 5e9 if i < 30 else 3e8, "dollar_vol_20d": 1e7, "short_interest": 10e6 * (1 - 0.2 * sign), "prev_short_interest": 10e6,
                     "short_pct_float": 5.0, "days_to_cover": 2.0, "si_settlement_date": "2026-11-28"})
        if i == 2:                                        # v1.1.1: the factor book's newest-source read wins over Polygon's older one
            BOOK[-1].update({"si_shares": 9e6, "si_prev_shares": 10e6, "si_settle_ymd": 20261130, "finra_days_to_cover": 3.5})
        tape.append([t, "stock", "Technology", 5e9, 70.0 * sign, "A" if sign > 0 else "E", "x", 0.2, 0.1, 1.5, 0.1, 5, 1, 10.0, 50.0 + i, "2026-12-11"])
        inst.append({"t": t, "h": 1000 + 50 * sign, "hb": 1000, "net": 3e8 * sign, "val": 1e10})
        own.append({"t": t, "buyers": 2 if sign > 0 else 0, "sellers": 0 if sign > 0 else 8, "bought": 1e6, "sold": 1e7, "stake_filings": 0, "new_stakes": 0, "raised": 0, "cut": 0, "activist": 0})
        etf.append({"t": t, "lt20": 2e7 * sign})
        flows.append({"ticker": t, "read": "SHRINKING" if sign > 0 else "DILUTING", "sh_yoy_pct": -3.0 * sign})
    BOOK.append({"symbol": "FUND", "is_common": True, "is_etf": True, "mcap": 1e10, "dollar_vol_20d": 1e9})
    s3.put("data/campaign-scan/tape.json", {"generated_at": iso(tape_age), "as_of": "2026-12-11", "columns": LF.B.columnar([], ["t", "kind", "sector", "mcap", "score", "grade", "label", "cmf21", "cmf63", "ud50", "obv63", "acc_days", "dist_days", "delta_21", "px", "date"])["columns"], "rows": tape})
    s3.put("data/campaign-scan.json", {"generated_at": iso(), "as_of": "2026-12-11", "tape": {"accumulation_share_pct": 50.0, "distribution_share_pct": 50.0},
                                       "boards": {"accumulation": [{"ticker": "S00", "mark": "ACCUM", "status": "ABOVE", "date": "2026-12-09"}], "bottom": [], "distribution": [{"ticker": "S01", "mark": "DIST", "status": "BELOW", "date": "2026-12-03"}]}})
    s3.put("data/institutions/stocks.json", dict(B.columnar(inst, ["t", "h", "hb", "net", "val"]), generated_at=iso()))
    s3.put("data/institutions.json", {"generated_at": iso(), "period": "2026-09-30", "totals": {"managers": 8903, "net_usd": 4e11}, "sectors": {"Technology": {"name": "Technology", "net": 1e10}}})
    s3.put("data/ownership-feed/stocks.json", dict(B.columnar(own, list(own[0])), generated_at=iso()))
    s3.put("data/ownership-feed.json", {"generated_at": iso(), "as_of": {"insiders": "2026-12-04"}, "window": {"days": 45}, "counts": {"insider_buys": 707, "insider_sells": 3041}})
    s3.put("data/etf-universe/stocks.json", dict(B.columnar(etf, ["t", "lt20"]), generated_at=iso()))
    s3.put("data/share-flows-desk/table.json", {"generated_at": iso(2), "cols": ["ticker", "read", "sh_yoy_pct"], "rows": [[f["ticker"], f["read"], f["sh_yoy_pct"]] for f in flows]})
    s3.put("data/fund-owners/stocks.json", dict(B.columnar([{"t": "S00", "net": 1e9, "val_b": 1e10, "funds": 10, "funds_b": 10}], ["t", "net", "val_b", "funds", "funds_b"]), generated_at=iso(funds_age)))
    s3.put("data/dark-pool-weekly.json", {"generated_at": iso(1), "as_of": {"T1": "2026-11-16"}, "totals_columns": ["week", "ats_pct_of_volume"], "totals": [["2026-11-16", 12.5]]})
    s3.put("data/cot-desk.json", {"generated_at": iso(1), "markets": [{"t": "NQ", "name": "Nasdaq", "date": "2026-12-01", "g": {"am": {"net": 5, "d1": 1}}}, {"t": "ES", "name": "S&P", "g": {"lf": {"net": -3}}}, {"t": "CL", "g": {}}]})
    put_assets(s3)
    s3.put("data/congress-direct.json", {"generated_at": iso(), "senate": {"transactions": [{"ticker": "S00", "filer": "A Senator", "tx_date": "11/05/2026", "type": "Purchase", "amount": "$1,001 - $15,000"}]}})
    return s3


FUND_COLS = ["t", "name", "issuer", "cls", "cat", "focus", "region", "lev", "active", "aum", "nav", "shares", "as_of", "w1", "w5", "w20", "w60", "p5", "p20"]
ETF_FUNDS = [
    ["GLD", "SPDR Gold Shares", "SSGA", "Commodities", "Precious Metals", "Gold", "US", False, False, 100e9, 1, 1, "2026-12-10", 1e8, 1e9, 4e9, 6e9, 1.0, 4.0],
    ["IAU", "iShares Gold Trust", "iShares", "Commodities", "Precious Metals", "Gold", "US", False, False, 50e9, 1, 1, "2026-12-10", 0, 3e8, 1e9, 1e9, 0.6, 2.0],
    ["SLV", "iShares Silver Trust", "iShares", "Commodities", "Precious Metals", "Silver", "US", False, False, 20e9, 1, 1, "2026-12-10", 0, -4e8, -1.2e9, -1e9, -2.0, -6.0],
    ["AGQ", "ProShares Ultra Silver", "ProShares", "Commodities", "Precious Metals", "Silver", "US", True, False, 1e9, 1, 1, "2026-12-10", 0, 5e7, 2e8, 2e8, 5.0, 20.0],
    ["ZSL", "ProShares UltraShort Silver", "ProShares", "Commodities", "Precious Metals", "Silver", "US", True, False, 1e8, 1, 1, "2026-12-10", 0, -1e6, -5e6, -5e6, -1.0, -5.0],
    ["IBIT", "iShares Bitcoin Trust ETF", "iShares", "Currency", "Alternative Currency", "Cryptocurrency", "US", False, False, 60e9, 1, 1, "2026-12-10", 0, -1e9, -3e9, -2e9, -1.7, -5.0],
    ["TLT", "iShares 20+ Year Treasury Bond ETF", "iShares", "Fixed Income", "U.S. Government", "Treasury", "US", False, False, 50e9, 1, 1, "2026-12-10", 0, 5e8, 2e9, 2e9, 1.0, 4.0],
]
N_ETF_FILES = len(ETF_FUNDS)


def put_assets(s3):
    s3.put("data/etf-universe/funds.json", {"generated_at": iso(), "columns": FUND_COLS, "rows": ETF_FUNDS})
    tape = json.loads(s3.store["data/campaign-scan/tape.json"])
    for t, sc in (("GLD", 60.0), ("IAU", 40.0), ("SLV", -70.0), ("IBIT", -80.0), ("TLT", 30.0), ("AGQ", 10.0), ("ZSL", -10.0)):
        tape["rows"].append([t, "etf", "Financial Services", 1e10, sc, "A", "x", 0.1, 0.1, 1.0, 0.1, 5, 1, 5.0, 100.0, "2026-12-11"])
    s3.put("data/campaign-scan/tape.json", tape)
    inst = json.loads(s3.store["data/institutions/stocks.json"])
    inst["rows"] += [["GLD", 1500, 1400, 2e9, 80e9], ["SLV", 600, 640, -1e9, 15e9], ["IBIT", 900, 800, 3e9, 50e9]]
    s3.put("data/institutions/stocks.json", inst)
    for t, si, prev in (("GLD", 9e6, 10e6), ("SLV", 40e6, 30e6), ("IBIT", 50e6, 40e6), ("TLT", 50e6, 50e6)):
        BOOK.append({"symbol": t, "name": t, "is_common": False, "is_etf": True, "is_fund": False, "mcap": 1e10, "dollar_vol_20d": 1e9,
                     "short_interest": si, "prev_short_interest": prev, "short_pct_float": 3.0})
    cot = json.loads(s3.store["data/cot-desk.json"])
    cot["markets"] += [{"t": "GC", "name": "Gold", "cls": "metals", "date": "2026-12-01", "oi": 500000,
                        "g": {"mm": {"net": 150000, "d4_pct": 4.0, "d13_pct": 8.0, "p": {"3y": 70}}, "pm": {"net": -200000}, "sw": {"net": -50000}}},
                       {"t": "SI", "name": "Silver", "cls": "metals", "date": "2026-12-01", "g": {"mm": {"net": 10000, "d4_pct": -6.0, "d13_pct": -12.0, "p": {"3y": 20}}}},
                       {"t": "BTC", "name": "Bitcoin", "cls": "crypto", "date": "2026-12-01", "g": {"am": {"net": 900, "d4_pct": -2.0, "d13_pct": -4.0}, "lf": {"net": -800, "d4_pct": 1.0, "d13_pct": 2.0}}},
                       {"t": "ZN", "name": "10y", "cls": "ust", "date": "2026-12-01", "g": {"am": {"net": 900000, "d4_pct": 1.0}, "lf": {"net": -1000000, "d4_pct": -1.0, "usd": -9e10, "p": {"3y": 5}}}}]
    s3.put("data/cot-desk.json", cot)
    s3.put("data/crypto-exchange-flows.json", {"generated_at": iso(), "btc": {"cum_30d": 17487.4, "cum_30d_pctile": 78, "regime": "DISTRIBUTION"}})
    s3.put("data/crypto-cot.json", {"generated_at": iso(1), "btc": {"report_date": "2026-12-01", "asset_mgr": {"net": 963, "net_pctile_3y": 1, "extreme": "3Y LOW"}, "lev_funds": {"net": -868}}})
    s3.put("data/crypto-basis.json", {"generated_at": iso(), "btc": {"funding_annualized_pct": "-5.82", "basis_30d_ann_pct": "1.01", "regime": "FLAT"}})
    s3.put("data/crypto-options.json", {"generated_at": iso(), "btc": {"positioning": "BEARISH", "rr_30d": -17.2}})
    s3.put("data/stablecoin-flow.json", {"as_of": iso(), "state": "CONTRACTING", "aggregate": {"total_usd": 279e9, "delta_30d_usd": -6.9e9, "delta_30d_pct": -2.47}})
    s3.put("data/leverage-monitor.json", {"generated_at": iso(), "leverage_monitor": {"cycle_score": 53.4, "phase": "COOLING", "delta_vs_prior": -4.4,
                                          "layers": {"retail_finra": {"latest_b": 1360.7, "latest_month": "2026-11", "yoy_pct": 12.1, "history": [{"date": "2026-11-01", "value": 1360.7}]},
                                                     "system_nfci": {"latest": -0.03, "date": "2026-12-04"}}}})
    s3.put("data/crypto-funding.json", {"generated_at": "2026-09-09T04:43:44+00:00"})


def test_asset_legs_by_hand():
    s, why = A.leg_flows({"p20": 2.5, "p5": 1.0, "w20": 5e8, "w5": 1e8})
    ok("ETF flows: 60% of 2.5%/5% plus 40% of 1%/2% is half", abs(s - 0.5) < 1e-9 and "money in" in why, why)
    ok("ETF flows: none is no leg", A.leg_flows({}) is None and A.leg_flows(None) is None)
    s, why = A.leg_positioning({"t": "GC", "date": "2026-12-01", "g": {"mm": {"net": 150000, "d4_pct": 5.0, "d13_pct": 10.0, "p": {"3y": 70}}}})
    ok("COT commodity: managed money +5% of open interest in 4 weeks and +10% in 13 is full buying", abs(s - 1.0) < 1e-9 and "managed money long 150,000" in why, why)
    s, why = A.leg_positioning({"t": "ES", "g": {"am": {"net": 1, "d4_pct": 5.0, "d13_pct": 10.0}, "lf": {"net": -1, "d4_pct": -5.0, "d13_pct": -10.0}}})
    ok("COT financial: asset managers 60%, hedge funds 40%", abs(s - 0.2) < 1e-9 and "asset managers" in why and "hedge funds" in why, why)
    s, why = A.leg_market_flows({"aum": 100e9, "w20": 3e9, "w5": 1e9})
    ok("market flows: 3% in 20 sessions and 1% in 5 is full buying", abs(s - 1.0) < 1e-9 and "+3.00%" in why, why)
    f = A.fresh({"VOO": {"t": "VOO", "aum": 1e12, "current": False, "w5": 17e9, "w20": 51e9, "p5": 1.6}, "QQQ": {"t": "QQQ", "aum": 4e11, "current": True, "w5": 2e9, "w20": 1.2e10}, "OLD": {"t": "OLD", "aum": 1, "w5": 3}})
    ok("a fund whose share count stopped coming has no flows, and keeps its assets", f["VOO"]["w5"] is None and f["VOO"]["p5"] is None and f["VOO"]["aum"] == 1e12 and f["QQQ"]["w5"] == 2e9 and f["OLD"]["w5"] == 3)
    t = A.sum_flows(list(f.values())[:2])
    ok("its assets are left out of the share too", t["aum"] == 1.4e12 and t["read"] == 4e11 and "+3.00%" in A.leg_market_flows(t)[1], A.leg_market_flows(t)[1])
    ok("market flows: no assets is no leg", A.leg_market_flows({"aum": 0, "w20": 1, "w5": 1}) is None)
    s, why = A.leg_exchange({"cum_30d": 17487.4, "cum_30d_pctile": 90, "regime": "DISTRIBUTION"})
    ok("exchange: coins piling onto exchanges (90th percentile) is full selling", abs(s + 1.0) < 1e-9 and "onto" in why, why)
    ok("bear names", A.is_bear("ProShares UltraShort Silver") and A.is_bear("Direxion Daily S&P 500 Bear 3X") and A.is_bear("ProShares Short S&P500")
       and A.is_bear("-1x Short VIX Futures ETF") and not A.is_bear("iShares Short Treasury Bond ETF".replace("Short ", "")) and not A.is_bear("SPDR Gold Shares"))
    plain, bull, bear = A.select_funds([{"t": "AGQ", "name": "ProShares Ultra Silver", "cls": "Commodities", "cat": "Precious Metals", "focus": "Silver", "lev": True},
                                        {"t": "ZSL", "name": "ProShares UltraShort Silver", "cls": "Commodities", "cat": "Precious Metals", "focus": "Silver", "lev": True},
                                        {"t": "SLV", "name": "iShares Silver Trust", "cls": "Commodities", "cat": "Precious Metals", "focus": "Silver"},
                                        {"t": "GLD", "name": "SPDR Gold", "cls": "Commodities", "cat": "Precious Metals", "focus": "Gold"}], ("Commodities", "Precious Metals", "Silver"), None, None)
    ok("silver's funds: plain, leveraged bull, leveraged bear", [f["t"] for f in plain] == ["SLV"] and [f["t"] for f in bull] == ["AGQ"] and [f["t"] for f in bear] == ["ZSL"])
    ok("weights", abs(sum(A.ETF_WEIGHTS.values()) - 1.0) < 1e-9 and set(A.ETF_WEIGHTS) == set(A.ETF_LABELS) and set(A.MKT_WEIGHTS) == set(A.MKT_LABELS)
       and len({m[0] for m in A.MARKETS}) == len(A.MARKETS) and all(m[2] in dict(A.CLASSES) for m in A.MARKETS))


def test_build_every_asset():
    s3 = world()
    doc, stocks, detail, extra = LF.build(s3, NOW, log=lambda m: None)
    assets = extra["assets"]
    ms = {m["id"]: m for m in assets["markets"]}
    g, sv, b = ms["gold"], ms["silver"], ms["bitcoin"]
    ok("gold: futures, flows, tape and 13F all buy", g["score"] > 40 and set(g["legs"]) == {"positioning", "flows", "tape", "inst13f"} and g["verdict"] == "STRONG BUYING"
       and [e["t"] for e in g["etfs"]] == ["GLD", "IAU"] and g["cot"]["groups"]["mm"]["net"] == 150000, json.dumps(g)[:500])
    ok("silver sells, its leveraged funds are shown apart and not scored", sv["score"] < -40 and [e["t"] for e in sv["etfs"]] == ["SLV"]
       and sv["leveraged"]["bull_funds"] == ["AGQ"] and sv["leveraged"]["bear_funds"] == ["ZSL"] and sv["leveraged"]["bull_w20"] == 2e8, json.dumps(sv)[:500])
    ok("bitcoin reads exchange flows and CME positioning", "exchange" in b["legs"] and "positioning" in b["legs"] and b["score"] < 0, json.dumps(b["legs"]))
    ok("a market with no data is listed, not scored", ms["cocoa"]["score"] is None and ms["cocoa"]["n_legs"] == 0)
    et = B.table(extra["etfs"])
    ok("every ETF has a footprint row with its flows", set(et) >= {"GLD", "SLV", "IBIT", "TLT", "AGQ", "ZSL"} and et["GLD"]["score"] > 0 and et["SLV"]["score"] < 0
       and et["ZSL"]["bear"] is True and et["AGQ"]["lev"] is True and et["GLD"]["si_chg"] == -10.0 and et["GLD"]["w20"] == 4e9, json.dumps(et["GLD"]))
    ok("ETF details carry their kind and legs, and stocks keep theirs", any(r["t"] == "GLD" and d["kind"] == "etf" and "flows" in d["legs"] for r, d in detail)
       and sum(1 for r, d in detail if d.get("kind") == "etf") == N_ETF_FILES)
    fl = assets["flows"]
    ok("flow boards: top inflows and outflows, leveraged apart", fl["boards"]["in_20d"][0]["t"] == "GLD" and fl["boards"]["out_20d"][0]["t"] == "IBIT"
       and all(not r.get("lev") for r in fl["boards"]["in_20d"]) and fl["boards"]["lev_in_20d"][0]["t"] == "AGQ"
       and {c["cls"] for c in fl["by_class"]} == {"Commodities", "Currency", "Fixed Income"}, json.dumps(fl["by_class"]))
    lv = assets["leverage"]
    ok("leverage: margin debt, cycle, hedge funds in Treasuries, crypto, stale funding flagged", lv["margin_debt"]["latest_b"] == 1360.7 and lv["cycle"]["phase"] == "COOLING"
       and lv["treasury_shorts_usd"] == 9e10 and lv["crypto"]["btc"]["funding_annual_pct"] == -5.82 and lv["crypto"]["btc"]["cme_asset_managers"]["extreme"] == "3Y LOW"
       and lv["stale"] and lv["stale"][0]["age_days"] > 90 and lv["stablecoins"]["state"] == "CONTRACTING"
       and {x["cls"] for x in lv["leveraged_etfs"]} == {"Commodities"}, json.dumps(lv)[:600])
    cls = {c["id"]: c for c in assets["classes"]}
    ok("classes", cls["metals"]["scored"] >= 2 and cls["metals"]["top"] == "Gold" and cls["metals"]["bottom"] == "Silver")
    ok("the main document carries the asset summary", doc["assets"]["etf_summary"]["etfs"] == len(et) and doc["files"]["assets"] == LF.ASSETS_KEY
       and any(m["id"] == "gold" for m in doc["assets"]["markets"]))
    picks = extra["asset_picks"]
    ok("asset signals on the largest plain ETF, none against", ("UP", "gold", "GLD") in [(d, m["id"], t) for d, m, t, _ in picks]
       and all(not (d == "UP" and m["selling"]) for d, m, t, _ in picks))
    row = LF.history_row("2026-12-11", doc["market"], doc["assets"])
    ok("history keeps gold, silver and bitcoin", row["m_gold"] == g["score"] and row["m_bitcoin"] == b["score"] and "etf_buy_pct" in row)


def test_build_scores_and_boards():
    s3 = world()
    doc, stocks, detail, extra = LF.build(s3, NOW, log=lambda m: None)
    rows = {r[0]: dict(zip(stocks["columns"], r)) for r in stocks["rows"]}
    ok("every common stock scored, the fund left out", set(rows) == {"S%02d" % i for i in range(40)} and "FUND" not in rows)
    ok("buyers score up, sellers down", rows["S00"]["score"] > 40 and rows["S01"]["score"] < -40 and rows["S00"]["verdict"] == "STRONG BUYING", json.dumps(rows["S00"]))
    used = {s["name"]: s for s in doc["sources"]}
    ok("a stale source is listed and left out", used["funds"]["used"] is False and "older than 45 days" in used["funds"]["why_not"] and rows["S00"]["s_funds"] is None)
    ok("a missing source is listed with its error", used["ftd"]["used"] is False and used["ftd"]["why_not"] == "NoSuchKey")
    ok("stale crypto funding is listed as not used", used["funding"]["used"] is False and "older than 7 days" in used["funding"]["why_not"])
    ok("campaign marks reach their stocks", rows["S00"]["s_marks"] == 0.8 and rows["S01"]["s_marks"] == -0.8 and rows["S00"]["marks"] == "ACCUM:ABOVE")
    ok("short interest change is shown", rows["S00"]["si_chg"] == -20.0 and rows["S01"]["si_chg"] == 20.0)
    ok("the newest short read wins", rows["S02"]["si_chg"] == -10.0 and rows["S02"]["dtc"] == 3.5, json.dumps(rows["S02"]))
    ok("Congress is shown, never scored", rows["S00"]["cong"] == 1 and "congress" not in B.WEIGHTS)
    big = doc["boards"]["buying"]
    ok("main boards hold companies of $1B or more", big and all(b["mcap"] >= 1e9 for b in big) and big[0]["score"] >= big[-1]["score"]
       and all(b["score"] <= 0 for b in doc["boards"]["selling"][:5]))
    ok("small companies have their own board", doc["boards"]["small_buying"] and all(b["mcap"] < 1e9 for b in doc["boards"]["small_buying"]))
    m = doc["market"]
    ok("market panel", m["footprints"]["over_1b"] == 30 and m["insiders"]["buy_share_pct"] == round(100 * 707 / 3748, 1) and m["dark_pool"]["ats_pct_of_volume"] == 12.5
       and [c["t"] for c in m["cot"]] == ["ES", "NQ"] and m["institutions_13f"]["sectors"][0]["name"] == "Technology", json.dumps(m)[:600])
    ok("sectors", {s["sector"] for s in doc["sectors"]} == {"Technology", "Energy"})
    d0 = dict(detail)[0] if False else next(d for r, d in detail if r["t"] == "S00")
    ok("a stock's detail carries each leg's reason and weight", d0["legs"]["inst13f"]["weight"] == 0.18 and "13F managers" in d0["legs"]["inst13f"]["why"] and d0["congress"][0]["who"] == "A Senator")


def test_refusals():
    s3 = world(tape_age=6)
    try:
        LF.build(s3, NOW, log=lambda m: None)
        ok("a stale tape refuses", False)
    except RuntimeError as exc:
        ok("a stale tape refuses", "tape" in str(exc))
    old = LF.MIN_STOCKS
    try:
        s3 = world()
        LF.MIN_STOCKS = 1000
        try:
            LF.build(s3, NOW, log=lambda m: None)
            ok("too few stocks refuses", False)
        except RuntimeError as exc:
            ok("too few stocks refuses", "only 40 stocks" in str(exc))
        ok("nothing written by a refusal", s3.puts == [])
    finally:
        LF.MIN_STOCKS = old


def test_handler_publishes_and_logs():
    old_min, old_s3, old_now = LF.MIN_STOCKS, LF._s3, LF.datetime
    LF.MIN_STOCKS = 10
    s3 = world()
    LF._s3 = lambda: s3

    class FixedNow(datetime):
        @classmethod
        def now(cls, tz=None):
            return NOW
    LF.datetime = FixedNow
    try:
        dry = LF.lambda_handler({"dry_run": True}, None)
        ok("a dry run writes nothing and logs nothing", dry["dry_run"] and s3.puts == [] and LOGGED == [] and dry["stocks"] == 40)
        del LOGGED[:]
        orig = LF.log_signals
        LF.log_signals = lambda picks, as_of, table=None: orig(picks, as_of, table=SimpleNamespace())
        res = LF.lambda_handler({"trigger": "first-light"}, None)
        LF.log_signals = orig
        ok("handler writes the panel, the table, every stock and the history", s3.puts[:2] == [LF.OUT_KEY, LF.STOCKS_KEY] and s3.puts[-1] == LF.HISTORY_KEY
           and res["stock_files"] == 40 + N_ETF_FILES and "data/smart-money-footprints/t/S00.json" in s3.store and "data/smart-money-footprints/t/GLD.json" in s3.store
           and LF.ASSETS_KEY in s3.puts and LF.ETFS_KEY in s3.puts)
        ups = [x for x in LOGGED if x[2] == "UP" and x[0] == LF.SIGNAL_TYPE]
        downs = [x for x in LOGGED if x[2] == "DOWN" and x[0] == LF.SIGNAL_TYPE]
        ok("signals: the strongest of $1B or more, at most 15 a side, at the bank close", ups and downs and len(ups) <= 15 and all(x[0] in (LF.SIGNAL_TYPE, LF.SIGNAL_TYPE_ASSET) and x[3] == (5, 21, 63) for x in LOGGED)
           and ("smart_money_asset", "GLD", "UP") in [x[:3] for x in LOGGED] and res["asset_signals"] >= 1
           and all(int(x[1][1:]) < 30 for x in LOGGED if x[0] == LF.SIGNAL_TYPE) and res["signals"] == len([x for x in LOGGED if x[0] == LF.SIGNAL_TYPE]), json.dumps(LOGGED[:3]))
        doc = json.loads(s3.store[LF.OUT_KEY])
        hist = json.loads(s3.store[LF.HISTORY_KEY])
        ok("the trigger and the history row", doc["trigger"] == {"kind": "first-light"} and hist["rows"][-1]["date"] == "2026-12-11" and len(BEGUN) >= 2)
        LF.lambda_handler({"no_signals": True}, None)
        hist = json.loads(s3.store[LF.HISTORY_KEY])
        doc = json.loads(s3.store[LF.OUT_KEY])
        prev_known = json.loads(s3.store[LF.STOCKS_KEY])
        ok("the same day keeps one history row; the previous score is carried", len(hist["rows"]) == 1 and prev_known["rows"][0][prev_known["columns"].index("prev_score")] is not None)
    finally:
        LF.MIN_STOCKS, LF._s3, LF.datetime = old_min, old_s3, old_now


def test_contract_text():
    cfg = json.load(open(os.path.join(HERE, "..", "config.json")))
    ok("config", len(cfg["description"]) <= 256 and cfg["eventbridge_scheduler"]["schedule_name"] == "justhodl-smart-money-footprints-daily"
       and cfg["eventbridge_scheduler"]["cron"].startswith("cron(") and cfg["handler"] == "lambda_function.lambda_handler")
    src = "".join(open(os.path.join(SRC, f)).read() for f in ("lambda_function.py", "fp_build.py", "fp_assets.py"))
    ok("reads S3 only: no provider call, no invoke, no event", all(x not in src for x in ("urllib", "requests", "lambda_client", ".invoke(", "put_events", "http://", "https://")))
    ok("no paid AI", all(x not in src.lower() for x in ("anthropic", "openai", "bedrock")))
    # 2026-12-30: justhodl-institutions writes only when new 13F filings come; a quiet holiday week must not drop the 13F leg
    ok("13F is read for as long as N-PORT", LF.SOURCES["inst13f"][3] >= 45 and LF.SOURCES["inst13f_doc"][3] >= 45)


if __name__ == "__main__":
    tests = [v for k, v in sorted(globals().items()) if k.startswith("test_") and callable(v)]
    for t in tests:
        t()
    print("justhodl-smart-money-footprints: %d checks in %d tests passed" % (len(PASSED), len(tests)))
