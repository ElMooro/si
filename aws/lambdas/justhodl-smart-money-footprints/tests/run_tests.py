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
    s3.put("data/congress-direct.json", {"generated_at": iso(), "senate": {"transactions": [{"ticker": "S00", "filer": "A Senator", "tx_date": "11/05/2026", "type": "Purchase", "amount": "$1,001 - $15,000"}]}})
    return s3


def test_build_scores_and_boards():
    s3 = world()
    doc, stocks, detail = LF.build(s3, NOW, log=lambda m: None)
    rows = {r[0]: dict(zip(stocks["columns"], r)) for r in stocks["rows"]}
    ok("every common stock scored, the fund left out", set(rows) == {"S%02d" % i for i in range(40)} and "FUND" not in rows)
    ok("buyers score up, sellers down", rows["S00"]["score"] > 40 and rows["S01"]["score"] < -40 and rows["S00"]["verdict"] == "STRONG BUYING", json.dumps(rows["S00"]))
    used = {s["name"]: s for s in doc["sources"]}
    ok("a stale source is listed and left out", used["funds"]["used"] is False and "older than 45 days" in used["funds"]["why_not"] and rows["S00"]["s_funds"] is None)
    ok("a missing source is listed with its error", used["ftd"]["used"] is False and used["ftd"]["why_not"] == "NoSuchKey")
    ok("campaign marks reach their stocks", rows["S00"]["s_marks"] == 0.8 and rows["S01"]["s_marks"] == -0.8 and rows["S00"]["marks"] == "ACCUM:ABOVE")
    ok("short interest change is shown", rows["S00"]["si_chg"] == -20.0 and rows["S01"]["si_chg"] == 20.0)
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
           and res["stock_files"] == 40 and "data/smart-money-footprints/t/S00.json" in s3.store)
        ups = [x for x in LOGGED if x[2] == "UP"]
        downs = [x for x in LOGGED if x[2] == "DOWN"]
        ok("signals: the strongest of $1B or more, at most 15 a side, at the bank close", ups and downs and len(ups) <= 15 and all(x[0] == LF.SIGNAL_TYPE and x[3] == (5, 21, 63) for x in LOGGED)
           and all(int(x[1][1:]) < 30 for x in LOGGED) and res["signals"] == len(LOGGED), json.dumps(LOGGED[:3]))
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
    src = open(os.path.join(SRC, "lambda_function.py")).read() + open(os.path.join(SRC, "fp_build.py")).read()
    ok("reads S3 only: no provider call, no invoke, no event", all(x not in src for x in ("urllib", "requests", "lambda_client", ".invoke(", "put_events", "http://", "https://")))
    ok("no paid AI", all(x not in src.lower() for x in ("anthropic", "openai", "bedrock")))


if __name__ == "__main__":
    tests = [v for k, v in sorted(globals().items()) if k.startswith("test_") and callable(v)]
    for t in tests:
        t()
    print("justhodl-smart-money-footprints: %d checks in %d tests passed" % (len(PASSED), len(tests)))
