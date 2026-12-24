"""Tests of wb_build and a whole synthetic run of justhodl-who-buys. Run: python3 run_tests.py"""
import gzip
import io
import json
import os
import sys
from datetime import datetime, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "source"))
sys.path.insert(0, os.path.join(HERE, "..", "..", "..", "shared"))
import wb_build as B  # noqa: E402
import lambda_function as L  # noqa: E402
import sharadar_bank as SB  # noqa: E402

N = [0]
COL = list(SB.SF2_COLS)


def trade(t, who, code="P", v=50000, form="4", ad="NA", off="Y", dr="N", ten="N", day="2020-01-10"):
    d = dict(ticker=t, filingdate=day, formtype=form, ownername=who, isofficer=off, isdirector=dr, istenpercentowner=ten,
             securityadcode=ad, transactioncode=code, transactionvalue=v)
    return [d.get(c) for c in COL]


def test_only_open_market_trades_by_officers_and_directors_count():
    m = B.insider_month(COL, [trade("A", "ANN"), trade("A", "ann"), trade("A", "BOB"), trade("A", "CAT", "S"),
                              trade("A", "OPT", ad="DA"), trade("A", "GRANT", "A"), trade("A", "TEN", off="N", ten="Y"),
                              trade("A", "TINY", v=10), trade("A", "F3", form="3")])
    assert (len(m["A"][0]), len(m["A"][1]), m["A"][2]) == (2, 1, 150000)          # Ann twice is one person
    x = dict(zip(COL, trade("B", "ANN", v=None)), transactionshares=100, transactionpricepershare=20.0)
    assert B.insider_month(COL, [[x[c] for c in COL]])["B"][2] == 2000


def test_window_counts_a_person_once_and_cluster_needs_two():
    ins = {"2020-01": B.insider_month(COL, [trade("A", "ANN"), trade("B", "ANN")]), "2020-03": B.insider_month(COL, [trade("A", "ANN"), trade("A", "BOB"), trade("B", "ANN"), trade("C", "X", "S")]),
           "2019-12": B.insider_month(COL, [trade("B", "OLD")])}
    w = B.insider_window(ins, "2020-03")
    assert w["A"][:2] == (2, 0) and B.is_cluster(w["A"]) and w["B"][:2] == (1, 0) and not B.is_cluster(w["B"])
    assert B.buy_share(w, ["A", "B", "C", "D"]) == (2 / 3, 3)
    assert [B.insider_state(w.get(t)) for t in "ABCD"] == ["cluster", "buying", "some selling", "quiet"]


def test_a_13f_is_used_only_once_it_was_due():
    q = ["2025-06-30", "2025-09-30"]
    assert B.quarter_for("2025-10", q) == "2025-06-30" and B.quarter_for("2025-11", q) == "2025-09-30"
    assert B.quarter_for("2025-07", q) is None
    assert B.ym_add("2025-11", 2) == "2026-01" and B.ym_add("2025-01", -1) == "2024-12"


def test_funds_are_a_share_of_all_filers():
    c = ["ticker", "shrholders", "fndholders", "shrvalue", "fndvalue", "putvalue", "cllvalue"]
    a = B.fund_quarter(c, [["A", 500, 0, 600, 0, 30, 10], ["SPY", 0, 900, 0, 5, 0, 0]], 1000, {"A": 1000})
    assert a["A"] == (0.5, 0.6, 0.75) and a["SPY"] == (0.9, None, None)
    mv = {"q": {"A": [100, 110, 20, 10, 30, 10, 80, 60], "B": [10, 30, 20, 0, 0, 0, 5, 30]}}
    assert B.change(mv, "q", ["A", "B", "C"]) == {"A": -0.25} and B.change(mv, "q", ["A"], year=False)["A"] == 110 / 100 - 1
    assert B.net_buy(mv["q"]["A"]) == 50 / 70 and B.net_buy([0] * 8) is None
    top, low, half = B.fifths({str(i): i for i in range(10)})
    assert top == ["8", "9"] and low == ["0", "1"] and half == ["5", "6", "7", "8", "9"]


def test_returns_keep_the_dead():
    px = {"DEAD": {"2020-01": 10.0, "2020-02": 1.0}, "BAD": {"2020-01": 0.01, "2020-02": 9.0}}
    assert round(B.ret(px, "DEAD", "2020-01"), 3) == -0.9 and B.ret(px, "DEAD", "2020-02") is None and B.ret(px, "BAD", "2020-01") is None


def test_readings_use_only_the_past():
    s = [("%04d-%02d" % (2005 + i // 12, i % 12 + 1), float(i)) for i in range(80)]
    bench = {m: 100.0 + i for i, (m, _) in enumerate(s)}
    a = B.after_readings(s, bench, "2005-01")
    assert a["high"]["episodes"] == 1
    assert a["high"]["n"] == a["any"]["n"] == 44 and a["low"]["n"] == 0        # always rising: always the highest so far


def test_reads():
    assert B.read("cluster", "arriving") == "both" and B.read("buying", "leaving") == "insiders" and B.read("quiet", "arriving") == "funds"
    assert B.read("selling", "leaving") == "leaving" and B.read("quiet", None) == "none"
    assert B.RULE["fitted"] is False and B.RULE["fund_lag_months"] == 2


class S3:
    def __init__(self):
        self.o = {}

    def put_object(self, Bucket, Key, Body, **k):
        self.o[Key] = Body

    def get_object(self, Bucket, Key):
        if Key not in self.o:
            raise KeyError(Key)
        return {"Body": io.BytesIO(self.o[Key])}

    def list_objects_v2(self, Bucket, Prefix, **k):
        return {"Contents": [{"Key": x} for x in sorted(self.o) if x.startswith(Prefix)]}


def test_a_whole_run():
    s3 = S3()
    names = ["T%03d" % i for i in range(500)]
    ms = B.months("2008-01", "2017-12")
    qs = ["%d-%s" % (y, e) for y in range(2013, 2018) for e in ("03-31", "06-30", "09-30", "12-31")][1:-1]
    put = lambda k, d: SB.put_json(s3, k, d, public=not k.startswith("sharadar-bank/"))  # noqa: E731
    put("sharadar-bank/sp500.json", {"current": names[:490], "changes": [["2012-06-01", "added", "T001", None, None, None], ["2012-06-01", "removed", "T495", None, None, None]]})
    for i, m in enumerate(ms):
        rows = [trade("T%03d" % ((i * 7 + j) % 500), "P%d" % k, day=m + "-10") for j in range(12) for k in range(2)] + [trade("T%03d" % ((i * 11 + j) % 500), "Q", "S") for j in range(60)]
        put("sharadar-bank/sf2/m/%s.json.gz" % m, {"columns": COL, "rows": rows})
    px = {t: {m: ["x", 100 * (1 + 0.01 * ((i + k) % 7 - 2)) ** 1 * 1.005 ** k, 1] for k, m in enumerate(ms)} for i, t in enumerate(names)}
    put("sharadar-bank/m/sep.json.gz", {"as_of": "2017-12-29", "t": px})
    put("sharadar-bank/m/sfp.json.gz", {"as_of": "2017-12-29", "t": {"SPY": px["T000"]}})
    put("sharadar-bank/m/mcap.json.gz", {"as_of": "2017-12-29", "t": {t: {m: ["x", 5000.0 if i < 495 else 100.0] for m in ms} for i, t in enumerate(names)}})
    for j, q in enumerate(qs):
        cols = list(SB.SF3A_COLS)
        rows = []
        for i, t in enumerate(names + ["SPY"]):
            r = dict(ticker=t, shrholders=300 + (i * 13 + j * (i % 9)) % 400, shrvalue=2500, putvalue=5, cllvalue=5)
            rows.append([r.get(c) for c in cols])
        put("sharadar-bank/sf3a/%s.json.gz" % q, {"columns": cols, "rows": rows})
        if j:
            put("sharadar-bank/holders/%s.json.gz" % q, {"t": {t: [400, 410, 30 + (i * 7 + j) % 20, 25, 60, 50, 380 if j > 4 else 0, 300 + (i * 13 + j) % 200] for i, t in enumerate(names + ["SPY"])}})
        put("sharadar-bank/sf3b/%s.json.gz" % q, {"rows": [[k] for k in range(2000 + j * 20 if j < len(qs) - 1 else 300)]})   # the last one is still being filed
    put("sharadar-bank/tickers.json.gz", {"columns": list(SB.TICKER_COLS), "rows": [["SFP" if t == "SPY" else "SEP", None, t, "Name " + t, None, "N"] + [None] * 16 for t in names + ["SPY"]]})
    put("data/market-map.json", {"tiles": [{"t": "T001", "s": "Technology", "mc": 9e12}]})
    put("data/portfolio-engine.json", {"assets": [{"s": "T499"}, {"s": "BTC"}]})
    row = [None] * 13
    row[0], row[12] = "T001", "BUYING"
    put("data/retail-flow.json", {"tiles": [row]})
    d = L.build(s3, datetime(2017, 12, 30, tzinfo=timezone.utc))
    assert d["now"]["quarter"] == qs[-2], d["now"]                                # an unfinished quarter is not read
    assert d["board"][0]["t"] == "T001" and d["board"][0]["retail"] == "BUYING" and d["board"][0]["sector"] == "Technology"
    assert len(d["board"]) == 491 and any(r["t"] == "T499" and r["held"] and not r["sp500"] for r in d["board"])
    assert d["etfs"][0]["t"] == "SPY" and set(d["record"]) == {"cluster", "cluster_all", "arriving", "leaving", "both"}
    assert all(d["record"][k]["survivor"] == "free" and d["record"][k]["late"] for k in ("cluster", "cluster_all", "arriving", "leaving")), d["record"]
    h = json.loads(s3.o["data/who-buys/history.json"])
    assert h["months"][0][0] == "2008-03" and h["months"][-1][0] == "2017-12" and h["months"][-1][6] is not None and len(h["quarters"]) == len(qs) - 2 and len(h["quarters"][-1]) == len(h["quarters_fields"]) and len(h["months"][-1]) == len(h["months_fields"])
    assert "data/who-buys/s/T001.json" in s3.o
    for k, v in s3.o.items():                                                     # no licensed name or row leaves the private bank
        if k.startswith("data/who-buys"):
            assert b"P1" not in v and b"ownername" not in v, k
    again = L.build(s3, datetime(2017, 12, 30, tzinfo=timezone.utc))
    assert again["now"] == d["now"] and gzip.decompress(s3.o[L.INS])


for name, fn in list(globals().items()):
    if name.startswith("test_") and callable(fn):
        fn()
        N[0] += 1
print("%d tests passed" % N[0])
