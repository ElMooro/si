"""Tests for justhodl-etf-holdings: what a fund decided apart from its flows, sectors, overlap, history kept, and a whole
run over a warehouse kept in memory. Run: python run_tests.py"""
import gzip
import json
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "source"))
os.environ.setdefault("AWS_DEFAULT_REGION", "us-east-1")
import eh_build as B  # noqa: E402


def snap(**kw):
    return {k: [q, w, q * 10.0, 1] for k, (q, w) in kw.items()}


def test_money_coming_in_is_not_a_decision():
    then = snap(A=(100, 20), B=(100, 20), C=(100, 20), D=(100, 20), E=(100, 20))
    now = snap(A=(110, 20), B=(110, 20), C=(110, 20), D=(110, 20), E=(130, 22))      # 10% more money in: only E was bought beyond it
    d = B.diff(now, then)
    assert d["scale"] == 1.1 and d["n"] == 1 and d["lines"][0][0] == "E" and abs(d["lines"][0][5] - 20.0) < 1e-9 and d["lines"][0][9] == "added"
    assert d["bought_usd"] == 200 and d["sold_usd"] == 0


def test_new_closed_cut_and_a_split_are_told_apart():
    then = snap(A=(100, 20), B=(100, 20), C=(100, 20), D=(100, 20), E=(100, 20), X=(50, 5))
    now = snap(A=(100, 20), B=(100, 20), C=(100, 20), D=(400, 20), E=(60, 12), N=(10, 1))   # D split 4 for 1 with its weight held
    d = B.diff(now, then, {"N": "New co"})
    kinds = {x[0]: x[9] for x in d["lines"]}
    assert kinds == {"E": "cut", "N": "new", "X": "closed"} and d["splits"] == 1
    assert [x[1] for x in d["lines"] if x[0] == "N"] == ["New co"]
    assert B.diff({}, then) is None and B.diff(now, None) is None


def test_small_moves_are_noise():
    then = snap(A=(1000, 20), B=(1000, 20), C=(1000, 20), D=(1000, 20), E=(1000, 20))
    now = snap(A=(1000, 20), B=(1000, 20), C=(1000, 20), D=(1000, 20), E=(1003, 20))
    assert B.diff(now, then)["n"] == 0


def test_sectors_concentration_and_tilt():
    lines = [("AAPL", "AAPL", "Apple", 60.0, 1, 1, "US stocks", True), ("XOM", "XOM", "Exxon", 20.0, 1, 1, "US stocks", True),
             ("RO", None, "Roche (RO)", 10.0, 1, 1, "Foreign stocks", False), ("USD", None, "USD cash", 10.0, 1, 1, "Cash", False)]
    m = dict(B.mix(lines, {"AAPL": "Technology", "XOM": "Energy"}))
    assert m == {"Technology": 60.0, "Energy": 20.0, "Foreign stocks": 10.0, "Cash": 10.0}
    top10, eff = B.concentration(lines)
    assert top10 == 100.0 and abs(eff - 100.0 * 100.0 / (3600 + 400 + 100 + 100)) < 0.1
    t = B.tilt([("Technology", 60.0), ("Energy", 20.0)], [("Technology", 30.0), ("Health Care", 10.0)])
    assert t[0] == ("Technology", 60.0, 30.0, 30.0) and ("Health Care", 0.0, 10.0, -10.0) in t


def test_overlap_is_the_smaller_weight_of_what_both_hold():
    inverse = {"AAPL": [(0, 7.0), (1, 20.0)], "MSFT": [(0, 6.0)]}
    acc, cnt = B.overlap({"AAPL": 10.0, "MSFT": 2.0, "ZZZ": 5.0}, inverse, 2)
    assert acc == [9.0, 10.0] and cnt == [2, 1]


def test_history_keeps_recent_days_and_month_ends_and_finds_a_month_back():
    snaps = []
    for d in ["2026-0%d-%02d" % (m, day) for m in range(7, 10) for day in (3, 15, 28)] + ["2026-09-29", "2026-09-30"]:
        snaps = B.keep(snaps, d, {"A": [1, 1, 1, 1]})
    kept = [s["as_of"] for s in snaps]
    assert kept == ["2026-07-28", "2026-08-28", "2026-09-15", "2026-09-28", "2026-09-29", "2026-09-30"], kept   # the month's last before the recent days stays too
    assert B.then_of(snaps, "2026-09-30", 0)["as_of"] == "2026-09-29"
    assert B.then_of(snaps, "2026-09-30", 28)["as_of"] == "2026-08-28"
    assert B.then_of(snaps, "2026-09-30", 360) is None


def test_snapshot_skips_names_seen_twice_and_keeps_the_us_mark():
    lines = [("T", None, "Treasury", 5.0, 10.0, 10.0, "Treasuries", False), ("T", None, "Treasury", 4.0, 9.0, 9.0, "Treasuries", False),
             ("AAPL", "AAPL", "Apple", 3.0, 2.5, 30.0, "US stocks", True)]
    s = B.snapshot(lines)
    assert s == {"AAPL": [2.5, 3.0, 30, 1]}


def test_sp500_funds_come_first():
    rows = [{"t": "QQQ", "aum": 400}, {"t": "VOO", "aum": 700}, {"t": "SPY", "aum": 600}, {"t": "VTI", "aum": 500}]
    assert [r["t"] for r in B.fund_order(rows)] == ["SPY", "VOO", "VTI", "QQQ"]


def test_mismatched_files_unit_changes_and_misread_lines_are_left_out():
    import eh_build as B
    base = {"S%d" % i: [1000.0, 1.0, 1000.0, 1] for i in range(20)}
    # a misread line: kept at a sliver of its size while the fund held steady (iShares allocation funds, Dec 2026)
    now = dict(base, POOL=[924.0, 0.004, 196000.0, 1])
    then = dict(base, POOL=[12679400.0, None, None, 1])
    d = B.diff(now, then)
    assert d["odd"] == 1 and all(x[0] != "POOL" for x in d["lines"]), d
    # a stock line whose earlier quantity was a cash line's under the same key
    d = B.diff(dict(base, JPM=[3885093.0, 1.7, 1.1e9, 1]), dict(base, JPM=[10.0, None, None, 1]))
    assert all(x[0] != "JPM" for x in d["lines"])
    # two files that share few lines (a look-through file against a plain one) are not compared
    wide = {"W%d" % i: [5.0, 0.01, 5.0, 0] for i in range(200)}
    assert B.diff(base, dict(wide, **base)) is None
    # every line ten times bigger: the units changed, not the money
    assert B.diff({k: [v[0] * 10, v[1], v[2], 1] for k, v in base.items()}, base) is None
    # most lines 2.3 times bigger within days (an allocation fund's look-through file, Dec 2026): units, not flows
    assert B.diff({k: [v[0] * 2.29, v[1], v[2], 1] for k, v in base.items()}, base) is None
    # real buying still shows
    d = B.diff(dict(base, S1=[1500.0, 1.4, 1500.0, 1]), base)
    assert [x[0] for x in d["lines"]] == ["S1"] and d["lines"][0][9] == "added"


# ------------------------------------------------------------------------------------------------- a whole run in memory
def lines_doc(t, as_of, rows, prev=None):
    return {"schema": "etf-universe-lines.v1", "t": t, "as_of": as_of, "source": "test",
            "columns": ["ticker", "name", "weight_pct", "shares", "value_usd", "class", "us", "key"], "rows": rows, "prev": prev}


def test_a_whole_run_writes_funds_stocks_and_pages():
    import lambda_function as L
    store = {}

    def get_json(key, default=None):
        body = store.get(key)
        if body is None:
            return default
        if body[:2] == b"\x1f\x8b":
            body = gzip.decompress(body)
        return json.loads(body)

    def put(key, body, cache="max-age=300"):
        store[key] = body

    L.get_json, L.put = get_json, put
    fcols = ["t", "name", "issuer", "cls", "active", "lev", "aum", "as_of", "current", "n_hold"]
    store[L.U_FUNDS] = json.dumps({"columns": fcols, "rows": [["SPY", "SPDR S&P 500", "State Street", "Equity", False, False, 7e11, "2026-12-11", True, 3],
                                                              ["ARKK", "ARK Innovation", "ARK", "Equity", True, False, 7e9, "2026-12-15", True, 3]]}).encode()
    store[L.U_STOCKS] = json.dumps({"columns": ["t", "n", "sec", "etf", "out", "cap"], "rows": [["AAPL", "Apple", "Technology", False, 1.0, 4e12],
                                                                                            ["TSLA", "Tesla", "Consumer Cyclical", False, 1.0, 1e12],
                                                                                            ["XOM", "Exxon", "Energy", False, 1.0, 5e11]]}).encode()
    store[L.LINES % "SPY"] = gzip.compress(json.dumps(lines_doc("SPY", "2026-12-11", [["AAPL", "Apple", 60.0, 600.0, 6e5, "US stocks", 1, "AAPL"],
                                                                                    ["XOM", "Exxon", 30.0, 300.0, 3e5, "US stocks", 1, "XOM"],
                                                                                    [None, "USD CASH", 10.0, 1e5, 1e5, "Cash", 0, "USD CASH"]],
                                                                       {"as_of": "2026-12-10", "q": {"AAPL": 600.0, "XOM": 310.0}})).encode())
    store[L.LINES % "ARKK"] = gzip.compress(json.dumps(lines_doc("ARKK", "2026-12-15", [["TSLA", "Tesla", 50.0, 100.0, 5e4, "US stocks", 1, "TSLA"],
                                                                                      ["AAPL", "Apple", 50.0, 50.0, 5e4, "US stocks", 1, "AAPL"]],
                                                                         {"as_of": "2026-12-14", "q": {"TSLA": 80.0}})).encode())
    out = L.run({}, None)
    assert out["ok"] and out["funds"] == 2 and out["failures"] == 0, out
    funds = json.loads(store[L.FUNDS_KEY])
    assert [r[0] for r in funds["rows"]] == ["SPY", "ARKK"]
    arkk = json.loads(store[L.OUT + "/f/ARKK.json"])
    assert arkk["changes"]["last"]["since"] == "2026-12-14"
    kinds = {x[0]: x[9] for x in arkk["changes"]["last"]["lines"]}
    assert kinds == {"TSLA": "added", "AAPL": "new"}, kinds
    assert arkk["overlap"][0][0] == "SPY" and arkk["overlap"][0][2] == 50.0
    assert dict(arkk["mix"]) == {"Consumer Cyclical": 50.0, "Technology": 50.0}
    spy = json.loads(store[L.OUT + "/f/SPY.json"])
    assert {x[0] for x in spy["changes"]["last"]["lines"]} == {"XOM"}              # the cash line is not a holding
    aapl = json.loads(store[L.OUT + "/s/AAPL.json"])
    assert [r[0] for r in aapl["rows"]] == ["SPY", "ARKK"] and aapl["a_funds"] == 1 and aapl["rows"][1][7] == "new"
    head = json.loads(store[L.HEAD_KEY])
    assert head["funds"] == 2 and head["sp500"][0]["t"] == "SPY" and head["active_new"][0][:2] == ["ARKK", "AAPL"]
    for body in store.values():                                                   # nothing it writes names a security by CUSIP or ISIN
        text = (gzip.decompress(body) if body[:2] == b"\x1f\x8b" else body).decode()
        assert "cusip" not in text.lower() and "isin" not in text.lower()
    n = len(store)
    again = L.run({}, None)
    assert again["documents_changed"] <= 1 and len(store) == n                     # the same inputs write nothing new but the tables' dates
    hist = get_json(L.HIST % "ARKK")
    assert [s["as_of"] for s in hist["snaps"]] == ["2026-12-14", "2026-12-15"]


if __name__ == "__main__":
    tests = [v for k, v in sorted(globals().items()) if k.startswith("test_")]
    for t in tests:
        t()
    print("%d tests passed" % len(tests))
