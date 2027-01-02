"""The Copp switch on made-up figures: python3 aws/lambdas/justhodl-copp-gate/tests/run_tests.py (no key, no network)"""
import datetime as dt
import json
import math
import os
import shutil
import subprocess
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.abspath(os.path.join(HERE, "..", "..", "..", ".."))
sys.path[:0] = [os.path.join(ROOT, "aws", "shared"), os.path.join(HERE, "..", "source")]
import cg_build as B  # noqa: E402
import copp_gate as G  # noqa: E402

MON = G.day_number("2018-01-01")


def wave(n=420, f=lambda i: 100 * math.exp(0.002 * i + 0.25 * math.sin(i / 17) + 0.02 * math.sin(i * 1.7))):
    return [(MON + 7 * i + 4, round(f(i), 4)) for i in range(n)]


def test_same_figures_as_the_chart():
    """copp() and the chart's own code (jh-fred-units.js, the Coppock button) give the same number for every week"""
    rows = wave()
    if not shutil.which("node"):
        return
    js = ("const F=require(process.argv[1]);const w=JSON.parse(require('fs').readFileSync(0)).map(([d,c])=>({time:d*86400,close:c}));"
          "console.log(JSON.stringify(F.transform(w,'cop',{native:F.nativeOf(w)}).map(x=>[x.time/86400,x.value])))")
    wk = G.weekly(rows)
    got = json.loads(subprocess.run(["node", "-e", js, os.path.join(ROOT, "jh-fred-units.js")], input=json.dumps(wk), capture_output=True, text=True, check=True).stdout)
    mine = G.copp(wk)
    assert len(got) == len(mine) > 250 and all(a[0] == b[0] and abs(a[1] - b[1]) < 1e-9 for a, b in zip(got, mine))


def test_turns_need_three_fridays():
    up, down = [1, 2, 3, 4, 5, 6, 7], [6.5, 2, 1, 0]
    assert G.states(up) == [None, None, None, None, None, None, "r"]
    assert G.states(up + down)[-4:] == ["r", "r", "r", "f"] and G.states(up + [1, 9, 1])[-1] == "r"
    assert G.weekly([("2026-12-28", 1), ("2026-12-31", 2)], "2027-01-01") == [] and G.weekly([("2026-12-28", 1), ("2026-12-31", 2)], "2027-01-02") == [(G.day_number("2026-12-28"), 2.0)]
    q = G.reading(wave(), "2030-01-01")
    t = G.switches(wave(), "2030-01-01")
    assert q["s"] == t[-1][1] and q["since"] == t[-1][0] and all(a[1] != b[1] for a, b in zip(t, t[1:])) and len(t) > 4
    assert G.reading(wave(90))["s"] is None


def made(spx="r", dxy="f", xlk="r", own="r", until="2027-01-10T23:59:00Z"):
    d = "2026-10-16"
    head = {"good_until": until, "market": {"spx": {"s": spx, "since": d}, "dxy": {"s": dxy, "since": d}}, "sectors": [{"t": "XLK", "s": xlk, "since": d}]}
    names = {"rows": {"AAPL": ["s", "XLK", own, d], "NEWCO": ["s", "XLK", "y", None], "ODD": ["s", None, "r", d], "XLK": ["f", None, own, d], "TLT": ["o", None, own, d],
                      "SGOV": ["c", None, "r", d], "BRK.B": ["s", "XLK", own, d]}}
    return G.Gate(head, names, now=dt.datetime(2027, 1, 4, tzinfo=dt.timezone.utc).timestamp())


def test_all_four_must_agree():
    assert made().open("AAPL") and made().open("BRK-B") and made().open("NASDAQ:AAPL") and made().of("AAPL")["why"] == ""
    for change, by in (({"spx": "f"}, ["spx"]), ({"dxy": "r"}, ["dxy"]), ({"xlk": "f"}, ["sector"]), ({"own": "f"}, ["own"]), ({"spx": None}, ["spx"]), ({"dxy": None}, ["dxy"]),
                       ({"own": None}, ["own"]), ({"spx": "f", "dxy": "r", "xlk": "f", "own": "f"}, ["spx", "dxy", "sector", "own"])):
        v = made(**change).of("AAPL")
        assert not v["open"] and v["by"] == by and v["why"].startswith("Watch, not a buy: "), (change, v)
    assert not made().open("NEWCO") and not made().open("ODD") and not made().open("NEVERHEARD")
    assert not made(until="2027-01-03T23:59:00Z").open("AAPL") and not G.Gate().open("AAPL") and "missing" in G.Gate().of("AAPL")["why"]


def test_funds_and_what_is_left_alone():
    assert made().open("XLK") and not made(spx="f").open("XLK") and not made(dxy="r").open("XLK") and not made(own="f").open("XLK") and made(xlk="f", own="r").open("XLK")
    assert made(spx="f").open("TLT") and not made(dxy="r").open("TLT") and not made(own="f").open("TLT")
    w = made(spx="f", dxy="r")
    assert w.open("SGOV") and w.open("BTC", "outside") and G.Gate().open("BIL", "cash")
    assert w.label("AAPL", "STRONG BUY") == "WATCH" and made().label("AAPL", "STRONG BUY") == "STRONG BUY"
    buys, watch = w.split([{"ticker": "AAPL"}, {"ticker": "SGOV"}])
    assert [x["ticker"] for x in buys] == ["SGOV"] and watch[0]["copp"]["by"] == ["spx", "dxy"]
    assert not w.market()["open"] and "S&P 500" in w.market()["why"] and "dollar" in w.market()["why"] and made().market()["open"]


def test_weekly_bank_grows_splits_and_forgets():
    bank = {"day": "2026-12-29", "weeks": [G.day_number("2026-12-21"), G.day_number("2026-12-28")], "names": {"A": [0, [10.0, 20.0]], "OLD": [0, [5.0, 6.0]]}}
    tail = {"2026-12-31": {"A": [0, 0, 0, 5.5, 1, 5.5, 22.0], "NEW": [0, 0, 0, 7.0, 1, 7.0, 7.0], "B": [0, 0, 0, 3.0, 1, 3.0, 3.0]}, "2027-01-04": {"A": [0, 0, 0, 6.0, 1, 6.0, 6.0], "NEW": [0, 0, 0, 7.5, 1, 7.5, 7.5]}}
    B.extend(bank, sorted(tail), tail, {"A": [("2027-01-04", 4.0)]}, {"NEW": "OLD"})
    assert bank["names"]["A"] == [0, [2.5, 5.5, 6.0]] and bank["names"]["NEW"] == [0, [5.0, 7.0, 7.5]] and bank["names"]["B"] == [1, [3.0]] and "OLD" not in bank["names"]
    assert bank["day"] == "2027-01-04" and len(bank["weeks"]) == 3
    keep = B.KEEP_WEEKS
    try:
        B.KEEP_WEEKS = 2
        B.extend(bank, [], {}, {}, {})
        assert bank["names"]["A"] == [0, [5.5, 6.0]] and bank["names"]["B"] == [0, [3.0]] and len(bank["weeks"]) == 2
    finally:
        B.KEEP_WEEKS = keep


def test_kinds_and_the_two_documents():
    cols = ["table", "ticker", "name", "isdelisted", "sector"]
    tick = {"columns": cols, "rows": [["SEP", "AAPL", "Apple", "N", "Technology"], ["SEP", "GONE", "x", "Y", "Energy"], ["SEP", "ODD", "Odd", "N", None], ["SFP", "XLK", "Tech fund", "N", None],
                                      ["SFP", "TLT", "20+ Year Treasury Bond", "N", None], ["SFP", "SGOV", "0-3 Month Treasury Bond ETF", "N", None], ["SFP", "GLDX", "Gold trust", "N", None]]}
    funds = {"columns": ["t", "cls", "name"], "rows": [["XLK", "Equity", "Technology Select"], ["TLT", "Fixed Income", "20+ Year Treasury Bond"], ["SGOV", "Fixed Income", "iShares 0-3 Month Treasury Bond ETF"]]}
    k = B.kinds(tick, funds)
    assert {t: v[:2] for t, v in k.items()} == {"AAPL": ("s", "XLK"), "ODD": ("s", None), "XLK": ("f", None), "TLT": ("o", None), "SGOV": ("c", None), "GLDX": ("o", None)}
    rows = wave()
    weeks = [G.monday(d) for d, _ in rows]
    bank = {"day": G.iso(rows[-1][0]), "weeks": weeks, "names": {t: [0, [c for _, c in rows]] for t in ("AAPL", "XLK", "TLT", "SGOV")}}
    bank["names"]["ODD"] = [0, [c for _, c in rows[:-3]]]
    today = G.iso(rows[-1][0] + 1)
    made_at = today + "T12:05:00Z"
    names = B.names_doc(bank, k, today, made_at)
    assert names["rows"]["AAPL"][:3] == ["s", "XLK", G.reading(rows, today)["s"]] and names["rows"]["ODD"][2] is None and names["week"] == G.iso(rows[-1][0])
    lines = {"spx": B.line("^GSPC", "S&P 500", rows, today, True), "dxy": B.line("DX", "Dollar", rows, today, True), "sectors": [B.line("XLK", "Technology", rows, today)]}
    doc = B.document(lines, names, today, made_at, [])
    assert doc["week"] == today_friday(rows) and doc["good_until"].startswith(G.iso(rows[-1][0] + 9)) and doc["counts"]["stocks"]["names"] == 2 and not doc["now"]["open"]
    assert len(doc["market"]["spx"]["hist"][1]) == doc["market"]["spx"]["n"] and doc["counts"]["stocks"]["open"] == 0
    json.dumps(doc, allow_nan=False)


def today_friday(rows):
    return G.iso(rows[-1][0])


if __name__ == "__main__":
    bad = 0
    for name, fn in sorted(globals().items()):
        if name.startswith("test_") and callable(fn):
            try:
                fn()
                print("ok", name)
            except Exception as exc:  # noqa: BLE001
                import traceback
                traceback.print_exc()
                bad += 1
                print("FAIL", name, exc)
    sys.exit(bad)
