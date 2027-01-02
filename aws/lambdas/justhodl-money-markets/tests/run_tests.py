"""The readers, the signs and one whole build of the Money markets engine on made-up figures: python3 aws/lambdas/justhodl-money-markets/tests/run_tests.py (no key, no network)"""
import datetime as dt
import json
import os
import sys

sys.path[:0] = [os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "source")]
import numpy as np  # noqa: E402

import mk_lands as A  # noqa: E402
import mk_run as R  # noqa: E402
import mk_signs as G  # noqa: E402
import mk_sources as X  # noqa: E402


def test_readers():
    b = X.bills('Date,"4 WEEKS BANK DISCOUNT","4 WEEKS COUPON EQUIVALENT","52 WEEKS BANK DISCOUNT"\n12/31/2026,4.18,4.26,4.59\n12/30/2026,4.11,4.19,\n')
    assert b == {"b:4": {"2026-12-31": 4.18, "2026-12-30": 4.11}, "b:52": {"2026-12-31": 4.59}}
    assert X.fred_rows({"observations": [{"date": "2026-12-30", "value": "4.20"}, {"date": "2026-12-31", "value": "."}]}) == {"2026-12-30": 4.2}
    assert X.nyfed({"refRates": [{"effectiveDate": "2026-12-30", "percentRate": 4.18}, {"effectiveDate": "2026-12-31"}]}) == {"2026-12-30": 4.18}
    assert X.iso("31-Dec-2026") == X.iso("31 Dec 2026") == X.iso("12/31/2026") == "2026-12-31"
    assert X.merge({"over": {"a": 1, "b": 2}}, {"over": {"b": 3}}) == {"over": {"a": 1, "b": 3}}


def test_signs():
    x = np.full(G.N, np.nan)
    a = G.at("2015-01-01")
    x[a:a + 1000] = np.tile([0., 2., 1., -1., 0.], 200)
    x[a + 900] = 60
    lv, m = G.levels(x, 1, (15, 30, 100))
    assert lv[a + 900] == 2 and np.nansum(lv[a + 400:a + 890]) == 0 and abs(m[a + 900]) <= 1
    assert not np.isfinite(lv[a + 5])                                           # no reading before the sign has a past
    assert G.levels(-x, -1, (15, 30, 100))[0][a + 900] == 2 and G.levels(-x, 0, (15, 30, 100))[0][a + 900] == 2
    assert G.spells(np.isin(np.arange(50), [3, 4, 9, 40]), 10) == [[3, 9], [40, 40]]
    assert G.turn(G.at("2025-12-31")) == "year end" and G.turn(G.at("2026-04-01")) == "quarter end" and G.turn(G.at("2026-10-30")) == "month end" and G.turn(G.at("2026-10-14")) is None
    hit = {"hit": 60, "base": 30, "luck": 20}
    assert G.verdict(hit, hit) == "held, luck possible" and G.verdict(hit, dict(hit, hit=10)) == "only before 2011" and G.verdict(None, hit) == "one period, leaned right"


def test_words():
    assert R.back("2026-03-31", 1) == "2026-02-28" and R.back("2024-02-29", 12) == "2023-02-28" and R.back("2026-01-02", days=7) == "2025-12-26"
    assert R.firm("JP MORGAN SECURITIES LLC") == "JPMorgan Securities" and R.firm("ROYAL BANK OF CANADA") == "Royal Bank of Canada" and R.firm("FIXED INCOME CLEARING CORP") == "Fixed Income Clearing"
    assert R.joined(["a"]) == "a" and R.joined(["a", "b", "c"]) == "a, b and c"
    s = R.Line("x", "x", "%", {"2026-12-28": 4., "2026-12-30": 4.1}, "g")
    assert s.on("2026-12-29") == 4. and s.on("2026-12-27") is None and s.on("2027-03-30") is None
    q = R.pack(s)
    assert q["t"] == [20815, 2] and q["v"] == [4., 4.1]


def made_up():
    """figures of the right shape and no meaning: calm but for one bad fortnight"""
    rng = np.random.default_rng(3)
    day0, end = dt.date(1996, 1, 1), dt.date(2026, 12, 30)
    days = [(day0 + dt.timedelta(n)).isoformat() for n in range((end - day0).days + 1) if (day0 + dt.timedelta(n)).weekday() < 5]
    weeks, months = days[2::5], sorted({d[:7] + "-01" for d in days})[:-1]
    D = {"fred": {}, "bills": {}, "nyfed": {"tgcr": {d: 4.0 for d in days[-900:]}}, "oecd": {}, "funds": {}}
    for k in X.FRED:
        weekly = k in ("COMPOUT", "FINCP", "NFINCP", "ABCOMP", "DTBSPCKCT2NWW", "LTDACBW027SBOG", "DPSACBW027SBOG", "WRESBAL", "WTREGEN")
        ds = months if k in ("IR3TIB01USM156N", "TOTRESNS", "SNDR", "NDR3MCD", "NDR12MCD", "MMNDR", "USREC") else weeks if weekly else days
        big = weekly or k in ("TOTRESNS", "SOFRVOL", "EFFRVOL", "RRPONTSYD") or k.startswith("MKT")
        v = (1000 if big else 4) + rng.normal(0, 5 if big else .01, len(ds))
        D["fred"][k] = {} if k in ("AMERIBOR", "AMBOR30T", "AMBOR90T") else dict(zip(ds, [0.0] * len(ds) if k == "USREC" else v.tolist()))
    D["fred"]["DFEDTAR"] = {d: 4.0 for d in days if d < "2008-12-16"}
    D["fred"]["DFEDTARU"] = {d: 4.1 for d in days if d >= "2008-12-16"}
    D["fred"]["DFEDTARL"] = {d: 3.9 for d in days if d >= "2008-12-16"}
    D["fred"]["SOFR"] = {d: v for d, v in D["fred"]["SOFR"].items() if d >= "2018-04-02"}
    for d in days:
        if "2019-09-16" <= d <= "2019-09-27":
            D["fred"]["SOFR"][d] = 7.0
    for c in A.LANDS:
        D["oecd"]["o0:" + c] = {d: 3.0 for d in months}
        D["oecd"]["o3:" + c] = {d: 3.2 for d in months}
    fund = {"n": 300, "net": 8e12, "types": [{"type": t, "funds": 100, "net_assets": 1e12, "wam_days": 30, "gross_yield_7d": .04, "daily_liquid_pct": .5} for t in ("Government", "Prime", "Single State")],
            "hold": [["U.S. Treasury Debt", 4e12], ["Certificate of Deposit", 1e12], ["Investment Company", 5e11], ["Other Instrument", 1e11]], "repo": {"total": 2e12}, "lent": [["BANK ONE LLC", 1e11]] * 12, "unsecured": [5e11, [["BANK TWO NA", 2e10]] * 12]}
    D["funds"] = {m[:7]: fund for m in months[-20:]}
    w = {"d": weeks, "window": [1.0] * len(weeks)}
    line = [round(1000 * 1.0003 ** n, 2) for n in range(len(days))]
    bad = (("1998-08-14", "1998-12-31"), ("2007-11-26", "2009-06-30"), ("2020-02-27", "2020-05-29"))
    line = [v * (.85 if any(a <= d <= b for a, b in bad) else 1) for d, v in zip(days, line)]
    board = [{"id": "spx", "w1": 1., "w4": 1., "w13": 1., "m12": 9.}, {"id": "all", "name": "All money market funds", "w1": -3.2, "w4": 1., "w13": 1., "m12": 9., "level": 8000.}]
    docs = {"flows": {"cols": {"w": ["d", "all", "assets"], "m": ["m", "a_all", "a_government", "a_prime"]}, "w": [[d, 1.0, 7000.0] for d in weeks], "m": [[m[:7], 7000.0, 6000.0, 1000.0] for m in months]},
            "flow_now": {"board": {"week": weeks[-1], "rows": board}}, "fedm": {"d": weeks, "repo": [0.0] * len(weeks), "sw": [0.1] * len(weeks)}, "loans": {"history": w}, "money": {},
            "gc": {"dates": days[500:6000], "values": [4.0] * 5500}, "policy": {"monthly": {"JP": {"start": "1996-01", "v": [3.0] * 370}}},
            "banks": {"rows": [{"area": a, "bank": "The bank", "rate": 3.0, "date": "2026-12-15"} for a in ["US"] + [q[0] for q in A.LANDS.values()]]}, "spx": {"d": days, "c": line}}
    return D, docs


def test_build():
    D, docs = made_up()
    doc, L = R.build(D, docs, [{"k": "fred", "name": "x", "ok": True, "newest": "2026-12-30", "at": None}])
    json.dumps(doc, allow_nan=False)
    assert doc["now"]["state"] == 0 and doc["read"]["tone"] == "good" and "calm" in doc["read"]["head"]
    assert len(doc["rows"]) >= 35 and len(L) > 100 and len(doc["abroad"]) == len(A.LANDS) + 1
    say = dict(doc["read"]["say"])
    assert "$3 billion left" in say["Money funds"] and say["For stocks"] and not any("nan" in v.lower() or "None" in v for v in say.values())
    assert doc["biggest"]["repo"][0]["d"].startswith("2019-09") and doc["biggest"]["repo"][0]["l"] == 3
    t = next(x for x in doc["test"]["signs"] if x["k"] == "repo")["crises"]["2019"]
    assert t["say"] == "with" and t["lead"] in (0, 1)
    n = {len(v) for v in doc["months"]["signs"].values()} | {len(doc["months"]["m"]), len(doc["months"]["sp"])}
    assert len(n) == 1 and doc["months"]["m"][0] == "1998-01"
    assert abs(sum(x[2] for x in doc["funds"]["hold"]) - 100) < .2 and len(doc["funds"]["lent"]) == 10
    x = {"n": "4-week Treasury bill", "u": "%", "c": "pt", "v": 4.18, "p": -.07, "d": "2026-12-31"}
    assert R.moved({"moved": ["a"], "rows_by": {"a": x}}) == "4-week Treasury bill fell 0.07 points to 4.18% on Dec 31." and "What moved" in say
    p = R.phone(doc)
    assert len(json.dumps(p)) < 60000 and p["tiles"] and len(p["signs"]) == 14
    assert R.teach({"crises": {"2008": {"say": "before", "lead": 73}, "1998": {"say": "after", "lead": -34}}, "early": {"hit": 82.4, "base": 32.0}, "late": {"hit": 8.5, "base": 21.6}}).endswith("Since 2011 it is 9 against 22, so stress alone is no reason to sell.")
    return doc, L, p


def test_numpy_is_the_one_pinned():
    """the engine brings its own numpy: a wrong file is never opened, a good one from the bank is used without asking the internet"""
    import hashlib
    import io
    import tempfile
    import zipfile
    import lambda_function as F
    b = io.BytesIO()
    with zipfile.ZipFile(b, "w") as z:
        z.writestr("numpy/__init__.py", "x = 1")
    good, asked = b.getvalue(), []

    class S3:
        def __init__(self, held):
            self.held, self.put = held, None

        def get_object(self, **k):
            if self.held is None:
                raise KeyError("none")
            return {"Body": io.BytesIO(self.held)}

        def put_object(self, **k):
            self.put = k["Body"]
    sha, web = hashlib.sha256(good).hexdigest(), lambda u: asked.append(u) or good
    for held, n in ((good, 0), (b"spoilt", 1), (None, 1)):
        s, asked[:] = S3(held), []
        with tempfile.TemporaryDirectory() as d:
            assert F.numbers(s, os.path.join(d, "np"), sha, web) and os.path.exists(os.path.join(d, "np", "numpy", "__init__.py"))
            assert len(asked) == n and s.put == (good if n else None)
    with tempfile.TemporaryDirectory() as d:
        try:
            F.numbers(S3(None), os.path.join(d, "np"), "0" * 64, web)
            raise AssertionError("a wrong file was opened")
        except RuntimeError:
            assert not os.path.exists(os.path.join(d, "np"))


def test_the_spare_knows_how_old_the_day_is():
    import mk_store as S
    at, held = dt.datetime(2027, 1, 1, 23, 51, tzinfo=dt.timezone.utc), S._S.get("c")

    class S3:
        def head_object(self, **k):
            assert k["Key"] == "data/money-markets.json"
            return {"LastModified": at}
    S._S["c"] = S3()
    try:
        assert R.age(at + dt.timedelta(hours=9)) == 9 and R.age(at + dt.timedelta(hours=28)) == 28
        S._S["c"] = None
        assert R.age() is None
    finally:
        S._S.pop("c")
        if held:
            S._S["c"] = held


def fixture(path):
    """what tests/money-markets-page.test.js draws the page from: the made-up build, the lines the page opens, their last years only"""
    import gzip
    doc, L, p = test_build()
    f = {"data/money-markets.json": doc, "data/money-markets/phone.json": p}
    for k, s in L.items():
        q = R.pack(s)
        n = max(0, len(q["t"]) - 420)
        f["data/money-markets/h/%s.json" % k] = dict(q, t=[sum(q["t"][:n + 1])] + q["t"][n + 1:], v=q["v"][n:])
    with open(path, "wb") as o, gzip.GzipFile(fileobj=o, mode="wb", mtime=0) as z:
        z.write(json.dumps(f, separators=(",", ":")).encode())


if __name__ == "__main__":
    if sys.argv[1:2] == ["fixture"]:
        sys.exit(fixture(sys.argv[2]))
    for k, f in list(globals().items()):
        if k.startswith("test_"):
            f()
            print("ok", k)
