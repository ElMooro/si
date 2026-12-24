"""justhodl-smart-money-holdings offline tests (v2.0.0): the institutions documents re-laid by stock, same fields as before.

Run: python3 aws/lambdas/justhodl-smart-money-holdings/tests/run_tests.py
"""
from io import BytesIO
import json
import os
import sys

os.environ.setdefault("AWS_DEFAULT_REGION", "us-east-1")
HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "source"))
import lambda_function as L  # noqa: E402

COLS = ["manager", "shares", "value_usd", "pct_of_book", "change_sh", "change_usd", "status"]


class S3:
    def __init__(self, files):
        self.files, self.out = files, {}

    def get_object(self, Bucket, Key):
        return {"Body": BytesIO(json.dumps(self.files[Key]).encode())}

    def put_object(self, **k):
        self.out[k["Key"]] = json.loads(k["Body"])


def docs(stocks=600):
    ms = [{"cik": int(c), "n": 3, "value": 10 ** 9 - i, "holdings": [["AAPL", "Apple Inc.", 10, 6 * 10 ** 8, 60.0, 0, 0, "unchanged"], [None, "Unnamed", 1, 5, 0.0, 0, 0, "new"]]}
          for i, (c, _n) in enumerate(L.CONCENTRATED_FUNDS)]
    ms = [m for m in ms if m["cik"] != 1835549]
    table = {"T%d" % i: {"n": "Name %d" % i, "h": [[1067983, 1, 6_000_000, 0.01, 0, 0, "unchanged"]]} for i in range(stocks)}
    table["AAPL"] = {"n": "Apple Inc.", "h": [[895421, 9, 9 * 10 ** 9, 1.0, 0, 0, "unchanged"], [1067983, 10, 6 * 10 ** 8, 60.0, 0, 0, "unchanged"], [2026053, 1, 10 ** 8, 7.0, 0, 0, "added"],
                                              [921669, 0, 0, 0.0, -5, -10 ** 8, "closed"]]}
    table["TINY"] = {"n": "Tiny", "h": [[1067983, 1, 100, 0.0, 0, 0, "unchanged"]]}
    f = {"period": "2026-09-30", "prior": "2026-06-30", "generated_at": "g", "version": "1.3.0", "managers": ms}
    return f, {"period": "2026-09-30", "columns": COLS, "stocks": table}


def run(f, t):
    L.s3 = S3({L.FOLLOWED_KEY: f, L.FOLLOWED_STOCKS_KEY: t})
    L.lambda_handler({}, None)
    return L.s3.out[L.S3_KEY]


def test_who_holds_each_stock():
    d = run(*docs())
    a = d["holdings"]["AAPL"]
    assert [h["name"] for h in a["holders"]] == ["Berkshire Hathaway", "Pershing Square Capital"], "the roster only, holders only"
    assert (a["max_pct_of_fund"], a["n_high_conviction"], a["n_flagship"], a["issuer_name"]) == (60.0, 2, 1, "Apple Inc.")
    assert "TINY" not in d["holdings"] and "T1" in d["holdings"]
    assert a["holders"][0] == {"cik": "0001067983", "name": "Berkshire Hathaway", "shares": 10, "value": 6 * 10 ** 8, "pct_of_fund": 60.0}


def test_every_manager_of_the_roster_is_read():
    d = run(*docs())
    assert d["n_funds_scanned"] == len(L.CONCENTRATED_FUNDS) - 1 and d["no_report_this_quarter"] == ["Engine No. 1"]
    assert d["as_of_quarter"] == "Q3 2026" and (d["year"], d["quarter"]) == (2026, 3)
    assert d["funds"][0]["top_holdings"] == [{"symbol": "AAPL", "shares": 10, "value": 6 * 10 ** 8, "name": "Apple Inc.", "title_class": None, "pct_of_fund": 60.0}]


def test_the_last_file_stands_when_the_source_is_short():
    for change in ("few", "quarter"):
        f, t = docs(10 if change == "few" else 600)
        if change == "quarter":
            t["period"] = "2026-06-30"
        try:
            run(f, t)
        except RuntimeError as e:
            assert "last file stands" in str(e) and L.s3.out == {}
        else:
            raise AssertionError(change)


def test_every_filer_number_has_its_real_name():
    sys.path.insert(0, os.path.join(HERE, "..", "..", "..", "..", "tests"))
    import test_manager_rosters
    test_manager_rosters.check("justhodl-smart-money-holdings")


if __name__ == "__main__":
    tests = [v for k, v in sorted(globals().items()) if k.startswith("test_")]
    for t in tests:
        t()
    print("%d tests passed" % len(tests))
