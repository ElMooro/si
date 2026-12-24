"""Sharadar desk: made-up rows only. python3 run_tests.py"""
import base64
import gzip
import json
import os
import sys
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
for p in ("../source", "../../../shared"):
    sys.path.insert(0, os.path.join(HERE, p))
import lambda_function as L  # noqa: E402
import private_artifact as PA  # noqa: E402
import sd_build as D  # noqa: E402
import sharadar_api as SA  # noqa: E402
import sharadar_bank as B  # noqa: E402
import sharadar_cover as C  # noqa: E402

DAY = "2026-12-23"


class Body:
    def __init__(self, b):
        self.b = b

    def read(self):
        return self.b


class S3:
    def __init__(self):
        self.o = {}

    def put_object(self, Bucket, Key, Body, **kw):
        self.o[Key] = Body

    def get_object(self, Bucket, Key):
        return {"Body": Body(self.o[Key])}

    def list_objects_v2(self, Bucket, Prefix, **kw):
        return {"Contents": [{"Key": k, "Size": len(v)} for k, v in sorted(self.o.items()) if k.startswith(Prefix)]}


def bank():
    s3 = S3()
    B.put_json(s3, B.STATE, {"sep_last_day": DAY, "last_run": "2026-12-24T11:50:00+00:00", "history": {"sep": {"rows": 9, "at": "2026-12-24T01:00:00+00:00"}}})
    T = [("SEP", "AAA", "Alpha Inc", "N"), ("SEP", "BBB", "Beta Corp", "N"), ("SEP", "OLD", "Alpha Old", "Y"), ("SFP", "SPY", "S&P 500 fund", "N"), ("SFP", "QQQ", "Growth fund", "N"), ("SF1", "AAA", "Alpha Inc", "N")]
    rows = [[dict(table=a, ticker=t, name=n, isdelisted=x, sector="Tech", firstpricedate="2000-01-03", lastpricedate=DAY).get(c) for c in B.TICKER_COLS] for a, t, n, x in T]
    B.put_json(s3, "sharadar-bank/tickers.json.gz", {"columns": list(B.TICKER_COLS), "rows": rows})
    B.put_json(s3, "sharadar-bank/sp500.json", {"current": ["AAA"], "changes": [["2010-05-03", "added", "AAA", "Alpha Inc", None, None]]})
    for kind, px in (("sep", {"AAA": 110, "BBB": 50}), ("sfp", {"SPY": 600, "QQQ": 500})):
        B.put_json(s3, B.day_key(kind, DAY), {t: [p, p, p, p, 1000, p, p] for t, p in px.items()})
        B.put_json(s3, B.day_key(kind, "2026-12-22"), {t: [p, p, p, p, 1000, p / 1.1, p] for t, p in px.items()})
    B.put_json(s3, B.day_key("daily", DAY), {"AAA": [1000, 1100, 20, 3, 4, 15, 12], "BBB": [90000, 1, 1, 1, 1, 1, 1]})
    for q in ("2025-09-30", "2026-06-30", "2026-09-30"):
        units = {"2025-09-30": 100, "2026-06-30": 200, "2026-09-30": 210}[q]
        text = "ticker,investorid,securitytype,date,value,units\nAAA,7,SHR,%s,21.0,%d\nAAA,8,SHR,%s,9,5\nAAA,7,PUT,%s,1,1\nAAAB,7,SHR,%s,9,9\nQQQ,7,FND,%s,3,3\n" % (q, units, q, q, q, q)
        s3.o["sharadar-bank/sf3/%s.csv.gz" % q] = gzip.compress(text.encode())
        B.put_json(s3, "sharadar-bank/sf3b/%s.json.gz" % q, {"rows": [["7", "Big Fund"]] + ([["8", "New Fund"]] if q == "2026-09-30" else [])})
    return s3


CALLS = []


def fake(table, params=None, per_page=10000, max_pages=200):
    CALLS.append((table, dict(params or {})))
    if table == "METRICS":
        return iter([{"ticker": "AAA", "date": DAY, "return1y": "25", "high52w": 120, "low52w": 60}, {"ticker": "SPY", "date": DAY, "return1y": 0.1}])
    if table == "INDICATORS":
        return iter([{"table": "SF1", "indicator": "revenue", "title": "Revenues", "description": "Sales", "unittype": "currency"}, {"table": "EVENTCODES", "indicator": "22", "title": "Results"}])
    if table in ("SEP", "SFP"):
        return iter([{"ticker": "AAA", "date": d, "open": 1, "high": 2, "low": 1, "close": 2, "volume": 5, "closeadj": 2, "closeunadj": 4} for d in (DAY, "2026-12-22")])
    if table == "SF1":
        return iter([{"ticker": "AAA", "dimension": k, "calendardate": "2026-09-30", "date": "2026-11-01", "datekey": "2026-11-01", "revenue": 5, "zz": None, "assets": 9} for k in ("ARQ", "MRQ")])
    if table == "SF2":
        return iter([dict(filingdate="2026-12-0%d" % i, transactiondate="2026-12-01", ownername="P%d" % i, transactioncode="P" if i < 3 else "A", securityadcode="NA", transactionvalue=100, rownum=1, isdirector="Y") for i in (1, 2, 3)])
    if table == "ACTIONS":
        return iter([{"date": "2020-08-31", "action": "split", "value": 4}])
    if table == "EVENTS":
        return iter([{"date": "2026-11-01", "eventcodes": "22|91"}])
    return iter([])


class Desk(unittest.TestCase):
    def setUp(self):
        L._W.clear()
        CALLS.clear()
        SA.rows, self.old = fake, SA.rows
        self.s3 = bank()
        PA.service_headers, self.sh = lambda: {"X-JH-Service-Token": "right"}, PA.service_headers
        B.s3c, self.c = lambda: self.s3, B.s3c

    def tearDown(self):
        SA.rows, PA.service_headers, B.s3c = self.old, self.sh, self.c

    def http(self, path, q=None, token="right", method="GET"):
        r = L.lambda_handler({"rawPath": path, "queryStringParameters": q, "headers": {"x-jh-service-token": token} if token else {}, "requestContext": {"http": {"method": method}}}, None)
        body = gzip.decompress(base64.b64decode(r["body"])) if r.get("isBase64Encoded") else r["body"]
        return r["statusCode"], json.loads(body), r

    def test_a_stranger_gets_nothing(self):
        for tok in ("", "wrong"):
            code, doc, _ = self.http("/board", token=tok)
            self.assertEqual((code, list(doc)), (401, ["error"]))
        self.assertEqual(CALLS, [])
        self.assertEqual(self.http("/board", method="POST")[0], 405)
        self.assertEqual(self.http("/other")[0], 404)

    def test_board_sp500_first_then_members_then_size(self):
        code, d, r = self.http("/board")
        self.assertEqual(code, 200)
        self.assertIn("no-store", r["headers"]["Cache-Control"])
        self.assertEqual([x[0] for x in d["rows"]], ["SPY", "AAA", "BBB", "QQQ"])
        a = dict(zip(d["columns"], d["rows"][1]))
        self.assertEqual((a["sp"], a["y1"], a["mcap"], a["pe"], a["d1"]), (1, 0.25, 1000, 20, 0.1))
        self.http("/board")
        self.assertEqual(sum(1 for c in CALLS if c[0] == "METRICS"), 1)            # kept for the day
        self.assertTrue(all(k.startswith("sharadar-bank/") for k in self.s3.o))       # nothing leaves the private bank

    def test_ticker_parts(self):
        self.assertEqual(self.http("/ticker", {"t": "aaa", "part": "info"})[1]["index_moves"], [["2010-05-03", "added"]])
        p = self.http("/ticker", {"t": "AAA", "part": "prices"})[1]
        self.assertEqual([x[0] for x in p["rows"]], ["2026-12-22", DAY])
        f = self.http("/ticker", {"t": "AAA", "part": "fin"})[1]
        self.assertEqual(f["columns"], ["calendardate", "datekey", "reportperiod", "fiscalperiod", "revenue", "assets"])
        self.assertEqual(sorted(f["dims"]), ["ARQ", "MRQ"])
        i = self.http("/ticker", {"t": "AAA", "part": "insiders"})[1]
        self.assertEqual(i["months"], [["2026-12", 2, 0, 200, 0]])
        self.assertEqual(i["rows"][0][4], "granted")
        n = self.http("/ticker", {"t": "AAA", "part": "news"})[1]
        self.assertEqual([x[2] for x in n["rows"]], ["Results; code 91", "split"])
        h = self.http("/ticker", {"t": "AAA", "part": "holders"})[1]
        self.assertEqual(h["rows"][0], ["Big Fund", 210000, 21000000, 0.05, 1.1])
        self.assertEqual(h["rows"][1][3:], [None, None])                              # a fund new to filing did not buy that day
        self.assertEqual(self.http("/ticker", {"t": "ZZZ", "part": "info"})[0], 422)
        self.assertEqual(self.http("/ticker", {"t": "A;B", "part": "info"})[0], 422)

    def test_find_and_rows(self):
        self.assertEqual([x["t"] for x in self.http("/find", {"q": "alpha"})[1]["rows"]], ["AAA", "OLD"])
        r = self.http("/rows", {"table": "SEP", "t": "AAA"})[1]
        self.assertEqual((r["of"], r["columns"][:2], r["rows"][0][1]), (2, ["ticker", "date"], DAY))
        self.assertEqual(self.http("/rows", {"table": "SF3"})[0], 422)
        self.assertEqual(self.http("/rows", {"table": "nope"})[0], 422)
        self.assertEqual(self.http("/rows", {"table": "SEP", "from": "2026-13-40"})[0], 422)
        self.http("/rows", {"table": "SF1", "t": "AAA", "dim": "MRQ"})
        self.assertEqual(CALLS[-1][1]["dimension"], "MRQ")

    def test_a_refusal_is_said_plainly_and_rests(self):
        def no(*a, **k):
            CALLS.append("x")
            SA._S["blocked"] = "Sharadar HTTP 429"
            raise SA.Blocked("Sharadar HTTP 429 secret detail")
        SA.rows = no
        for _ in range(3):
            code, d, _r = self.http("/ticker", {"t": "AAA", "part": "prices"})
            self.assertEqual(code, 422)
            self.assertNotIn("secret", json.dumps(d))
        self.assertEqual(len(CALLS), 1)
        SA._S["blocked"] = None

    def test_an_etf_is_held_as_fund_units(self):
        x = D.fund_totals([{"calendardate": "2026-09-30", "shrholders": 3, "fndholders": 900, "shrvalue": 1, "fndvalue": 50, "shrunits": None, "fndunits": 7}])
        self.assertEqual(x["rows"][0][:4], ["2026-09-30", 900, 7, 51])

    def test_split_is_not_buying(self):
        a, b = {i: [40, 1] for i in range(6)}, {i: [10, 1] for i in range(6)}
        self.assertEqual(D.split_factor(a, b), 4)


class Cover(unittest.TestCase):
    def test_gaps(self):
        self.assertEqual(C.day_gaps(["2026-12-18", "2026-12-22"]), ["2026-12-21"])
        self.assertEqual(C.day_gaps(["2026-12-24", "2026-12-28"]), [])                 # Christmas and a weekend
        self.assertEqual(C.month_gaps(["2025-11", "2026-02"]), ["2025-12", "2026-01"])
        self.assertEqual(C.quarter_gaps(["2026-03-31", "2026-09-30"]), ["2026-06-30"])

    def test_public_document_holds_counts_only(self):
        from datetime import datetime, timezone
        s3 = bank()
        B.put_json(s3, "sharadar-bank/m/sep.json.gz", {"t": {"AAA": {"2025-12": ["2025-12-31", 77.77, 5], "2026-12": [DAY, 110.11, 5]}}})
        C.heavy(s3, log=lambda *a: None)
        d = C.light(s3, B.state(s3), datetime(2026, 12, 24, 12, tzinfo=timezone.utc))
        x = {t["code"]: t for t in d["tables"]}
        self.assertEqual(len(x), 14)
        self.assertEqual((x["SEP"]["first"], x["SEP"]["last"], x["SEP"]["late"]), ("2026-12-22", DAY, 0))
        self.assertEqual(x["SF3"]["gaps"], ["2025-12-31", "2026-03-31"])
        self.assertEqual(d["names"], [["2025-12", 1, None], ["2026-12", 1, None]])
        text = s3.o[C.DOC].decode()
        for word in ("77.77", "110.11", "Alpha", "AAA", "Big Fund"):
            self.assertNotIn(word, text)


if __name__ == "__main__":
    unittest.main()
