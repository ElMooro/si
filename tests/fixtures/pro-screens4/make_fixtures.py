"""Build the synthetic fixtures for tests/pro-screens4-page.test.js by running the central bank engine against fake
BIS files. Every number here is made up (step patterns); nothing is real data. Run from the repo root:
    python3 tests/fixtures/pro-screens4/make_fixtures.py
"""
import gzip
import io
import json
import math
import os
import sys
from datetime import date, timedelta

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))
OUT = os.path.dirname(os.path.abspath(__file__))
sys.path[:0] = [os.path.join(ROOT, "aws/shared"), os.path.join(ROOT, "aws/lambdas/justhodl-central-banks/source")]
import lambda_function as L  # noqa: E402


class FakeS3:
    def __init__(self, seed):
        self.store = dict(seed)

    def get_object(self, Bucket, Key):
        if Key not in self.store:
            raise KeyError(Key)
        return {"Body": io.BytesIO(self.store[Key])}

    def put_object(self, Bucket, Key, Body, **k):
        self.store[Key] = Body


AREAS = {"US": (5, 0), "XM": (3, 1), "CN": (4, 2), "JP": (0.5, 3), "GB": (4.5, 4), "BR": (11, 5), "TR": (20, 6),
         "AU": (3.5, 7), "AR": (30, 8), "DE": (4, 9), "MX": (7, 10), "PL": (5, 11)}
END = date(2026, 12, 10)


def policy():
    out = ["FREQ,REF_AREA,TIME_PERIOD,OBS_VALUE"]
    for a, (base, k) in AREAS.items():
        d = date(1999, 1, 1) if a == "XM" else date(1995, 1, 1)
        end = date(1998, 12, 31) if a == "DE" else date(2025, 7, 10) if a == "AR" else END
        while d <= end:
            t = (d - date(1995, 1, 1)).days
            step = round(1.5 * math.sin(t / (700 + 60 * k) + k), 1)   # moves of 0.1 points, a few a year
            v = max(0.0, base + step)
            if a == "BR":
                v += (t % 3) * 0.07                                   # a rate that moves most days
            out.append("D,%s,%s,%.3f" % (a, d.isoformat(), v))
            d += timedelta(days=1)
    return "\n".join(out)


def cpi():
    out = ["FREQ,REF_AREA,UNIT_MEASURE,TIME_PERIOD,OBS_VALUE"]
    for a, (base, k) in AREAS.items():
        for y in range(1994, 2027):
            for m in range(1, 13):
                if (y, m) <= (2026, 10):
                    out.append("M,%s,771,%d-%02d,%.2f" % (a, y, m, 2 + math.sin((y * 12 + m) / 9 + k)))
    return "\n".join(out)


ef = {"year": 2026, "imf": {"rows": [
    {"id": "USA", "ppp_bn": 30000, "v": {"PCPIPCH": {"next": 2.5}}}, {"id": "CHN", "ppp_bn": 40000, "v": {"PCPIPCH": {"next": 1.0}}},
    {"id": "DEU", "ppp_bn": 6000}, {"id": "FRA", "ppp_bn": 4000}, {"id": "EURO", "v": {"PCPIPCH": {"next": 2.0}}},
    {"id": "JPN", "ppp_bn": 6500}, {"id": "GBR", "ppp_bn": 4200}, {"id": "BRA", "ppp_bn": 4500}, {"id": "TUR", "ppp_bn": 3500},
    {"id": "AUS", "ppp_bn": 1800}, {"id": "ARG", "ppp_bn": 1400}, {"id": "MEX", "ppp_bn": 3300}, {"id": "POL", "ppp_bn": 1800}]}}
fs = FakeS3({L.EF: json.dumps(ef).encode()})
L.s3 = lambda: fs
L.MIN_AREAS = 3
L.http_text = lambda url, **k: policy() if "CBPOL" in url else cpi()
print(L.lambda_handler())
doc = json.loads(fs.store[L.DOC])
doc["generated"] = "2026-12-15T07:12:00+00:00"
hist = json.loads(gzip.decompress(fs.store[L.HIST]))
hist["generated"] = doc["generated"]
json.dump(doc, open(os.path.join(OUT, "central-banks.json"), "w"), separators=(",", ":"))
json.dump(hist, open(os.path.join(OUT, "central-banks-history.json"), "w"), separators=(",", ":"))
