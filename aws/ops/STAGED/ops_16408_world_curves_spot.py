#!/usr/bin/env python3
"""ops 16408 - the world curves page against the publishers' own pages, today and in the 1990s (read only).
  US 10Y-2Y, 10Y-3M     home.treasury.gov daily par yields, 1996 and this year
  BTP-Bund, OAT-Bund, Bono-Bund  European Central Bank, long-term rates for convergence (monthly averages since 1993)
  US-Japan 10Y          Treasury minus Japan's Ministry of Finance"""
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import csv
import datetime
import gzip
import io
import json
import sys
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
UA = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/131.0 Safari/537.36"}
T = "https://home.treasury.gov/resource-center/data-chart-center/interest-rates/daily-treasury-rates.csv/%d/all?type=daily_treasury_yield_curve&field_tdr_date_value=%d&page&_format=csv"
E = "https://data-api.ecb.europa.eu/service/data/IRS/M.IT+DE+FR+ES.L.L40.CI.0000.EUR.N.Z?format=csvdata"
MOF = "https://www.mof.go.jp/english/policy/jgbs/reference/interest_rate/historical/jgbcme_all.csv"
MOFN = "https://www.mof.go.jp/english/policy/jgbs/reference/interest_rate/jgbcme.csv"


def get(u):
    with urllib.request.urlopen(urllib.request.Request(u, headers=UA), timeout=90) as x:
        return x.read().decode("utf-8", "replace")


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", "us-east-1")

    def hist(i):
        b = s3.get_object(Bucket="justhodl-dashboard-live", Key="data/world-curves/h/%s.json" % i)["Body"].read()
        return json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)["p"]
    bad = []
    with report("ops_16408_world_curves_spot") as r:
        with ThreadPoolExecutor(8) as ex:
            t96, t00, tnow, ecb, mof, mofn = ex.map(get, (T % (1996, 1996), T % (2000, 2000), T % (2026, 2026), E, MOF, MOFN))
            H = dict(zip(("US2S10S", "US3M10Y", "BTPBUND", "OATBUND", "BONOBUND", "CUSJP10"), ex.map(hist, ("US2S10S", "US3M10Y", "BTPBUND", "OATBUND", "BONOBUND", "CUSJP10"))))

        def judge(name, pairs, lim, share=0.98):
            """pairs = [(day, ours, theirs)]"""
            if len(pairs) < 3:
                bad.append(name)
                return r.fail("%s: only %d days to compare" % (name, len(pairs)))
            gap = sorted(abs(a - b) for _d, a, b in pairs)
            good = sum(1 for g in gap if g <= lim + 1e-9) / len(gap)
            first, last = pairs[0], pairs[-1]
            t = "%s: %d days or months, %.1f%% within %.2f, middle gap %.3f, widest %.2f; %s ours %.2f theirs %.2f; %s ours %.2f theirs %.2f" % ((name, len(gap), good * 100, lim, gap[len(gap) // 2], gap[-1]) + first + last)
            (r.ok if good >= share else r.fail)(t)
            if good < share:
                bad.append(name)
        us = {}
        for t in (t96, t00, tnow):
            for x in csv.DictReader(io.StringIO(t)):
                d = datetime.datetime.strptime(x["Date"], "%m/%d/%Y").date().isoformat()
                us[d] = {k: float(x[c]) for k, c in (("3M", "3 Mo"), ("2", "2 Yr"), ("10", "10 Yr")) if x.get(c)}
        for i, a, b in (("US2S10S", "10", "2"), ("US3M10Y", "10", "3M")):
            for y in ("1996", "2000", "2026"):
                judge("%s %s against the US Treasury" % (i, y), [(x[0], x[1], round(us[x[0]][a] - us[x[0]][b], 2)) for x in H[i] if x[0][:4] == y and len(us.get(x[0], {})) == 3], 0.011)
        e = {}
        for x in csv.DictReader(io.StringIO(ecb)):
            if x["OBS_VALUE"]:
                e.setdefault(x["REF_AREA"], {})[x["TIME_PERIOD"]] = float(x["OBS_VALUE"])
        for i, c in (("BTPBUND", "IT"), ("OATBUND", "FR"), ("BONOBUND", "ES")):
            m = {}
            for x in H[i]:
                m.setdefault(x[0][:7], []).append(x[1])
            for lo, hi in (("1993-01", "1999-12"), ("2000-01", "2012-12"), ("2013-01", "2026-11")):
                judge("%s %s to %s against the ECB's monthly averages" % (i, lo, hi), [(k, round(sum(v) / len(v), 3), round(e[c][k] - e["DE"][k], 3)) for k, v in sorted(m.items()) if lo <= k <= hi and k in e[c] and k in e["DE"]], 0.2, 0.9)
        jp = {}
        for t in (mof, mofn):
            rows = list(csv.reader(io.StringIO(t)))
            h = next(k for k, x in enumerate(rows) if x and x[0] == "Date")
            c = rows[h].index("10Y")
            for x in rows[h + 1:]:
                try:
                    y, mo, d = x[0].split("/")
                    jp["%s-%02d-%02d" % (y, int(mo), int(d))] = float(x[c])
                except (ValueError, IndexError):
                    pass
        judge("CUSJP10 against the Treasury minus Japan's Ministry of Finance", [(x[0], x[1], round(us[x[0]]["10"] - jp[x[0]], 3)) for x in H["CUSJP10"] if x[0] in jp and "10" in us.get(x[0], {})], 0.011)
        r.kv(problems=len(bad))
    if bad:
        sys.exit(1)


if __name__ == "__main__":
    main()
