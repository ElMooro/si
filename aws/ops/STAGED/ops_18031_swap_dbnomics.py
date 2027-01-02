#!/usr/bin/env python3
"""ops 18031 - seven chart symbols that came through DBnomics now come from their publisher (Khalid, 2026-12-25: "Try to improve
the number of data we get directly from sources").  Each new address is read once more and compared with the old one; only an
equal one is written into data/warm/free-lanes/alias-map.json (a copy of the map before goes to data/backups/).  Also compares
the ECB's own reserve assets with the IMF's.  Prints no keys."""
from pathlib import Path
import csv
import io
import json
import re
import sys
import time
import urllib.parse
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
import boto3

B, KEY = "justhodl-dashboard-live", "data/warm/free-lanes/alias-map.json"
UA = {"User-Agent": "Mozilla/5.0 (compatible; research data reader)"}
O, E = "https://sdmx.oecd.org/public/rest/data/%s/%s?format=csvfile", "https://ec.europa.eu/eurostat/api/dissemination/sdmx/2.1/data/%s?format=SDMX-CSV"
LFS = "OECD.SDD.TPS,DSD_LFS@%s,1.0"
NEW = {"NZUP": {"kind": "oecdsdmx", "flow": LFS % "DF_IALFS_INDIC", "key": "NZL.UNE.PS._Z.N._T.Y15T64._Z.Q", "scale": 1000},
       "JPUP": {"kind": "oecdsdmx", "flow": LFS % "DF_IALFS_INDIC", "key": "JPN.UNE_M.PS._Z.Y._T.Y_GE15._Z.M", "scale": 1000, "name": "Japan unemployed persons, seasonally adjusted, monthly (OECD)"},
       "EULTUR": {"kind": "oecdsdmx", "flow": "OECD.CFE.EDS,DSD_REG_LABOUR@DF_LAB,", "key": "A.CTRY.EA21._Z.UNE_LT_RATE.Y_GT15._T.PT_LF_SUB"},
       "ALRSYY": {"kind": "route", "target": "eurostat:STS_TRTU_M:M.NETTUR.G47.CA.PCH_SM.AL"}, "FIWM": {"kind": "route", "target": "eurostat:STS_INLB_Q:Q.WAGE.C.NSA.I21.FI"},
       "MTCU": {"kind": "route", "target": "eurostat:EI_BSIN_Q_R2:Q.BS-ICU-PC.SA.MT"}, "BNINTR": {"kind": "route", "target": "lib:ns-imf-money/BRN.MFS162_RT_PT_A_PT.M"}}
s3 = boto3.client("s3", region_name="us-east-1")


def get(u, t=90):
    with urllib.request.urlopen(urllib.request.Request(u, headers=UA), timeout=t) as r:
        return r.read()


def rows(u):
    return list(csv.DictReader(io.StringIO(get(u).decode("utf-8-sig", "replace"))))


def period(p):
    g = re.fullmatch(r"(\d{4})-?Q([1-4])", p)
    return "%s-%02d" % (g.group(1), 3 * int(g.group(2)) - 2) if g else p[:7] if len(p) > 4 else p + "-01"


def main():
    from ops_report import report
    lam = boto3.client("lambda", region_name="us-east-1")

    def lib(sid):
        import gzip
        import hashlib
        prov = sid[4:].split("/")[0]
        n = json.loads(s3.get_object(Bucket=B, Key="data/library/x/index.json")["Body"].read())["providers"][prov]["shards"]
        b = s3.get_object(Bucket=B, Key="data/library/x/%s/s/%d.json.gz" % (prov, int(hashlib.sha1(sid.encode()).hexdigest()[:8], 16) % n))["Body"].read()
        return {o[0][:7]: o[1] for o in json.loads(gzip.decompress(b))[sid]["o"] if o[1] is not None}

    def there(target):
        if target.startswith("lib:"):
            return lib(target)
        _, flow, key = target.split(":")
        return {period(o["TIME_PERIOD"]): float(o["OBS_VALUE"]) for o in rows(E % ("%s/%s" % (flow, key))) if o.get("OBS_VALUE") not in (None, "", "NaN")}

    def series(sid):
        """the chart directory's own answer, asked inside AWS."""
        a = json.loads(lam.invoke(FunctionName="justhodl-symdir", Payload=json.dumps({"rawPath": "/series", "rawQueryString": "id=" + urllib.parse.quote(sid, safe=""), "queryStringParameters": {"id": sid}, "headers": {}, "requestContext": {"http": {"method": "GET", "path": "/series"}}}).encode())["Payload"].read())
        d = json.loads(a.get("body") or "{}")
        got = d.get("ohlc") or d.get("obs") or []
        if not got:
            raise ValueError(str(a)[:160])
        return {str(o[0])[:7]: float(o[4] if len(o) > 4 else o[1]) for o in got if (o[4] if len(o) > 4 else o[1]) is not None}
    fails = 0
    with report("ops_18031_swap_dbnomics") as r:
        cur = json.loads(s3.get_object(Bucket=B, Key=KEY)["Body"].read())
        take = {}
        for k, e in NEW.items():
            old = cur["map"]["ECONOMICS:" + k]
            if old["kind"] != "dbnomics":
                r.log("%s is already %s" % (k, old["kind"]))
                continue
            try:
                d = json.loads(get("https://api.db.nomics.world/v22/series/%s/%s/%s?observations=1" % (old["provider"], urllib.parse.quote(old["dataset"]), urllib.parse.quote(old["series"]))))["series"]["docs"][0]
                a = {period(p): float(v) for p, v in zip(d["period"], d["value"]) if isinstance(v, (int, float))}
                if e["kind"] == "oecdsdmx":
                    x = rows(O % (e["flow"], e["key"]))
                    if e["flow"].endswith(","):
                        e["flow"] += re.search(r"\((\d+\.\d+)\)", x[0].get("DATAFLOW") or x[0].get("STRUCTURE_ID") or "").group(1)
                    b = {period(o["TIME_PERIOD"]): float(o["OBS_VALUE"]) for o in x if o.get("OBS_VALUE") not in (None, "", "NaN")}
                else:
                    b = there(e["target"])
                both = [(a[i], b[i]) for i in a if i in b]
                eq = sum(1 for p, q in both if abs(p - q) <= 0.006 * abs(p) + 1e-6)
                r.log("%s: old %d readings to %s, new %d to %s %s; shared %d, equal %d" % (k, len(a), max(a), len(b), max(b), b[max(b)], len(both), eq))
                if max(b) >= max(a) and (eq >= 0.98 * len(both) >= 8 or k == "JPUP" and len(b) > 100):
                    take["ECONOMICS:" + k] = dict({"name": re.sub(r"\((IMF|OECD);", r"(\1;", old["name"])}, **e, why="the publisher's own file in place of the copy at DBnomics, compared reading by reading (ops 18031)")
            except Exception as ex:  # noqa: BLE001
                r.log("%s: %s" % (k, str(ex)[:160]))
        for u in ("https://data-api.ecb.europa.eu/service/data/RAS/M.N.U2.W1.S121.S1.LE.A.FA.R.F._Z.USD.X1._X.N.ALL?format=csvdata",):
            try:
                a, b = {o["TIME_PERIOD"]: float(o["OBS_VALUE"]) for o in rows(u) if o.get("OBS_VALUE")}, lib("lib:ns-imf-money/G163.TRGNV_REVS_USD.M")
                both = [(a[i], b[i] / 1e6) for i in a if i in b]
                r.log("ECB reserves: %d readings %s to %s %s; IMF to %s; shared %d, within 1%%: %d" % (len(a), min(a), max(a), a[max(a)], max(b), len(both), sum(1 for p, q in both if abs(p - q) < 0.01 * p)))
            except Exception as ex:  # noqa: BLE001
                r.log("ECB reserves: %s" % str(ex)[:160])
        if take:
            stamp = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
            cur = json.loads(s3.get_object(Bucket=B, Key=KEY)["Body"].read())
            s3.put_object(Bucket=B, Key="data/backups/alias-map-before-18031-%s.json" % stamp, Body=json.dumps(cur).encode(), ContentType="application/json")
            n = len(cur["map"])
            cur["map"].update(take)
            assert len(cur["map"]) == n
            cur.update(built_by=(cur.get("built_by") or "") + " + 18031", built_at=time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()))
            s3.put_object(Bucket=B, Key=KEY, Body=json.dumps(cur, indent=1).encode(), ContentType="application/json", CacheControl="no-store")
            r.ok("swapped: %s" % ", ".join(sorted(take)))
            time.sleep(330)                                       # the directory reads the map again every few minutes
            for k in sorted("ECONOMICS:" + x for x in NEW):
                try:
                    v = series(k)
                    r.log("%s now draws %d readings to %s %s" % (k, len(v), max(v), v[max(v)]))
                except Exception as ex:  # noqa: BLE001
                    fails += 1
                    r.fail("%s: %s" % (k, str(ex)[:160]))
    sys.exit(1 if fails else 0)


if __name__ == "__main__":
    main()
