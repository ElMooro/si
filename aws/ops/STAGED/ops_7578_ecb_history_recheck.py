#!/usr/bin/env python3
"""ops 7578 - why the ECB survey of forecasters (SPF) series was refused in ops 7577 and why HICP services starts in
2018, then run justhodl-ecb-history once more with excess liquidity and balance sheet added and check the page series.

Khalid, 2026-12-12: "On my favorites: Improve what needs to be improved ...". Read-only probes plus one engine run.
"""
from pathlib import Path
import collections
import csv
import io
import json
import sys
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7578_ecb_history_recheck"
UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/156.0 Safari/537.36"


def shape(r, key):
    url = "https://data-api.ecb.europa.eu/service/data/%s?format=csvdata&startPeriod=1997-01-01" % key
    try:
        text = urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": UA, "Accept": "text/csv"}), timeout=60).read().decode()
    except Exception as e:  # noqa: BLE001
        r.log("%s: %s" % (key, str(e)[:120])); return
    rows = list(csv.DictReader(io.StringIO(text.lstrip("﻿"))))
    c = {f: collections.Counter(x.get(f, "") for x in rows) for f in ("UNIT", "UNIT_MULT", "FREQ", "OBS_STATUS")}
    per = collections.Counter(x.get("TIME_PERIOD") for x in rows)
    r.log("%s: %d rows, %s, duplicate periods %d, first %s" % (key, len(rows), {k: dict(v) for k, v in c.items()},
          sum(1 for v in per.values() if v > 1), rows[0].get("TIME_PERIOD") if rows else None))


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    with report(NAME) as r:
        r.heading("ops 7578 - ECB history recheck")
        r.section("CSV shapes")
        for k in ("SPF/Q.U2.HICP.POINT.LT.Q.AVG", "HICP/M.U2.N.SERV00.4D0.ANR", "ILM/D.U2.C.EXLIQ.U2.EUR"):
            shape(r, k)
        r.section("Engine run")
        lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=660, retries={"max_attempts": 0}))
        r.kv(last_modified=lam.get_function_configuration(FunctionName="justhodl-ecb-history").get("LastModified"))
        out = lam.invoke(FunctionName="justhodl-ecb-history", InvocationType="RequestResponse")
        r.log("invoke: %s %s" % (out.get("StatusCode"), out["Payload"].read().decode()[:300]))
        s3 = boto3.client("s3", region_name="us-east-1")
        man = json.loads(s3.get_object(Bucket="justhodl-dashboard-live", Key="data/ecb-hist/_manifest.json")["Body"].read())
        r.kv(fresh=man["quality"].get("fresh_series"), total=man["quality"].get("total_series"), errors=json.dumps(man.get("errors"))[:300])
        bad = []
        for x in man["series"]:
            q = x.get("quality", {})
            if q.get("status") != "fresh":
                r.log("not fresh: %-24s %-11s %s %s" % (x["id"], q.get("status"), x.get("latest_date"), q.get("reason", "")))
                bad.append(x["id"])
        for sid in ("spf_longterm", "excess_liquidity", "balance_sheet", "indprod_total", "indprod_energy", "manuf_turnover", "hicp_services"):
            x = next((y for y in man["series"] if y["id"] == sid), {})
            r.log("%-18s %s %s %s first %s" % (sid, x.get("quality", {}).get("status"), x.get("latest_date"), x.get("last_observed_value"), x.get("first_date")))
        must = {"spf_longterm", "excess_liquidity", "balance_sheet"}
        if must & set(bad):
            r.fail("still not fresh: %s" % sorted(must & set(bad)))
        else:
            r.ok("%d of %d fresh" % (man["quality"].get("fresh_series"), man["quality"].get("total_series")))


if __name__ == "__main__":
    main()
