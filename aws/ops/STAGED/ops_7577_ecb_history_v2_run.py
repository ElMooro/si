#!/usr/bin/env python3
"""ops 7577 - run justhodl-ecb-history 2.0 once (Saturday: its weekday schedule does not run today) and check that
the euro-area series the ECB page draws are current again.

Khalid, 2026-12-12: "On my favorites: Improve what needs to be improved and add whatever data needed ...". The ECB
page's GDP, inflation, production, confidence and retail tiles stopped in late 2025 when the euro area became 21
countries. Invokes the engine, then reads data/ecb-hist/_manifest.json and the series the page and alert back-tester
read. Fails if any of them is not fresh.
"""
from pathlib import Path
import json
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7577_ecb_history_v2_run"
MUST = ["gdp_yoy", "hicp_headline", "hicp_core", "hicp_services", "hicp_energy", "indprod_core", "indprod_core_yoy",
        "retail_turnover", "conf_esi", "real_m1_growth", "unemployment_ea", "wages_negotiated", "dfr", "estr", "euribor_3m",
        "m3_yoy", "nfc_loans_yoy", "hh_loans_yoy", "yc_1y", "yc_1y1y", "spf_longterm", "euribor_ois_bp", "it_de_10y_bp",
        "fr_de_10y_bp", "es_de_10y_bp", "pt_de_10y_bp", "gr_de_10y_bp"]


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    with report(NAME) as r:
        r.heading("ops 7577 - ECB history 2.0 run")
        lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=660, retries={"max_attempts": 0}))
        cfg = lam.get_function_configuration(FunctionName="justhodl-ecb-history")
        r.kv(last_modified=cfg.get("LastModified"), code_sha=cfg.get("CodeSha256", "")[:12])
        out = lam.invoke(FunctionName="justhodl-ecb-history", InvocationType="RequestResponse")
        body = out["Payload"].read().decode()[:400]
        r.log("invoke: status %s %s %s" % (out.get("StatusCode"), out.get("FunctionError", ""), body))
        s3 = boto3.client("s3", region_name="us-east-1")
        man = json.loads(s3.get_object(Bucket="justhodl-dashboard-live", Key="data/ecb-hist/_manifest.json")["Body"].read())
        rows = {x["id"]: x for x in man["series"]}
        r.kv(generated=man["generated_at"], fresh=man["quality"].get("fresh_series"), total=man["quality"].get("total_series"),
             errors=json.dumps(man.get("errors"))[:300])
        r.section("Series the page reads")
        bad = []
        for sid in MUST:
            x = rows.get(sid, {})
            q = x.get("quality", {})
            r.log("%-22s %-11s %-10s %s  first %s  %s" % (sid, q.get("status"), x.get("latest_date"), x.get("last_observed_value"),
                  x.get("first_date"), (x.get("flow_key") or x.get("source_url") or "")[:70]))
            if q.get("status") != "fresh":
                bad.append(sid)
        r.section("Everything not fresh")
        for sid, x in sorted(rows.items()):
            q = x.get("quality", {})
            if q.get("status") != "fresh":
                r.log("%-28s %-11s %s %s" % (sid, q.get("status"), x.get("latest_date"), q.get("reason", "")))
        if bad:
            r.fail("not fresh: %s" % ", ".join(bad))
        else:
            r.ok("all %d page series fresh" % len(MUST))


if __name__ == "__main__":
    main()
