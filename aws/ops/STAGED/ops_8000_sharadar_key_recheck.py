"""ops 8000 - Khalid's new Nasdaq Data Link key (Parameter Store /justhodl/nasdaq-datalink/api-key, saved Dec 15
19:57 UTC) answered every call with 429 "account temporarily disabled" in ops 7998. Gentle recheck:

1. One SEP call every 5 minutes, at most 9 tries, until the account answers 200 (never print the key).
2. Once open: the paid-table questions one at a time, 2 s apart (SEP / SFP / DAILY this month, SF1 latest quarter).
3. If SEP returns this month's rows, every Lambda environment copy of a Nasdaq key that differs from Parameter Store
   gets the Parameter Store value (function names only in the log).
"""
from pathlib import Path
import hashlib
import importlib.util
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
QUERIES = [("SEP", {"date.gte": "2026-12-01"}), ("SFP", {"date.gte": "2026-12-01"}), ("DAILY", {"date.gte": "2026-12-01"}),
           ("SF1", {"dimension": "ARQ", "calendardate.gte": "2026-06-30"}), ("SF1", {"dimension": "ARQ", "ticker": "AAPL"}),
           ("SF2", {"filingdate.gte": "2026-12-01"}), ("SP500", {"date.gte": "2026-11-01"}), ("ACTIONS", {"date.gte": "2026-12-01"}),
           ("TICKERS", {"table": "SEP", "isdelisted": "Y"})]


def main():
    import boto3
    from ops_report import report
    spec = importlib.util.spec_from_file_location("p7998", ROOT / "aws/ops/STAGED/ops_7998_sharadar_new_key_check.py")
    P = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(P)
    ssm, lam = boto3.client("ssm", region_name="us-east-1"), boto3.client("lambda", region_name="us-east-1")
    with report("ops_8000_sharadar_key_recheck") as r:
        key = ssm.get_parameter(Name="/justhodl/nasdaq-datalink/api-key", WithDecryption=True)["Parameter"]["Value"].strip()
        fp = hashlib.sha256(key.encode()).hexdigest()[:8]
        r.kv(ssm_fingerprint=fp, key_length=len(key))
        first = None
        for i in range(9):
            first = P.probe(key, "SEP", {"date.gte": "2026-12-01"})
            r.log("try %d: HTTP %s rows %s %s %s" % (i + 1, first["status"], first["rows"], first["error_code"] or "", first["error"]))
            if first["status"] != 429:
                break
            time.sleep(300)
        r.kv(account_answers=first["status"])
        if first["status"] == 429:
            r.ok("account still answers 429 after ~40 minutes (finding; nothing changed)")
            return
        res = {}
        for t, q in QUERIES:
            time.sleep(2)
            x = P.probe(key, t, q)
            res["%s %s" % (t, json.dumps(q))] = x
            r.log("%-8s %-44s HTTP %s rows %s %s %s %s" % (t, json.dumps(q), x["status"], x["rows"], x["first_row_head"],
                                                          x["error_code"] or "", x["error"]))
        paid = any(k.startswith("SEP ") and v["status"] == 200 and v["rows"] for k, v in res.items())
        sf1 = any(k.startswith("SF1 ") and v["status"] == 200 and v["rows"] for k, v in res.items())
        r.kv(sep_this_month=paid, sf1_recent=sf1)
        synced = []
        if paid:
            for page in lam.get_paginator("list_functions").paginate():
                for f in page.get("Functions") or []:
                    env = ((f.get("Environment") or {}).get("Variables")) or {}
                    stale = [k for k, v in env.items() if any(w in k.lower() for w in P.WORDS) and v and v.strip() != key]
                    if stale:
                        for k in stale:
                            env[k] = key
                        lam.update_function_configuration(FunctionName=f["FunctionName"], Environment={"Variables": env})
                        synced.append(f["FunctionName"])
                        r.log("env synced to Parameter Store value: %s %s" % (f["FunctionName"], stale))
        r.kv(env_synced=synced)
        r.section("pack")
        r.log("PACK " + json.dumps(res)[:20000])
        r.ok("recheck ran")


if __name__ == "__main__":
    main()
