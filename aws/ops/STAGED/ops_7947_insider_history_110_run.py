#!/usr/bin/env python3
"""ops 7947 - run justhodl-insider-history 1.1.0 until it publishes (Khalid 2026-12-14: extract the important information
from the SEC filings into the engines that need them). 1.1.0 drops typing-error lines and reads every quarter again.
Waits for the deploy, invokes as an Event, polls the state file, reports coverage, typo lines dropped, the first month,
the biggest buyers and a few company files. Writes nothing itself; ends green."""
from pathlib import Path
import io
import json
import sys
import time
import urllib.request
import zipfile

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

B, FN = "justhodl-dashboard-live", "justhodl-insider-history"


def main():
    import boto3
    s3, lam = boto3.client("s3"), boto3.client("lambda")

    def doc(key):
        try:
            return json.loads(s3.get_object(Bucket=B, Key=key)["Body"].read())
        except Exception:  # noqa: BLE001
            return None

    with report("ops_7947_insider_history_110_run") as r:
        r.heading("ops 7947 - insider history 1.1.0")
        for _ in range(40):
            z = zipfile.ZipFile(io.BytesIO(urllib.request.urlopen(lam.get_function(FunctionName=FN)["Code"]["Location"], timeout=60).read()))
            if 'VERSION = "1.1.0"' in z.read("lambda_function.py").decode():
                break
            time.sleep(20)
        else:
            r.fail("1.1.0 not deployed")
            sys.exit(0)
        r.ok("1.1.0 deployed")
        before = (doc("data/insider-history.json") or {}).get("generated_at")
        for run in range(1, 5):
            t0 = time.time()
            lam.invoke(FunctionName=FN, InvocationType="Event", Payload=b"{}")
            while time.time() - t0 < 960:
                time.sleep(30)
                st = doc("data/insider-history/_state.json") or {}
                q = st.get("quarters") or {}
                v2 = sum(1 for x in q.values() if str(x.get("src", "")).endswith(":v2"))
                d = doc("data/insider-history.json") or {}
                if d.get("version") == "1.1.0" and d.get("generated_at") != before and v2 >= len(q) > 0:
                    break
            r.log("run %d: quarters at v2 %s of %s, published %s %s" % (run, v2, len(q), d.get("version"), d.get("generated_at")))
            if d.get("version") == "1.1.0" and v2 >= len(q) > 0 and d.get("generated_at") != before:
                break
            before = d.get("generated_at") if d.get("version") == "1.1.0" else before
        d = doc("data/insider-history.json") or {}
        cov = d.get("coverage") or {}
        (r.ok if d.get("version") == "1.1.0" else r.fail)("published version %s at %s" % (d.get("version"), d.get("generated_at")))
        r.log("coverage " + json.dumps(cov)[:1500])
        r.kv(typo_lines_dropped=cov.get("typo_lines_dropped"), quarters_read=cov.get("quarters_read"), failed=len(cov.get("failed") or []))
        r.log("reading: %s" % d.get("reading"))
        for k in ("last_90_days", "last_30_days", "year_change"):
            r.log("%s %s" % (k, json.dumps(d.get(k))[:400]))
        months = d.get("monthly") or []
        if months:
            r.log("first month %s, last month %s, %d months" % (months[0][0], months[-1][0], len(months)))
        for k in ("top_buys_90d", "biggest_buyers", "buys", "top_buys"):
            if d.get(k):
                for x in d[k][:8]:
                    r.log("buy " + json.dumps(x)[:300])
                break
        r.log("keys: " + ", ".join(sorted(d.keys())))
        for t in ("AAPL", "LOOP", "JPM"):
            x = doc("data/insider-history/t/%s.json" % t) or {}
            r.log("%s: %s quarters, last 12 months %s, %s transactions" % (t, len(x.get("quarterly") or []), json.dumps(x.get("last_12_months")), len(x.get("transactions") or [])))
    sys.exit(0)


if __name__ == "__main__":
    main()
