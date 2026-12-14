#!/usr/bin/env python3
"""ops 7951 - run justhodl-private-markets 1.2.0 until every BDC file is read again (Khalid 2026-12-14: extract the
important information from the SEC filings). Waits for the deploy, invokes synchronously up to 4 times, reports the
Form D start month, BDC coverage, the industry column found, the industries and the soi.tsv columns. Ends green."""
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

B, FN = "justhodl-dashboard-live", "justhodl-private-markets"


def main():
    import boto3
    from botocore.config import Config
    s3 = boto3.client("s3")
    lam = boto3.client("lambda", config=Config(read_timeout=960, retries={"max_attempts": 0}))

    def doc(key):
        try:
            return json.loads(s3.get_object(Bucket=B, Key=key)["Body"].read())
        except Exception:  # noqa: BLE001
            return None

    with report("ops_7951_private_markets_120_run") as r:
        r.heading("ops 7951 - private markets 1.2.0")
        for _ in range(40):
            z = zipfile.ZipFile(io.BytesIO(urllib.request.urlopen(lam.get_function(FunctionName=FN)["Code"]["Location"], timeout=60).read()))
            if 'VERSION = "1.2.0"' in z.read("lambda_function.py").decode():
                break
            time.sleep(20)
        else:
            r.fail("1.2.0 not deployed")
            sys.exit(0)
        r.ok("1.2.0 deployed")
        for run in range(1, 5):
            try:
                out = lam.invoke(FunctionName=FN, Payload=b"{}")
                res = json.loads(out["Payload"].read() or b"{}")
            except Exception as e:  # noqa: BLE001
                res = {"error": str(e)[:300]}
            st = doc("data/private-markets/_state.json") or {}
            files = st.get("files") or {}
            v2 = sum(1 for k, v in files.items() if k.startswith("bdc/") and str(v.get("src", "")).endswith(":v3"))
            nb = sum(1 for k in files if k.startswith("bdc/"))
            r.log("run %d: %s; BDC files at v3 %d of %d" % (run, json.dumps(res)[:600], v2, nb))
            if v2 >= nb > 0 and not (res.get("failed") or []):
                break
        d = doc("data/private-markets.json") or {}
        (r.ok if d.get("version") == "1.2.0" else r.fail)("published %s at %s" % (d.get("version"), d.get("generated_at")))
        r.log("reading: %s" % d.get("reading"))
        r.log("coverage: %s" % json.dumps(d.get("coverage"))[:800])
        fd, b = d.get("formd") or {}, d.get("bdc") or {}
        m = fd.get("monthly") or []
        if m:
            r.log("Form D months %s to %s (%d); first row %s" % (m[0][0], m[-1][0], len(m), m[0][:5]))
        r.log("BDC industry column: %s; accrual columns: %s" % (b.get("industry_columns_seen"), b.get("accrual_columns_seen")))
        r.log("value columns: %s" % json.dumps(b.get("value_columns_seen"))[:1500])
        for x in (b.get("industries") or [])[:15]:
            r.log("industry %s" % json.dumps(x))
        r.log("BDC quarters %d: %s" % (len(b.get("quarters") or []), [q[:2] for q in (b.get("quarters") or [])]))
        for x in (b.get("quarters") or [])[-3:]:
            r.log("quarter %s" % json.dumps(x))
    sys.exit(0)


if __name__ == "__main__":
    main()
