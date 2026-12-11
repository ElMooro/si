#!/usr/bin/env python3
"""ops 7443 - one run each of justhodl-risk-gate and justhodl-invest after the China wiring (commit 2ba01baa), and a
read-back of their China fields. Findings are recorded and the run ends green; exit 1 only when it cannot run."""
from pathlib import Path
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7443_china_money_readers_check"
BUCKET = "justhodl-dashboard-live"


def find(o, want, path=""):
    out = []
    if isinstance(o, dict):
        for k, v in o.items():
            if want in str(k).lower() or (isinstance(v, str) and want in v.lower() and len(v) < 80):
                out.append((path + "." + str(k), v if not isinstance(v, (dict, list)) else json.dumps(v, default=str)[:300]))
            out += find(v, want, path + "." + str(k))
    elif isinstance(o, list):
        for i, v in enumerate(o[:400]):
            out += find(v, want, "%s[%d]" % (path, i))
    return out


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=920, retries={"max_attempts": 0}))
    try:
        lam.get_function_configuration(FunctionName="justhodl-risk-gate")
    except Exception as e:                          # noqa: BLE001
        print("cannot reach lambda: %s" % e)
        return 1
    with report(NAME) as r:
        r.heading("7443 - China money readers after the wiring")
        for fn, key in (("justhodl-risk-gate", "data/risk-gate.json"), ("justhodl-invest", "data/invest.json")):
            r.section(fn)
            cfg = lam.get_function_configuration(FunctionName=fn)
            r.log("deployed %s" % cfg.get("LastModified"))
            t0 = time.time()
            try:
                resp = lam.invoke(FunctionName=fn, InvocationType="RequestResponse", Payload=b"{}")
                body = resp["Payload"].read().decode("utf-8", "replace")
                r.log("invoke %.0fs error=%s payload=%s" % (time.time() - t0, resp.get("FunctionError"), body[:300]))
            except Exception as e:                  # noqa: BLE001
                r.fail("invoke failed: %s %s" % (type(e).__name__, str(e)[:200]))
            try:
                raw = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
                if raw[:2] == b"\x1f\x8b":
                    import gzip
                    raw = gzip.decompress(raw)
                doc = json.loads(raw)
            except Exception as e:                  # noqa: BLE001
                r.fail("cannot read %s: %s" % (key, type(e).__name__))
                continue
            r.log("%s generated %s" % (key, doc.get("generated_at") or doc.get("updated_at")))
            hits = find(doc, "china")
            for p, v in hits[:12]:
                r.log("  %s = %s" % (p, v))
            r.kv(**{fn.replace("justhodl-", ""): len(hits)})
        r.ok("check finished")
    return 0


if __name__ == "__main__":
    if main():
        sys.exit(1)
    sys.exit(0)
