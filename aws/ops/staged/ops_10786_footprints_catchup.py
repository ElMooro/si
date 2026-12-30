"""ops 10786 - catch-up: run justhodl-smart-money-footprints 1.1.3 once (13F read for 45 days), then
justhodl-leverage-pulse once, and check that the 3x bull and 3x inverse funds are back (the Windows app's Leverage
section and its build check need at least 10 and 5). One run each; the daily schedules stay as they are.
Desktop thread claims ops 10780-10799; 10780-10786 used.
"""
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

NAME = "ops_10786_footprints_catchup"
B = "justhodl-dashboard-live"


def main():
    import boto3
    from botocore.config import Config
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=900, retries={"max_attempts": 0}))
    s3 = boto3.client("s3", region_name="us-east-1")
    bad = 0
    with report(NAME) as r:
        r.heading("Catch-up runs")
        for fn in ("justhodl-smart-money-footprints", "justhodl-leverage-pulse"):
            out = lam.invoke(FunctionName=fn, InvocationType="RequestResponse", Payload=b"{}")
            body = out["Payload"].read().decode("utf-8", "replace")
            if out.get("FunctionError"):
                bad += 1
                r.fail("%s %s" % (fn, body[:400]))
            else:
                r.ok("%s %s" % (fn, body[:400]))
        fp = json.loads(s3.get_object(Bucket=B, Key="data/smart-money-footprints.json")["Body"].read())
        r.kv(version=fp.get("version"), generated=fp.get("generated_at"))
        for src in fp.get("sources") or []:
            if src.get("name") in ("inst13f", "inst13f_doc", "tape", "etf_funds"):
                r.ok("source %s used=%s made=%s" % (src["name"], src.get("used"), src.get("made")))
        e = json.loads(s3.get_object(Bucket=B, Key="data/smart-money-footprints/etfs.json")["Body"].read())
        r.kv(etf_rows=len(e.get("rows") or []))
        lp = json.loads(s3.get_object(Bucket=B, Key="data/leverage-pulse.json")["Body"].read())
        fl = (lp.get("three_x") or {}).get("flows") or {}
        bull, bear = fl.get("bull") or {}, fl.get("bear") or {}
        r.kv(lp_generated=lp.get("generated_at"), bull_n=bull.get("n"), bear_n=bear.get("n"), bull_m1=bull.get("m1_m"), bear_m1=bear.get("m1_m"))
        if (bull.get("n") or 0) >= 10 and (bear.get("n") or 0) >= 5:
            r.ok("3x funds back: %s bull, %s inverse" % (bull.get("n"), bear.get("n")))
        else:
            bad += 1
            r.fail("3x funds still short: %s bull, %s inverse" % (bull.get("n"), bear.get("n")))
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main())
