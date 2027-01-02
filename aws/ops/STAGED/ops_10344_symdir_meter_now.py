"""ops 10344 - READ-ONLY. symdir's spend against the governor's $50 per-engine monthly cap, as of now (Dec 19), after the
paced watchlist recount (ops 10342/10343). The Dec 18 health run (ops 10800/10801) read $23.84 month-to-date and warned
the cap could be met before month-end. Reads the governor's status + caps answers only; changes nothing.
"""
from pathlib import Path
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
GOVERNOR = "justhodl-spend-governor"
FN = "justhodl-symdir"


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(retries={"max_attempts": 6}, read_timeout=120))

    def gov(payload):
        for _ in range(6):
            try:
                resp = lam.invoke(FunctionName=GOVERNOR, InvocationType="RequestResponse", Payload=json.dumps(payload).encode())
                body = json.loads(resp["Payload"].read() or b"{}")
                return {"error": "function error"} if resp.get("FunctionError") else body
            except lam.exceptions.TooManyRequestsException:
                time.sleep(30)
        return {"error": "governor busy"}

    with report("ops_10344_symdir_meter_now") as r:
        caps = gov({"action": "caps"})
        if "error" in caps:
            r.fail("caps: %s" % caps["error"])
            sys.exit(1)
        top = dict(caps.get("month_to_date_top") or [])
        held = [h for h in (caps.get("held") or []) if h and h[0] in (FN, "symdir")]
        rel = (caps.get("released") or {}).get(FN)
        r.kv(cap_usd_month=caps.get("cap_usd_month"), symdir_mtd=round(float(top.get(FN, top.get("symdir", 0)) or 0), 2),
             overrides=json.dumps(caps.get("overrides") or {}), symdir_held=bool(held))
        r.log("symdir release record: %s" % json.dumps(rel, default=str)[:400])
        st = gov({"action": "status"})
        daily = (st.get("meter") or {}).get("daily") or {}
        for d in sorted(daily)[-10:]:
            row = (daily.get(d) or {}).get(FN) or (daily.get(d) or {}).get("symdir")
            r.log("%s symdir %s" % (d, ("%d inv $%.2f" % (int(row[0]), float(row[1]))) if row else "-"))
        r.ok("read-only meter read")
    sys.exit(0)


if __name__ == "__main__":
    main()
