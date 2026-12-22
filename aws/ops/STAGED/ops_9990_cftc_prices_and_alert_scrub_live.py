"""ops 9990 - put two small fixes in place and prove them:
1) cftc-futures-positioning-agent 1.4.0 reads its futures prices from Yahoo Finance's free daily bars (Polygon's /prev
   answered 404 for every ticker after the Massive change); its fetch errors no longer print the request's query;
2) justhodl-fleet-error-monitor 1.3.1 shows any key parameter in an engine's error line as *** in the mail and
   Telegram alert (the Dec 22 02:29 UTC mail carried one). It is not invoked here, so no mail is sent.
Then the agent's /futures and /signals routes are invoked live and checked. No keys are printed."""
from pathlib import Path
import json
import re
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
FNS = ["cftc-futures-positioning-agent", "justhodl-fleet-error-monitor"]


def main():
    import boto3
    from ops_report import report
    import _lambda_deploy_helpers as H
    lam = boto3.client("lambda", region_name="us-east-1")
    with report("ops_9990_cftc_prices_and_alert_scrub_live") as r:
        r.heading("ops 9990 - futures prices from Yahoo, keys out of fleet alerts")
        for fn in FNS:
            z = H.build_zip(ROOT / "aws" / "lambdas" / fn / "source")
            for _ in range(10):
                try:
                    lam.update_function_code(FunctionName=fn, ZipFile=z)
                    break
                except lam.exceptions.ResourceConflictException:
                    time.sleep(15)
            c = {}
            for _ in range(60):
                time.sleep(5)
                c = lam.get_function_configuration(FunctionName=fn)
                if c.get("State") == "Active" and c.get("LastUpdateStatus") in (None, "Successful"):
                    break
            if c.get("LastUpdateStatus") != "Successful":
                r.fail("%s: code update did not settle (%s)" % (fn, c.get("LastUpdateStatus")))
                sys.exit(1)
            r.ok("%s code in place, %d bytes, modified %s" % (fn, len(z), c.get("LastModified")))
        r.section("live proof: futures prices")
        ev = {"rawPath": "/futures", "requestContext": {"http": {"method": "GET"}}}
        out = lam.invoke(FunctionName=FNS[0], Payload=json.dumps(ev).encode(), LogType="Tail")
        body = json.loads(json.loads(out["Payload"].read()).get("body") or "{}")
        data = body.get("data") or {}
        r.kv(source=body.get("source"), markets=len(data), function_error=out.get("FunctionError"))
        for k, v in data.items():
            r.log("%s %s close %s on %s (%s)" % (k, v.get("ticker"), v.get("close"),
                  time.strftime("%Y-%m-%d", time.gmtime((v.get("timestamp") or 0) / 1000)), v.get("change_pct")))
        import base64
        tail = base64.b64decode(out.get("LogResult") or b"").decode("utf-8", "ignore")
        leaked = len(re.findall(r"api[_-]?key=(?!\*)[A-Za-z0-9_\-]{6,}", tail, re.I))
        warns = [l for l in tail.splitlines() if "[WARN]" in l or "[ERROR]" in l]
        r.log("log tail: %d warnings/errors, raw key parameters %d" % (len(warns), leaked))
        for l in warns[:12]:
            r.log(re.sub(r"(api[_-]?key=)[^&\s]+", r"\1***", l, flags=re.I)[:200])
        r.section("live proof: signals route")
        ev2 = {"rawPath": "/signals", "requestContext": {"http": {"method": "GET"}}}
        out2 = lam.invoke(FunctionName=FNS[0], Payload=json.dumps(ev2).encode())
        b2 = json.loads(json.loads(out2["Payload"].read()).get("body") or "{}")
        r.kv(positioning_score=b2.get("positioning_score"), smart_money=b2.get("smart_money"), summary=str(b2.get("summary"))[:160])
        if len(data) >= 9 and not leaked:
            r.ok("futures prices back: %d of 11 markets from Yahoo" % len(data))
        else:
            r.fail("futures prices: %d of 11 markets, raw keys in log %d" % (len(data), leaked))
            sys.exit(1)


if __name__ == "__main__":
    main()
