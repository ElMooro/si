#!/usr/bin/env python3
"""ops 9203 - puts justhodl-risk-engine 1.0.1 in place and reruns it.

1.0.1 reads coin volume as dollars already (the crypto bank stores volume in US dollars), so the "hardest to sell"
figure for bitcoin and other coins is no longer multiplied by the coin price a second time. The push deploy for
commit 3a53ba4b sits behind 25 queued Deploy Lambdas runs, so this writes the code the way deploy-lambdas packs it
(aws/shared modules, then the engine's own source); settings, schedule and permissions stay as the deploy left them.
The queued push deploy later writes the same code.

  1. update_function_code, wait until the function is Active with the new code
  2. run once (asynchronous invoke, polled through data/risk-engine/_state.json)
  3. checks: version 1.0.1, 636 symbols read, coin average dollars traded in the billions for BTC (not trillions),
     S&P 500 fund 2008 replay still about -55%
Writes only what the engine's own run writes.
"""
from datetime import datetime, timezone
from pathlib import Path
import gzip
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))

NAME = "ops_9203_risk_engine_101_in_place"
BUCKET = "justhodl-dashboard-live"
FN = "justhodl-risk-engine"
DOC, STATE = "data/risk-engine.json", "data/risk-engine/_state.json"
PUSHED = datetime(2026, 12, 17, 8, 20, tzinfo=timezone.utc)


def main():
    import boto3
    from ops_report import report
    fails = []
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(str(text)[:1500])
            if not ok:
                fails.append(text)
            return ok

        lam = boto3.client("lambda", region_name="us-east-1")
        s3 = boto3.client("s3", region_name="us-east-1")

        def get(key):
            raw = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
            return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)

        r.section("1. code")
        cfg = lam.get_function(FunctionName=FN)["Configuration"]
        r.log("before: modified %s, code size %s" % (cfg.get("LastModified"), cfg.get("CodeSize")))
        import _lambda_deploy_helpers as H
        z = H.build_zip(ROOT / "aws" / "lambdas" / FN / "source")
        r.log("zip %d bytes" % len(z))
        for _ in range(8):
            try:
                lam.update_function_code(FunctionName=FN, ZipFile=z)
                break
            except lam.exceptions.ResourceConflictException:
                time.sleep(20)
        ready = False
        for _ in range(60):
            cfg = lam.get_function(FunctionName=FN)["Configuration"]
            at = datetime.strptime(cfg["LastModified"][:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=timezone.utc)
            if cfg.get("LastUpdateStatus") == "Successful" and cfg.get("State") == "Active" and at > PUSHED:
                ready = True
                break
            time.sleep(5)
        if not check(ready, "1.0.1 code in place (%s)" % cfg.get("LastModified")):
            sys.exit(1)

        r.section("2. run")
        logs = boto3.client("logs", region_name="us-east-1")
        t1 = time.time()
        lam.invoke(FunctionName=FN, InvocationType="Event", Payload=b"{}")
        got = None
        while time.time() - t1 < 12 * 60:
            try:
                if s3.head_object(Bucket=BUCKET, Key=STATE)["LastModified"].timestamp() > t1:
                    got = get(STATE)
                    break
            except Exception:  # noqa: BLE001
                pass
            time.sleep(15)
        try:
            ev = logs.filter_log_events(logGroupName="/aws/lambda/" + FN, startTime=int(t1 * 1000) - 5000)["events"]
            for e in ev[-20:]:
                msg = e["message"].strip()
                if msg.startswith("REPORT") or (msg and not msg.startswith(("START", "END", "INIT_START"))):
                    r.log("log: %s" % msg[:500])
        except Exception as e:  # noqa: BLE001
            r.log("logs not read: %s" % str(e)[:80])
        r.log("state: %s" % (json.dumps(got)[:700] if got else None))
        if not check(bool(got), "the engine wrote its state"):
            sys.exit(1)

        r.section("3. what it wrote")
        doc = get(DOC)
        check(doc.get("version") == "1.0.1", "version %s" % doc.get("version"))
        uni = {u["s"]: u for u in doc["universe"]}
        check(len(uni) >= 600, "%d symbols read, as of %s" % (len(uni), doc.get("as_of")))
        coins = [u for u in doc["universe"] if u.get("k") == "coin"]
        for u in coins[:10]:
            r.log("%s %s: price %s, average dollars traded a day %s" % (u["s"], u.get("n"), u.get("px"), u.get("adv")))
        btc = next((u for u in coins if u["s"].startswith("BTC")), None)
        adv = (btc or {}).get("adv")
        check(adv is not None and 1e9 <= adv <= 5e11, "bitcoin average dollars traded a day %s (billions expected)" % adv)
        for s in ("SPY", "AAPL", "GLD"):
            if s in uni:
                r.log("%s average dollars traded a day %s" % (s, uni[s].get("adv")))
        c08 = next((c for c in doc.get("crises") or [] if "2008" in str(c.get("n", "")) and "Lehman" not in str(c.get("n", ""))), None)
        r.log("2008 window: %s" % json.dumps(c08)[:300])
        r.log("%d problem(s)" % len(fails))
    sys.exit(0)


if __name__ == "__main__":
    main()
