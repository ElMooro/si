#!/usr/bin/env python3
"""ops 9902 - justhodl-sell-rules: put the current code in place (the deploy-lambdas queue is long), run it once for
today's signals, then ops 9901 (sell.html and the sell chips in a real browser, desktop and a phone's width).

Khalid, 2026-12-17 05:31 UTC: "And also we should add stratgies about when to sell not only when to buy".
Code change since ops 9900: the engine also reads tickers written as "s" by the opportunity finder and the risk versus
reward meter, leaves FRED series ids out of the pick list, and records whether the T-bill and ten-year series loaded.
Only the function's code changes (its configuration and schedule stay as ops 9900 set them).
"""
from pathlib import Path
import base64
import importlib.util
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_9902_sell_rules_update_and_browser_proof"
FN = "justhodl-sell-rules"


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    import _lambda_deploy_helpers as H
    fails = []
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(str(text)[:1500])
            if not ok:
                fails.append(text)
            return ok

        lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=910, retries={"max_attempts": 0}))
        r.section("1. code")
        z = H.build_zip(ROOT / "aws" / "lambdas" / FN / "source")
        lam.update_function_code(FunctionName=FN, ZipFile=z)
        c = {}
        for _ in range(40):
            time.sleep(5)
            c = lam.get_function_configuration(FunctionName=FN)
            if c.get("State") == "Active" and c.get("LastUpdateStatus") in (None, "Successful"):
                break
        if not check(c.get("LastUpdateStatus") == "Successful", "code in place, %d bytes, modified %s" % (len(z), c.get("LastModified"))):
            sys.exit(1)

        r.section("2. run")
        t = time.time()
        resp = lam.invoke(FunctionName=FN, InvocationType="RequestResponse", Payload=b"{}", LogType="Tail")
        body = resp["Payload"].read().decode("utf-8", "replace")
        if resp.get("FunctionError"):
            check(False, "run failed: %s" % body[:1500])
            r.log(base64.b64decode(resp.get("LogResult", "")).decode("utf-8", "replace")[-3000:])
            sys.exit(1)
        st = json.loads(body)
        r.log("run %.0f s: symbols %s, series %s, behind %s, signals %s, tested %s, fred %s, pick docs %s" % (
            time.time() - t, st.get("symbols"), st.get("series"), st.get("behind"), st.get("signals"), st.get("tested"),
            st.get("fred"), st.get("pick_docs")))
        r.log("notes: %s" % json.dumps(st.get("notes"))[:1500])
        check((st.get("fred") or {}).get("DTB3", 0) > 5000, "T-bill series loaded for cash after a sale: %s" % (st.get("fred") or {}).get("DTB3"))
        check((st.get("fred") or {}).get("DGS10", 0) > 5000, "ten-year series loaded: %s" % (st.get("fred") or {}).get("DGS10"))
        r.kv(problems=len(fails))

    path = next((ROOT / "aws" / "ops" / "STAGED").glob("ops_9901_*.py"))
    spec = importlib.util.spec_from_file_location("ops_9901", path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    mod.main()
    if fails:
        sys.exit(1)


if __name__ == "__main__":
    main()
