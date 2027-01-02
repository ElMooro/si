#!/usr/bin/env python3
"""ops 9042 - crypto funding file back from Hyperliquid (Khalid's task: make sure the engines get all the data
they need and feed each other).

data/crypto-funding.json stopped on Sep 9 2026 when the OKX engine was retired; eight engines and /funding/ still
read it. justhodl-hyperliquid-perps 1.1 now writes it in the same shape (hl_funding.py) and fixes its 24h changes.
The deploy queue is long, so this op:
  1. updates the code and timeout (120 s) of justhodl-hyperliquid-perps (configuration otherwise untouched);
  2. runs it once and checks data/crypto-funding.json: fresh, Hyperliquid source, coins, z-scores, venue rates;
  3. checks data/hyperliquid-perps.json now carries funding_file and 24h changes against yesterday's snapshot.
No keys or presigned links are printed. Undo: redeploy the previous commit's code (the file simply stops updating).
"""
from pathlib import Path
import json
import sys
import time
from datetime import datetime, timezone

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "scripts"))

NAME = "ops_9042_crypto_funding_from_hyperliquid"
FN = "justhodl-hyperliquid-perps"
BUCKET = "justhodl-dashboard-live"


def wait_ready(lam, fn):
    c = {}
    for _ in range(40):
        c = lam.get_function_configuration(FunctionName=fn)
        if c.get("State") == "Active" and c.get("LastUpdateStatus") in (None, "Successful"):
            break
        time.sleep(5)
    return c


def main():
    import boto3
    from ops_report import report
    import _lambda_deploy_helpers as H
    fails = []
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(str(text)[:1500])
            if not ok:
                fails.append(text)
            return ok

        lam = boto3.client("lambda", region_name="us-east-1")
        s3 = boto3.client("s3", region_name="us-east-1")

        r.section("1. code")
        z = H.build_zip(ROOT / "aws" / "lambdas" / FN / "source")
        wait_ready(lam, FN)
        lam.update_function_code(FunctionName=FN, ZipFile=z)
        wait_ready(lam, FN)
        lam.update_function_configuration(FunctionName=FN, Timeout=120)
        c = wait_ready(lam, FN)
        check(c.get("LastUpdateStatus") in (None, "Successful") and c.get("Timeout") == 120,
              "%s code %d bytes, timeout %s s, modified %s" % (FN, len(z), c.get("Timeout"), c.get("LastModified")))

        r.section("2. run")
        t0 = datetime.now(timezone.utc)
        res = lam.invoke(FunctionName=FN, InvocationType="RequestResponse")
        body = json.loads(res["Payload"].read() or b"{}")
        r.log("answer %s" % json.dumps(body)[:800])
        check(not res.get("FunctionError") and body.get("statusCode") == 200, "run status %s %s" % (body.get("statusCode"), res.get("FunctionError")))

        r.section("3. data/crypto-funding.json")
        d = json.loads(s3.get_object(Bucket=BUCKET, Key="data/crypto-funding.json")["Body"].read())
        gen = datetime.fromisoformat(d["generated_at"])
        check(gen >= t0.replace(microsecond=0) and "Hyperliquid" in d.get("source", ""), "fresh %s from %s, version %s" % (d["generated_at"], d.get("source"), d.get("version")))
        bc = d.get("by_coin") or {}
        mc = d.get("market_composite") or {}
        check(len(bc) >= 7, "%d coins: %s" % (len(bc), ", ".join(list(bc)[:16])))
        nz = sum(1 for v in bc.values() if v.get("funding_z_score") is not None)
        check(nz >= 7, "%d coins with a 20-day z-score" % nz)
        nv = sum(1 for v in bc.values() if len(v.get("venues_annualized_pct") or {}) > 1)
        r.log("coins with Binance or Bybit rates: %d (left out for unknown interval: %s)" % (nv, (d.get("config") or {}).get("venue_rates_left_out")))
        r.kv(regime=d.get("composite_regime"), signal=d.get("composite_signal"),
             vw_ann_pct=mc.get("vw_funding_annualized_pct"), median_ann_pct=mc.get("median_funding_annualized_pct"),
             oi_b=mc.get("total_oi_usd_billions"), extreme_long=mc.get("n_extreme_long_positioning"),
             extreme_short=mc.get("n_extreme_short_positioning"))
        for k, v in list(bc.items())[:8]:
            r.log("%s ann %s%% z %s oi $%sB regime %s venues %s days %d" % (k, v.get("annualized_pct"), v.get("funding_z_score"), v.get("oi_usd_b"),
                                                                          v.get("regime"), v.get("venues_annualized_pct"), len(v.get("history_daily") or [])))
        r.log("squeeze: %s" % json.dumps(d.get("squeeze_candidates"))[:600])

        r.section("4. data/hyperliquid-perps.json")
        h = json.loads(s3.get_object(Bucket=BUCKET, Key="data/hyperliquid-perps.json")["Body"].read())
        check(h.get("version") == "1.1" and (h.get("funding_file") or {}).get("status") == "OK", "version %s, funding_file %s" % (h.get("version"), h.get("funding_file")))
        r.kv(total_oi_chg_24h_pct=h.get("total_oi_chg_24h_pct"), btc_oi_chg_24h_pct=h.get("btc_oi_chg_24h_pct"),
             btc_px_chg_24h_pct=h.get("btc_px_chg_24h_pct"), leverage_regime=h.get("leverage_regime"))
    if fails:
        sys.exit(1)


if __name__ == "__main__":
    main()
