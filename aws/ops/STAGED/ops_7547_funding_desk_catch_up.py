#!/usr/bin/env python3
"""ops 7547 - one catch-up run of the two engines fixed after the favourites audit (ops 7542), then a read of what they wrote.

  justhodl-ofr-stfm 2.0.0   rebuilds data/ofr-stfm.json, data/history/ofr-stfm-charts.json, data/ofr-fsi.json from its
                            daily bank (they stood at 2026-08-05); its own daily run is 02:29 UTC, this one is disclosed.
  justhodl-treasury-noise 1.2.0  FRED retried, then the FRED warehouse; keeps its last good reading.  Normal run
                            13:30 UTC Tue-Sat; this one is disclosed.
Also reads data/stock-order.json (justhodl-leaders 1.1.0, first scheduled write 03:50 UTC).
Each engine is invoked once, synchronously, only after the deployed code carries the fix.
"""
from datetime import datetime, timezone
from pathlib import Path
import json
import sys
import time

import boto3

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7547_funding_desk_catch_up"
BUCKET = "justhodl-dashboard-live"
MARK = {"justhodl-ofr-stfm": ("ofr_page.py", None), "justhodl-treasury-noise": ("lambda_function.py", "_fred_resolver")}


def main():
    from ops_report import report
    lam = boto3.client("lambda", region_name="us-east-1")
    s3 = boto3.client("s3", region_name="us-east-1")
    with report(NAME) as r:
        r.heading("ops 7547 - catch-up runs: funding desk feed and treasury stress")

        def deployed(fn):
            import io
            import urllib.request
            import zipfile
            loc = lam.get_function(FunctionName=fn)["Code"]["Location"]
            z = zipfile.ZipFile(io.BytesIO(urllib.request.urlopen(loc, timeout=60).read()))
            name, needle = MARK[fn]
            if name not in z.namelist():
                return False
            return needle is None or needle in z.read(name).decode("utf-8", "replace")

        def get(key):
            o = s3.get_object(Bucket=BUCKET, Key=key)
            return json.loads(o["Body"].read()), o["LastModified"].isoformat()

        for fn in MARK:
            r.section(fn)
            for _ in range(40):
                if deployed(fn):
                    break
                r.log("waiting for the deploy")
                time.sleep(30)
            else:
                r.fail("%s: the fix is not deployed after 20 minutes" % fn)
                continue
            t0 = time.time()
            res = lam.invoke(FunctionName=fn, InvocationType="RequestResponse", Payload=b"{}")
            body = res["Payload"].read().decode("utf-8", "replace")
            r.log("invoked in %.0f s, function error %s: %s" % (time.time() - t0, res.get("FunctionError"), body[:900]))
            (r.ok if not res.get("FunctionError") else r.fail)("%s ran" % fn)
        r.section("what the funding desk reads now")
        try:
            feed, lm = get("data/ofr-stfm.json")
            v = (feed.get("repo") or {}).get("venues") or {}
            r.log("data/ofr-stfm.json written %s, version %s, generated %s" % (lm, feed.get("version"), feed.get("generated_at")))
            for k in ("DVP", "TRI", "GCF"):
                r.log("  %s %s" % (k, json.dumps(v.get(k))))
            r.log("  money funds total %s" % json.dumps(((feed.get("mmf") or {}).get("families") or {}).get("TOT")))
            r.log("  fails %s" % json.dumps(feed.get("nypd_fails_cross")))
            r.log("  stress index %s" % json.dumps(feed.get("fsi")))
            r.log("  observations %s, health %s" % (feed.get("observations"), feed.get("health")))
            newest = (feed.get("observations") or {}).get("newest") or ""
            (r.ok if newest >= "2026-12-01" and feed.get("version") == "2.0.0" else r.fail)("the funding feed carries December observations (newest %s)" % newest)
            (r.ok if feed.get("fsi") else r.fail)("the stress index block is present (as of %s)" % (feed.get("fsi") or {}).get("as_of"))
            shard, lm2 = get("data/history/ofr-stfm-charts.json")
            r.log("chart shard written %s, %s series" % (lm2, shard.get("n_series")))
        except Exception as e:  # noqa: BLE001
            r.fail("funding feed: %s" % str(e)[:200])
        r.section("what the treasury stress page reads now")
        try:
            tn, lm = get("data/treasury-noise.json")
            r.log("written %s: ok %s, latest %s, stress %s, regime %s, failed attempt %s" % (
                lm, tn.get("ok"), tn.get("latest_date") or tn.get("as_of"), tn.get("treasury_stress"), tn.get("regime"),
                json.dumps(tn.get("last_failed_attempt"))))
            (r.ok if tn.get("ok") else r.fail)("treasury stress has a reading")
        except Exception as e:  # noqa: BLE001
            r.fail("treasury noise: %s" % str(e)[:200])
        r.section("the stock order index (leaders 1.1.0)")
        try:
            so, lm = get("data/stock-order.json")
            r.log("written %s, as of %s, %d leaders, %d market values, first %s" % (
                lm, so.get("as_of"), len(so.get("leaders") or []), len(so.get("caps_musd") or {}), (so.get("leaders") or [])[:10]))
            r.log("benchmark %s" % json.dumps(so.get("benchmark")))
            r.ok("the stock order index exists")
        except Exception as e:  # noqa: BLE001
            r.fail("stock order index: %s" % str(e)[:200])
        r.kv(finished=datetime.now(timezone.utc).isoformat())


if __name__ == "__main__":
    main()
