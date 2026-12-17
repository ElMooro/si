#!/usr/bin/env python3
"""ops 9049 - data/short-interest-tickers.json has not published since at least Dec 4: the projected
artifact (23,770 tickers) grew past the 16 MiB context-store limit (17.8 MB), so retain() raised
"Reviewed protected context artifact required" and the layer skipped. Rows no longer repeat the
top-level source (about 2.2 MB). This deploys justhodl-short-interest with the slimmer rows, runs its
ticker layer once from the published head with real writes, and checks the public file.
"""
from pathlib import Path
import json
import sys
import time
import traceback
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "scripts"))

NAME = "ops_9049_short_list_slim_rows"
SI = "justhodl-short-interest"
BUCKET = "justhodl-dashboard-live"
KEY = "data/short-interest-tickers.json"


def wait_ready(lam, fn):
    c = {}
    for _ in range(60):
        c = lam.get_function_configuration(FunctionName=fn)
        if c.get("State") == "Active" and c.get("LastUpdateStatus") != "InProgress":
            break
        time.sleep(5)
    return c


def main():
    import boto3
    from ops_report import report
    import _lambda_deploy_helpers as H
    with report(NAME) as r:
        lam = boto3.client("lambda", region_name="us-east-1")
        s3 = boto3.client("s3", region_name="us-east-1")

        r.section("1. deploy")
        try:
            z = H.build_zip(ROOT / "aws" / "lambdas" / SI / "source")
            wait_ready(lam, SI)
            lam.update_function_code(FunctionName=SI, ZipFile=z)
            c = wait_ready(lam, SI)
            r.ok("%s code %d bytes, %s" % (SI, c.get("CodeSize", 0), c.get("LastUpdateStatus")))
        except Exception as e:  # noqa: BLE001
            r.fail("deploy %s: %s" % (type(e).__name__, str(e)[:300]))

        r.section("2. run the ticker layer once")
        sys.path.insert(0, str(ROOT / "aws" / "shared"))
        sys.path.insert(0, str(ROOT / "aws" / "lambdas" / SI / "source"))
        import lambda_function as L
        ev = L.EvidenceStorage(s3, L.publish_current)
        head = L.store.bounded(s3.get_object(Bucket=BUCKET, Key=L.PUBLISHED_KEY)["Body"])
        packet = L.model.strict(head)
        r.log("head settlement %s, generated %s" % (packet.get("settlement_date"), packet.get("generated_at")))
        try:
            meta = L._publish_tickers_layer(ev, BUCKET, {"published": True, "replay": packet.get("replay")},
                                            remaining_seconds=500)
            r.ok("layer: %s" % json.dumps(meta)[:400])
        except Exception as e:  # noqa: BLE001
            tb = traceback.extract_tb(e.__traceback__)
            r.fail("%s: %s" % (type(e).__name__, str(e)[:300]))
            for fr in tb[-6:]:
                r.log("  at %s:%d %s" % (Path(fr.filename).name, fr.lineno, fr.name))

        r.section("3. public file")
        try:
            raw = urllib.request.urlopen("https://%s.s3.amazonaws.com/%s" % (BUCKET, KEY), timeout=60).read()
            d = json.loads(raw)
            bt = d.get("by_ticker") or {}
            r.log("%d bytes (limit %d), %d tickers, settlement %s, generated %s" % (
                len(raw), 16 * 1024 * 1024, len(bt), d.get("settlement_date"), d.get("generated_at")))
            for t in ("SPY", "AAPL", "NVDA", "GME", "TSLA"):
                row = bt.get(t) or {}
                r.log("%s si %s dtc %s chg %s%% latest %s" % (t, row.get("short_interest"), row.get("dtc_effective"),
                                                         row.get("change_pct"), row.get("latest")))
            if bt and len(raw) <= 16 * 1024 * 1024 and "source" not in next(iter(bt.values())):
                r.ok("published and readable")
            else:
                r.fail("file present but not as expected")
            for k in ("top_crowded", "top_squeeze_risk"):
                r.log("%s: %s" % (k, ", ".join(str(x.get("ticker")) for x in (d.get(k) or [])[:8])))
        except Exception as e:  # noqa: BLE001
            r.fail("public read %s: %s" % (type(e).__name__, str(e)[:200]))
    return 0


if __name__ == "__main__":
    sys.exit(main())
