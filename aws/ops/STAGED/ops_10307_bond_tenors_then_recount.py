"""ops 10307 - run the bond war room once (1.4.1 banks every sovereign tenor the TradingView scanner carries, plus the
official Bund 5/7/15/20Y and Canada 3/7Y), list what landed under data/warm/official-yields/, then re-run ops 10304 so
every standard name is read again through the directory.

Khalid, 2026-12-17/18: "Fix and map everything so they cam show on my watchlist and they are easily findable".
Invoking the engine is its normal daily job run early; nothing else is written.
"""
from pathlib import Path
import json
import subprocess
import sys
import time
from collections import Counter
from datetime import date

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
BUCKET = "justhodl-dashboard-live"
FN = "justhodl-bond-warroom"
PREFIX = "data/warm/official-yields/"


def main():
    from ops_report import report
    import boto3
    from botocore.config import Config
    lam = boto3.client("lambda", config=Config(read_timeout=910, retries={"max_attempts": 0}))
    s3 = boto3.client("s3")
    with report("ops_10307_bond_tenors_then_recount") as r:
        r.section("Deployed version")
        ok = False
        for _ in range(30):
            cfg = lam.get_function_configuration(FunctionName=FN)
            code = ""
            try:
                import urllib.request
                loc = lam.get_function(FunctionName=FN)["Code"]["Location"]
                import io
                import zipfile
                with urllib.request.urlopen(loc, timeout=60) as h:
                    z = zipfile.ZipFile(io.BytesIO(h.read()))
                code = z.read("lambda_function.py").decode("utf-8", "ignore")
            except Exception as e:  # noqa: BLE001
                r.log("could not read code: %s" % type(e).__name__)
            ok = 'VERSION = "1.4.1"' in code
            r.log("last modified %s, 1.4.1 deployed: %s" % (cfg.get("LastModified"), ok))
            if ok:
                break
            time.sleep(30)
        if not ok:
            r.log("1.4.1 not deployed after 15 minutes; stopping")
            return

        r.section("Run the bond war room")
        t0 = time.time()
        res = lam.invoke(FunctionName=FN, InvocationType="RequestResponse", LogType="None")
        body = res["Payload"].read().decode("utf-8", "ignore")
        r.log("status %s, %.0f s, error %s" % (res.get("StatusCode"), time.time() - t0, res.get("FunctionError")))
        r.log("answer: %s" % body[:600])

        r.section("Official-yields lane")
        keys, tok = [], None
        while True:
            kw = {"Bucket": BUCKET, "Prefix": PREFIX, "MaxKeys": 1000}
            if tok:
                kw["ContinuationToken"] = tok
            page = s3.list_objects_v2(**kw)
            keys += [o["Key"] for o in page.get("Contents", [])]
            if not page.get("IsTruncated"):
                break
            tok = page["NextContinuationToken"]
        slugs = [k[len(PREFIX):-5] for k in keys if k.endswith(".json") and not k.endswith("_state.json")]
        tv = [s for s in slugs if s.endswith("-tv")]
        r.kv(slugs=len(slugs), scanner_slugs=len(tv))
        by_tenor = Counter(s.split("-")[1] for s in tv)
        r.log("scanner slugs by tenor: %s" % dict(sorted(by_tenor.items())))
        today = date.today()
        stale = []
        for s in sorted(slugs):
            try:
                d = json.loads(s3.get_object(Bucket=BUCKET, Key=PREFIX + s + ".json")["Body"].read())
                obs = d.get("observations") or d.get("obs") or []
                last = obs[-1][0] if obs and isinstance(obs[-1], list) else (obs[-1].get("date") if obs else d.get("last_date"))
                last = last or d.get("last") or ""
                age = (today - date.fromisoformat(str(last)[:10])).days if last else 999
                if age > 5:
                    stale.append("%s (%s)" % (s, last))
            except Exception as e:  # noqa: BLE001
                stale.append("%s (%s)" % (s, type(e).__name__))
        r.kv(stale_or_unread=len(stale))
        r.log("stale or unread: %s" % ", ".join(stale[:80]))
        for want in ("de-5y-bbk", "de-7y-bbk", "de-15y-bbk", "de-20y-bbk", "ca-3y-boc", "ca-7y-boc", "us-10y-tv", "jp-5y-tv", "ng-10y-tv"):
            r.log("%s present: %s" % (want, want in slugs))

    # recount every standard name (writes its own report)
    subprocess.run([sys.executable, str(ROOT / "aws/ops/STAGED/ops_10304_std_names_every_series.py")], check=False)


if __name__ == "__main__":
    main()
