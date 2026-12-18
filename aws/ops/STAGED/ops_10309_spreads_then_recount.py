"""ops 10309 - wait for bond war room 1.4.2 (banks its 18 spreads and curves as series) and the directory's std-names v2.2
(young banks borrow older history; a stale cached pick is read again), run the bond war room once, list the spread
series, then re-run ops 10304 so every standard name is read again through the directory.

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


def _symdir_ready(lam):
    import io
    import urllib.request
    import zipfile
    try:
        loc = lam.get_function(FunctionName="justhodl-symdir")["Code"]["Location"]
        with urllib.request.urlopen(loc, timeout=120) as h:
            z = zipfile.ZipFile(io.BytesIO(h.read()))
        return "YOUNG = 60" in z.read("std_names.py").decode("utf-8", "ignore")
    except Exception:  # noqa: BLE001
        return False


def main():
    from ops_report import report
    import boto3
    from botocore.config import Config
    lam = boto3.client("lambda", config=Config(read_timeout=910, retries={"max_attempts": 0}))
    s3 = boto3.client("s3")
    with report("ops_10309_spreads_then_recount") as r:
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
            ok = 'VERSION = "1.4.2"' in code and _symdir_ready(lam)
            r.log("last modified %s, 1.4.2 + symdir std-names v2.2 deployed: %s" % (cfg.get("LastModified"), ok))
            if ok:
                break
            time.sleep(30)
        if not ok:
            r.log("not deployed after 15 minutes; stopping")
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
        spreads = sorted(s for s in slugs if s.startswith("spread-"))
        r.kv(spread_series=len(spreads))
        r.log("spread series: %s" % ", ".join(spreads))
        for want in ("spread-btp-bund", "spread-oat-bund", "spread-us2s10s", "spread-gilt-bund"):
            r.log("%s present: %s" % (want, want in slugs))

    # recount every standard name (writes its own report)
    subprocess.run([sys.executable, str(ROOT / "aws/ops/STAGED/ops_10304_std_names_every_series.py")], check=False)


if __name__ == "__main__":
    main()
