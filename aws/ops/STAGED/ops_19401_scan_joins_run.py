"""Ways to invest, the parts that join older engines: the closed-end fund scanner reads real net asset values again (0 of 49 before),
ten credit and income markets enter the asset list and the opportunity finder. Runs those three engines once and reads them back."""
from pathlib import Path
import gzip
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

B = "justhodl-dashboard-live"
NEW = ["XCCC", "FALN", "BKLN", "JAAA", "MBB", "HYD", "EMLC", "CWB", "PFF", "BIZD"]

with report("ops_19401_scan_joins_run") as r:
    import boto3
    from botocore.config import Config
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=890, retries={"max_attempts": 0}))
    s3 = boto3.client("s3", region_name="us-east-1")

    def doc(k):
        raw = s3.get_object(Bucket=B, Key=k)["Body"].read()
        return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)

    def run(fn):
        t0 = time.time()
        out = lam.invoke(FunctionName=fn, InvocationType="RequestResponse", Payload=b"{}")
        body = (out["Payload"].read() or b"").decode("utf-8", "ignore")
        r.log("%s in %.0f s: %s" % (fn, time.time() - t0, body[:300]))
        if out.get("FunctionError"):
            fails.append(fn)
        return not out.get("FunctionError")
    fails = []
    run("justhodl-cef-discount")
    d = doc("data/cef-discount.json")
    s = d["summary"]
    ok = s["fetched"] >= 35
    (r.ok if ok else r.fail)("closed-end funds: %s of %s read, %s under -10%%; first %s" % (s["fetched"], s["universe_size"], s["discounted_n"], [(p.get("ticker"), p.get("discount_pct")) for p in d["picks"][:6]]))
    if not ok:
        fails.append("cef")
    if run("justhodl-asset-performance"):
        a = doc("data/asset-performance.json")
        have = {x.get("s") for x in a.get("assets") or []}
        miss = [x for x in NEW if x not in have]
        (r.ok if not miss else r.fail)("asset list: %d assets, missing of the ten: %s" % (len(have), miss))
        fails += miss
        if run("justhodl-opportunity-finder"):
            f = doc("data/opportunity-finder.json")
            got = {x.get("s"): x for x in f.get("rows") or []}
            r.log("finder: %d assets, as of %s, passed %s; new ones: %s" % (len(got), f.get("as_of"), f.get("passed"), {k: (got[k].get("ev"), got[k].get("on")) for k in NEW if k in got}))
            r.log("not in the finder's rows: %s; cash-like: %s" % ([k for k in NEW if k not in got], f.get("cash_like")))
    if fails:
        r.fail("; ".join(map(str, fails)))
        sys.exit(1)
    r.ok("joined")
