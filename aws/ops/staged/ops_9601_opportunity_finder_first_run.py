"""ops 9601 - first run of justhodl-opportunity-finder 1.0.0 and a read of what it wrote.

Khalid, 2026-12-17 05:28 UTC: "Build all of them" (opportunity finder methods 1-7).
Waits for the deploy (up to 25 min), runs the engine once (the daily run's work), then prints the method records,
today's top rows and the coverage. The private cache is written by the engine itself. Exits 1 only if the function
never appears or the run fails.
"""
import gzip
import json
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

NAME = "ops_9601_opportunity_finder_first_run"
FN = "justhodl-opportunity-finder"
BUCKET = "justhodl-dashboard-live"


def main():
    import boto3
    from botocore.config import Config
    lam = boto3.client("lambda", region_name="us-east-1",
                       config=Config(read_timeout=920, connect_timeout=30, retries={"max_attempts": 0}))
    s3 = boto3.client("s3")

    def get(key):
        try:
            b = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
        except Exception:  # noqa: BLE001
            return None
        if b[:2] == b"\x1f\x8b":
            b = gzip.decompress(b)
        return json.loads(b)

    with report(NAME) as r:
        r.heading("Opportunity finder first run")
        cfg = None
        for i in range(50):
            try:
                cfg = lam.get_function_configuration(FunctionName=FN)
                if cfg.get("State") == "Active" and cfg.get("LastUpdateStatus") in (None, "Successful"):
                    break
            except Exception:  # noqa: BLE001
                cfg = None
            time.sleep(30)
        if not cfg:
            r.fail("function not deployed after 25 min")
            return 1
        r.log("deployed %s, %s MB, %ss" % (cfg.get("LastModified"), cfg.get("MemorySize"), cfg.get("Timeout")))
        t0 = time.time()
        resp = lam.invoke(FunctionName=FN, InvocationType="RequestResponse", Payload=b"{}", LogType="Tail")
        body = resp["Payload"].read().decode("utf-8", "replace")
        import base64
        tail = base64.b64decode(resp.get("LogResult") or b"").decode("utf-8", "replace")
        r.log("invoke -> %s %s in %.0fs" % (resp.get("StatusCode"), resp.get("FunctionError") or "ok", time.time() - t0))
        r.section("Result")
        r.log(body[:3000])
        r.section("Log tail")
        for line in tail.splitlines()[-40:]:
            r.log("  " + line[:300])
        if resp.get("FunctionError"):
            r.fail("run failed")
            return 1
        doc = get("data/opportunity-finder.json") or {}
        r.section("Methods (in sample 1996-2010 / out of sample 2011 on), R per bet vs same assets' base")
        r.log("id | in n hit ev | base_in ev | out n hit ev | base_out ev | edge_in edge_out | passed | on now")
        for m in doc.get("methods") or []:
            rec = m["record"]
            f = lambda x: "%s %s %s" % (x.get("n"), x.get("hit"), x.get("ev"))  # noqa: E731
            r.log("%s | %s | %s | %s | %s | %s %s | %s | %d" % (
                m["id"], f(rec["in"]), rec["base_in"].get("ev"), f(rec["out"]), rec["base_out"].get("ev"),
                rec.get("edge_in"), rec.get("edge_out"), rec.get("passed"), len(m.get("now") or [])))
        r.log("analog line: %s" % doc.get("analog_line"))
        r.log("options record: %s" % json.dumps(doc.get("options"))[:800])
        r.section("ML years")
        for y in (doc.get("ml") or {}).get("years") or []:
            r.log("  " + json.dumps(y)[:300])
        r.log("calibration: %s" % json.dumps((doc.get("ml") or {}).get("calibration"))[:900])
        r.section("Today (first 25 rows)")
        for x in (doc.get("rows") or [])[:25]:
            r.log("%s | %s | px %s stop %s (%s%%) target %s (%s%%) | p %s ev %s | ml %s | proven %s | on %s | stale %s" % (
                x["s"], x["g"], x["px"], x["stop"], x["stop_pct"], x["target"], x["target_pct"], x.get("p_hit"),
                x.get("ev"), x.get("ml"), ",".join(x.get("proven") or []), ",".join(x.get("on") or []), x.get("stale")))
        r.section("Coverage")
        r.log(json.dumps(doc.get("coverage"))[:2500])
        r.log("base: %s" % json.dumps(doc.get("base")))
        sig = get("data/opportunity-finder/signals.json") or {}
        r.log("signals rows %d, as_of %s" % (len(sig.get("rows") or []), sig.get("as_of")))
        h = get("data/opportunity-finder/history.json") or {}
        mm = h.get("months") or []
        r.log("history months %d from %s to %s" % (len(mm), mm[0]["m"] if mm else None, mm[-1]["m"] if mm else None))
        r.ok("first run done")
    return 0


if __name__ == "__main__":
    sys.exit(main())
