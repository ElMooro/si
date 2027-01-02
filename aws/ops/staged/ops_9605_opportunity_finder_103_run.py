"""ops 9605 - opportunity finder 1.0.3: put the tested code live, run it once, check what it wrote.

Khalid, 2026-12-17 05:28 UTC: "Build all of them" (opportunity finder methods 1-7).
The push deploy queue holds ~30 runs, so this op updates only justhodl-opportunity-finder's code (same zip the
pipeline builds; tests passed locally: 3 pytest, 8 run_tests, 4 page tests), waits for the update, starts one run
asynchronously (a long synchronous call gets dropped by the runner), then polls _state.json for version 1.0.3 and
reads the document: cash-like assets left out, ^GSPC's one-asset file at a/_GSPC.json, run time.
Config (memory, timeout, schedule) is not touched.
"""
import gzip
import json
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402
from _lambda_deploy_helpers import build_zip, _retry_on_conflict  # noqa: E402

NAME = "ops_9605_opportunity_finder_103_run"
BUCKET = "justhodl-dashboard-live"
FN = "justhodl-opportunity-finder"
WANT = "1.0.3"


def main():
    import boto3
    from botocore.config import Config
    s3 = boto3.client("s3", region_name="us-east-1")
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=60, retries={"max_attempts": 3}))

    def get(key):
        b = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
        if b[:2] == b"\x1f\x8b":
            b = gzip.decompress(b)
        return json.loads(b)

    with report(NAME) as r:
        r.heading("Put 1.0.3 live")
        src = ROOT / "aws" / "lambdas" / FN / "source"
        text = (src / "lambda_function.py").read_text()
        if 'VERSION = "%s"' % WANT not in text:
            r.fail("source is not %s" % WANT)
            return 1
        z = build_zip(src)
        _retry_on_conflict(lam.update_function_code, FunctionName=FN, ZipFile=z, Publish=False)
        for _ in range(60):
            c = lam.get_function_configuration(FunctionName=FN)
            if c.get("LastUpdateStatus") == "Successful":
                break
            time.sleep(5)
        r.kv(update=c.get("LastUpdateStatus"), memory=c.get("MemorySize"), timeout=c.get("Timeout"), zip_kb=len(z) // 1024)

        r.heading("Run once")
        before = {}
        try:
            before = get("data/opportunity-finder/_state.json")
        except Exception:
            pass
        lam.invoke(FunctionName=FN, InvocationType="Event", Payload=b"{}")
        r.log("started at %s; state before: version %s at %s" % (time.strftime("%H:%M:%S"), before.get("version"), before.get("at")))
        st = None
        t0 = time.time()
        while time.time() - t0 < 960:
            time.sleep(30)
            try:
                s = get("data/opportunity-finder/_state.json")
            except Exception:
                continue
            if s.get("version") == WANT and s.get("at") != before.get("at"):
                st = s
                break
        if not st:
            r.fail("no 1.0.3 state after 16 minutes")
            return 1
        r.ok("state written after %d s: %s" % (time.time() - t0, json.dumps({k: st.get(k) for k in ("version", "at", "as_of", "run_seconds", "scored", "passed")})))

        r.heading("What it wrote")
        doc = get("data/opportunity-finder.json")
        cash = doc.get("cash_like") or []
        r.kv(as_of=doc.get("as_of"), version=doc.get("version"), scored=len(doc.get("rows") or []),
             passed=",".join(doc.get("passed") or []), cash_like=len(cash))
        r.log("cash-like left out: %s" % ", ".join("%s %.1f%%" % (c.get("s"), c.get("vol") or 0) for c in cash))
        syms = [c.get("s") for c in cash]
        if "BIL" in syms or "SGOV" in syms:
            r.ok("T-bill funds listed, not scored")
        else:
            r.warn("BIL / SGOV not in the cash-like list")
        sig = get("data/opportunity-finder/signals.json")
        rows = sig.get("rows") or []
        r.log("feed first rows: %s" % [x.get("s") for x in rows[:6]])
        if any(x.get("s") in ("BIL", "SGOV") for x in rows):
            r.fail("a T-bill fund is still in the feed")
        try:
            a = get("data/opportunity-finder/a/_GSPC.json")
            r.ok("a/_GSPC.json: %d month-ends, first %s" % (len(a.get("rows") or []), (a.get("rows") or [{}])[0].get("d")))
        except Exception as e:
            r.fail("a/_GSPC.json missing: %s" % type(e).__name__)
        for line in (doc.get("log") or [])[-12:]:
            r.log(str(line)[:200])
    return 0


if __name__ == "__main__":
    sys.exit(main() or 0)
