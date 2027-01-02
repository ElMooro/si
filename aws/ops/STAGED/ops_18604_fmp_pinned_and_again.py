"""ops 18604 - after the new FMP key: (1) the three engines whose schedule runs a pinned version get a new version with the same code and the new key, checked the way every
release is ({"mode":"validate_only"} on that version) before the schedule's name points at it; (2) the engines that published empty tables while the old key was already refused run once more,
and four FMP engines of other kinds run, each looked at in what it wrote.  Way back of (1): point `live` at the version named in the report.  Sealed; public: counts only."""
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import base64
import gzip
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/ops/checks"):
    sys.path.insert(0, str(ROOT / p))
B = "justhodl-dashboard-live"
AGAIN = {"chart-patterns": "chart-patterns", "desk-returns": "desk-returns", "pairs-arb": "pairs-arb", "sympathetic-momentum": "sympathetic-momentum",
         "top-band": "top-band", "econ-calendar": "econ-calendar", "analyst-actions": "analyst-actions", "rating-change-cluster": "rating-change-cluster"}


def main():
    import boto3
    from botocore.config import Config
    import service_secret as ss
    from ops_report import report
    import sealed_report
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=900, retries={"max_attempts": 0}, max_pool_connections=20))
    s3 = boto3.client("s3", region_name="us-east-1")
    out, bad = {}, 0

    def pinned(name):
        schema = json.loads((ROOT / "aws/lambdas" / name / "config.json").read_text())["release_validation"]["schema_version"]
        a, new = lam.get_alias(FunctionName=name, Name="live"), ss.ready(lam, name)
        old = lam.get_function_configuration(FunctionName=name, Qualifier=a["FunctionVersion"])
        if old["CodeSha256"] != new["CodeSha256"]:
            return "FAILED the code is not the same"
        v = lam.publish_version(FunctionName=name, RevisionId=new["RevisionId"], CodeSha256=new["CodeSha256"])["Version"]
        for _ in range(60):
            if lam.get_function_configuration(FunctionName=name, Qualifier=v).get("State", "Active") == "Active":
                break
            time.sleep(1)
        x = lam.invoke(FunctionName=name, Qualifier=v, Payload=b'{"mode":"validate_only"}')
        d = json.loads(x["Payload"].read())
        if isinstance(d, dict) and "statusCode" in d:
            d = json.loads(d["body"]) if isinstance(d["body"], str) else d["body"]
        if x.get("FunctionError") or x.get("ExecutedVersion") != v or not (d.get("ok") is True and d.get("validation_only") is True and d.get("schema_version") == schema and d.get("status")):
            return "FAILED the new version %s did not pass; live stays at %s" % (v, a["FunctionVersion"])
        lam.update_alias(FunctionName=name, Name="live", FunctionVersion=v, RevisionId=a["RevisionId"])
        return "live %s -> %s" % (a["FunctionVersion"], v)

    def again(item):
        n, doc = item
        key, t = "data/%s.json" % doc, time.time()
        x = lam.invoke(FunctionName="justhodl-" + n, Payload=b"{}")
        said = x["Payload"].read().decode(errors="replace")[:300]
        h = s3.get_object(Bucket=B, Key=key)
        b = h["Body"].read()
        d = json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)
        return n, {"error": x.get("FunctionError"), "said": said, "seconds": round(time.time() - t, 1), "written": h["LastModified"].timestamp() >= t - 2, "size": len(b),
                   "top": {k: (len(v) if isinstance(v, (list, dict)) else v) for k, v in list(d.items())[:30]} if isinstance(d, dict) else len(d)}
    with report("ops_18604_fmp_pinned_and_again") as r:
        r.heading("ops 18604 - pinned versions and second runs on the new FMP key")
        for n in ("justhodl-katlin", "justhodl-risk-gate", "justhodl-research-backtest"):
            try:
                out[n] = pinned(n)
            except Exception as e:  # noqa: BLE001
                out[n] = "FAILED %s" % type(e).__name__
            bad += "FAILED" in out[n]
            r.log(n + ": " + out[n])
        with ThreadPoolExecutor(3) as ex:
            for f in [ex.submit(again, i) for i in AGAIN.items()]:
                try:
                    n, got = f.result()
                    out[n] = got
                    ok = not got["error"] and got["written"]
                    bad += not ok
                    r.log("%s: %s, %.0f s, %d bytes" % (n, "written again" if ok else "NOT written", got["seconds"], got["size"]))
                except Exception as e:  # noqa: BLE001
                    bad += 1
                    r.log("one run: " + type(e).__name__)
        r.lines += ["<!-- SEALED", sealed_report.seal(base64.b64encode(gzip.compress(json.dumps(out, default=str).encode())).decode(), (ROOT / "aws/ops/checks/sealed_report_172.pem").read_text()), "SEALED-END -->"]
        return 1 if bad else 0


if __name__ == "__main__":
    raise SystemExit(main())
