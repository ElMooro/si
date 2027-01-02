""" - idea 8 follow-through: justhodl-pick-models 1.3.0 judges the stock models on S&P 500 members as they were
(Khalid's private Sharadar bank, dead companies, statements as first reported; ops 15029 showed the difference).
Puts the tested 1.3.0 code in place (the release queue holds 25+ runs; the queued push deploy writes the same code
later), keeps the old records, runs pick-models, then proven-mix and tool-verdicts that read its records, and prints
old against new. Aggregates only."""
from pathlib import Path
import gzip
import json
import sys
import time

import boto3
from botocore.config import Config

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "ops" / "pending"))
from ops_report import report  # noqa: E402

B = "justhodl-dashboard-live"


def get(s3, key):
    raw = s3.get_object(Bucket=B, Key=key)["Body"].read()
    return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)


def models(doc):
    out = {}
    for m in doc.get("models") or []:
        r = m.get("record") or {}
        s, l = r.get("strict") or {}, r.get("late") or {}
        out[m["id"]] = (m.get("verdict"), s.get("verdict"), s.get("cuts_risk"), l.get("cagr"), l.get("cagr_all"), (s.get("late") or {}).get("t"),
                        (s.get("whole") or {}).get("t"))
    return out


def mixes(doc):
    return {k: ((v.get("periods") or {}).get("late"), (v.get("strict") or {}).get("verdict"), (v.get("strict") or {}).get("t"))
            for k, v in (doc.get("mixes") or {}).items()} if isinstance(doc.get("mixes"), dict) else \
        {m.get("id"): ((m.get("periods") or {}).get("late"), (m.get("strict") or {}).get("verdict"), (m.get("strict") or {}).get("t")) for m in doc.get("mixes") or []}


with report("ops_15030_picks_honest_record") as r:
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=900, retries={"max_attempts": 0}))
    s3 = boto3.client("s3", region_name="us-east-1")
    old_pm, old_mix = get(s3, "data/pick-models.json"), get(s3, "data/proven-mix.json")
    import _lambda_deploy_helpers as H
    fn = "justhodl-pick-models"
    z = H.build_zip(ROOT / "aws" / "lambdas" / fn / "source")
    for _ in range(8):
        try:
            lam.update_function_code(FunctionName=fn, ZipFile=z)
            break
        except lam.exceptions.ResourceConflictException:
            time.sleep(20)
    for _ in range(60):
        cfg = lam.get_function(FunctionName=fn)["Configuration"]
        if cfg.get("LastUpdateStatus") == "Successful" and cfg.get("State") == "Active":
            break
        time.sleep(5)
    r.log("code in place %s (%d bytes, %s)" % (fn, len(z), cfg.get("LastModified")))
    t0 = time.time()
    try:
        resp = lam.invoke(FunctionName=fn, Payload=b"{}")
        r.log("pick-models: %s (%.0f s)" % (resp["Payload"].read().decode()[:700], time.time() - t0))
    except Exception as e:  # noqa: BLE001 - a long call can lose its answer: read the status file instead
        r.log("pick-models call: %s; reading its status" % str(e)[:160])
    for _ in range(40):
        st = get(s3, "data/pick-models/_state.json")
        if st.get("version") == "1.3.0":
            break
        time.sleep(15)
    pm = get(s3, "data/pick-models.json")
    if pm.get("version") != "1.3.0":
        r.fail("pick-models did not publish 1.3.0 (%s)" % pm.get("version"))
        sys.exit(1)
    r.log("SOURCE %s" % json.dumps(pm.get("test_source")))
    r.log("COVERAGE %s" % json.dumps(pm.get("coverage")))
    a, b = models(old_pm), models(pm)
    for k in b:
        r.log("PM %-9s old %s | new %s" % (k, a.get(k), b.get(k)))
    for fn2 in ("justhodl-proven-mix", "justhodl-tool-verdicts"):
        resp = lam.invoke(FunctionName=fn2, Payload=b"{}")
        r.log("%s: %s" % (fn2, resp["Payload"].read().decode()[:400]))
        if resp.get("FunctionError"):
            r.fail("%s failed" % fn2)
            sys.exit(1)
    mix = get(s3, "data/proven-mix.json")
    a, b = mixes(old_mix), mixes(mix)
    for k in b:
        r.log("MIX %-11s old %s | new %s" % (k, json.dumps(a.get(k)), json.dumps(b.get(k))))
    tv = get(s3, "data/tool-verdicts.json")
    rows = [x for x in (tv.get("rows") or tv.get("tools") or []) if isinstance(x, dict) and str(x.get("id", "")).startswith(("pm", "vmq", "nsi", "hf"))]
    r.log("TV rows %s" % json.dumps(rows)[:1500])
    r.ok("honest records published")
