#!/usr/bin/env python3
"""Fill the justhodl-asset-picker banks (company prices, fundamentals, funds) in rounds of ten minutes until every
bank is read, then stop.  Run by .github/workflows/asset-picker-fill.yml, which allows hours where the ops lane allows
one.  The engine keeps its place in its own state file, so a rerun continues.  Prints counts only, never a key."""
import argparse
import json
import sys
import time

import boto3
from botocore.config import Config

FN = "justhodl-asset-picker"


def summary():
    """Print the published document's headline numbers (public document, no keys)."""
    try:
        d = json.loads(boto3.client("s3", region_name="us-east-1").get_object(
            Bucket="justhodl-dashboard-live", Key="data/asset-picker.json")["Body"].read())
    except Exception as e:  # noqa: BLE001
        print("summary: %s" % type(e).__name__)
        return
    print("DOC", d.get("generated_at"), d.get("as_of"), d.get("month_end"))
    print("REGIME", json.dumps({k: (d.get("regime") or {}).get(k) for k in ("now", "basis", "detail")})[:600])
    st = d.get("stocks") or {}
    for p in ("all", "early", "late"):
        print("BLEND", p, json.dumps((st.get("blend") or {}).get(p))[:700])
    print("DECILES", json.dumps({k: [v.get("avg"), v.get("win"), v.get("p10")] for k, v in (st.get("deciles") or {}).items()}))
    for k, v in (st.get("signals") or {}).items():
        print("SIGNAL", k, json.dumps({p: {x: (v.get("record") or {}).get(p, {}).get(x) for x in ("months", "hit_rate", "avg_excess_m", "avg_ic")} for p in ("early", "late")}))
    for k, v in (st.get("vetoes") or {}).items():
        print("VETO", k, json.dumps({x: v.get(x) for x in ("months", "avg_flagged_minus_rest_12m", "flagged_did_worse", "avg_flagged_per_month")}))
    cov = st.get("coverage") or {}
    print("COVERAGE", cov.get("note"), json.dumps(cov.get("share_priced_by_year"))[:900])
    for x in (st.get("top") or [])[:15]:
        print("PICK", json.dumps({k: x.get(k) for k in ("sym", "sector", "exp_12m", "p10", "p90", "win", "vol", "ret_risk", "tenth", "flags")}))
    a = d.get("assets") or {}
    print("ASSETS", a.get("method"), json.dumps({k: a.get(k) for k in ("record", "late", "early_sharpe")})[:1200])
    for x in (a.get("board") or [])[:14]:
        print("ASSET", json.dumps({k: x.get(k) for k in ("sym", "class", "exp_12m", "vol", "score", "win", "p10", "picked_hit", "picked_avg", "picked_worst", "trend_up", "method_score", "held_now")}))
    f = d.get("funds") or {}
    print("FUNDS", f.get("count"), json.dumps(f.get("record") and {k: f["record"].get(k) for k in ("all", "note", "funds_tested")})[:900])
    for x in (f.get("rows") or [])[:10]:
        print("FUND", json.dumps({k: x.get(k) for k in ("sym", "cat", "fee", "aum", "flow_20d", "tracking_vs_leader", "sp500_overlap", "exp_12m", "win", "score")}))
    r = d.get("rotation") or {}
    print("ROTATION", json.dumps({k: r.get(k) for k in ("record", "picks_now")})[:900])
    for x in (d.get("ideas") or [])[:20]:
        print("IDEA", json.dumps(x)[:300])
    print("EDGE", json.dumps(d.get("edge"))[:1500])
    print("IDEAS_RULE", json.dumps(d.get("ideas_rule"))[:600])
    print("REGIME_LAST", json.dumps(((d.get("regime") or {}).get("history") or [])[-8:]))
    print("HONESTY", json.dumps(d.get("honesty"))[:1500])


def deploy_code():
    """Write the engine's code the way deploy-lambdas packs it (aws/shared modules, then the engine's source), when the
    deploy queue is hours long. Settings, schedule and permissions stay as the deploy left them; the queued push deploy
    later writes the same code."""
    from pathlib import Path
    root = Path(__file__).resolve().parents[1]
    sys.path.insert(0, str(root / "aws" / "ops"))
    import _lambda_deploy_helpers as H
    lam = boto3.client("lambda", region_name="us-east-1")
    z = H.build_zip(root / "aws" / "lambdas" / FN / "source")
    before = lam.get_function_configuration(FunctionName=FN)["LastModified"]
    for _ in range(12):
        try:
            lam.update_function_code(FunctionName=FN, ZipFile=z)
            break
        except lam.exceptions.ResourceConflictException:
            time.sleep(20)
    for _ in range(60):
        c = lam.get_function_configuration(FunctionName=FN)
        if c.get("LastUpdateStatus") == "Successful" and c["LastModified"] != before:
            print("code in place: zip %d bytes, modified %s" % (len(z), c["LastModified"]))
            return True
        time.sleep(5)
    print("code not confirmed in place (status %s)" % c.get("LastUpdateStatus"))
    return False


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--deploy-code", default="false", help="true: write the engine's code from this checkout first")
    ap.add_argument("--max-minutes", type=float, default=320)
    ap.add_argument("--threads", type=int, default=12)
    ap.add_argument("--publish-partial", default="false",
                    help="true: one daily run that publishes even if a few banks are short")
    a = ap.parse_args()
    if a.deploy_code.lower() == "true" and not deploy_code():
        return 1
    lam = boto3.client("lambda", region_name="us-east-1",
                       config=Config(read_timeout=960, connect_timeout=20, retries={"max_attempts": 0}))
    if a.publish_partial.lower() == "true":
        t1 = time.time()
        resp = lam.invoke(FunctionName=FN, InvocationType="RequestResponse",
                          Payload=json.dumps({"publish_partial": True, "threads": a.threads}).encode())
        out = json.loads(resp["Payload"].read() or b"{}")
        print("daily run %.0fs error=%s %s" % (time.time() - t1, bool(resp.get("FunctionError")),
                                             json.dumps({k: v for k, v in out.items() if k != "log"})[:800]))
        for line in (out.get("log") or [])[:80]:
            print("LOG " + str(line)[:300])
        summary()
        return 1 if resp.get("FunctionError") or not out.get("ok") else 0
    t0, errs, seen, same = time.time(), 0, None, 0
    for i in range(200):
        if time.time() - t0 > a.max_minutes * 60 - 16 * 60:
            print("time is up after %d rounds; run again to continue" % i)
            return 0
        t1 = time.time()
        try:
            resp = lam.invoke(FunctionName=FN, InvocationType="RequestResponse",
                              Payload=json.dumps({"mode": "fill", "fill_seconds": 600, "threads": a.threads}).encode())
            out = json.loads(resp["Payload"].read() or b"{}")
            if resp.get("FunctionError"):
                raise RuntimeError(str(out)[:400])
        except Exception as e:  # noqa: BLE001
            errs += 1
            print("round %d error: %s %s" % (i + 1, type(e).__name__, str(e)[:300]))
            if errs >= 4:
                return 1
            time.sleep(60)
            continue
        print("round %d %.0fs read=%s of=%s calls=%s stats=%s" % (i + 1, time.time() - t1, out.get("read"), out.get("of"),
                                                               out.get("calls"), json.dumps(out.get("stats"))[:400]))
        sys.stdout.flush()
        same = same + 1 if (out.get("read"), out.get("of")) == seen else 0
        seen = (out.get("read"), out.get("of"))
        if out.get("mode") == "fill" and same >= 3:
            print("no progress in 3 rounds (read %s of %s); stopping" % seen)
            return 1
        if out.get("mode") != "fill":
            print("every bank read; the engine went on and published (ok=%s picks=%s)" % (out.get("ok"), out.get("picks")))
            return 0
    return 0


if __name__ == "__main__":
    sys.exit(main())
