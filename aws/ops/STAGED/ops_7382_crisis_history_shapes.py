#!/usr/bin/env python3
"""ops 7382 - READ-ONLY: shapes of the history documents the crisis event study will read.

ciss-sovereign-history series ids and spans, S&P daily bars, canary-record verdicts, SSM weight parameters for the
global-stress and stress-index engines, the euro-fragmentation sidecar. Nothing is written; nothing is invoked.
"""
from pathlib import Path
import gzip
import json
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7382_crisis_history_shapes"
BUCKET = "justhodl-dashboard-live"


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    ssm = boto3.client("ssm", region_name="us-east-1")

    def doc(key):
        b = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
        try:
            b = gzip.decompress(b)
        except OSError:
            pass
        return json.loads(b)

    with report(NAME) as r:
        r.heading("ops 7382 - crisis history shapes (read-only)")
        r.section("ciss-sovereign-history")
        h = doc("data/ciss-sovereign-history.json")
        ser = h.get("series") or {}
        r.log("n series %d; aggregation=%s" % (len(ser), h.get("aggregation")))
        for k in sorted(ser):
            s = ser[k]
            if isinstance(s, dict) and s.get("d"):
                r.log("%-14s n=%5d %s..%s last=%s keys=%s" % (k, len(s["d"]), s["d"][0], s["d"][-1], s["v"][-1], [x for x in s if x not in ("d", "v")]))
            else:
                r.log("%-14s shape=%s" % (k, str(type(s))[:30] + str(list(s)[:6] if isinstance(s, dict) else "")))
        r.section("ciss-sovereign current measures sample")
        c = doc("data/ciss-sovereign.json")
        m = c.get("measures") or {}
        for k in [x for x in m if x.startswith(("CISS_", "SOV_", "EA_"))][:6]:
            r.log("%s %s" % (k, json.dumps({kk: m[k].get(kk) for kk in ("latest", "date", "status", "pctile", "n", "start", "unit")})[:300]))
        r.section("S&P daily bars")
        for key in ("data/warm/tv-bars/universe/I__SPX.json.gz", "data/warm/tv-bars/universe/SPX.json.gz"):
            try:
                d = doc(key)
                if isinstance(d, dict):
                    r.log("%s keys=%s" % (key, list(d)[:20]))
                    for kk, vv in d.items():
                        if isinstance(vv, list) and vv:
                            r.log("  %s n=%d first=%s last=%s" % (kk, len(vv), json.dumps(vv[0])[:150], json.dumps(vv[-1])[:150]))
                        elif isinstance(vv, dict):
                            r.log("  %s dict keys=%s" % (kk, list(vv)[:10]))
                else:
                    r.log("%s list n=%d first=%s last=%s" % (key, len(d), json.dumps(d[0])[:150], json.dumps(d[-1])[:150]))
            except Exception as e:  # noqa: BLE001
                r.log("%s failed %s" % (key, type(e).__name__))
        r.section("canary-record")
        cr = doc("data/canary-record.json")
        for k in ("version", "cut_day", "method", "market", "barometer", "weights", "tested", "defined", "note"):
            r.log("%s: %s" % (k, json.dumps(cr.get(k), default=str)[:1500]))
        v = cr.get("verdicts")
        r.log("verdicts type=%s sample=%s" % (type(v).__name__, json.dumps(v, default=str)[:1500]))
        r.section("ssm weights")
        for name in ("/justhodl/gsi/weights", "/justhodl/jsi/spine-weights"):
            try:
                p = ssm.get_parameter(Name=name)["Parameter"]
                r.log("%s modified=%s value=%s" % (name, p["LastModifiedDate"], p["Value"][:600]))
            except Exception as e:  # noqa: BLE001
                r.log("%s: %s" % (name, type(e).__name__))
        r.section("euro-fragmentation")
        try:
            f = doc("data/euro-fragmentation.json")
            r.log("keys=%s frag=%s gen=%s" % (list(f)[:25], json.dumps(f.get("fragmentation"))[:400], f.get("generated_at")))
        except Exception as e:  # noqa: BLE001
            r.log("failed %s" % type(e).__name__)
        r.section("systemic-stress current doc")
        s = doc("data/systemic-stress.json")
        r.log(json.dumps({k: s.get(k) for k in ("composite", "systemic_stress", "sovereign_stress", "sources", "errors")}, default=str)[:3000])
        r.ok("done")


if __name__ == "__main__":
    main()
