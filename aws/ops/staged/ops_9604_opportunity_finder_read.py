"""ops 9604 - read-only: what the first opportunity finder document says.

Khalid, 2026-12-17 05:28 UTC: "Build all of them" (opportunity finder methods 1-7).
Prints each method's record (1996-2010 and 2011 on, beside the same assets' base), the ML years and calibration,
the options record, coverage, and the top of today's list and the feed. Read only.
"""
import gzip
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

NAME = "ops_9604_opportunity_finder_read"
BUCKET = "justhodl-dashboard-live"


def main():
    import boto3
    s3 = boto3.client("s3", region_name="us-east-1")

    def get(key):
        b = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
        if b[:2] == b"\x1f\x8b":
            b = gzip.decompress(b)
        return json.loads(b)

    with report(NAME) as r:
        r.heading("Opportunity finder document")
        doc = get("data/opportunity-finder.json")
        sig = get("data/opportunity-finder/signals.json")
        hist = get("data/opportunity-finder/history.json")
        r.log("as_of %s, version %s, run %ss, generated %s" % (doc.get("as_of"), doc.get("version"),
                                                           doc.get("run_seconds"), doc.get("generated_at")))
        r.log("coverage %s" % json.dumps({k: v for k, v in (doc.get("coverage") or {}).items() if k != "left_out"}))
        r.log("left out %s" % (doc.get("coverage") or {}).get("left_out"))
        r.log("passed %s, analog line %s" % (doc.get("passed"), doc.get("analog_line")))
        r.log("base in %s" % json.dumps(doc["base"]["in"]))
        r.log("base out %s" % json.dumps(doc["base"]["out"]))
        r.section("Methods")
        for m in doc["methods"]:
            rec = m["record"]
            r.log("%s | in %s | out %s | base_out %s | edge in %s out %s | passed %s | on now %d %s" % (
                m["id"], json.dumps(rec.get("in")), json.dumps(rec.get("out")), json.dumps(rec.get("base_out")),
                rec.get("edge_in"), rec.get("edge_out"), rec.get("passed"), len(m["now"]), m["now"][:12]))
            yrs = m.get("years") or {}
            last = sorted(yrs.items())[-4:] if isinstance(yrs, dict) else list(yrs)[-4:]
            r.log("   years %d: %s" % (len(yrs), json.dumps(last)[:400]))
        r.section("ML")
        ml = doc.get("ml") or {}
        yrs = ml.get("years") or {}
        r.log("years %d: %s" % (len(yrs), json.dumps({k: (v.get("auc"), v.get("n"), v.get("base")) for k, v in sorted(yrs.items())})))
        r.log("calibration %s" % json.dumps(ml.get("calibration")))
        now = ml.get("now") or {}
        r.log("now model trained_on %s base %s weights %s" % (now.get("trained_on"), now.get("base"), json.dumps(now.get("weights"))))
        r.section("Options")
        opt = doc.get("options") or {}
        r.log(json.dumps({k: v for k, v in opt.items() if k != "assets"})[:1500])
        r.log("assets %s" % opt.get("assets"))
        r.section("Today")
        for x in doc["rows"][:25]:
            r.log("%s %s px %s stop %s (%s%%) target %s (%s%%) ml %s p %s ev %s proven %s on %s an %s" % (
                x["s"], x["g"], x["px"], x["stop"], x["stop_pct"], x["target"], x["target_pct"], x["ml"], x["p_hit"],
                x["ev"], x["proven"], x["on"], (x.get("an") or {}).get("ev")))
        r.log("rows %d, with a proven method %d, stale %d" % (len(doc["rows"]), sum(1 for x in doc["rows"] if x["proven"]),
                                                              sum(1 for x in doc["rows"] if x.get("stale"))))
        r.section("Feed and history")
        r.log("signals rows %d, first %s" % (len(sig.get("rows") or []), json.dumps((sig.get("rows") or [None])[0])))
        ms = hist.get("months") or []
        r.log("history months %d from %s to %s, last %s" % (len(ms), ms[0]["m"] if ms else None, ms[-1]["m"] if ms else None,
                                                            json.dumps(ms[-1]) if ms else None))
    return 0


if __name__ == "__main__":
    sys.exit(main())
