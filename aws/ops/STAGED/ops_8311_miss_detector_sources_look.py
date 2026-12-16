"""ops 8311 - read-only: which whole-market day files the fleet holds for the miss detector's sessions (warehouse grouped,
us-eod's own build, Sharadar SEP/SFP, the forming bar), with write times and name counts, and the shape of one row of each.
Nothing is written, nothing is invoked. Licensed Sharadar figures are not printed - only counts and field shapes."""
from pathlib import Path
import gzip
import json
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
B = "justhodl-dashboard-live"
DAYS = ["2026-12-11", "2026-12-12", "2026-12-14", "2026-12-15", "2026-12-16"]
PATTERNS = [("warehouse", "data/warm/polygon-full/grouped/%s/%s.json.gz"), ("us-eod", "data/warm/us-eod/grouped/%s/%s.json.gz"),
            ("sharadar-sep", "sharadar-bank/sep/d/%s/%s.json.gz"), ("sharadar-sfp", "sharadar-bank/sfp/d/%s/%s.json.gz")]


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")

    def get(key):
        try:
            o = s3.get_object(Bucket=B, Key=key)
        except Exception as e:  # noqa: BLE001
            return None, type(e).__name__
        body = o["Body"].read()
        try:
            return json.loads(gzip.decompress(body) if body[:2] == b"\x1f\x8b" else body), o["LastModified"].isoformat()
        except Exception as e:  # noqa: BLE001
            return None, "unreadable " + type(e).__name__

    with report("ops_8311_miss_detector_sources_look") as r:
        r.heading("ops 8311 - miss detector: whole-market day files held")
        for day in DAYS:
            r.section(day)
            for name, pat in PATTERNS:
                doc, at = get(pat % (day[:4], day))
                if doc is None:
                    r.log("%-13s not held (%s)" % (name, at))
                    continue
                if isinstance(doc, dict) and "results" in doc:
                    res = doc.get("results") or []
                    si = doc.get("stand_in")
                    r.log("%-13s %d rows written %s status=%s stand_in=%s keys=%s" % (
                        name, len(res), at, doc.get("status"), json.dumps(si)[:160] if si else None, sorted(res[0].keys()) if res else None))
                else:
                    first = next(iter(doc.values())) if doc else None
                    r.log("%-13s %d tickers written %s row_len=%s" % (name, len(doc), at, len(first) if isinstance(first, list) else None))
        r.section("forming bar")
        doc, at = get("data/warm/polygon-full/today.json.gz")
        if isinstance(doc, dict):
            rows = doc.get("rows") or {}
            r.log("today.json.gz written %s session=%s as_of=%s n=%d stand_in=%s" % (
                at, doc.get("session"), doc.get("as_of"), len(rows), json.dumps(doc.get("stand_in"))[:200]))
        else:
            r.log("today.json.gz %s" % at)
        man, at = get("data/warm/us-eod/manifest.json")
        if isinstance(man, dict):
            r.log("us-eod manifest written %s sessions(last 6)=%s no_session=%s" % (
                at, [s.get("date") if isinstance(s, dict) else s for s in (man.get("sessions") or [])][-6:], (man.get("no_session") or [])[-4:]))
        for k in ("data/miss-summary.json", "data/misses/2026-12-12.json"):
            doc, at = get(k)
            r.log("%s written %s generated_at=%s" % (k, at, (doc or {}).get("generated_at")))
        r.ok("read only")


if __name__ == "__main__":
    main()
