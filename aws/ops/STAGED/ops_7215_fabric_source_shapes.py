#!/usr/bin/env python3
"""ops 7215 - READ ONLY: the present shape of the three fabric sources whose adapter finds nothing to read.

ops 7214: magic-formula and opportunities no longer carry any collection the fabric's adapter looks for, and
squeeze-fuel's `rows` is empty (the document was rebuilt around `issues` / `record_shards`). This op prints, for each,
the rows the adapter could read instead: field names, the numbers in the fields a rule would test, a row's own
verdict words - and for squeeze-fuel the layout of an issue, the point fields and a record shard.

Nothing is written; nothing is invoked. Tickers and scores shown are the engines' own public rows.
"""
from pathlib import Path
import json
import statistics
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7215_fabric_source_shapes"
BUCKET = "justhodl-dashboard-live"


def short(v, n=150):
    return json.dumps(v, ensure_ascii=False, default=str)[:n]


def numbers(rows, field):
    vals = [r.get(field) for r in rows if isinstance(r, dict) and field in r]
    nums = [v for v in vals if isinstance(v, (int, float)) and not isinstance(v, bool)]
    if not vals:
        return "absent"
    if not nums:
        return "present in %d, not numeric (e.g. %s)" % (len(vals), short(vals[0], 50))
    return "in %d rows: min %s / median %s / max %s" % (len(nums), round(min(nums), 3), round(statistics.median(nums), 3), round(max(nums), 3))


def words(rows, field, top=8):
    seen = {}
    for r in rows:
        if isinstance(r, dict) and isinstance(r.get(field), str):
            seen[r[field]] = seen.get(r[field], 0) + 1
    return ", ".join("%s %d" % (k[:26], n) for k, n in sorted(seen.items(), key=lambda t: -t[1])[:top]) or "absent"


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")

    def load(key):
        got = s3.get_object(Bucket=BUCKET, Key=key)
        raw = got["Body"].read()
        if raw[:2] == b"\x1f\x8b":
            import gzip
            raw = gzip.decompress(raw)
        return json.loads(raw), got["LastModified"].isoformat()[:19], len(raw)

    with report(NAME) as r:
        r.heading("ops 7215 - present shape of magic-formula, opportunities and squeeze-fuel (read only)")

        r.section("A. data/magic-formula.json")
        doc, when, n = load("data/magic-formula.json")
        r.log("written %s, %s B; top-level: %s" % (when, format(n, ","), ", ".join("%s(%s)" % (k, len(v) if isinstance(v, (list, dict)) else type(v).__name__) for k, v in doc.items())[:600]))
        for name in ("top_30", "all_eligible", "bottom_30"):
            rows = doc.get(name) or []
            if not rows:
                continue
            r.log("%s: %d rows; fields: %s" % (name, len(rows), ", ".join(sorted(rows[0]))[:500]))
            for f in ("rank", "magic_rank", "combined_rank", "ey_rank", "roc_rank", "score", "earnings_yield", "roc"):
                d = numbers(rows, f)
                if d != "absent":
                    r.log("    %-16s %s" % (f, d))
            r.log("    first row: %s" % short(rows[0], 420))
        r.log("methodology: %s" % short(doc.get("methodology"), 500))

        r.section("B. data/opportunities.json")
        doc, when, n = load("data/opportunities.json")
        r.log("written %s, %s B; top-level: %s" % (when, format(n, ","), ", ".join("%s(%s)" % (k, len(v) if isinstance(v, (list, dict)) else type(v).__name__) for k, v in doc.items())[:700]))
        r.log("verdict_counts: %s" % short(doc.get("verdict_counts"), 300))
        for name in ("top_opportunities", "all", "avoid_list"):
            rows = doc.get(name) or []
            if not rows:
                continue
            r.log("%s: %d rows; fields: %s" % (name, len(rows), ", ".join(sorted(rows[0]))[:700]))
            for f in ("go_score", "score", "composite", "opportunity_score", "total_score", "rank", "conviction"):
                d = numbers(rows, f)
                if d != "absent":
                    r.log("    %-18s %s" % (f, d))
            for f in ("verdict", "signal", "rating", "action", "tier"):
                d = words(rows, f)
                if d != "absent":
                    r.log("    %-18s %s" % (f, d))
            keep = {k: v for k, v in rows[0].items() if not isinstance(v, (list, dict))}
            r.log("    first row (scalars): %s" % short(keep, 600))

        r.section("C. data/squeeze-fuel.json")
        doc, when, n = load("data/squeeze-fuel.json")
        r.log("written %s, %s B; top-level: %s" % (when, format(n, ","), ", ".join("%s(%s)" % (k, len(v) if isinstance(v, (list, dict)) else type(v).__name__) for k, v in doc.items())[:900]))
        for k in ("point_fields", "counts", "quality", "sources", "schema", "contract", "measurement_contract", "note", "status"):
            if k in doc:
                r.log("%s: %s" % (k, short(doc[k], 600)))
        issues = doc.get("issues") or []
        if issues:
            r.log("issues[0]: %s" % short(issues[0], 600))
            if isinstance(issues[0], dict):
                r.log("issue fields: %s" % ", ".join(sorted(issues[0]))[:500])
                for f in ("squeeze_score", "score", "days_to_cover", "short_interest_pct", "si_pct_float", "fuel"):
                    d = numbers(issues, f)
                    if d != "absent":
                        r.log("    %-18s %s" % (f, d))
        symbols = doc.get("symbols") or []
        if symbols:
            r.log("symbols[0:3]: %s" % short(symbols[:3], 300))
        shards = doc.get("record_shards") or {}
        if isinstance(shards, dict) and shards:
            k0 = sorted(shards)[0]
            r.log("record_shards: %d entries; first key %r -> %s" % (len(shards), k0, short(shards[k0], 400)))
        for k in ("rows", "scored", "ranked", "candidates", "top", "leaders"):
            if k in doc:
                r.log("%s: %s with %d entries" % (k, type(doc[k]).__name__, len(doc[k]) if isinstance(doc[k], (list, dict)) else 0))
        # the engine's other published documents
        seen = []
        for prefix in ("data/squeeze-fuel", "data/squeeze"):
            for page in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=prefix, PaginationConfig={"MaxItems": 60}):
                for o in page.get("Contents", []):
                    if o["Key"] not in [x[0] for x in seen]:
                        seen.append((o["Key"], o["Size"], o["LastModified"].isoformat()[:10]))
        r.log("documents named squeeze*: %s" % ", ".join("%s (%s B, %s)" % (k, format(sz, ","), d) for k, sz, d in seen[:14]))
        r.ok("measured")


if __name__ == "__main__":
    main()
