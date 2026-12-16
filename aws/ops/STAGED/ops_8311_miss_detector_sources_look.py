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
DAYS = ["2026-12-11", "2026-12-14", "2026-12-15", "2026-12-16"]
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
                at, json.dumps(man.get("sessions"))[-300:], json.dumps(man.get("no_session"))[-200:]))
        r.section("forming bar of 2026-12-15 against the session's whole-market files (the night run's rung 4)")
        today, _ = get("data/warm/polygon-full/today.json.gz")
        if isinstance(today, dict) and today.get("session") == "2026-12-15":
            rows = today.get("rows") or {}
            for name, pat in PATTERNS[:2]:
                g, _ = get(pat % ("2026", "2026-12-15"))
                prev, _ = get(pat % ("2026", "2026-12-14"))
                if not isinstance(g, dict) or not isinstance(prev, dict):
                    continue
                gc = {x["T"]: x for x in g.get("results") or [] if x.get("c")}
                pc = {x["T"]: x.get("c") for x in prev.get("results") or [] if x.get("c")}
                both = [t for t in rows if t in gc and rows[t][3]]
                near = sum(1 for t in both if abs(rows[t][3] / gc[t]["c"] - 1) <= 0.001)
                vol = sorted(rows[t][4] / gc[t]["v"] for t in both if rows[t][4] and gc[t].get("v"))

                def movers(get_c, get_v):
                    out = set()
                    for t in both:
                        c, v, p = get_c(t), get_v(t), pc.get(t)
                        if c and p and v and c >= 2 and v >= 200000 and abs(c / p - 1) >= 0.05:
                            out.add(t)
                    return out
                a = movers(lambda t: rows[t][3], lambda t: rows[t][4])
                b = movers(lambda t: gc[t]["c"], lambda t: gc[t].get("v"))
                r.log("vs %s: %d names in both; close within 0.1%% on %d (%.1f%%); volume ratio median %.3f; movers >=5%% forming %d, file %d, common %d" % (
                    name, len(both), near, 100.0 * near / max(1, len(both)), vol[len(vol) // 2] if vol else 0, len(a), len(b), len(a & b)))
        else:
            r.log("the forming bar has moved on to session %s" % (today or {}).get("session"))
        r.section("sharadar bank layout")
        for pre in ("sharadar-bank/sep/", "sharadar-bank/sfp/", "sharadar-bank/"):
            got = s3.list_objects_v2(Bucket=B, Prefix=pre, Delimiter="/", MaxKeys=50)
            r.log("%s dirs=%s files=%s" % (pre, [p["Prefix"] for p in got.get("CommonPrefixes", [])][:20], [o["Key"] for o in got.get("Contents", [])][:10]))
        st, at = get("sharadar-bank/_state.json")
        if isinstance(st, dict):
            r.log("state written %s keys=%s access=%s" % (at, sorted(st.keys())[:30], st.get("access")))
            r.log("state (no figures): %s" % json.dumps({k: v for k, v in st.items() if k not in ("key",)}, default=str)[:900])
        newest = []
        tok = None
        for _ in range(40):
            kw = {"Bucket": B, "Prefix": "sharadar-bank/sep/d/2026/"}
            if tok:
                kw["ContinuationToken"] = tok
            got = s3.list_objects_v2(**kw)
            newest += [(o["Key"], o["LastModified"].isoformat()) for o in got.get("Contents", [])]
            tok = got.get("NextContinuationToken")
            if not tok:
                break
        r.log("sep 2026 day files: %d, newest %s" % (len(newest), sorted(newest)[-3:]))
        for k in ("data/miss-summary.json", "data/misses/2026-12-11.json"):
            doc, at = get(k)
            r.log("%s written %s generated_at=%s" % (k, at, (doc or {}).get("generated_at")))
        r.ok("read only")


if __name__ == "__main__":
    main()
