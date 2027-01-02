#!/usr/bin/env python3
"""ops 7223 - READ ONLY: what the system already keeps of the SEC's fails-to-deliver data, before it gets its own desk.

Khalid, 2026-12-03: "the fails to deliver should have its own engine and its own tab easily accessible on chart.html".

The data is kept today by justhodl-squeeze-fuel (contract sec-ftd-original-research.v1): one summary document and 256
record files. This op reads them as a desk engine would - shapes, sizes, dates, how the records are laid out, how
long a whole read takes - and works out, in memory, the figures a desk would lead with (totals by settlement date,
the largest fails by dollar value, the longest-standing ones), so the engine can be designed on what is really there.

Nothing is written; nothing is invoked; no provider is asked. Shown rows are the SEC's own public figures.
"""
from pathlib import Path
import json
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7223_ftd_data_audit"
BUCKET = "justhodl-dashboard-live"


def short(v, n=260):
    return json.dumps(v, ensure_ascii=False, default=str)[:n]


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    cfg = Config(max_pool_connections=32, retries={"max_attempts": 5, "mode": "standard"})
    s3 = boto3.client("s3", region_name="us-east-1", config=cfg)
    lam = boto3.client("lambda", region_name="us-east-1", config=cfg)
    cw = boto3.client("cloudwatch", region_name="us-east-1", config=cfg)
    now = datetime.now(timezone.utc)
    with report(NAME) as r:
        r.heading("ops 7223 - the fails-to-deliver data the system keeps (read only)")

        r.section("A. engines and documents")
        for fn in ("justhodl-squeeze-fuel", "justhodl-equity-ftd", "justhodl-squeeze-pretrigger"):
            try:
                c = lam.get_function_configuration(FunctionName=fn)
                d = cw.get_metric_statistics(Namespace="AWS/Lambda", MetricName="Invocations", Dimensions=[{"Name": "FunctionName", "Value": fn}],
                                             StartTime=now - timedelta(days=7), EndTime=now, Period=7 * 86400, Statistics=["Sum"]).get("Datapoints", [])
                e = cw.get_metric_statistics(Namespace="AWS/Lambda", MetricName="Errors", Dimensions=[{"Name": "FunctionName", "Value": fn}],
                                             StartTime=now - timedelta(days=7), EndTime=now, Period=7 * 86400, Statistics=["Sum"]).get("Datapoints", [])
                r.log("%s: deployed (code of %s, %s s, %s MB); 7 days: %d runs, %d failed" % (
                    fn, str(c.get("LastModified"))[:10], c.get("Timeout"), c.get("MemorySize"), int(sum(x["Sum"] for x in d)), int(sum(x["Sum"] for x in e))))
            except Exception as ex:  # noqa: BLE001
                r.log("%s: %s" % (fn, type(ex).__name__))
        for key in ("data/squeeze-fuel.json", "data/equity-ftd.json", "data/squeeze-pretrigger.json"):
            try:
                h = s3.head_object(Bucket=BUCKET, Key=key)
                r.log("%-30s written %s, %s B" % (key, h["LastModified"].isoformat()[:19], format(h["ContentLength"], ",")))
            except Exception as ex:  # noqa: BLE001
                r.log("%-30s %s" % (key, type(ex).__name__))

        r.section("B. the summary document")
        doc = json.loads(s3.get_object(Bucket=BUCKET, Key="data/squeeze-fuel.json")["Body"].read())
        r.log("scalars: %s" % short({k: v for k, v in doc.items() if not isinstance(v, (list, dict))}, 900))
        dates = doc.get("dates") or []
        r.log("dates: %d, %s .. %s; last five %s" % (len(dates), short(dates[0], 60), short(dates[-1], 60), short(dates[-5:], 200)))
        r.log("point_fields: %s" % doc.get("point_fields"))
        r.log("methodology: %s" % short(doc.get("methodology"), 900))
        r.log("decision: %s" % short(doc.get("decision"), 400))
        r.log("replay: %s" % short(doc.get("replay"), 300))
        srcs = doc.get("sources") or []
        r.log("sources: %d archives: %s" % (len(srcs), ", ".join("%s%02d%s" % (s["archive_label"]["year"], s["archive_label"]["month"], s["archive_label"]["file"]) for s in srcs if isinstance(s.get("archive_label"), dict))))
        issues, symbols, shards = doc.get("issues") or [], doc.get("symbols") or [], doc.get("record_shards") or {}
        r.log("issues: %d; fields %s; with a fail on the latest date: %d" % (len(issues), sorted(issues[0]) if issues else None, sum(1 for i in issues if i.get("latest_settlement_present"))))
        r.log("symbols: %d; one entry: %s" % (len(symbols), short(symbols[len(symbols) // 2], 220)))
        multi = sum(1 for s in symbols if len(s.get("record_ids") or []) > 1)
        r.log("symbols reported under more than one security record: %d" % multi)
        r.log("record_shards: %d; total %s B; one entry %s" % (len(shards), format(sum(v.get("bytes", 0) for v in shards.values()), ","), short(next(iter(shards.values())), 200)))

        r.section("C. one record file")
        k0 = sorted(shards)[0]
        raw = s3.get_object(Bucket=BUCKET, Key=shards[k0]["key"])["Body"].read()
        shard = json.loads(raw)
        r.log("shard %s: %s B; type %s; top-level %s" % (k0, format(len(raw), ","), type(shard).__name__, (sorted(shard) if isinstance(shard, dict) else len(shard))))
        recs = shard.get("records") if isinstance(shard, dict) else shard
        if isinstance(recs, dict):
            rid, rec = next(iter(recs.items()))
            r.log("records: object of %d; key %s...; value fields %s" % (len(recs), str(rid)[:12], sorted(rec) if isinstance(rec, dict) else type(rec).__name__))
        elif isinstance(recs, list) and recs:
            rec = recs[0]
            r.log("records: list of %d; fields %s" % (len(recs), sorted(rec) if isinstance(rec, dict) else type(rec).__name__))
        else:
            rec = None
            r.log("records: %s" % type(recs).__name__)
        if isinstance(rec, dict):
            for k, v in rec.items():
                r.log("    %-22s %s" % (k, short(v, 330)))

        r.section("D. a whole read, as a desk engine would do it")
        t0 = time.time()

        def load(item):
            k, ref = item
            return k, json.loads(s3.get_object(Bucket=BUCKET, Key=ref["key"])["Body"].read())
        with ThreadPoolExecutor(16) as pool:
            loaded = dict(pool.map(load, shards.items()))
        took = time.time() - t0
        fields = doc.get("point_fields") or []
        ix = {f: i for i, f in enumerate(fields)}
        n_rec = n_pts = 0
        by_date, latest_rows, runs = {}, [], []
        latest = None
        sample_layout = None
        for k, sh in loaded.items():
            recs = sh.get("records") if isinstance(sh, dict) else sh
            items = recs.items() if isinstance(recs, dict) else enumerate(recs or [])
            for rid, rec in items:
                if not isinstance(rec, dict):
                    continue
                n_rec += 1
                pts = rec.get("points") or rec.get("observations") or rec.get("rows") or []
                if sample_layout is None and pts:
                    sample_layout = (type(pts[0]).__name__, short(pts[0], 300), [x for x in rec if x not in ("points", "observations", "rows")])
                for p in pts:
                    n_pts += 1
                    get = (lambda f: p[ix[f]] if f in ix and len(p) > ix[f] else None) if isinstance(p, list) else (lambda f: p.get(f))
                    d, sh_n, px, sym = get("settlement_date"), get("fail_balance_shares"), get("reported_previous_day_price"), get("reported_symbol")
                    try:
                        sh_n = float(sh_n)
                    except (TypeError, ValueError):
                        continue
                    try:
                        px = float(px)
                    except (TypeError, ValueError):
                        px = None
                    row = by_date.setdefault(d, [0, 0.0, 0.0, 0])
                    row[0] += 1
                    row[1] += sh_n
                    row[2] += sh_n * px if px is not None else 0.0
                    row[3] += 1 if px is None else 0
                    if latest is None or (d and d > latest):
                        latest = d
        r.log("256 files read in %.1f s (16 at a time): %s records, %s dated observations; a point is a %s: %s; other record fields %s" % (
            took, format(n_rec, ","), format(n_pts, ","), *(sample_layout or ("?", "?", "?"))))
        ds = sorted(d for d in by_date if d)
        r.log("settlement dates with observations: %d, %s .. %s" % (len(ds), ds[0] if ds else None, ds[-1] if ds else None))
        for d in ds[-8:]:
            n, shs, usd, nopx = by_date[d]
            r.log("    %s: %s securities, %s shares, $%sM at the SEC's previous-day price (%d without a price)" % (d, format(n, ","), format(int(shs), ","), format(round(usd / 1e6, 1), ","), nopx))
        # the latest date's largest fails, and standing length
        top, streaks = [], []
        dpos = {d: i for i, d in enumerate(ds)}
        for k, sh in loaded.items():
            recs = sh.get("records") if isinstance(sh, dict) else sh
            items = recs.items() if isinstance(recs, dict) else enumerate(recs or [])
            for rid, rec in items:
                if not isinstance(rec, dict):
                    continue
                pts = rec.get("points") or rec.get("observations") or rec.get("rows") or []
                seen = {}
                sym = None
                for p in pts:
                    get = (lambda f: p[ix[f]] if f in ix and len(p) > ix[f] else None) if isinstance(p, list) else (lambda f: p.get(f))
                    try:
                        seen[get("settlement_date")] = (float(get("fail_balance_shares")), float(get("reported_previous_day_price") or 0))
                    except (TypeError, ValueError):
                        continue
                    sym = get("reported_symbol") or sym
                if ds and ds[-1] in seen:
                    shs, px = seen[ds[-1]]
                    top.append((shs * px, sym, int(shs), px))
                    n = 0
                    i = len(ds) - 1
                    while i >= 0 and ds[i] in seen:
                        n += 1
                        i -= 1
                    streaks.append((n, sym, int(shs)))
        top.sort(reverse=True)
        streaks.sort(reverse=True)
        r.log("largest fails on %s by dollar value: %s" % (ds[-1] if ds else None, "; ".join("%s $%sM (%s sh at %s)" % (s, format(round(v / 1e6, 1), ","), format(n, ","), px) for v, s, n, px in top[:12])))
        r.log("longest unbroken standing on the list to %s (settlement days in a row): %s" % (ds[-1] if ds else None, "; ".join("%s %d days (%s sh)" % (s, n, format(sh_n, ",")) for n, s, sh_n in streaks[:12])))
        r.log("securities failing on the latest date: %d; standing 13 or more settlement days in a row: %d" % (len(top), sum(1 for n, _, _ in streaks if n >= 13)))
        r.kv(shards=len(shards), records=n_rec, observations=n_pts, dates=len(ds), latest=ds[-1] if ds else None, read_seconds=round(took, 1))
        r.ok("measured")


if __name__ == "__main__":
    main()
