"""ops 9977 - read-only: why the money map stops at Dec 9. ETF Global by-date bank, the Polygon bank's state and logs for it,
and whether the ETF universe's merged per-fund series (issuers, FMP net assets) run past Dec 9."""
from pathlib import Path
import gzip
import json
import sys
from collections import Counter
from datetime import datetime, timezone

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
BUCKET = "justhodl-dashboard-live"
BY_DATE = "data/warm/polygon-bank/etf-global-fund-flows-by-date/"


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    logs = boto3.client("logs", region_name="us-east-1")

    def get(key):
        b = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
        if key.endswith(".gz") or b[:2] == b"\x1f\x8b":
            b = gzip.decompress(b)
        return json.loads(b)

    def head(key):
        try:
            h = s3.head_object(Bucket=BUCKET, Key=key)
            return "%s %d B" % (h["LastModified"].strftime("%Y-%m-%d %H:%M"), h["ContentLength"])
        except Exception as exc:  # noqa: BLE001
            return "missing (%s)" % str(exc)[:60]

    with report("ops_9977_flow_map_sources_probe") as r:
        r.heading("ops 9977 - money map sources")
        r.section("ETF Global by-date bank")
        keys = []
        for page in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=BY_DATE):
            keys += page.get("Contents", [])
        for o in sorted(keys, key=lambda o: o["Key"])[-4:]:
            r.log("%s %s %d B" % (o["Key"].split("/")[-1], o["LastModified"].strftime("%Y-%m-%d %H:%M"), o["Size"]))
        if keys:
            newest = sorted(k["Key"] for k in keys)[-1]
            rows = get(newest)
            rows = rows if isinstance(rows, list) else (rows.get("results") or [])
            c = Counter(str(x.get("processed_date") or x.get("effective_date") or "")[:10] for x in rows)
            r.log("newest month rows %d; by day (last 8): %s" % (len(rows), sorted(c.items())[-8:]))
            if rows:
                r.log("row fields: %s" % sorted(rows[0].keys()))
        r.section("Polygon bank state for the ETF Global datasets")
        try:
            st = get("data/warm/polygon-bank/_state/state.json")
            ds = st.get("datasets") or {}
            for k in sorted(ds):
                if "etf-global" in k:
                    r.log("%s: %s" % (k, json.dumps(ds[k], default=str)[:400]))
            r.log("state updated: %s" % st.get("updated_at"))
        except Exception as exc:  # noqa: BLE001
            r.warn("state: %s" % str(exc)[:160])
        r.section("Polygon bank logs about ETF Global since Dec 8")
        ev, token, pages = [], None, 0
        start = int(datetime(2026, 12, 8, tzinfo=timezone.utc).timestamp() * 1000)
        while pages < 40:
            kw = dict(logGroupName="/aws/lambda/justhodl-polygon-bank", startTime=start, filterPattern='?etf-global ?"etf_global" ?ETF', limit=1000)
            if token:
                kw["nextToken"] = token
            o = logs.filter_log_events(**kw)
            ev += o.get("events", [])
            pages += 1
            token = o.get("nextToken")
            if not token:
                break
        ev.sort(key=lambda e: e["timestamp"])
        r.log("%d lines" % len(ev))
        for e in ev[-30:]:
            r.log("%s %s" % (datetime.fromtimestamp(e["timestamp"] / 1000, timezone.utc).strftime("%m-%d %H:%M"), e["message"].strip()[:300]))
        r.section("ETF universe and its ledgers")
        for k in ("data/etf-universe.json", "data/etf-universe/funds.json", "data/warm/etf-assets/ledger.json.gz",
                  "data/warm/etf-bank/ledger/ishares.json.gz", "data/warm/etf-bank/ledger/ssga.json.gz", "data/warm/etf-bank/ledger/invesco.json.gz",
                  "data/warm/etf-bank/ledger/proshares.json.gz", "data/warm/etf-bank/ledger/direxion.json.gz", "data/warm/etf-bank/ledger/fmp.json.gz"):
            r.log("%s: %s" % (k, head(k)))
        try:
            h = get("data/etf-universe.json")
            r.log("head: as_of %s generated %s version %s" % (h.get("as_of"), h.get("generated_at"), h.get("version")))
            for k in ("sources", "by_source", "counts", "coverage"):
                if k in h:
                    r.log("%s: %s" % (k, json.dumps(h[k], default=str)[:500]))
        except Exception as exc:  # noqa: BLE001
            r.warn("head: %s" % str(exc)[:160])
        try:
            fd = get("data/etf-universe/funds.json")
            cols = fd.get("columns") or []
            rows = fd.get("rows") or fd.get("funds") or []
            r.log("funds doc keys %s, columns %s, rows %d" % (sorted(fd.keys())[:20], cols[:30], len(rows)))
            if cols and rows:
                ia, isrc, icur = (cols.index(x) if x in cols else None for x in ("as_of", "src", "current"))
                if ia is not None:
                    r.log("as_of (top 8): %s" % Counter(rw[ia] for rw in rows).most_common(8))
                if isrc is not None:
                    r.log("source: %s" % Counter(rw[isrc] for rw in rows).most_common(8))
                if icur is not None:
                    r.log("current: %s" % Counter(bool(rw[icur]) for rw in rows))
        except Exception as exc:  # noqa: BLE001
            r.warn("funds: %s" % str(exc)[:160])
        for t in ("SPY", "IVV", "VOO", "QQQ", "TLT", "GLD", "HYG", "VTI"):
            try:
                f = get("data/etf-universe/f/%s.json" % t)
                ser = f.get("series") or []
                r.log("%s as_of %s src %s days %s last rows %s" % (t, f.get("as_of"), f.get("src"), len(ser), ser[-6:]))
            except Exception as exc:  # noqa: BLE001
                r.warn("%s: %s" % (t, str(exc)[:100]))
        r.ok("probe done")


if __name__ == "__main__":
    main()
