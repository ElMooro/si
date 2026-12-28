#!/usr/bin/env python3
"""ops 19013 - dry run of the vault's new yearly rows on the real banks: what every row would show beside what it shows now. Changes nothing."""
from datetime import datetime, timezone
from pathlib import Path
import gzip
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-tradingview" / "source"))
NAME, BUCKET = "ops_19013_yearly_rows_offices_dry", "justhodl-dashboard-live"


def main():
    import boto3
    from botocore.config import Config
    import yearly_read
    import yearly_rows as Y
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1", config=Config(max_pool_connections=20))

    def doc(key):
        b = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
        return json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)
    with report(NAME) as rep:
        rows = {r["symbol"]: r for r in doc("data/tradingview.json")["symbols"]}
        fam = doc("data/families.json")["families"]

        def year(f, a2):
            h = (fam.get(f) or {}).get(a2)
            return (h[0], str(h[1])[3:]) if h and str(h[1]).startswith("wb:") else None
        t = time.time()
        want = {(p[0], p[1]) for s in rows for p in Y.plans(s)}
        banks = yearly_read.Banks(s3, BUCKET, want)
        raw = gzip.decompress(s3.get_object(Bucket=BUCKET, Key="data/warm/oecd/data/DSD_NAMAIN1@DF_QNA_EXPENDITURE_GROWTH_G20.dat.gz")["Body"].read()).decode("utf-8", "replace")
        print("g20", yearly_read.g20_rows(raw, "CHN")[-4:], "read", round(time.time() - t, 1), "s", len(want), len(banks.have), json.dumps({k: v for k, v in banks.errors.items() if "NoSuchKey" not in v})[:1500])
        import re
        import yearly_web as W
        page = W.get(W.NBS)
        for kind in W.RELEASES:
            at = W.release_link(page, kind)
            t = W.words(W.get(at[0])) if at else ""
            i = t.find("year on year")
            print("nbs", kind, at, at and W.release_value(W.get(at[0]), kind, at[1]), [t[max(0, m.start() - 200):m.end() + 20] for m in list(re.finditer("year[ -]on[ -]year", t))[:3]])
        today = datetime.now(timezone.utc).date()
        te = doc("data/te-feed.json").get("prices") or {}
        for s in sorted(rows):
            ps = Y.plans(s)
            if not ps or not (s in Y.NATIONAL or ps[0][0] == "web"):
                continue
            o, t0 = te.get(s) or {}, str((te.get(s) or {}).get("asof"))[:7]
            ch = dict(map(tuple, Y.changes(banks.read(ps[0][0], ps[0][1]) or [], ps[0][2])))
            then = ch.get(t0 + "-01") if t0 + "-01" in ch else ch.get("%s-%02d-01" % (t0[:4], (int(t0[5:7]) - 1) // 3 * 3 + 1)) if len(t0) == 7 else None
            print("w", s, "| old", o.get("value"), t0, "| same month here", None if then is None else round(then, 2), "| last", [[d, round(v, 2)] for d, v in sorted(ch.items())[-3:]], "| shown", rows[s].get("status"), rows[s].get("value"))
            h = Y.pick(s, banks.read, year, today)
            old = [rows[s].get("status"), rows[s].get("value"), rows[s].get("asof"), rows[s].get("source")]
            why = []
            if not h:
                for p in Y.plans(s):
                    o = banks.read(p[0], p[1])
                    if o:
                        ch = Y.changes(o, p[2])
                        why.append([p[1], o[-1][0], [round(v, 1) for _, v in ch[-7:]]])
            print("p", json.dumps([s, h and [h["value"], h["day"], h["prev"], h["name"]], old, year(Y.split(s)[1], s[:2]), why]))
        rep.kv(rows=len(rows))
    print("GREEN")


if __name__ == "__main__":
    main()
