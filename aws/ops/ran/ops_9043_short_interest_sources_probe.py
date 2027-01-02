#!/usr/bin/env python3
"""ops 9043 - read-only probe: where the factor book's short interest comes from now (Khalid's task: make sure the
engines get all the data they need and feed each other).

smart-money-footprints' short leg (si_chg) is blank for every stock: the factor book has no prev_short_interest and
its short_interest may still come from the Polygon bank, which Massive stopped feeding in September. This probe reads,
without changing anything:
  1. the factor book manifest: as_of per source and coverage of short / finra_short;
  2. a few symbol documents: short block, derived short fields, short_source, settlement dates;
  3. data/short-interest-tickers.json: settlement date, row count, fields on a row (prev_short_interest?);
  4. polygon-bank short-interest files: newest settlement date for a few tickers.
No keys or presigned links are printed.
"""
from pathlib import Path
import gzip
import json
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))

NAME = "ops_9043_short_interest_sources_probe"
BUCKET = "justhodl-dashboard-live"
SYMS = ["AAPL", "NVDA", "TSLA", "GME", "WOLF", "BRK.B", "BRK-B", "SPCX", "UNP", "PLTR"]


def get(s3, key):
    try:
        b = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
    except Exception as e:  # noqa: BLE001
        return None, type(e).__name__
    try:
        if key.endswith(".gz"):
            b = gzip.decompress(b)
        return json.loads(b), None
    except Exception as e:  # noqa: BLE001
        return None, "decode " + type(e).__name__


def main():
    import boto3
    from ops_report import report
    with report(NAME) as r:
        s3 = boto3.client("s3", region_name="us-east-1")

        r.section("1. factor book manifest")
        m, err = get(s3, "data/warm/factor-book/manifest.json")
        if m is None:
            r.fail("manifest: %s" % err)
        else:
            r.ok("generated %s" % m.get("generated_at"))
            r.ok("as_of: %s" % json.dumps({k: v for k, v in (m.get("as_of") or {}).items() if "short" in k or "finra" in k or "polygon" in k})[:1200])
            cov = m.get("coverage") or {}
            r.ok("coverage short/finra: %s" % json.dumps({k: v for k, v in cov.items() if "short" in k})[:1500])

        r.section("2. symbol documents")
        for sym in SYMS:
            d, err = get(s3, "data/warm/factor-book/symbols/%s.json.gz" % sym)
            if d is None:
                r.ok("%s: %s" % (sym, err))
                continue
            der = d.get("derived") or {}
            r.ok("%s short=%s | derived=%s | as_of=%s" % (
                sym, json.dumps(d.get("short"))[:400],
                json.dumps({k: v for k, v in der.items() if "short" in k or "si_" in k or "finra" in k})[:600],
                json.dumps({k: v for k, v in (d.get("as_of") or {}).items() if "short" in k or "finra" in k})[:300]))

        r.section("3. FINRA consumer layer")
        t, err = get(s3, "data/short-interest-tickers.json")
        if t is None:
            r.fail("short-interest-tickers.json: %s" % err)
        else:
            by = t.get("by_ticker") or {}
            r.ok("contract %s settlement %s generated %s rows %d" % (t.get("contract"), t.get("settlement_date"), t.get("generated_at"), len(by)))
            for sym in SYMS:
                if sym in by:
                    r.ok("%s: %s" % (sym, json.dumps(by[sym])[:700]))
            withprev = sum(1 for v in by.values() if isinstance(v, dict) and v.get("prev_short_interest") not in (None, 0))
            r.ok("rows with prev_short_interest: %d of %d" % (withprev, len(by)))

        r.section("4. polygon-bank short-interest files")
        for sym in ["AAPL", "NVDA", "TSLA", "GME", "WOLF"]:
            d, err = get(s3, "data/warm/polygon-bank/short-interest/%s.json.gz" % sym)
            if d is None:
                r.ok("%s: %s" % (sym, err))
                continue
            rows = d.get("results") if isinstance(d, dict) else d
            rows = sorted((x for x in (rows or []) if isinstance(x, dict)), key=lambda x: str(x.get("settlement_date") or ""), reverse=True)
            r.ok("%s: %d rows, newest %s" % (sym, len(rows), json.dumps(rows[:2])[:500]))
            try:
                h = s3.head_object(Bucket=BUCKET, Key="data/warm/polygon-bank/short-interest/%s.json.gz" % sym)
                r.ok("%s file last written %s" % (sym, h["LastModified"].isoformat()))
            except Exception as e:  # noqa: BLE001
                r.ok("%s head: %s" % (sym, type(e).__name__))


if __name__ == "__main__":
    main()
