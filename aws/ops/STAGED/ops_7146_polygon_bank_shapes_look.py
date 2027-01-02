#!/usr/bin/env python3
"""ops 7146 - how the Polygon bank keeps each dataset (keys, shape, how fresh), so the stand-in for Massive can read them.
READ-ONLY: lists a few keys a dataset and reads one small object of each; nothing is invoked or written.
Field NAMES and counts are printed; identifier VALUES (figi, cik, cusip, isin) are never printed."""
from datetime import datetime, timezone
from pathlib import Path
import gzip
import json
import re
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7146_polygon_bank_shapes_look"
LIVE = "justhodl-dashboard-live"
ROOT_KEY = "data/warm/polygon-bank/"
WANT = ["tickers-stocks-active", "tickers-crypto", "tickers-fx", "tickers-indices", "ticker-details", "ticker-events", "related-companies", "dividends", "splits", "ipos",
        "short-interest", "short-volume", "grouped-crypto", "grouped-fx", "minute-bars", "market-holidays", "market-status-now", "snapshot-indices", "exchanges", "ticker-types"]
_MASK = [(re.compile(r"(api_?key=|apikey=|token=)[^&\s\"']*", re.I), r"\1***"), (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***")]


def clean(text):
    text = str(text)
    for pat, rep in _MASK:
        text = pat.sub(rep, text)
    return text


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    with report(NAME) as r:
        r.heading("7146 - the Polygon bank's datasets as they are kept (read-only), %s" % datetime.now(timezone.utc).isoformat(timespec="minutes"))
        for ds in WANT:
            prefix = ROOT_KEY + ds + "/"
            try:
                first = s3.list_objects_v2(Bucket=LIVE, Prefix=prefix, MaxKeys=6).get("Contents", [])
                sub = [p["Prefix"][len(prefix):] for p in s3.list_objects_v2(Bucket=LIVE, Prefix=prefix, Delimiter="/", MaxKeys=40).get("CommonPrefixes", [])]
            except Exception as e:                           # noqa: BLE001
                r.log("%s: %s" % (ds, type(e).__name__))
                continue
            if not first:
                r.log("%s: no object" % ds)
                continue
            keys = [o["Key"][len(prefix):] for o in first]
            newest = max(o["LastModified"] for o in first)
            line = "%s: e.g. %s; folders %s; newest of these written %s" % (ds, keys[:4], sub[:8], newest.isoformat(timespec="minutes"))
            # one specific well-known entity when the dataset is per entity
            probe = None
            for cand in ("AAPL.json.gz", "latest.json.gz", "latest/AAPL.json.gz", "AAPL/latest.json.gz"):
                try:
                    s3.head_object(Bucket=LIVE, Key=prefix + cand)
                    probe = prefix + cand
                    break
                except Exception:                            # noqa: BLE001
                    continue
            if probe is None:
                small = sorted(first, key=lambda o: o["Size"])[0]
                probe = small["Key"] if small["Size"] < 30000000 else None
            shape = ""
            if probe:
                try:
                    o = s3.get_object(Bucket=LIVE, Key=probe)
                    raw = o["Body"].read()
                    doc = json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
                    top = sorted(doc) if isinstance(doc, dict) else "list[%d]" % len(doc)
                    res = doc.get("results") if isinstance(doc, dict) else doc
                    one = res[0] if isinstance(res, list) and res else res
                    shape = "; read %s (written %s): top %s; results %s; a row's fields %s" % (
                        probe[len(prefix):], o["LastModified"].isoformat(timespec="minutes"), top,
                        "list[%d]" % len(res) if isinstance(res, list) else type(res).__name__, sorted(one)[:30] if isinstance(one, dict) else type(one).__name__)
                    for k in ("fetched_at", "pulled_at", "as_of", "date", "session", "status", "count", "next_url", "pages", "complete"):
                        if isinstance(doc, dict) and k in doc and not isinstance(doc[k], (dict, list)):
                            shape += "; %s=%s" % (k, str(doc[k])[:40] if k != "next_url" else bool(doc[k]))
                    if ds in ("short-interest", "short-volume", "dividends", "splits") and isinstance(res, list) and res:
                        dates = sorted(str(x.get("settlement_date") or x.get("date") or x.get("ex_dividend_date") or x.get("execution_date") or "") for x in res if isinstance(x, dict))
                        shape += "; dates %s .. %s" % (dates[0], dates[-1])
                except Exception as e:                       # noqa: BLE001
                    shape = "; could not read %s (%s)" % (probe[len(prefix):], type(e).__name__)
            r.log(clean(line + shape)[:1900])
        for key in (ROOT_KEY + "manifest.json", ROOT_KEY + "_state/state.json.gz", ROOT_KEY + "_manifest.json"):
            try:
                o = s3.get_object(Bucket=LIVE, Key=key)
                raw = o["Body"].read()
                doc = json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
                r.log(clean("%s (written %s): top %s" % (key, o["LastModified"].isoformat(timespec="minutes"), sorted(doc)[:25] if isinstance(doc, dict) else type(doc).__name__))[:900])
                dsm = doc.get("datasets") if isinstance(doc, dict) else None
                if isinstance(dsm, dict):
                    for ds in ("short-interest", "short-volume", "ticker-details", "dividends", "tickers-stocks-active", "grouped-crypto"):
                        r.log(clean("   %s: %s" % (ds, json.dumps(dsm.get(ds))[:420])))
            except Exception as e:                           # noqa: BLE001
                r.log("%s: %s" % (key, type(e).__name__))
        r.ok("read")


if __name__ == "__main__":
    main()
