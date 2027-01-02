#!/usr/bin/env python3
"""ops 7046 - READ-ONLY: the shape of the Treasury-holdings table by country that the site already compiles (data/tic-flows.json)."""
from datetime import datetime, timezone
from pathlib import Path
import gzip
import json
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7046_dollar_map_holders_shape"
REGION, LIVE = "us-east-1", "justhodl-dashboard-live"


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name=REGION)
    with report(NAME) as r:
        def raw(key):
            body = s3.get_object(Bucket=LIVE, Key=key)["Body"].read()
            return gzip.decompress(body) if body[:2] == b"\x1f\x8b" else body

        def shape(v, depth=0):
            if isinstance(v, dict):
                return {k: (shape(x, depth + 1) if depth < 2 else type(x).__name__) for k, x in list(v.items())[:18]}
            if isinstance(v, list):
                return "list[%d] of %s" % (len(v), shape(v[0], depth + 1) if v else "nothing")
            return v if isinstance(v, (int, float, bool)) or v is None else str(v)[:70]

        r.heading("7046 - Treasuries by country: the compiled table, %s" % datetime.now(timezone.utc).isoformat(timespec="minutes"))
        d = json.loads(raw("data/tic-flows.json"))
        for k in ("observation_date", "generated_at", "n_holders", "total_foreign_holdings", "version", "schema_version", "contract"):
            r.log("%s: %s" % (k, json.dumps(d.get(k), ensure_ascii=False)[:300]))
        for k in ("top_holders", "individual", "holder_splits", "source_histories", "net_purchases"):
            r.log("%s: %s" % (k, json.dumps(shape(d.get(k)), ensure_ascii=False)[:1500]))
        th = d.get("top_holders")
        if isinstance(th, list):
            r.log("top_holders names: %s" % [x.get("country") or x.get("name") or x.get("holder") for x in th][:40])
            r.log("top_holders[0]: %s" % json.dumps(th[0], ensure_ascii=False)[:900])
        ind = d.get("individual")
        if isinstance(ind, dict):
            r.log("individual keys: %s" % list(ind)[:60])
            r.log("individual one: %s" % json.dumps(next(iter(ind.values())), ensure_ascii=False)[:900])
        key = ((d.get("holdings_table") or {}).get("history") or {}).get("key")
        if key:
            h = json.loads(raw(key))
            r.log("history object %s: %s" % (key[-12:], json.dumps(shape(h), ensure_ascii=False)[:1500]))
            rows = h.get("rows") if isinstance(h, dict) else None
            if isinstance(rows, list) and rows:
                r.log("history rows %d; names %s" % (len(rows), [x.get("country") or x.get("name") or x.get("label") for x in rows][:60]))
                r.log("history row 0: %s" % json.dumps(rows[0], ensure_ascii=False)[:900])
            elif isinstance(rows, dict):
                r.log("history rows (dict) %d: %s; one: %s" % (len(rows), list(rows)[:60], json.dumps(next(iter(rows.values())), ensure_ascii=False)[:700]))
        txt = raw("data/warm/tic-full/mfhhis01.txt").decode("latin-1").splitlines()
        heads = [(i, ln.strip()[:90]) for i, ln in enumerate(txt) if ln.startswith("Country")]
        r.log("mfhhis01.txt: %d lines, %d year blocks; first block head %s; last %s" % (len(txt), len(heads), heads[:1], heads[-1:]))
        block = txt[heads[0][0] + 3: heads[0][0] + 60] if heads else []
        r.log("names in the newest block: %s" % [ln.split("\t")[0].strip('"') for ln in block if ln.strip() and "\t" in ln][:48])
        r.ok("read only: nothing was written, invoked or changed")


if __name__ == "__main__":
    main()
