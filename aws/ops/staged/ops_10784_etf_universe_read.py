"""ops 10784 - read only: why the footprints ETF table and the 3x fund counts shrank on Dec 29.

Lists the saved copies of data/etf-universe/funds.json and data/smart-money-footprints/etfs.json (date, size), reads
data/etf-universe.json's quality and dates, looks for TQQQ/SQQQ/SOXL in funds.json, and reads the last three days of
justhodl-etf-universe and justhodl-smart-money-footprints logs for errors. Changes nothing.
Desktop thread claims ops 10780-10799; 10780-10784 used.
"""
import json
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

NAME = "ops_10784_etf_universe_read"
B = "justhodl-dashboard-live"


def main():
    import boto3
    s3 = boto3.client("s3", region_name="us-east-1")
    logs = boto3.client("logs", region_name="us-east-1")
    with report(NAME) as r:
        r.heading("Saved copies")
        for key in ("data/etf-universe/funds.json", "data/smart-money-footprints/etfs.json", "data/etf-universe.json"):
            try:
                vs = s3.list_object_versions(Bucket=B, Prefix=key, MaxKeys=12).get("Versions") or []
                for v in [v for v in vs if v["Key"] == key][:10]:
                    r.ok("%s %s %d" % (key, v["LastModified"], v["Size"]))
            except Exception as e:
                r.warn("%s versions: %s" % (key, str(e)[:150]))
        r.heading("etf-universe headline")
        h = json.loads(s3.get_object(Bucket=B, Key="data/etf-universe.json")["Body"].read())
        r.kv(generated=h.get("generated_at"), as_of=h.get("as_of"), keys=",".join(h.keys())[:300])
        for k in ("quality", "counts", "coverage", "sources", "totals"):
            if k in h:
                r.ok("%s %s" % (k, json.dumps(h[k])[:700]))
        f = json.loads(s3.get_object(Bucket=B, Key="data/etf-universe/funds.json")["Body"].read())
        cols = f.get("columns") or []
        rows = f.get("rows") or []
        ix = {c: i for i, c in enumerate(cols)}
        r.kv(funds_rows=len(rows), funds_cols=",".join(cols)[:400], funds_keys=",".join(f.keys())[:200])
        tcol = ix.get("t", 0)
        for want in ("TQQQ", "SQQQ", "SOXL", "SPXL", "SPY"):
            hit = [x for x in rows if x[tcol] == want]
            r.ok("%s %s" % (want, json.dumps(dict(zip(cols, hit[0])))[:400] if hit else "missing"))
        with_w20 = sum(1 for x in rows if "w20" in ix and x[ix["w20"]] is not None)
        r.kv(with_w20=with_w20)
        r.heading("Logs, last three days")
        since = int((time.time() - 3 * 86400) * 1000)
        for fn in ("justhodl-etf-universe", "justhodl-smart-money-footprints"):
            try:
                ev = logs.filter_log_events(logGroupName="/aws/lambda/" + fn, startTime=since, limit=400).get("events") or []
                keep = [e for e in ev if any(w in e["message"] for w in ("ERROR", "Error", "Traceback", "rows", "funds", "carried", "REPORT", "refus", "stale", "fail"))]
                for e in keep[-40:]:
                    r.ok("%s %s" % (fn[8:], e["message"].strip()[:260]))
            except Exception as e:
                r.warn("%s logs: %s" % (fn, str(e)[:150]))
        r.ok("read done")
    return 0


if __name__ == "__main__":
    sys.exit(main())
