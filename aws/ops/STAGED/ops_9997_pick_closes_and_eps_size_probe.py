"""ops 9997 (read only) - two checks for the failing-engines task.
1. Pick models' running month: since Dec 22 the asset picker refreshes the monthly-close bank daily for current
   S&P 500 members. Read data/pick-models.json as_of / month_end and the bank's last_day spread.
2. Earnings revision file: its size today and the newest archived copies (it jumped from ~8 MB to ~54 MB on Dec 21;
   its engine refuses to publish above 64 MB)."""
from pathlib import Path
import gzip
import json
import sys
from collections import Counter

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "aws" / "ops"), str(ROOT / "aws" / "shared")]
BUCKET = "justhodl-dashboard-live"


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")

    def js(key):
        raw = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
        if raw[:2] == b"\x1f\x8b":
            raw = gzip.decompress(raw)
        return json.loads(raw)

    with report("ops_9997_pick_closes_and_eps_size_probe") as r:
        r.heading("ops 9997 - pick models' latest closes and the earnings revision file's size")
        r.section("Pick models")
        pm = js("data/pick-models.json")
        st = js("data/pick-models/_state.json")
        r.kv(generated_at=pm.get("generated_at"), as_of=pm.get("as_of"), month_end=pm.get("month_end"), state_at=st.get("at"))
        days, ats = Counter(), Counter()
        for t in ("AAPL", "MSFT", "NVDA", "AMZN", "GOOGL", "META", "JPM", "XOM", "LLY", "WMT", "KO", "PG", "HD", "CAT", "NEE", "LIN", "PLD", "VZ", "UNH", "COST"):
            try:
                d = js("asset-picker-bank/pm/%s.json.gz" % t)
                days[d.get("last_day")] += 1
                ats[d.get("at")] += 1
                last = (d.get("m") or [[None]])[-1]
                if t in ("AAPL", "NVDA", "JPM"):
                    r.kv(t=t, last_day=d.get("last_day"), at=d.get("at"), last_month_row=json.dumps(last)[:160])
            except Exception as e:
                r.warn("%s: %s" % (t, type(e).__name__))
        r.kv(bank_last_days=json.dumps(dict(days)), bank_refreshed_at=json.dumps(dict(ats)))
        r.section("Earnings revision file")
        h = s3.head_object(Bucket=BUCKET, Key="data/eps-revision-velocity.json")
        r.kv(bytes_mb=round(h["ContentLength"] / 1e6, 2), written=h["LastModified"].isoformat())
        doc = js("data/eps-revision-velocity.json")
        r.kv(generated_at=doc.get("generated_at"), n_rating_observations=doc.get("n_rating_observations"))
        prev = doc.get("previous_publication") or {}
        pre = (prev.get("key") or "").rsplit("/", 1)[0] + "/" if prev.get("key") else "data/eps-revision-velocity/history/"
        pages = s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=pre)
        rows = []
        for p in pages:
            for o in p.get("Contents") or []:
                rows.append((o["LastModified"].isoformat()[:16], round(o["Size"] / 1e6, 1)))
        for row in sorted(rows)[-6:]:
            r.log("archived %s %s MB" % row)
        if not rows:
            r.log("no archived copies found")


if __name__ == "__main__":
    main()
