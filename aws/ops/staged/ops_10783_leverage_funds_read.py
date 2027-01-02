"""ops 10783 - read only: why the Windows app's Leverage section shows 2 3x bull funds and no 3x inverse funds.

Reads data/leverage-pulse.json (counts, dates), data/smart-money-footprints/etfs.json (rows, columns, how many are
flagged leveraged, how many 3x names) and lists the 3x names it finds with their flags. Changes nothing.
Desktop thread claims ops 10780-10799; 10780-10783 used.
"""
import json
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

NAME = "ops_10783_leverage_funds_read"
B = "justhodl-dashboard-live"
THREE_X = re.compile(r"(\b3x\b|-3x|3x\b|ultrapro|ultra pro|\b300%|triple)", re.I)


def main():
    import boto3
    s3 = boto3.client("s3", region_name="us-east-1")
    with report(NAME) as r:
        r.heading("Leverage pulse")
        for key in ("data/leverage-pulse.json", "data/smart-money-footprints/etfs.json"):
            o = s3.head_object(Bucket=B, Key=key)
            r.kv(key=key, modified=str(o["LastModified"]), size=o["ContentLength"])
        lp = json.loads(s3.get_object(Bucket=B, Key="data/leverage-pulse.json")["Body"].read())
        t = lp.get("three_x") or {}
        r.kv(generated=lp.get("generated_at"), as_of=lp.get("as_of"), tx_as_of=t.get("as_of"),
             bull=json.dumps((t.get("flows") or {}).get("bull"))[:300], bear=json.dumps((t.get("flows") or {}).get("bear"))[:300])
        for f in (t.get("funds") or [])[:20]:
            r.ok("lp fund " + json.dumps(f)[:200])
        r.heading("Footprints ETF table")
        d = json.loads(s3.get_object(Bucket=B, Key="data/smart-money-footprints/etfs.json")["Body"].read())
        cols = d.get("columns") or []
        ix = {c: i for i, c in enumerate(cols)}
        rows = d.get("rows") or []
        r.kv(as_of=d.get("as_of"), generated=d.get("generated_at"), rows=len(rows), columns=",".join(cols)[:400],
             top_keys=",".join(list(d.keys()))[:300])
        get = lambda row, k: row[ix[k]] if k in ix and ix[k] < len(row) else None
        lev = [x for x in rows if get(x, "lev")]
        tx = [x for x in rows if THREE_X.search(str(get(x, "n") or ""))]
        r.kv(lev_flagged=len(lev), three_x_names=len(tx), three_x_and_lev=len([x for x in tx if get(x, "lev")]))
        for x in tx[:40]:
            r.ok("3x " + json.dumps({k: get(x, k) for k in ("t", "n", "lev", "bear", "aum", "w20", "cls")})[:220])
        for want in ("TQQQ", "SOXL", "SQQQ", "SOXS", "UPRO", "SPXU", "TNA", "TZA", "LABU", "FAS"):
            hit = [x for x in rows if get(x, "t") == want]
            r.ok("%s %s" % (want, json.dumps({k: get(hit[0], k) for k in ("n", "lev", "bear", "aum", "w20")}) if hit else "missing"))
        r.ok("read done")
    return 0


if __name__ == "__main__":
    sys.exit(main())
