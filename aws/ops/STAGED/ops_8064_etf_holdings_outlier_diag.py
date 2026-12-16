"""ops 8064 - read only: where the ETF holdings desk's largest buys and cuts come from (POOL, FIVE showed cuts larger than
all funds hold). For each stock: the funds with the largest decisions, their change lines, today's lines file row and the
kept history row, so the cause can be fixed in the engine."""
import gzip
import json
import sys
from pathlib import Path

import boto3

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

BUCKET = "justhodl-dashboard-live"


def get(s3, key):
    body = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
    if body[:2] == b"\x1f\x8b":
        body = gzip.decompress(body)
    return json.loads(body)


with report("ops_8064_etf_holdings_outlier_diag") as r:
    s3 = boto3.client("s3", region_name="us-east-1")
    head = get(s3, "data/etf-holdings.json")
    picks = ["POOL", "FIVE"] + [x[0] for x in head["all_bought"]["rows"][:3]] + [x[0] for x in head["active_sold"]["rows"][2:4]]
    for t in picks:
        s = get(s3, "data/etf-holdings/s/%s.json" % t)
        c = s["columns"]
        rows = sorted(s["rows"], key=lambda x: -abs(x[c.index("last_decision_usd")] or 0))[:3]
        r.section(t)
        r.log("%s: funds %s val %s sh %s net %s a_net %s" % (t, s["funds"], s["val"], s["sh"], s["net"], s["a_net"]))
        for row in rows:
            fund = row[0]
            r.log("  fund %s: %s" % (fund, json.dumps(row)[:400]))
            f = get(s3, "data/etf-holdings/f/%s.json" % fund)
            ch = (f.get("changes") or {}).get("last") or {}
            r.log("    page as_of %s source %s since %s scale %s n %s kinds %s bought %s sold %s" % (f["as_of"], f["source"], ch.get("since"), ch.get("scale"), ch.get("n"), ch.get("kinds"), ch.get("bought_usd"), ch.get("sold_usd")))
            for ln in (ch.get("lines") or [])[:4]:
                r.log("    change %s" % json.dumps(ln)[:300])
            ln = get(s3, "data/warm/etf-universe/holdings/%s.json.gz" % fund)
            mine = [x for x in ln["rows"] if x[0] == t or x[7] == t]
            r.log("    lines file as_of %s prev %s: %s; prev q %s" % (ln.get("as_of"), (ln.get("prev") or {}).get("as_of"), json.dumps(mine)[:300], ((ln.get("prev") or {}).get("q") or {}).get(t)))
            r.log("    lines file first rows: %s" % json.dumps(ln["rows"][:3])[:400])
            try:
                h = get(s3, "data/warm/etf-holdings/h/%s.json.gz" % fund)
                r.log("    history: %s" % [(sn["as_of"], sn["q"].get(t), len(sn["q"])) for sn in h["snaps"]])
            except Exception as e:  # noqa: BLE001
                r.log("    history not read: %s" % e)
    r.ok("read")
