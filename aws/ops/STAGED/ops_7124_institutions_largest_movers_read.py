#!/usr/bin/env python3
"""ops 7124 - the managers the quarter says bought and sold most: is each figure a manager's trading, or a report that
changed shape? (READ-ONLY)

After the September quarter was published the largest "buyer" is one manager with +$235bn - more than a manager of
that size can buy in a quarter. Before Khalid is told the totals, this op reads the desk's own documents for the
twelve largest net buyers and sellers: the book now, bought, sold, net as a share of the book, whether the filing was
amended, when it was filed, and the manager's own quarter history where its file holds one. It changes nothing.
"""
from pathlib import Path
import gzip
import json
import sys

import boto3

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7124_institutions_largest_movers_read"
LIVE = "justhodl-dashboard-live"


def bn(x):
    x = x or 0
    return "%s$%.1fbn" % ("-" if x < 0 else "+", abs(x) / 1e9)


def main():
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")

    def get(key):
        raw = s3.get_object(Bucket=LIVE, Key=key)["Body"].read()
        return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
    with report(NAME) as r:
        d = get("data/institutions.json")
        r.heading("7124 - the largest net buyers and sellers of %s against %s: trading, or a report that changed shape? (read-only)" % (d.get("period"), d.get("prior")))
        tbl = get("data/institutions/managers.json")
        cols = tbl.get("columns") or []
        rows = [dict(zip(cols, x)) for x in tbl.get("rows") or []]
        r.log("managers table: %d rows; columns %s" % (len(rows), cols))
        comp = [m for m in rows if m.get("comparable")]
        tot_net = sum(m.get("net") or 0 for m in comp)
        r.log("managers in both quarters %d; their net %s, bought %s, sold %s" % (len(comp), bn(tot_net), bn(sum(m.get("bought") or 0 for m in comp)), bn(-sum(m.get("sold") or 0 for m in comp))))
        for title, pick in (("bought most", sorted(comp, key=lambda m: -(m.get("net") or 0))[:12]), ("sold most", sorted(comp, key=lambda m: (m.get("net") or 0))[:12])):
            r.section(title)
            for m in pick:
                val = m.get("value") or 0
                before = val - (m.get("net") or 0)
                r.log("%-46s book %9s, net %9s = %5.0f%% of the book it had; bought %s sold %s; positions %s (new %s, closed %s, added %s, cut %s); filed %s; amended %s; in thousands %s" % (
                    str(m.get("name"))[:46], bn(val)[1:], bn(m.get("net")), 100.0 * (m.get("net") or 0) / before if before > 0 else float("nan"), bn(m.get("bought"))[1:], bn(m.get("sold"))[1:],
                    m.get("n"), m.get("new"), m.get("closed"), m.get("added"), m.get("cut"), m.get("filed"), m.get("amended"), m.get("thousands")))
        r.section("the largest buyer's own file")
        top = sorted(comp, key=lambda m: -(m.get("net") or 0))[0]
        try:
            doc = get("data/institutions/m/%s.json" % top["cik"])
            r.log("parts: %s" % sorted(doc)[:20])
            for k in ("quarters", "history", "filings", "book"):
                if doc.get(k):
                    r.log("%s: %s" % (k, json.dumps(doc[k])[:1500]))
            pos = doc.get("positions") or doc.get("rows") or []
            pc = doc.get("columns") or []
            r.log("positions %d; columns %s" % (len(pos), pc))
            for x in pos[:12]:
                row = dict(zip(pc, x)) if pc and isinstance(x, list) else x
                r.log("    %s" % json.dumps({k: row.get(k) for k in list(row)[:14] if not str(k).lower().startswith(("cusip", "isin"))})[:420])
        except Exception as exc:                 # noqa: BLE001
            r.log("its file was not read: %s" % type(exc).__name__)
        share = sum(m.get("net") or 0 for m in sorted(comp, key=lambda m: -(m.get("net") or 0))[:1]) / tot_net if tot_net else 0
        big = [m for m in comp if (m.get("value") or 0) - (m.get("net") or 0) > 0 and abs(m.get("net") or 0) > 0.5 * ((m.get("value") or 0) - (m.get("net") or 0)) and abs(m.get("net") or 0) > 5e9]
        r.log("the largest buyer alone is %.0f%% of all managers' net; managers whose net is over half the book they had and over $5bn: %d, their net together %s: %s" % (
            100.0 * share, len(big), bn(sum(m.get("net") or 0 for m in big)), [(str(m.get("name"))[:30], bn(m.get("net"))) for m in sorted(big, key=lambda m: -abs(m.get("net") or 0))[:14]]))
        r.kv(read_only=True, period=d.get("period"), managers=len(comp))


if __name__ == "__main__":
    main()
