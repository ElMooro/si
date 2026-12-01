#!/usr/bin/env python3
"""ops 7126 - the fund board "Largest inflows against assets": the rows above 100% (READ-ONLY: reads the published
fund document; invokes nothing, writes nothing).

justhodl-fund-owners 1.0.1 holds a fund's flow against its assets before the flow or after it, whichever is larger
(base = max(net, net - flow)). Its own run of 2026-11-30 23:52 UTC published with it, and ops 7108 still finds funds
above 100% on the board: 2X single-stock daily funds at 215-286%. For an inflow that base is the fund's assets AFTER
the quarter, so a fund that lost most of the money it took in reads above 100%. Is that what these are?

Prints, for the board's largest rows: assets now, new money, shares sold, shares redeemed, the percentage, what
kind of fund it is - and how the board reads under the other bases one could hold a flow against.
"""
from collections import Counter
from pathlib import Path
import gzip
import json
import re
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7126_fund_flow_against_assets_look"
REGION, LIVE = "us-east-1", "justhodl-dashboard-live"
_MASK = [(re.compile(r"(api_?key=|apikey=|token=|Bearer\s+)[^&\s\"']*", re.I), r"\1***"), (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***")]
GEARED = re.compile(r"\b[1-5](\.\d+)?X\b|LEVERAG|INVERSE|\bSHORT\b|\bBULL\b|\bBEAR\b|ULTRA|DAILY TARGET|OPTION INCOME|YIELDMAX|\bDAILY\b", re.I)


def clean(text):
    text = str(text)
    for pat, rep in _MASK:
        text = pat.sub(rep, text)
    return text


def mn(x):
    return "-" if x is None else "$%.0fm" % (x / 1e6)


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name=REGION)
    with report(NAME) as r:
        def say(text, limit=1700):
            r.log(clean(text)[:limit])

        r.heading("7126 - funds whose inflow reads above 100% of assets (read-only)")
        try:
            body = s3.get_object(Bucket=LIVE, Key="data/fund-owners.json")["Body"].read()
            fo = json.loads(gzip.decompress(body) if body[:2] == b"\x1f\x8b" else body)
        except Exception as e:                       # noqa: BLE001
            say("the fund document could not be read: %s" % type(e).__name__)
            raise SystemExit(1)
        say("version %s, generated %s; keys of a board row: %s" % (fo.get("version"), fo.get("generated_at"), sorted((fo.get("funds_in_pct") or [{}])[0].keys())))
        for key, title in (("funds_in_pct", "Largest inflows against assets"), ("funds_out_pct", "Largest outflows against assets")):
            rows = fo.get(key) or []
            over = [x for x in rows if abs(x.get("flow_pct") or 0) > 100.0]
            r.section("%s: %d rows, %d beyond 100%%" % (title, len(rows), len(over)))
            say("of those beyond 100%%: geared or single-stock daily funds by name %d of %d; by kind %s; by wrapper %s" % (
                sum(1 for x in over if GEARED.search(str(x.get("name")))), len(over), dict(Counter(str(x.get("kind")) for x in over)), dict(Counter(str(x.get("wrapper")) for x in over))))
            for x in rows[:24]:
                net, flow, sales, redeem = x.get("net") or 0.0, x.get("flow") or 0.0, x.get("sales") or 0.0, x.get("redeem") or 0.0
                lost = flow - net if flow > net else None      # what an inflow larger than the fund is worth now has lost, at the least
                say("   %7.1f%%  %-46s assets now %8s  new money %8s  (sold %8s, redeemed %8s)  %s%s" % (
                    x.get("flow_pct") or 0, str(x.get("name"))[:46], mn(net), mn(flow), mn(sales), mn(redeem), "geared " if GEARED.search(str(x.get("name"))) else "",
                    "- the fund is worth %s less than it took in" % mn(lost) if lost else ""))
            if key == "funds_in_pct":
                # the same rows under the other bases a flow could be held against
                def alt(x, how):
                    net, flow, sales = x.get("net") or 0.0, x.get("flow") or 0.0, x.get("sales") or 0.0
                    base = {"after": net, "after or before": max(net, net - flow), "after, or the money that came in": max(net, flow), "after, or shares sold": max(net, sales)}[how]
                    return round(100.0 * flow / base, 1) if base > 0 else None
                for how in ("after or before", "after, or the money that came in", "after, or shares sold"):
                    vals = sorted((alt(x, how) or 0 for x in rows), reverse=True)
                    say("held against assets %-34s: largest %s; rows beyond 100%%: %d" % (how, vals[:6], sum(1 for v in vals if v > 100.0)))
        r.kv(read_only=True)


if __name__ == "__main__":
    main()
