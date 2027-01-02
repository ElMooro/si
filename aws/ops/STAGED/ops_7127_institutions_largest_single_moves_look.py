#!/usr/bin/env python3
"""ops 7127 - the largest single buys and sells of the 13F quarter: are they filed trades or filing errors?
(READ-ONLY: reads the published institutions documents; invokes nothing, writes nothing.)

The headline's "largest single sells" opens with one manager cutting EEM by $36bn - more than that fund is worth.
For the 16 largest single buys and sells this prints the shares moved, the change against the manager's position
the quarter before, and the move as a share of the security's shares outstanding (read back from the ticker page:
shares held by all filers / the share of shares outstanding they hold).
"""
from pathlib import Path
import gzip
import json
import re
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7127_institutions_largest_single_moves_look"
REGION, LIVE = "us-east-1", "justhodl-dashboard-live"
_MASK = [(re.compile(r"(api_?key=|apikey=|token=|Bearer\s+)[^&\s\"']*", re.I), r"\1***"), (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***")]


def clean(text):
    text = str(text)
    for pat, rep in _MASK:
        text = pat.sub(rep, text)
    return text


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name=REGION)
    with report(NAME) as r:
        def say(text, limit=1700):
            r.log(clean(text)[:limit])

        def get(key):
            try:
                body = s3.get_object(Bucket=LIVE, Key=key)["Body"].read()
            except Exception as e:                   # noqa: BLE001
                say("%s could not be read: %s" % (key, type(e).__name__))
                return None
            return json.loads(gzip.decompress(body) if body[:2] == b"\x1f\x8b" else body)

        r.heading("7127 - the largest single buys and sells: filed trades or filing errors? (read-only)")
        head = get("data/institutions.json") or {}
        say("version %s, period %s against %s, generated %s" % (head.get("version"), head.get("period"), head.get("prior"), head.get("generated_at")))
        pages, odd = {}, []
        for side in ("buys", "sells"):
            r.section("largest single %s" % side)
            for m in ((head.get("moves") or {}).get(side) or [])[:16]:
                t = m.get("t")
                if t not in pages:
                    pages[t] = get("data/institutions/t/%s.json" % re.sub(r"[^A-Za-z0-9.\-]", "_", str(t))) or {}
                s = pages[t].get("summary") or {}
                out = (s.get("shares") or 0) / (s["pct_out"] / 100.0) if s.get("pct_out") else None
                sh, usd, pct = m.get("sh") or 0, m.get("usd") or 0, m.get("pct")
                before = sh / (pct / 100.0) if pct else None                 # the manager's position the quarter before
                of_out = 100.0 * abs(sh) / out if out else None
                was_of_out = 100.0 * before / out if out and before else None
                word = ""
                if (of_out or 0) > 20 or (was_of_out or 0) > 40:
                    word = "  <-- larger than a single holder's trade can be"
                    odd.append((t, str(m.get("manager"))[:30], round(usd / 1e9, 1), None if of_out is None else round(of_out, 1)))
                say("   %-6s %-34s %9s  %12.1fm shares (%s of its position before%s)  = %s of shares outstanding; all filers hold %s%%, %s holders, price %s%s%s" % (
                    t, str(m.get("manager"))[:34], "$%.1fbn" % (usd / 1e9), sh / 1e6, "-" if pct is None else "%+.0f%%" % pct,
                    "" if was_of_out is None else ", which was %.1f%% of shares outstanding" % was_of_out, "-" if of_out is None else "%.1f%%" % of_out,
                    s.get("pct_out"), s.get("holders"), s.get("price"), " ETF" if pages[t].get("etf") else "", word))
        r.section("EEM: who holds it")
        eem = pages.get("EEM") or get("data/institutions/t/EEM.json") or {}
        es = eem.get("summary") or {}
        say("all filers: %s holders, %.1fm shares now, %.1fm before, share of shares outstanding %s; puts %.1fm, calls %.1fm" % (
            es.get("holders"), (es.get("shares") or 0) / 1e6, (es.get("shares_before") or 0) / 1e6, es.get("pct_out"), (es.get("put_sh") or 0) / 1e6, (es.get("call_sh") or 0) / 1e6))
        for h in (eem.get("holders") or [])[:8]:
            say("   %-36s %9.1fm shares now (%s of all filers' shares), change %+9.1fm (%s%%), %s" % (
                str(h[1])[:36], (h[2] or 0) / 1e6, "%.0f%%" % (100.0 * (h[2] or 0) / es["shares"]) if es.get("shares") else "-", (h[4] or 0) / 1e6, h[5], h[7]))
        say("its quarters on file (holders, shares in millions): %s" % [(q[0], q[1], round((q[2] or 0) / 1e6)) for q in (eem.get("quarters") or [])[-8:]])
        r.section("Securities with 300 holders and more whose share of shares outstanding is not shown")
        tbl = get("data/institutions/stocks.json") or {}
        cols = tbl.get("columns") or []
        rows = [dict(zip(cols, x)) for x in tbl.get("rows") or []]
        blank = sorted((x for x in rows if x.get("out") is None and (x.get("h") or 0) >= 300 and not x.get("life")), key=lambda x: -(x.get("val") or 0))
        say("stocks table: %d rows; with 300 holders and more %d; of those with no share of shares outstanding %d (ETFs %d), worth $%.0fbn" % (
            len(rows), sum(1 for x in rows if (x.get("h") or 0) >= 300), len(blank), sum(1 for x in blank if x.get("etf")), sum(x.get("val") or 0 for x in blank) / 1e9))
        say("largest: %s" % [(x.get("t"), "ETF" if x.get("etf") else "", "$%.1fbn" % ((x.get("val") or 0) / 1e9), x.get("h")) for x in blank[:24]])
        r.section("read")
        say("moves larger than a single holder's trade can be (a fifth of shares outstanding, or a position of two fifths of them the quarter before): %d %s" % (len(odd), odd))
        r.kv(read_only=True, odd=len(odd))


if __name__ == "__main__":
    main()
