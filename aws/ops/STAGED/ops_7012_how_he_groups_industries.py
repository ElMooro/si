"""ops 7012 - read-only: which industries does his own company list call financial?

Khalid, 2026-11-28 10:20 CT, on discounting financial companies at the cost of equity: "I trust your call ... Do whats
best". Before a rule is written, his own file is asked: the company list the bank already holds (damodaran/raw/
indname.xls - read from the bucket, his server is not asked) carries a Primary Sector, a Broad Group and a Sub Group
beside each company's industry. For every industry of the US-listed companies: what those columns say, how much of
its capital is equity in his cost of capital table, his cost of equity and cost of capital, and how many of GF
Value's companies with a DCF sit in it. Nothing is written, nothing is invoked.
"""
from collections import Counter
from pathlib import Path
import gzip
import importlib.util
import json
import re
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7012_how_he_groups_industries"
REGION, LIVE = "us-east-1", "justhodl-dashboard-live"
_MASK = [(re.compile(r"(api_?key=)[^&\s\"']*", re.I), r"\1***"), (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***")]


def clean(text):
    text = str(text)
    for pat, rep in _MASK:
        text = pat.sub(rep, text)
    return text


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name=REGION)
    src = ROOT / "aws" / "lambdas" / "justhodl-damodaran" / "source"
    sys.path.insert(0, str(src))
    spec = importlib.util.spec_from_file_location("dam_core", src / "dam_core.py")
    C = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(C)
    with report(NAME) as r:
        def say(text):
            r.log(clean(text))

        r.heading("7012 - how his company list groups the industries (read-only)")
        raw = s3.get_object(Bucket=LIVE, Key="damodaran/raw/indname.xls")["Body"].read()
        sheet, rows = C.one_xls_sheet(raw, r"by industry")
        h = next(i for i, x in enumerate(rows[:30]) if any(isinstance(c, str) and re.search(r"ticker", c, re.I) for c in x))
        head = [C.text(c) for c in rows[h]]
        col = {name: next((i for i, c in enumerate(head) if re.fullmatch(name, c, re.I)), None) for name in ("Exchange:Ticker", "Industry Group", "Primary Sector", "Broad Group", "Sub Group", "SIC Code", "Country")}
        say("sheet %r, %d rows, headings %s -> columns %s" % (sheet, len(rows), head, col))
        by = {}
        for x in rows[h + 1:]:
            t = x[col["Exchange:Ticker"]] if len(x) > col["Exchange:Ticker"] else None
            if not isinstance(t, str) or ":" not in t or t.split(":", 1)[0].strip() not in C.US_EXCHANGES:
                continue
            ind = C.text(x[col["Industry Group"]])
            if not ind:
                continue
            d = by.setdefault(ind, {"n": 0, "sector": Counter(), "broad": Counter(), "sub": Counter()})
            d["n"] += 1
            for k, name in (("sector", "Primary Sector"), ("broad", "Broad Group"), ("sub", "Sub Group")):
                v = x[col[name]] if col[name] is not None and len(x) > col[name] else None
                d[k][C.text(v) if isinstance(v, str) else "(none)"] += 1
        say("US-listed companies: %d in %d industries" % (sum(d["n"] for d in by.values()), len(by)))
        for k in ("sector", "broad", "sub"):
            tot = Counter()
            for d in by.values():
                tot.update(d[k])
            say("%s values over US companies: %s" % ({"sector": "Primary Sector", "broad": "Broad Group", "sub": "Sub Group"}[k], dict(tot.most_common(16))))
        bench = json.loads(s3.get_object(Bucket=LIVE, Key="data/industry-benchmarks.json")["Body"].read())
        us = bench["benchmarks"]["US"]
        keys = [c["key"] for c in us["cols"]]
        B = {row[0]: dict(zip(keys, row)) for row in us["rows"]}
        cmap = json.loads(gzip.decompress(s3.get_object(Bucket=LIVE, Key="damodaran/derived/company-industry-us.json.gz")["Body"].read()))["map"]
        G = json.loads(s3.get_object(Bucket=LIVE, Key="data/gf-value.json")["Body"].read())
        members = {}
        for row in G.get("all_tickers") or []:
            if isinstance(row.get("dcf_meta"), dict):
                members.setdefault(row.get("industry") or "(not placed)", []).append(row["ticker"])
        r.section("every industry: what his list calls it, and its capital in his table (most debt first)")

        def pct(v):
            return "   –  " if not isinstance(v, (int, float)) else "%5.2f%%" % (v * 100)
        order = sorted(by, key=lambda k: (B.get(k, {}).get("equity_weight") if isinstance(B.get(k, {}).get("equity_weight"), (int, float)) else 9))
        for k in order:
            d, b = by[k], B.get(k, {})
            top = d["sector"].most_common(2)
            share = top[0][1] / d["n"] if top else 0
            say("%-40s n %4d | sector %-24s %3.0f%%%s | equity %s of capital | cost of equity %s | cost of capital %s | beta %s | GF Value with a DCF: %d %s" % (
                k[:40], d["n"], (top[0][0] if top else "")[:24], share * 100, (" (then %s %d)" % (top[1][0][:14], top[1][1])) if len(top) > 1 else "",
                pct(b.get("equity_weight")), pct(b.get("cost_of_equity")), pct(b.get("cost_of_capital")), "%.2f" % b["beta"] if isinstance(b.get("beta"), (int, float)) else "–",
                len(members.get(k, [])), " ".join(sorted(members.get(k, []))[:14])))
        r.section("the industries his list places in a financial sector")
        fin = sorted(k for k, d in by.items() if d["sector"] and re.search(r"financ", d["sector"].most_common(1)[0][0], re.I))
        say("by Primary Sector (most common value names finance): %d: %s" % (len(fin), "; ".join("%s (%.0f%%, equity %s)" % (k, 100.0 * by[k]["sector"].most_common(1)[0][1] / by[k]["n"], pct(B.get(k, {}).get("equity_weight")).strip()) for k in fin)))
        low = sorted(k for k in by if isinstance(B.get(k, {}).get("equity_weight"), (int, float)) and B[k]["equity_weight"] < 0.5)
        say("by capital (equity under half): %d: %s" % (len(low), "; ".join(low)))
        say("in one list and not the other: financial sector only %s | mostly debt only %s" % (sorted(set(fin) - set(low)), sorted(set(low) - set(fin))))
        say("GF Value companies with a DCF in a financial-sector industry: %d: %s" % (sum(len(members.get(k, [])) for k in fin), "; ".join("%s: %s" % (k, " ".join(sorted(members.get(k, [])))) for k in fin if members.get(k))))
        say("the two market rows: %s" % {k: {f: B[k].get(f) for f in ("firms", "beta", "cost_of_equity", "equity_weight", "cost_of_capital")} for k in B if k.startswith("Total Market")})
        say("companies in the map: %d" % len(cmap))
        r.kv(industries=len(by), financial_by_sector=len(fin), mostly_debt=len(low))
        r.ok("read-only: nothing written, nothing invoked, his server not asked")


if __name__ == "__main__":
    main()
