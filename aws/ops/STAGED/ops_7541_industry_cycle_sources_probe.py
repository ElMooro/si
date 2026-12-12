#!/usr/bin/env python3
"""ops 7541 - read only: every free source the strong vs weak industries engine would read, asked once.

Khalid, 2026-12-12: "build an engine for Strong ve weak industries based on pending orders, manufacturing employment in
that sector, trade statistic for that industry, firing, and what capacity is each industry runnjng at ... add whatever
metrics and data to predict which industries are about to boom and which are about to bust"

Asks FRED (G.17 output and capacity use, CES payrolls and hours, PPI), BLS (JOLTS openings, layoffs, hires, quits),
Census (M3 orders, backlog, shipments, inventories; trade by NAICS) through the engine's own doors (ic_fetch), and
reports which series answer and how far back. Hands back the whole set as a FILE block so the scoring can be tested
against past booms and busts before anything is published. Nothing is written to the bucket.
"""
from datetime import datetime, timezone
from pathlib import Path
import base64
import gzip
import json
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-industry-cycle" / "source"))
NAME = "ops_7541_industry_cycle_sources_probe"


def block(r, name, obj):
    blob = base64.b64encode(gzip.compress(json.dumps(obj, separators=(",", ":")).encode("utf-8"), 9)).decode()
    r.lines.append("<!-- FILE %s %d characters" % (name, len(blob)))
    for i in range(0, len(blob), 3000):
        r.lines.append(blob[i:i + 3000])
    r.lines.append("FILE-END -->")
    r.log("handed back %s: %s characters" % (name, format(len(blob), ",")))


def span(pts):
    return "%s..%s (%d)" % (pts[0][0], pts[-1][0], len(pts)) if pts else "none"


def main():
    from ops_report import report
    from managed_secret import managed_secret
    import ic_catalog as C
    import ic_fetch as F
    with report(NAME) as r:
        r.heading("ops 7541 - strong vs weak industries: which free sources answer (read only)")
        fred_key = managed_secret(("FRED_API_KEY", "FRED_KEY"), ("/justhodl/fred/api-key",))
        bls_key = managed_secret(("BLS_API_KEY",), ("/justhodl/bls-api-key", "/justhodl/bls/api-key"))
        census_key = managed_secret(("CENSUS_API_KEY", "CENSUS_KEY"), ("/justhodl/census/api-key",))
        r.log("keys present: fred=%s bls=%s census=%s" % (bool(fred_key), bool(bls_key), bool(census_key)))
        logs = []
        fred, fred_miss = F.fred(C.fred_series(), fred_key, log=logs.append)
        jolts, jolts_miss = F.bls(C.jolts_series(), bls_key, 2000, datetime.now(timezone.utc).year, log=logs.append)
        m3, m3_miss = F.census_m3(C.m3_categories(), census_key, log=logs.append)
        labels = F.census_m3_labels(census_key, log=logs.append)
        trade, trade_miss = F.census_trade(C.trade_codes(), census_key, log=logs.append)
        for line in logs:
            r.log(line[:400])
        r.section("FRED")
        for sid, pts in fred.items():
            r.log("%s %s" % (sid, span(pts)))
        r.warn("FRED missing: %s" % fred_miss) if fred_miss else r.ok("every FRED series answered")
        r.section("JOLTS")
        for sid, pts in jolts.items():
            r.log("%s %s" % (sid, span(pts)))
        r.warn("JOLTS missing: %s" % jolts_miss) if jolts_miss else r.ok("every JOLTS series answered")
        r.section("Census M3")
        for sid, pts in m3.items():
            r.log("%s %s" % (sid, span(pts)))
        r.warn("M3 missing: %s" % m3_miss) if m3_miss else r.ok("every M3 category answered")
        r.log("M3 labels: %s" % json.dumps({k: labels.get(k) for k in C.m3_categories()}))
        r.section("Census trade by NAICS")
        for sid, pts in trade.items():
            r.log("%s %s" % (sid, span(pts)))
        r.warn("trade missing: %s" % trade_miss) if trade_miss else r.ok("every trade series answered")
        block(r, "industry-cycle-sources.json.gz", {"fred": fred, "jolts": jolts, "m3": m3, "trade": trade, "labels": labels,
                                                    "missing": {"fred": fred_miss, "jolts": jolts_miss, "m3": m3_miss, "trade": trade_miss},
                                                    "asked_at": datetime.now(timezone.utc).isoformat()})
        ok = len(fred) > 100 and len(m3) > 40
        r.kv(status="GREEN" if ok else "RED", fred=len(fred), jolts=len(jolts), m3=len(m3), trade=len(trade))
        if not ok:
            sys.exit(1)


if __name__ == "__main__":
    main()
