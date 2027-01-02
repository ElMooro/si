#!/usr/bin/env python3
"""ops 7303 - read only, re-runnable: the newest months of the national database's export-orders and industrial-production
tables, asked with their own keys (ops 7302 found the tables: A050105010 export orders by region - US$ million, total -
and A050104010 the industrial production index).

Nothing is written; no function is run; no key is read. Six requests to one public government site.
"""
from datetime import datetime, timezone
from pathlib import Path
import json
import re
import sys
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7303_taiwan_national_database_newest_months"
UA = "JustHodl-research/1.0 (+https://justhodl.ai)"
DB = "https://nstatdb.dgbas.gov.tw/dgbasall/webMain.aspx"
ASKS = [("export orders, US$ million, total", "A050105010/2.1.M"), ("export orders, US$ million, total, no frequency", "A050105010/2.1"),
        ("export orders, both currencies, all regions", "A050105010/1+2.1+2+3+4+5+6.M"),
        ("industrial production index: total, manufacturing, information and electronics", "A050104010/1+4+6.M"),
        ("industrial production index, total, no frequency", "A050104010/1")]


def clean(text):
    return re.sub(r"[\w.+-]+\x40[\w-]+\.[\w.-]+", "***", str(text)).replace("\n", " ").replace("\r", " ")


def ask(url, timeout=40):
    try:
        with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": UA, "Accept": "application/json"}), timeout=timeout) as r:
            return r.status, r.read(2_000_000)
    except urllib.error.HTTPError as e:
        return "HTTP %s" % e.code, b""
    except Exception as e:  # noqa: BLE001
        return "%s: %s" % (type(e).__name__, str(getattr(e, "reason", e))[:100]), b""


def main():
    from ops_report import report
    with report(NAME) as r:
        r.heading("ops 7303 - the national database's newest months, %s UTC" % datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M"))
        for what, key in ASKS:
            for window in ("&startTime=2025-M1&endTime=2026-M12", ""):
                st, body = ask("%s?sdmx/%s/%s" % (DB, key, window))
                txt = body.decode("utf-8", "ignore")
                try:
                    doc = json.loads(txt)
                    data = doc.get("data") or {}
                    struct = data.get("structure") or {}
                    dims = (struct.get("dimensions") or {})
                    periods = [v.get("id") for v in ((dims.get("observation") or [{}])[0].get("values") or [])]
                    names = [[v.get("name") for v in d.get("values") or []] for d in dims.get("series") or []]
                    series = (data.get("dataSets") or [{}])[0].get("series") or {}
                    rows = {}
                    for k, v in list(series.items())[:8]:
                        obs = v.get("observations") or {}
                        vals = [(periods[int(i)] if int(i) < len(periods) else i, (o or [None])[0]) for i, o in sorted(obs.items(), key=lambda kv: int(kv[0]))]
                        rows[k] = vals[-8:]
                    r.log("%s | %s %s -> %s | %s bytes | table '%s' | series names %s | %d periods, %s .. %s" % (
                        what, key, window or "(no window)", st, format(len(body), ","), struct.get("name"), clean(json.dumps(names, ensure_ascii=False))[:300], len(periods), periods[:1], periods[-3:]))
                    for k, vals in rows.items():
                        r.log("      series %s, newest eight: %s" % (k, vals))
                except Exception as e:  # noqa: BLE001
                    r.log("%s | %s %s -> %s | %s bytes | not read (%s): %s" % (what, key, window or "(no window)", st, format(len(body), ","), type(e).__name__, clean(txt[:200])))
        r.ok("lookup done: nothing written, no function run")
    return 0


if __name__ == "__main__":
    sys.exit(main())
