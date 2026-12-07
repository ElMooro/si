#!/usr/bin/env python3
"""ops 7302 - read only, re-runnable: the national statistics database's own tables for Taiwan's export orders and
industrial production, and how fresh they are.

ops 7301 found the database's catalogue page (webMain.aspx?sys=100&funid=defjsp) naming tables by id (funid2=...), among
them "export orders, on the year (US dollars)" and "industrial production index, on the year", and its interface
answering this runner. This reads the catalogue for every table that speaks of export orders, industrial production,
electronic components or exports, then asks each table's structure and its newest months.

Nothing is written; no function is run; no key is read. About forty requests to one public government site.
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
NAME = "ops_7302_taiwan_national_database_tables"
UA = "JustHodl-research/1.0 (+https://justhodl.ai)"
DB = "https://nstatdb.dgbas.gov.tw/dgbasall/webMain.aspx"
WORDS = ("外銷訂單", "工業生產", "電子零組件", "出口", "製造業", "銷售")


def clean(text):
    text = re.sub(r"[\w.+-]+\x40[\w-]+\.[\w.-]+", "***", str(text))
    return text.replace("\n", " ").replace("\r", " ")


def ask(url, timeout=40, limit=3_000_000):
    try:
        with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": UA, "Accept": "*/*"}), timeout=timeout) as r:
            return r.status, r.headers.get("Content-Type"), r.read(limit)
    except urllib.error.HTTPError as e:
        return "HTTP %s" % e.code, None, b""
    except Exception as e:  # noqa: BLE001
        return "%s: %s" % (type(e).__name__, str(getattr(e, "reason", e))[:100]), None, b""


def main():
    from ops_report import report
    with report(NAME) as r:
        r.heading("ops 7302 - the national database's tables for export orders and industrial production, %s UTC" % datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M"))
        r.section("A. the catalogue")
        tables = {}
        for q in ("?sys=100&funid=defjsp", "?sys=100&funid=defjspt", "?k=dgmain", "?k=defjsp"):
            st, ct, body = ask(DB + q)
            t = body.decode("utf-8", "ignore")
            items = re.findall(r"additem\(([^;]{0,700}?)\);", t, re.S)
            r.log("%s -> %s | %s bytes | %d catalogue items | %d table ids" % (q, st, format(len(body), ","), len(items), len(set(re.findall(r"funid2?=([A-Z]\d{9})", t)))))
            for it in items:
                fid = re.search(r"funid2?=([A-Z]\d{9})", it)
                names = re.findall(r"\"([^\"]{2,60})\"", it)
                if fid and names:
                    tables.setdefault(fid.group(1), (re.sub(r"\s+", "", names[0]), (re.search(r"cycle=(\d+)", it) or [None, None])[1], q))
            for fid in set(re.findall(r"funid2?=([A-Z]\d{9})", t)):
                tables.setdefault(fid, ("", None, q))
        r.log("%d tables named in all; ids by first letters: %s" % (len(tables), sorted({k[:4] for k in tables})))
        wanted = {k: v for k, v in tables.items() if any(w in v[0] for w in WORDS)}
        for fid, (name, cycle, q) in sorted(wanted.items()):
            r.log("   %s  cycle %s  %s" % (fid, cycle, clean(name)))
        r.log("every item named (id: name): %s" % clean(json.dumps({k: v[0] for k, v in sorted(tables.items())}, ensure_ascii=False))[:6000])

        r.section("B. each wanted table: its structure and its newest months")
        ids = sorted(wanted)[:14]
        for near in ("A050104010", "A050101010", "A050102010", "A050103010", "A050201010", "A050202010", "A050301010", "A050105010", "A080101010", "A080201010"):
            if near not in ids:
                ids.append(near)
        for fid in ids:
            st, ct, body = ask(DB + "?sdmx/%s/all" % fid, timeout=30, limit=400_000)
            t = body.decode("utf-8", "ignore")
            name = re.search(r"\"structure\".*?\"name\"\s*:\s*\"([^\"]{2,90})\"", t, re.S)
            dims = re.findall(r"\{\s*\"keyPosition\"\s*:\s*(\d+)\s*,\s*\"id\"\s*:\s*\"([^\"]+)\"\s*,\s*\"name\"\s*:\s*\"([^\"]*)\"\s*,\s*\"values\"\s*:\s*\[(.*?)\]", t, re.S)
            shape = []
            for pos, did, dname, vals in dims:
                pairs = re.findall(r"\"id\"\s*:\s*\"([^\"]+)\"\s*,\s*\"name\"\s*:\s*\"([^\"]*)\"", vals)
                shape.append("%s %s(%s): %s" % (pos, did, dname, [("%s=%s" % p)[:34] for p in pairs[:14]] + (["... %d in all" % len(pairs)] if len(pairs) > 14 else [])))
            periods = re.findall(r"\"id\"\s*:\s*\"(\d{4}(?:-[MQ]\d{1,2})?)\"", t)
            r.log("%s /all -> %s | %s bytes | %s | periods %s .. %s (%d)" % (fid, st, format(len(body), ","), clean(name.group(1)) if name else clean(t[:80]), periods[:1], periods[-2:], len(periods)))
            for line in shape:
                r.log("      %s" % clean(line)[:700])
            if len(body) > 200:
                st2, ct2, b2 = ask(DB + "?sdmx/%s/all/&startTime=2026-M5&endTime=2026-M12" % fid, timeout=30, limit=400_000)
                t2 = b2.decode("utf-8", "ignore")
                p2 = re.findall(r"\"id\"\s*:\s*\"(\d{4}-M\d{1,2})\"", t2)
                first = re.search(r"\"series\"\s*:\s*\{(.{0,420})", t2, re.S)
                r.log("      2026-M5..M12 -> %s | %s bytes | months %s | series head %s" % (st2, format(len(b2), ","), p2, clean(first.group(1))[:420] if first else clean(t2[:160])))
        r.ok("lookup done: nothing written, no function run")
    return 0


if __name__ == "__main__":
    sys.exit(main())
