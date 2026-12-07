#!/usr/bin/env python3
"""ops 7301 - read only, re-runnable: is Taiwan's national statistics database a fresher door to export orders and
electronic-components production than the open-data platform's copy (which ends July 2026)?

The database's interface answered this runner with JSON (ops 7300). This looks for the two tables: what the English
entry page links to, what the interface says for a table it does not know, and a search of its catalogue for
"export orders" and "industrial production".

Nothing is written; no function is run; no key is read. About thirty requests to one public government site.
"""
from datetime import datetime, timezone
from pathlib import Path
import json
import re
import sys
import urllib.error
import urllib.parse
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7301_taiwan_national_database_lookup"
UA = "JustHodl-research/1.0 (+https://justhodl.ai)"
DB = "https://nstatdb.dgbas.gov.tw/dgbasall/webMain.aspx"


def clean(text):
    text = re.sub(r"[\w.+-]+\x40[\w-]+\.[\w.-]+", "***", str(text))
    return text.replace("\n", " ").replace("\r", " ")


def ask(url, timeout=40, limit=2_000_000, data=None):
    try:
        req = urllib.request.Request(url, data=data, headers={"User-Agent": UA, "Accept": "*/*"})
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.status, r.headers.get("Content-Type"), r.read(limit)
    except urllib.error.HTTPError as e:
        return "HTTP %s" % e.code, None, b""
    except Exception as e:  # noqa: BLE001
        return "%s: %s" % (type(e).__name__, str(getattr(e, "reason", e))[:100]), None, b""


def main():
    from ops_report import report
    with report(NAME) as r:
        r.heading("ops 7301 - Taiwan's national statistics database: the two tables, %s UTC" % datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M"))

        r.section("A. the interface's answer for one table")
        st, ct, body = ask(DB + "?sdmx/A093102010/1+2.1.M/&startTime=2025-M1&endTime=2026-M12")
        r.log("%s | %s | %s" % (st, ct, clean(body.decode("utf-8", "ignore"))[:1200]))

        r.section("B. the English entry page: what it links to")
        st, ct, body = ask(DB + "?k=engmain")
        txt = body.decode("utf-8", "ignore")
        urls = sorted(set(re.findall(r"webMain\.aspx\?[^\"'<> )]+", txt)))
        r.log("%d addresses of the database named on the page; first 40: %s" % (len(urls), clean(json.dumps(urls[:40]))))
        calls = sorted(set(re.findall(r"(?:onclick|href)=[\"']([^\"']{6,160})[\"']", txt)))
        r.log("clicks and links (first 50): %s" % clean(json.dumps(calls[:50], ensure_ascii=False))[:3000])
        scripts = sorted(set(re.findall(r"<script[^>]+src=[\"']([^\"']+)[\"']", txt)))
        r.log("scripts: %s" % scripts[:12])
        words = re.sub(r"<script.*?</script>|<style.*?</style>|<[^>]+>", " ", txt, flags=re.S)
        r.log("the page's words: %s" % clean(re.sub(r"\s+", " ", words))[:1800])

        r.section("C. the catalogue, searched")
        tries = ["?k=defjsptgl", "?sys=100&funid=defjspt", "?sys=100&funid=defjsp", "?k=dgmain", "?sys=100&funid=defjspf2", "?k=engmain&funid=defjsplink",
                 "?sys=210&funid=defjspf2", "?sys=100&funid=queryfld&keyword=Export%20Orders", "?sys=100&kind=21&type=1&funid=dgmaind"]
        for q in tries:
            st, ct, body = ask(DB + q, timeout=30, limit=600_000)
            t = body.decode("utf-8", "ignore")
            ids = sorted(set(re.findall(r"funid=([Aa]\d{6,10})", t)))
            hit = [m.start() for m in re.finditer(r"[Ee]xport [Oo]rder|外銷訂單|[Ii]ndustrial [Pp]roduction|工業生產", t)][:3]
            near = [clean(re.sub(r"<[^>]+>", " ", t[max(0, i - 160):i + 200])) for i in hit]
            r.log("%s -> %s | %s bytes | table ids %s | %s" % (q, st, format(len(body), ","), ids[:30], json.dumps(near, ensure_ascii=False)[:900]))

        r.section("D. table ids tried one by one")
        found = []
        for fid in ["A083101010", "A083102010", "A083201010", "A083301010", "A084101010", "A085101010", "A086101010", "A087101010", "A088101010", "A089101010",
                    "A091101010", "A091102010", "A092101010", "A093101010", "A093102010", "A093103010", "A093201010", "A094101010", "A095101010", "A096101010"]:
            st, ct, body = ask(DB + "?sdmx/%s/1.1.M/&startTime=2026-M5&endTime=2026-M12" % fid, timeout=25, limit=200_000)
            t = body.decode("utf-8", "ignore")
            name = re.search(r"\"name\"\s*:\s*\"([^\"]{2,90})\"", t[200:]) if len(t) > 200 else None
            names = re.findall(r"\"name\"\s*:\s*\"([^\"]{2,80})\"", t)[:6]
            periods = re.findall(r"\"id\"\s*:\s*\"(20\d\d-M\d{1,2})\"", t)
            r.log("%s -> %s | %s bytes | names %s | periods %s" % (fid, st, format(len(body), ","), clean(json.dumps(names, ensure_ascii=False))[:300], periods[-4:]))
            if periods:
                found.append((fid, names[:3], periods[-1]))
        r.log("tables that answered with months: %s" % clean(json.dumps(found, ensure_ascii=False)))
        r.ok("lookup done: nothing written, no function run")
    return 0


if __name__ == "__main__":
    sys.exit(main())
