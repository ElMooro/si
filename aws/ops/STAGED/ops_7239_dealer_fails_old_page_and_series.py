#!/usr/bin/env python3
"""ops 7239 - read only, re-runnable: the New York Fed's fails before 2013, read for real.

ops 7238 found the older series names (PDFAS<class>F<side>A: U = Treasury, FA = agency, MB = mortgage-backed,
C = corporate; D = deliver, R = receive), from 1998-01-28, and that the historical page (July 1990 - March 2004)
answers a shell that a browser fills in.

  1. the eight older series: reach, values at the known crisis weeks, and how they meet the present series at the
     two report changes (June / July 2001, March / April 2013);
  2. the historical page in a real browser: what it loads, its tables, its links, its first and last rows.
Nothing is written; nothing is invoked.
"""
from pathlib import Path
import gzip
import importlib.util
import json
import re
import sys
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7239_dealer_fails_old_page_and_series"
PD = "https://markets.newyorkfed.org/api/pd/"
OLD_PAGE = "https://www.newyorkfed.org/markets/pridealers_failsdata.html"
AGENT = "JustHodl-ops/7239 (research study; +https://justhodl.ai)"
OLD = ("PDFASUFDA", "PDFASUFRA", "PDFASFAFDA", "PDFASFAFRA", "PDFASMBFDA", "PDFASMBFRA", "PDFASCFDA", "PDFASCFRA")
NEW = ("PDFTD-USTET", "PDFTR-USTET", "PDFTD-UST", "PDFTR-UST", "PDFTD-FGEM", "PDFTR-FGEM", "PDFTD-FGM", "PDFTR-FGM",
       "PDFTD-CS", "PDFTR-CS", "PDFTD-OM", "PDFTR-OM")
MARKS = ("1998-01-28", "1998-10-14", "2001-06-27", "2001-07-04", "2001-09-19", "2003-08-13", "2008-10-22", "2013-03-27", "2013-04-03")
_MASK = [(re.compile(r"(api_?key=|apikey=|token=|auth=|key=|secret=|password=|Bearer\s+)[^&\s\"']*", re.I), r"\1***"),
         (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***"),
         (re.compile(r"\b\d{12}\b"), "<account>")]
PAGE = """() => { const tables = [...document.querySelectorAll('table')].map(t => { const rows = [...t.querySelectorAll('tr')].map(tr => [...tr.querySelectorAll('th,td')].map(c => c.innerText.replace(/\\s+/g, ' ').trim()));
      return { rows: rows.length, head: rows.slice(0, 6), tail: rows.slice(-3) }; });
  const links = [...document.querySelectorAll('a[href]')].map(a => [a.innerText.replace(/\\s+/g, ' ').trim().slice(0, 80), a.href]).filter(x => /fail|xls|csv|txt|zip|pdf|data|statistic|histor/i.test(x[0] + ' ' + x[1]));
  const text = document.body.innerText.replace(/[ \\t]+/g, ' ');
  const at = text.search(/1990/);
  return { title: document.title, h1: [...document.querySelectorAll('h1,h2')].map(e => e.innerText.trim()).slice(0, 8), tables: tables, links: links.slice(0, 60), chars: text.length,
    around: at >= 0 ? text.slice(Math.max(0, at - 600), at + 2400) : null, start: text.slice(0, 600), pre: [...document.querySelectorAll('pre')].map(e => e.innerText.slice(0, 1500)).slice(0, 2),
    frames: [...document.querySelectorAll('iframe')].map(f => f.src) }; }"""


def clean(text):
    text = str(text)
    for pat, rep in _MASK:
        text = pat.sub(rep, text)
    return text.replace("\n", " ").strip()


def load(stem):
    path = next((ROOT / "aws" / "ops" / "STAGED").glob(stem + "_*.py"))
    spec = importlib.util.spec_from_file_location(stem, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def ask(url, timeout=120):
    req = urllib.request.Request(url, headers={"User-Agent": AGENT, "Accept": "*/*", "Accept-Encoding": "gzip"})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as res:
            raw = res.read()
            return res.status, gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw
    except urllib.error.HTTPError as e:
        return e.code, b""
    except Exception as e:  # noqa: BLE001
        return 0, type(e).__name__.encode()


def main():
    from ops_report import report
    with report(NAME) as r:
        r.heading("ops 7239 - the New York Fed's dealer fails before 2013 (read only)")

        r.section("1. the older and the present series")
        series = {}
        for group in (OLD, NEW):
            code, raw = ask(PD + "get/" + "_".join(group) + ".json")
            try:
                rows = (json.loads(raw).get("pd") or {}).get("timeseries") or []
            except Exception:  # noqa: BLE001
                rows = []
            r.log("%d series asked: HTTP %s, %d rows, %s B" % (len(group), code, len(rows), format(len(raw), ",")))
            for x in rows:
                series.setdefault(str(x.get("keyid")), {})[str(x.get("asofdate"))[:10]] = x.get("value")
        for k in OLD + NEW:
            s = series.get(k) or {}
            days = sorted(s)
            odd = sorted({str(v) for v in s.values() if not re.fullmatch(r"-?\d+(\.\d+)?", str(v))})
            gaps = []
            for a, b in zip(days, days[1:]):
                from datetime import date
                n = (date.fromisoformat(b) - date.fromisoformat(a)).days
                if n != 7:
                    gaps.append("%s->%s (%dd)" % (a, b, n))
            r.log("  %-12s %s .. %s, %d weeks; not numbers %s; steps other than a week: %d %s" % (
                k, days[0] if days else None, days[-1] if days else None, len(days), odd[:4], len(gaps), gaps[:6]))
            r.log("      at the marks: %s" % ", ".join("%s=%s" % (m, s.get(m)) for m in MARKS if m in s))
        for a, b, name in (("PDFASUFDA", ("PDFTD-USTET", "PDFTD-UST"), "Treasury to deliver"), ("PDFASUFRA", ("PDFTR-USTET", "PDFTR-UST"), "Treasury to receive"),
                           ("PDFASMBFDA", ("PDFTD-FGM",), "MBS to deliver"), ("PDFASFAFDA", ("PDFTD-FGEM",), "agency to deliver"),
                           ("PDFASCFDA", ("PDFTD-CS", "PDFTD-OM"), "corporate to deliver")):
            old = series.get(a) or {}
            tail = [(d, old[d]) for d in sorted(old)[-4:]]
            head = []
            days = sorted(set().union(*[set(series.get(x) or {}) for x in b]))[:4]
            for d in days:
                head.append((d, [(series.get(x) or {}).get(d) for x in b]))
            r.log("  %s: last of %s %s | first of %s %s" % (name, a, tail, "+".join(b), head))

        r.section("2. the historical page in a real browser")
        A = load("ops_6846")
        sync_playwright = A.ensure_playwright(r.log)
        seen = []
        with sync_playwright() as p:
            browser = A.launch(p, r.log)
            page = browser.new_page(viewport={"width": 1400, "height": 1000})

            def note(res):
                try:
                    kind = res.headers.get("content-type", "")
                    if re.search(r"json|xml|csv|excel|spreadsheet|octet|text/plain", kind, re.I) or re.search(r"fail|prideal|\.xls|\.csv", res.url, re.I):
                        seen.append((res.status, kind[:40], res.url[:220]))
                except Exception:  # noqa: BLE001
                    pass

            page.on("response", note)
            try:
                page.goto(OLD_PAGE, wait_until="networkidle", timeout=90000)
            except Exception as e:  # noqa: BLE001
                r.log("goto: %s" % type(e).__name__)
            page.wait_for_timeout(4000)
            got = {}
            for _ in range(3):
                try:
                    got = page.evaluate(PAGE)
                    break
                except Exception:  # noqa: BLE001
                    page.wait_for_timeout(2000)
            r.log("address now: %s" % clean(page.url)[:200])
            r.log("title: %s | headings: %s | text %s chars | frames %s" % (clean(got.get("title")), clean(json.dumps(got.get("h1")))[:300], got.get("chars"), got.get("frames")))
            r.log("starts: %s" % clean(got.get("start"))[:600])
            r.log("around the first '1990': %s" % (clean(got.get("around"))[:3000] if got.get("around") else "not on the page"))
            for i, t in enumerate(got.get("tables") or []):
                r.log("table %d: %d rows" % (i, t["rows"]))
                for row in t["head"]:
                    r.log("    head: %s" % clean(" | ".join(row))[:300])
                for row in t["tail"]:
                    r.log("    tail: %s" % clean(" | ".join(row))[:300])
            for text, href in got.get("links") or []:
                r.log("  link: %s -> %s" % (clean(text), clean(href)[:200]))
            for pre in got.get("pre") or []:
                r.log("  pre: %s" % clean(pre)[:1500])
            r.log("data-like answers the page loaded: %d" % len(seen))
            for status, kind, url in seen[:40]:
                r.log("  %s %s %s" % (status, kind, clean(url)))
            browser.close()
        r.kv(old_series=sum(1 for k in OLD if series.get(k)), new_series=sum(1 for k in NEW if series.get(k)), tables=len(got.get("tables") or []))


if __name__ == "__main__":
    main()
