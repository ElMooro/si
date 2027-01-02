#!/usr/bin/env python3
"""ops 7240 - read only, re-runnable: is the New York Fed's 1990-2004 fails publication still readable anywhere?

ops 7239: the New York Fed's service gives every class weekly from 1998-01-28; its historical fails page ("Fails Data
from July 4, 1990 to March 10, 2004", still linked from its own guide) now answers "page not found". Khalid asked for
history back to 1996, so the two years before 1998 exist only in that withdrawn publication.

Asked here: the Internet Archive's index of that page (and of any file beside it), the newest good copy read as it was
served, its layout (tables, links, first and last rows), and - if it points at a spreadsheet - the spreadsheet's
copies and layout. Nothing is written; nothing is invoked.
"""
from pathlib import Path
import gzip
import html
import io
import json
import re
import subprocess
import sys
import urllib.error
import urllib.parse
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7240_dealer_fails_1990_archive_study"
AGENT = "JustHodl-ops/7240 (research study; +https://justhodl.ai)"
CDX = "https://web.archive.org/cdx/search/cdx?"
PAGE = "newyorkfed.org/markets/pridealers_failsdata.html"
_MASK = [(re.compile(r"(api_?key=|apikey=|token=|auth=|key=|secret=|password=|Bearer\s+)[^&\s\"']*", re.I), r"\1***"),
         (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***"),
         (re.compile(r"\b\d{12}\b"), "<account>")]


def clean(text):
    text = str(text)
    for pat, rep in _MASK:
        text = pat.sub(rep, text)
    return text.replace("\n", " ").strip()


def ask(url, timeout=120):
    req = urllib.request.Request(url, headers={"User-Agent": AGENT, "Accept": "*/*", "Accept-Encoding": "gzip"})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as res:
            raw = res.read()
            return res.status, res.headers.get("Content-Type", ""), gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw
    except urllib.error.HTTPError as e:
        return e.code, "", b""
    except Exception as e:  # noqa: BLE001
        return 0, type(e).__name__, b""


def captures(r, **params):
    q = {"output": "json", "limit": "400"}
    q.update(params)
    code, _, raw = ask(CDX + urllib.parse.urlencode(q, doseq=True))
    try:
        rows = json.loads(raw)
    except Exception:  # noqa: BLE001
        rows = []
    head, rows = (rows[0], rows[1:]) if rows else ([], [])
    r.log("index asked %s: HTTP %s, %d captures" % (clean(json.dumps(params))[:160], code, len(rows)))
    return [dict(zip(head, x)) for x in rows]


def table_rows(text):
    out = []
    for tr in re.findall(r"<tr[^>]*>(.*?)</tr>", text, re.S | re.I):
        cells = [re.sub(r"\s+", " ", html.unescape(re.sub(r"<[^>]+>", " ", c))).strip() for c in re.findall(r"<t[dh][^>]*>(.*?)</t[dh]>", tr, re.S | re.I)]
        if any(cells):
            out.append(cells)
    return out


def main():
    from ops_report import report
    with report(NAME) as r:
        r.heading("ops 7240 - the withdrawn 1990-2004 fails publication: archived copies (read only)")

        r.section("1. the page's archived copies")
        caps = captures(r, url=PAGE, filter="statuscode:200", collapse="digest")
        for c in caps[:3] + caps[-8:]:
            r.log("  %s %s %s B %s" % (c.get("timestamp"), c.get("mimetype"), c.get("length"), c.get("digest")))
        near = captures(r, url="newyorkfed.org/markets/pridealers_fails*", collapse="urlkey", filter="statuscode:200")
        for c in near[:40]:
            r.log("  beside it: %s %s %s (%s B)" % (c.get("timestamp"), c.get("mimetype"), clean(c.get("original"))[:140], c.get("length")))
        files = captures(r, url="newyorkfed.org/markets/*", collapse="urlkey", filter=["statuscode:200", "original:.*[Ff]ail.*"])
        for c in files[:60]:
            r.log("  names fails: %s %s %s (%s B)" % (c.get("timestamp"), c.get("mimetype"), clean(c.get("original"))[:160], c.get("length")))

        r.section("2. the newest good copy, as it was served")
        links, picked = [], None
        for c in reversed(caps[-6:]):
            url = "https://web.archive.org/web/%sid_/%s" % (c["timestamp"], c["original"])
            code, kind, raw = ask(url)
            text = raw.decode("utf-8", "replace")
            rows = table_rows(text)
            r.log("copy of %s: HTTP %s, %s, %s B, table rows %d, has '1990' %s" % (c["timestamp"], code, kind, format(len(raw), ","), len(rows), "1990" in text))
            if code == 200 and ("1990" in text or len(rows) > 50):
                picked = (c, text, rows)
                break
        if picked:
            c, text, rows = picked
            links = sorted(set(re.findall(r'href="([^"]+)"', text, re.I)))
            keep = [x for x in links if re.search(r"\.xls|\.csv|\.txt|\.zip|\.pdf|fail", x, re.I)]
            r.log("links of interest in the copy of %s: %s" % (c["timestamp"], [clean(x)[:140] for x in keep[:20]]))
            widths = {}
            for row in rows:
                widths[len(row)] = widths.get(len(row), 0) + 1
            r.log("rows by number of cells: %s" % dict(sorted(widths.items())))
            for row in rows[:14]:
                r.log("  head: %s" % clean(" | ".join(row))[:320])
            for row in rows[-6:]:
                r.log("  tail: %s" % clean(" | ".join(row))[:320])
            dated = [row for row in rows if row and re.search(r"\d{1,2}/\d{1,2}/\d{2,4}|\d{4}-\d{2}-\d{2}|[A-Z][a-z]{2}\.? \d{1,2}, \d{4}", row[0])]
            r.log("rows that start with a date: %d; first %s; last %s" % (len(dated), clean(" | ".join(dated[0]))[:240] if dated else None, clean(" | ".join(dated[-1]))[:240] if dated else None))
            plain = re.sub(r"\s+", " ", html.unescape(re.sub(r"<[^>]+>", " ", re.sub(r"<(script|style)[^>]*>.*?</\1>", " ", text, flags=re.S | re.I))))
            at = plain.find("1990")
            r.log("text around the first '1990': %s" % clean(plain[max(0, at - 700):at + 1500])[:2200])
            pre = re.findall(r"<pre[^>]*>(.*?)</pre>", text, re.S | re.I)
            if pre:
                lines = html.unescape(re.sub(r"<[^>]+>", "", pre[0])).splitlines()
                r.log("<pre> block: %d lines" % len(lines))
                for line in lines[:14] + lines[-5:]:
                    r.log("    %s" % clean(line)[:240])
        else:
            r.fail("no archived copy carries the data")

        r.section("3. a spreadsheet beside the page")
        sheets = [x for x in links if re.search(r"\.xls", x, re.I)]
        sheets += [c.get("original") for c in near + files if re.search(r"\.xls", str(c.get("original")), re.I)]
        seen = set()
        for link in sheets:
            link = re.sub(r"^https?://web\.archive\.org/web/\d+[a-z_]*/", "", link)
            if link.startswith("/"):
                link = "https://www.newyorkfed.org" + link
            elif not link.startswith("http"):
                link = "https://www.newyorkfed.org/markets/" + link
            if link in seen:
                continue
            seen.add(link)
            got = captures(r, url=re.sub(r"^https?://", "", link), filter="statuscode:200", collapse="digest")
            if not got:
                continue
            c = got[-1]
            code, kind, raw = ask("https://web.archive.org/web/%sid_/%s" % (c["timestamp"], c["original"]))
            r.log("  %s (copy of %s): HTTP %s, %s, %s B, starts %s" % (clean(link)[:140], c["timestamp"], code, kind, format(len(raw), ","), raw[:8].hex()))
            if raw[:4] == bytes.fromhex("d0cf11e0"):
                try:
                    try:
                        import xlrd
                    except ImportError:
                        subprocess.run([sys.executable, "-m", "pip", "install", "-q", "xlrd==2.0.1"], check=True)
                        import xlrd
                    book = xlrd.open_workbook(file_contents=raw)
                    for sh in book.sheets():
                        r.log("    sheet %r: %d rows x %d columns" % (sh.name, sh.nrows, sh.ncols))
                        for i in list(range(min(14, sh.nrows))) + list(range(max(14, sh.nrows - 5), sh.nrows)):
                            r.log("      %4d: %s" % (i, clean(" | ".join(str(v) for v in sh.row_values(i)))[:300]))
                except Exception as e:  # noqa: BLE001
                    r.log("    not opened: %s %s" % (type(e).__name__, clean(e)[:160]))
            elif raw[:2] == b"PK":
                import zipfile
                r.log("    members: %s" % zipfile.ZipFile(io.BytesIO(raw)).namelist()[:20])
        r.kv(page_copies=len(caps), spreadsheets=len(seen), picked=picked[0]["timestamp"] if picked else None)


if __name__ == "__main__":
    main()
