#!/usr/bin/env python3
"""ops 7455 - read only: the layout of WSTS's free Historical Billings Report before the bank is written.

Khalid, 2026-12-11 19:11 UTC: "Go ahead and implement the wsts now that we received a reply and check if it works".
WSTS (Tobias Proettel, 2026-12-11 14:55 UTC) allows the publicly available monthly worldwide sales figures in charts,
tables and as an input to a derived semiconductor cycle indicator, with WSTS named as the source and linked wherever the
figures appear; subscription data are not used; WSTS data may not go to any online AI service.

This probe asks wsts.org for robots.txt, the Historical Billings Report page (no login) and the workbook it links, and
writes the workbook's sheets into this report so the reader can be written against the real layout. Nothing is written
to the bucket and nothing is sent to any AI service.
"""
from datetime import datetime, timezone
from pathlib import Path
import base64
import gzip
import io
import json
import re
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET
import zipfile

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7455_wsts_public_billings_probe"
UA = "JustHodl-research/1.0 (+https://justhodl.ai)"
NS = {"m": "http://schemas.openxmlformats.org/spreadsheetml/2006/main"}
PAGE = "https://www.wsts.org/67/Historical-Billings-Report"


def ask(url, cap=8_000_000, binary=False, pause=1.5):
    time.sleep(pause)
    try:
        with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": UA, "Accept": "*/*"}), timeout=45) as r:
            body = r.read(cap)
            return r.status, (body if binary else body.decode("utf-8", "ignore")), dict(r.headers)
    except urllib.error.HTTPError as e:
        return "HTTP %s" % e.code, (b"" if binary else ""), dict(e.headers or {})
    except Exception as e:  # noqa: BLE001
        return "%s: %s" % (type(e).__name__, str(getattr(e, "reason", e))[:90]), (b"" if binary else ""), {}


def workbook(raw):
    z = zipfile.ZipFile(io.BytesIO(raw))
    shared = []
    if "xl/sharedStrings.xml" in z.namelist():
        for si in ET.fromstring(z.read("xl/sharedStrings.xml")).findall("m:si", NS):
            shared.append("".join(t.text or "" for t in si.iter("{%s}t" % NS["m"])))
    book = ET.fromstring(z.read("xl/workbook.xml"))
    rels = ET.fromstring(z.read("xl/_rels/workbook.xml.rels"))
    target = {x.get("Id"): x.get("Target") for x in rels}
    out = {}
    for sheet in book.find("m:sheets", NS):
        rid = sheet.get("{http://schemas.openxmlformats.org/officeDocument/2006/relationships}id")
        path = "xl/" + target[rid].lstrip("/").replace("xl/", "", 1)
        rows = []
        for row in ET.fromstring(z.read(path)).iter("{%s}row" % NS["m"]):
            cells = {}
            for c in row.findall("m:c", NS):
                ref = re.match(r"[A-Z]+", c.get("r") or "A").group(0)
                col = 0
                for ch in ref:
                    col = col * 26 + ord(ch) - 64
                v = c.find("m:v", NS)
                if c.get("t") == "s" and v is not None:
                    val = shared[int(v.text)]
                elif c.get("t") == "inlineStr":
                    val = "".join(t.text or "" for t in c.iter("{%s}t" % NS["m"]))
                else:
                    val = v.text if v is not None else ""
                cells[col] = val
            rows.append([row.get("r")] + ([cells.get(i, "") for i in range(1, max(cells) + 1)] if cells else []))
        out[sheet.get("name")] = rows
    return out


def attach(r, name, obj):
    text = json.dumps(obj, ensure_ascii=False, separators=(",", ":"))
    packed = base64.b64encode(gzip.compress(text.encode("utf-8"), 9)).decode()
    r.lines.append("<!-- FILE %s %d bytes" % (name, len(text.encode("utf-8"))))
    for i in range(0, len(packed), 3000):
        r.lines.append(packed[i:i + 3000])
    r.lines.append("FILE-END -->")
    r.log("attached %s (%s bytes of text)" % (name, format(len(text), ",")))


def main():
    from ops_report import report
    now = datetime.now(timezone.utc)
    with report(NAME) as r:
        r.heading("ops 7455 - WSTS public Historical Billings Report layout (read only), %s UTC" % now.strftime("%Y-%m-%d %H:%M"))
        r.section("1. robots.txt")
        status, text, _ = ask("https://www.wsts.org/robots.txt", cap=200_000)
        r.log("robots: %s" % status)
        for ln in text.splitlines()[:40]:
            if ln.strip():
                r.log("   %s" % ln.strip()[:160])
        r.section("2. the page")
        status, page, hdr = ask(PAGE, cap=3_000_000)
        files = sorted(set(re.findall(r'href="([^"]+\.(?:xlsx|xls|pdf|csv))"', page, flags=re.I)))
        r.log("page: %s, %s bytes, files %s" % (status, format(len(page), ","), files))
        text_ = re.sub(r"\s+", " ", re.sub(r"(?s)<script.*?</script>|<[^>]+>", " ", page))
        i = text_.find("Historical")
        r.log("text near 'Historical': %s" % text_[max(0, i - 200):i + 1500])
        attach(r, "page.json", {"html": page[:400_000]})
        r.section("3. the workbook")
        for f in [x for x in files if x.lower().endswith((".xlsx", ".xls"))][:2]:
            url = urllib.parse.urljoin(PAGE, f)
            status, raw, hdr = ask(url, binary=True)
            r.log("%s: %s, %s bytes, type %s, modified %s, starts %s" % (url, status, format(len(raw), ","), hdr.get("Content-Type"), hdr.get("Last-Modified"), raw[:4]))
            if status == 200 and raw[:2] == b"PK":
                sheets = workbook(raw)
                for name, rows in sheets.items():
                    r.log("sheet '%s': %d rows, widest %d" % (name, len(rows), max((len(x) for x in rows), default=0)))
                    for row in rows[:30]:
                        r.log("   %s" % json.dumps(row[:16], ensure_ascii=False)[:500])
                    for row in rows[-8:]:
                        r.log("   tail %s" % json.dumps(row[:16], ensure_ascii=False)[:500])
                attach(r, "workbook.json", sheets)


if __name__ == "__main__":
    main()
