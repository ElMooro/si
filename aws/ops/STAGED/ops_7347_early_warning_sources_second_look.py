#!/usr/bin/env python3
"""ops 7347 - read only: the second look at four early-warning sources (US Courts files, GDACS, CISA robots groups, IMF COFER in the bank).

Khalid, 2026-12-10 14:34 CT, picking from the ranked list of free early-warning sources: "All ten"

Terms were read before anything was asked of a publisher:
  ABI (bankruptcy statistics)   - its terms forbid robots, scrapers and commercial use -> not asked; the US Courts'
                                  own tables (public domain) are asked instead
  WSTS (world chip billings)    - reproduction needs WSTS's written permission -> not asked
  JMTBA (machine tool orders)   - no published terms found -> not asked until they are
  Cabinet Office (machinery)    - Government of Japan standard terms: free use with the source named
  BIS, GDACS (CC BY 4.0), JODI, FDIC, USGS, CISA, US Courts, Census, SAFE - asked below

For each source: its robots file, the data as an honest client, and the data's shape (a few rows), so the engine's
parsers are written against what is really served. About thirty requests in all, at least a second apart, to ten
hosts. Also lists what the system already banks for the readers (IMF, SEC Form D and BDC, 8-K).
Nothing is written; no function is run; no key is read.
"""
from datetime import datetime, timedelta, timezone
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
NAME = "ops_7347_early_warning_sources_second_look"
BUCKET = "justhodl-dashboard-live"
UA = "JustHodl-research/1.0 (+https://justhodl.ai)"
NS = {"m": "http://schemas.openxmlformats.org/spreadsheetml/2006/main"}
NAICS = ["11", "21", "22", "23", "MNF", "31", "42", "RET", "44", "TW", "48", "51", "52", "53", "54", "55", "56", "61",
         "62", "71", "72", "81", "NONAICS"]


def clean(text):
    text = re.sub(r"[\w.+-]+\x40[\w-]+\.[\w.-]+", "***", str(text))
    text = re.sub(r"(?i)(api_?key|token|auth)=[^&\s\"']+", r"\1=***", text)
    text = re.sub(r"https?://[\w.-]*workers\.dev[^\s\"']*", "<edge>", text)
    return re.sub(r"(?<![\d.])\d{12}(?![\d.])", "<account>", text).replace("\n", " ")


def ask(url, cap=8_000_000, binary=False, pause=1.1):
    time.sleep(pause)
    try:
        with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": UA, "Accept": "*/*"}), timeout=45) as r:
            body = r.read(cap)
            return r.status, (body if binary else body.decode("utf-8", "ignore")), dict(r.headers)
    except urllib.error.HTTPError as e:
        return "HTTP %s" % e.code, (b"" if binary else ""), dict(e.headers or {})
    except Exception as e:  # noqa: BLE001
        return "%s: %s" % (type(e).__name__, str(getattr(e, "reason", e))[:90]), (b"" if binary else ""), {}


def robots(r, host, paths):
    status, text, _ = ask("https://%s/robots.txt" % host, cap=300_000)
    lines = [ln.strip() for ln in text.splitlines() if ln.strip() and not ln.strip().startswith("#")]
    hits = [ln for ln in lines if ln.lower().startswith("disallow") and any(p.lower() in ln.lower() for p in paths)]
    blanket = any(ln.lower().replace(" ", "") == "disallow:/" for ln in lines)
    r.log("robots %s: %s, %d rules; rules naming %s: %s; a blanket 'Disallow: /' line: %s" % (host, status, len(lines), paths, hits[:6], blanket))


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
            if cells:
                rows.append([cells.get(i, "") for i in range(1, max(cells) + 1)])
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


def links(page, pattern):
    return sorted(set(re.findall(r'href="([^"]*%s[^"]*)"' % pattern, page, flags=re.I)))



def groups(r, host):
    status, text, _ = ask("https://%s/robots.txt" % host, cap=300_000)
    r.log("robots %s: %s" % (host, status))
    for ln in text.splitlines():
        if ln.strip() and not ln.strip().startswith("#"):
            r.log("   %s" % clean(ln.strip())[:160])


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    now = datetime.now(timezone.utc)
    with report(NAME) as r:
        r.heading("ops 7347 - second look at four early-warning sources (read only), %s UTC" % now.strftime("%Y-%m-%d %H:%M"))

        r.section("1. US Courts: where the F-2 tables' files are")
        status, page, _ = ask("https://www.uscourts.gov/data-table-numbers/f-2-one-month", cap=2_000_000)
        hrefs = sorted(set(re.findall(r'href="([^"]+)"', page)))
        r.log("page: %s; %d links; ones naming f-2, f2, bankruptcy filings or data-tables: %s" % (status, len(hrefs), clean(json.dumps([h for h in hrefs if re.search(r"(?i)f-?2|bf_|data-tables/|bankruptcy-filings", h)]))[:3000]))
        main_block = re.sub(r"\s+", " ", re.sub(r"<[^>]+>", " ", page))
        i = main_block.find("F-2")
        r.log("text near the first 'F-2': %s" % clean(main_block[max(0, i - 200):i + 1500]))
        picks = [h for h in hrefs if "/data-tables/" in h or re.search(r"(?i)bf_f2|f2_", h)][:3]
        for h in picks:
            url = urllib.parse.urljoin("https://www.uscourts.gov/", h)
            status, sub, _ = ask(url, cap=2_000_000)
            files = sorted(set(re.findall(r'href="([^"]+\.(?:xlsx|xls|pdf|csv))"', sub)))
            r.log("%s: %s; files %s" % (url, status, files[:10]))
            for f in [x for x in files if x.endswith(".xlsx")][:1]:
                furl = urllib.parse.urljoin("https://www.uscourts.gov/", f)
                status, raw, _ = ask(furl, binary=True)
                r.log("   %s: %s, %s bytes" % (furl, status, format(len(raw), ",")))
                if status == 200 and raw[:2] == b"PK":
                    sheets = workbook(raw)
                    for name, rows in sheets.items():
                        r.log("   sheet '%s': %d rows" % (name, len(rows)))
                        for row in rows[:30]:
                            r.log("      %s" % clean(json.dumps(row[:14], ensure_ascii=False))[:400])
                    attach(r, "uscourts-%s.json" % re.sub(r"\W+", "-", f.rsplit("/", 1)[-1]), sheets)

        r.section("2. GDACS: the event list asked the documented ways")
        groups(r, "www.gdacs.org")
        frm, to = (now - timedelta(days=30)).strftime("%Y-%m-%d"), now.strftime("%Y-%m-%d")
        for url in ("https://www.gdacs.org/gdacsapi/api/events/geteventlist/SEARCH?eventlist=EQ&fromDate=%s&toDate=%s&alertlevel=Orange" % (frm, to),
                    "https://www.gdacs.org/gdacsapi/api/events/geteventlist/SEARCH?fromdate=%s&todate=%s&alertlevel=red;orange" % (frm, to),
                    "https://www.gdacs.org/gdacsapi/api/events/geteventlist/MAP",
                    "https://www.gdacs.org/xml/rss.xml"):
            status, text, hdr = ask(url, cap=6_000_000, pause=3)
            r.log("%s: %s, %s bytes, %s; begins %s" % (url.split("gdacs.org")[1][:120], status, format(len(text), ","), hdr.get("Content-Type"), clean(text[:500])))
            try:
                doc = json.loads(text)
                feats = doc.get("features") or []
                r.log("   %d features; first properties %s" % (len(feats), clean(json.dumps(feats[0]["properties"], ensure_ascii=False))[:1500] if feats else None))
            except Exception:
                pass

        r.section("3. CISA: robots groups")
        groups(r, "www.cisa.gov")

        r.section("4. IMF COFER in the system's own bank")
        keys = []
        token = None
        while True:
            kw = {"Bucket": BUCKET, "Prefix": "data/warm/imf-full/src/"}
            if token:
                kw["ContinuationToken"] = token
            got = s3.list_objects_v2(**kw)
            keys += got.get("Contents") or []
            token = got.get("NextContinuationToken")
            if not token:
                break
        r.log("imf-full/src: %d keys; COFER-like: %s" % (len(keys), [(k["Key"], k["Size"], k["LastModified"].strftime("%Y-%m-%d")) for k in keys if "COFER" in k["Key"].upper() or "RESERVE" in k["Key"].upper()]))
        state = json.loads(s3.get_object(Bucket=BUCKET, Key="data/warm/imf-full/_state/state.json")["Body"].read())
        r.log("state keys: %s" % list(state)[:20])
        flat = json.dumps(state)
        i = flat.find("COFER")
        r.log("state near COFER: %s" % clean(flat[max(0, i - 300):i + 900]))
        cofer = [k for k in keys if "COFER" in k["Key"].upper()]
        if cofer:
            raw = gzip.decompress(s3.get_object(Bucket=BUCKET, Key=cofer[0]["Key"])["Body"].read())
            text = raw.decode("utf-8", "ignore")
            r.log("%s: %s bytes of XML; begins %s" % (cofer[0]["Key"], format(len(text), ","), clean(text[:1500])))
            series = re.findall(r"<(?:generic:)?Series[^>]*>", text)[:5]
            r.log("   first series tags: %s" % clean(json.dumps(series))[:1500])
            keys_ = re.findall(r'<(?:\w+:)?Value id="([^"]+)" value="([^"]+)"', text[:400000])
            r.log("   first values: %s" % clean(json.dumps(keys_[:60]))[:2000])
            attach(r, "cofer-head.json", {"xml": text[:300_000]})

        r.section("5. SAFE: the data page for banks' FX settlement")
        status, page, _ = ask("https://www.safe.gov.cn/en/2023/0215/2048.html", cap=2_000_000)
        files = sorted(set(re.findall(r'href="([^"]+\.(?:xlsx|xls|pdf|csv))"', page, flags=re.I)))
        body_ = re.sub(r"\s+", " ", re.sub(r"<[^>]+>", " ", page))
        r.log("data page: %s, %s bytes; files %s; text %s" % (status, format(len(page), ","), files[:10], clean(body_[body_.find("Data on Foreign"):][:1200])))
        for f in files[:2]:
            furl = urllib.parse.urljoin("https://www.safe.gov.cn/en/2023/0215/2048.html", f)
            status, raw, hdr = ask(furl, binary=True)
            r.log("   %s: %s, %s bytes, starts %s, modified %s" % (furl, status, format(len(raw), ","), raw[:4], hdr.get("Last-Modified")))
            if status == 200 and raw[:2] == b"PK":
                sheets = workbook(raw)
                for name, rows in sheets.items():
                    r.log("   sheet '%s': %d rows, widest %d" % (name, len(rows), max((len(x) for x in rows), default=0)))
                    for row in rows[:14]:
                        r.log("      %s" % clean(json.dumps(row[:14], ensure_ascii=False))[:400])
                attach(r, "safe-%s.json" % re.sub(r"\W+", "-", f.rsplit("/", 1)[-1]), sheets)
            elif raw[:4] == b"\xd0\xcf\x11\xe0":
                attach(r, "safe-%s.b64.json" % re.sub(r"\W+", "-", f.rsplit("/", 1)[-1]), {"b64": base64.b64encode(raw).decode()})
        status, page, _ = ask("https://www.safe.gov.cn/en/DataInterpretation/index.html", cap=2_000_000)
        nxt = sorted(set(re.findall(r'href="([^"]*index_\d+\.html)"', page)))
        r.log("interpretation list paging links: %s" % nxt[:10])


if __name__ == "__main__":
    main()
