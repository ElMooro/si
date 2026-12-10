#!/usr/bin/env python3
"""ops 7346 - read only: the free early-warning sources an engine may read, as the runner sees them.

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
NAME = "ops_7346_early_warning_sources_probe"
BUCKET = "justhodl-dashboard-live"
UA = "JustHodl-research/1.0 (+https://justhodl.ai)"
NS = {"m": "http://schemas.openxmlformats.org/spreadsheetml/2006/main"}
NAICS = ["11", "21", "22", "23", "MNF", "31", "42", "RET", "44", "TW", "48", "51", "52", "53", "54", "55", "56", "61",
         "62", "71", "72", "81", "NONAICS"]


def clean(text):
    text = re.sub(r"[\w.+-]+\x40[\w-]+\.[\w.-]+", "***", str(text))
    text = re.sub(r"(?i)(api_?key|token|auth)=[^&\s\"']+", r"\1=***", text)
    text = re.sub(r"https?://[\w.-]*workers\.dev[^\s\"']*", "<edge>", text)
    return re.sub(r"\b\d{12}\b", "<account>", text).replace("\n", " ")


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


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    now = datetime.now(timezone.utc)
    fails = []
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.warn)(clean(text)[:1400])
            if not ok:
                fails.append(text)
            return ok

        r.heading("ops 7346 - free early-warning sources as the runner sees them (read only), %s UTC" % now.strftime("%Y-%m-%d %H:%M"))

        r.section("1. the system's own series store (FRED through the resolver): FHLB advances and business applications")
        gauges = (ROOT / "aws" / "lambdas" / "justhodl-plumbing-gauges" / "source" / "lambda_function.py").read_text(encoding="utf-8")
        resolver = re.search(r'RESOLVER = os\.environ\.get\("JH_RESOLVER", "([^"]+)"\)', gauges).group(1)
        ids = ["BOGZ1FA763169330Q", "BOGZ1FL763169330Q", "BOGZ1FL403069330Q", "BABATOTALSAUS", "BAHBATOTALSAUS", "BAWBATOTALSAUS", "BFBF4QTOTALSAUS"]
        ids += ["BAHBANAICS%sSAUS" % n for n in NAICS] + ["BABANAICS%sSAUS" % n for n in ("51", "23", "MNF")]
        served = {}
        for sid in ids:
            try:
                with urllib.request.urlopen(urllib.request.Request(resolver + "/series?id=" + urllib.parse.quote("fred:" + sid), headers={"User-Agent": "JustHodl-ops/7346"}), timeout=45) as resp:
                    doc = json.loads(resp.read())
                rows = doc.get("obs") or doc.get("bars") or []
                if rows:
                    first, last = rows[0], rows[-1]
                    served[sid] = len(rows)
                    r.log("   %s: %d rows, first %s, last %s; keys %s; %s" % (sid, len(rows), clean(json.dumps(first))[:80], clean(json.dumps(last))[:80], sorted(doc)[:10], clean(str(doc.get("name") or doc.get("title") or ""))[:90]))
                else:
                    r.log("   %s: served, no rows (%s)" % (sid, clean(json.dumps({k: v for k, v in doc.items() if not isinstance(v, (list, dict))}))[:160]))
            except Exception as e:  # noqa: BLE001
                r.log("   %s: not served (%s %s)" % (sid, type(e).__name__, getattr(e, "code", "")))
            time.sleep(0.2)
        check(len(served) >= 8, "the store serves %d of %d candidate series" % (len(served), len(ids)))
        robots(r, "www.census.gov", ["/econ"])
        status, text, hdr = ask("https://www.census.gov/econ/bfs/csv/bfs_monthly.csv", cap=20_000_000)
        lines = text.splitlines()
        r.log("Census BFS monthly CSV: %s, %s bytes, %d lines, last modified %s" % (status, format(len(text), ","), len(lines), hdr.get("Last-Modified")))
        for ln in lines[:4] + lines[-3:]:
            r.log("   %s" % clean(ln)[:300])
        if lines:
            heads = sorted(set(tuple(x.split(",")[2:6]) for x in lines[1:5000] if x.count(",") > 5))[:40]
            r.log("   column 3-6 combinations (first 40): %s" % clean(json.dumps(heads))[:1500])

        r.section("2. FDIC: failed banks (BankFind API)")
        robots(r, "api.fdic.gov", ["/banks"])
        status, text, _ = ask("https://api.fdic.gov/banks/failures?limit=6&sort_by=FAILDATE&sort_order=DESC&fields=NAME,CERT,FAILDATE,CITYST,QBFASSET,QBFDEP,COST,RESTYPE,RESTYPE1,SAVR,FIN")
        try:
            doc = json.loads(text)
            r.log("failures: %s; total %s; first rows %s" % (status, (doc.get("meta") or {}).get("total"), clean(json.dumps(doc.get("data", [])[:3]))[:900]))
            check(bool(doc.get("data")), "the FDIC failures list answers")
        except Exception as e:  # noqa: BLE001
            check(False, "the FDIC failures list: %s %s" % (status, type(e).__name__))
        status, text, _ = ask("https://api.fdic.gov/banks/failures?limit=1&agg_by=FAILYR&agg_limit=100&agg_sum_fields=QBFASSET")
        r.log("failures by year: %s; %s" % (status, clean(text[:600])))

        r.section("3. BIS global liquidity indicators")
        robots(r, "stats.bis.org", ["/api"])
        status, text, _ = ask("https://stats.bis.org/api/v1/dataflow/BIS/all/latest", cap=4_000_000)
        flows = sorted(set(re.findall(r'id="(WS_[A-Z_0-9]+)"', text)))
        r.log("dataflows: %s; %d; GLI-like: %s" % (status, len(flows), [f for f in flows if "GLI" in f or "LIQ" in f]))
        r.log("   all: %s" % ", ".join(flows))
        for fl in [f for f in flows if "GLI" in f][:2]:
            status, text, _ = ask("https://stats.bis.org/api/v1/data/%s/all/all?startPeriod=2024&format=csv" % fl, cap=30_000_000)
            lines = text.splitlines()
            r.log("%s data since 2024: %s, %s bytes, %d lines" % (fl, status, format(len(text), ","), len(lines)))
            for ln in lines[:3]:
                r.log("   %s" % clean(ln)[:700])
            if lines:
                head = lines[0].split(",")
                r.log("   header (%d columns): %s" % (len(head), head))
                attach(r, "bis-%s-sample.json" % fl.lower(), {"header": head, "rows": lines[1:400]})
            status, text, _ = ask("https://stats.bis.org/api/v1/datastructure/BIS/BIS_GLI?references=children", cap=4_000_000)
            r.log("structure BIS_GLI: %s, %s bytes" % (status, format(len(text), ",")))
            codes = re.findall(r'<str:Codelist[^>]*id="([^"]+)"', text)
            r.log("   codelists: %s" % codes)
            attach(r, "bis-gli-structure.json", {"xml": text[:600_000]})

        r.section("4. SAFE (China): banks' FX settlement and sales")
        robots(r, "www.safe.gov.cn", ["/en"])
        for url in ("https://www.safe.gov.cn/en/", "https://www.safe.gov.cn/en/DataInterpretation/index.html", "https://www.safe.gov.cn/en/2026/0717/2435.html"):
            status, page, _ = ask(url, cap=2_000_000)
            found = re.findall(r'<a[^>]+href="([^"]+)"[^>]*>([^<]{0,160})</a>', page)
            rel = [(h, t.strip()) for h, t in found if re.search(r"(?i)settlement|receipts|foreign-related|reserve", t)]
            r.log("%s: %s, %s bytes; matching links %d: %s" % (url, status, format(len(page), ","), len(rel), clean(json.dumps(rel[:14], ensure_ascii=False))[:1600]))
            menu = [(h, t.strip()) for h, t in found if "/en/" in h and t.strip()][:60]
            r.log("   menu links: %s" % clean(json.dumps(menu, ensure_ascii=False))[:1800])
            if url.endswith("2435.html"):
                body = re.sub(r"\s+", " ", re.sub(r"<[^>]+>", " ", page))
                i = body.find("settlement")
                r.log("   release text: %s" % clean(body[max(0, i - 300):i + 2200]))
                attach(r, "safe-release-sample.json", {"url": url, "html": page[:400_000]})

        r.section("5. Cabinet Office: machinery orders")
        robots(r, "www.esri.cao.go.jp", ["/en/stat", "/jp/stat"])
        status, page, _ = ask("https://www.esri.cao.go.jp/en/stat/juchu/juchu-e.html", cap=2_000_000)
        books = links(page, r"\.xls")
        r.log("index: %s; workbooks linked %d: %s" % (status, len(books), books[:20]))
        r.log("   other links: %s" % links(page, r"juchu")[:30])
        for href in books[:2]:
            url = urllib.parse.urljoin("https://www.esri.cao.go.jp/en/stat/juchu/juchu-e.html", href)
            status, raw, hdr = ask(url, binary=True)
            r.log("%s: %s, %s bytes, %s" % (url, status, format(len(raw), ","), hdr.get("Last-Modified")))
            if status == 200 and raw[:2] == b"PK":
                sheets = workbook(raw)
                red = {}
                for name, rows in sheets.items():
                    r.log("   sheet '%s': %d rows, widest %d" % (name, len(rows), max((len(x) for x in rows), default=0)))
                    for i, row in enumerate(rows[:12]):
                        r.log("      row %d: %s" % (i + 1, clean(json.dumps(row[:16], ensure_ascii=False))[:420]))
                    for row in rows[-3:]:
                        r.log("      ... %s" % clean(json.dumps(row[:16], ensure_ascii=False))[:420])
                    red[name] = rows
                attach(r, "esri-%s.json" % re.sub(r"\W+", "-", href.rsplit("/", 1)[-1]), red)
            elif raw[:4] == b"\xd0\xcf\x11\xe0":
                r.log("   an old binary .xls (not readable without a library)")

        r.section("6. US Courts: bankruptcy filings")
        robots(r, "www.uscourts.gov", ["/data-table", "/statistics", "/file"])
        for url in ("https://www.uscourts.gov/data-table-numbers/f-2-one-month", "https://www.uscourts.gov/data-table-numbers/f-2-three-months", "https://www.uscourts.gov/data-table-numbers/f-2"):
            status, page, _ = ask(url, cap=2_000_000)
            found = re.findall(r'<a[^>]+href="([^"]+)"[^>]*>\s*([^<]{0,160})', page)
            rel = [(h, t.strip()) for h, t in found if re.search(r"(?i)f-2|f 2|table|\.xlsx|\.pdf|bankruptcy", h + t)]
            r.log("%s: %s, %s bytes; table links %d: %s" % (url, status, format(len(page), ","), len(rel), clean(json.dumps(rel[:20]))[:1800]))
        status, page, _ = ask("https://www.uscourts.gov/data-table-numbers/f-2-one-month", cap=2_000_000)
        first = [h for h in re.findall(r'href="([^"]+)"', page) if "/data-tables/" in h or "statistics-reports" in h][:3]
        for href in first[:1]:
            url = urllib.parse.urljoin("https://www.uscourts.gov/", href)
            status, sub, _ = ask(url, cap=2_000_000)
            files = re.findall(r'href="([^"]+\.(?:xlsx|xls|pdf))"', sub)
            r.log("one table page %s: %s; files %s" % (url, status, files[:6]))
            for f in files[:1]:
                furl = urllib.parse.urljoin("https://www.uscourts.gov/", f)
                status, raw, _ = ask(furl, binary=True)
                r.log("   %s: %s, %s bytes, starts %s" % (furl, status, format(len(raw), ","), raw[:4]))
                if status == 200 and raw[:2] == b"PK":
                    sheets = workbook(raw)
                    for name, rows in sheets.items():
                        r.log("   sheet '%s': %d rows" % (name, len(rows)))
                        for row in rows[:16]:
                            r.log("      %s" % clean(json.dumps(row[:14], ensure_ascii=False))[:420])
                    attach(r, "uscourts-f2-sample.json", sheets)

        r.section("7. USGS earthquakes")
        robots(r, "earthquake.usgs.gov", ["/earthquakes", "/fdsnws"])
        status, text, _ = ask("https://earthquake.usgs.gov/earthquakes/feed/v1.0/summary/4.5_week.geojson")
        try:
            doc = json.loads(text)
            feats = doc.get("features") or []
            r.log("M4.5+ past week: %s, %d events; first %s" % (status, len(feats), clean(json.dumps({k: feats[0]["properties"].get(k) for k in ("mag", "place", "time", "alert", "tsunami", "sig")} if feats else {}))))
            r.log("   geometry sample: %s" % (feats[0].get("geometry") if feats else None))
            check(bool(feats), "the USGS feed answers")
        except Exception as e:  # noqa: BLE001
            check(False, "USGS: %s %s" % (status, type(e).__name__))
        start = (now - timedelta(days=3650)).strftime("%Y-%m-%d")
        status, text, _ = ask("https://earthquake.usgs.gov/fdsnws/event/1/count?format=geojson&starttime=%s&minmagnitude=6.5&minlatitude=20&maxlatitude=27&minlongitude=118&maxlongitude=124" % start)
        r.log("ten years of M6.5+ around Taiwan (count endpoint): %s %s" % (status, clean(text[:200])))

        r.section("8. GDACS disaster alerts")
        robots(r, "www.gdacs.org", ["/gdacsapi"])
        q = "https://www.gdacs.org/gdacsapi/api/events/geteventlist/SEARCH?eventlist=EQ;TC;FL;VO;DR;WF&alertlevel=Orange;Red&fromDate=%s&toDate=%s" % ((now - timedelta(days=60)).strftime("%Y-%m-%d"), now.strftime("%Y-%m-%d"))
        status, text, _ = ask(q)
        try:
            doc = json.loads(text)
            feats = doc.get("features") or []
            r.log("orange/red events, 60 days: %s, %d; first %s" % (status, len(feats), clean(json.dumps(feats[0]["properties"] if feats else {}, ensure_ascii=False))[:1200]))
            check(True, "GDACS answers (%d orange/red events in 60 days)" % len(feats))
        except Exception as e:  # noqa: BLE001
            r.log("GDACS answer: %s, %s bytes, begins %s" % (status, len(text), clean(text[:300])))
            check(False, "GDACS: %s %s" % (status, type(e).__name__))

        r.section("9. CISA known exploited vulnerabilities")
        robots(r, "www.cisa.gov", ["/sites", "/feeds"])
        status, text, _ = ask("https://www.cisa.gov/sites/default/files/feeds/known_exploited_vulnerabilities.json")
        try:
            doc = json.loads(text)
            v = doc.get("vulnerabilities") or []
            r.log("catalog: %s; version %s; released %s; %d entries; newest %s" % (status, doc.get("catalogVersion"), doc.get("dateReleased"), len(v), clean(json.dumps(sorted(v, key=lambda x: x.get("dateAdded", ""))[-1] if v else {}))[:700]))
            check(bool(v), "the CISA catalog answers")
        except Exception as e:  # noqa: BLE001
            check(False, "CISA: %s %s" % (status, type(e).__name__))

        r.section("10. JODI oil world database")
        robots(r, "www.jodidata.org", ["/_resources", "/oil"])
        for url in ("https://www.jodidata.org/_resources/files/downloads/oil-data/annual-csv/primary/primaryyear2026.csv",
                    "https://www.jodidata.org/_resources/files/downloads/oil-data/annual-csv/primary/2025.csv"):
            status, text, hdr = ask(url, cap=60_000_000)
            lines = text.splitlines()
            r.log("%s: %s, %s bytes, %d lines, last modified %s" % (url.rsplit("/", 1)[-1], status, format(len(text), ","), len(lines), hdr.get("Last-Modified")))
            for ln in lines[:4]:
                r.log("   %s" % clean(ln)[:300])
            if len(lines) > 1:
                cols = lines[0].split(",")
                for c in range(min(len(cols), 8)):
                    vals = sorted(set(x.split(",")[c] for x in lines[1:20000] if x.count(",") >= c))
                    r.log("   column %s: %d values, e.g. %s" % (cols[c], len(vals), vals[:25]))

        r.section("11. what the system already banks, for the readers")
        for prefix in ("data/warm/imf-full/", "sec-datasets/raw/formd/", "sec-datasets/raw/bdc/", "data/8k-filings.json", "data/warm/8k", "data/sec-"):
            try:
                got = s3.list_objects_v2(Bucket=BUCKET, Prefix=prefix, MaxKeys=1000)
                keys = got.get("Contents") or []
                r.log("%s: %d keys%s; e.g. %s" % (prefix, len(keys), "+" if got.get("IsTruncated") else "", clean(json.dumps([(k["Key"], k["Size"], k["LastModified"].strftime("%Y-%m-%d")) for k in keys[:8]]))[:900]))
            except Exception as e:  # noqa: BLE001
                r.log("%s: not listed (%s)" % (prefix, type(e).__name__))
        try:
            got = s3.list_objects_v2(Bucket=BUCKET, Prefix="data/warm/imf-full/", Delimiter="/")
            r.log("imf-full folders: %s" % [p["Prefix"] for p in got.get("CommonPrefixes") or []][:40])
            for p in ("data/warm/imf-full/COFER", "data/warm/imf-full/cofer", "data/warm/imf-full/flows/COFER", "data/warm/imf-full/IMF.STA,COFER"):
                keys = s3.list_objects_v2(Bucket=BUCKET, Prefix=p, MaxKeys=20).get("Contents") or []
                if keys:
                    r.log("   %s: %s" % (p, [(k["Key"], k["Size"]) for k in keys[:10]]))
        except Exception as e:  # noqa: BLE001
            r.log("imf-full not listed (%s)" % type(e).__name__)

        r.section("Verdict")
        r.kv(status="GREEN" if not fails else "AMBER", notes=len(fails))


if __name__ == "__main__":
    main()
