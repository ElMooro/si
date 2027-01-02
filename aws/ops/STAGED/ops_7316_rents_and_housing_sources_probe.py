#!/usr/bin/env python3
"""ops 7316 - read only: what a rents and housing bank could stand on, by the publishers' own terms.

Khalid, 2026-12-06 21:50 CT: "Continue with these: What I'd add, in order" - 4. rents and housing.

The three publishers first named were read for their terms before anything was asked of them:
  Redfin         - its download hub: data "for non-commercial purposes only" -> not asked, not built on
  Zillow         - research data free to show with credit, but its terms of use forbid any automated means of
                   access -> an engine may not fetch it; not asked here
  Apartment List - research data free to download and use, but its terms of use forbid any automatic means of
                   access -> an engine may not fetch it; not asked here
So this probe asks ONLY sources an engine may read on a schedule:

  1. the Bureau of Labor Statistics' research rent indexes (new-tenant rents and all-tenant regressed rents; public
     domain): its robots file, the workbook as an honest client, and the workbook's real shape (handed back reduced
     to rows and cells, for the parser's tests)
  2. the system's own series store (the resolver the plumbing gauges use): which FRED series it already serves for
     rents, vacancy, home values, listings (Realtor.com's and Zillow's series reach FRED by their own agreements)
  3. what the system already publishes on housing

Three requests to bls.gov, one second apart. Nothing is written; no function is run; no key is read.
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
NAME = "ops_7316_rents_and_housing_sources_probe"
BUCKET = "justhodl-dashboard-live"
UA = "JustHodl-research/1.0 (+https://justhodl.ai)"
BLS_PAGE = "https://www.bls.gov/cpi/research-series/r-cpi-ntr.htm"
BLS_BOOK = "https://www.bls.gov/cpi/research-series/r-cpi-ntr-and-r-cpi-atr.xlsx"
NS = {"m": "http://schemas.openxmlformats.org/spreadsheetml/2006/main"}
SERIES = [
    ("rents in the price index", ["CUSR0000SEHA", "CUSR0000SEHC", "CUSR0000SAH1", "CUUR0000SEHA", "CPIAUCSL", "CUSR0000SA0L2"]),
    ("vacancy and asking rent (Census)", ["RRVRUSQ156N", "RHVRUSQ156N", "RHORUSQ156N"]),
    ("home values", ["CSUSHPISA", "HPIPONM226S", "USSTHPI", "USAUCSFRCONDOSMSAMID", "MSPUS"]),
    ("listings (Realtor.com on FRED)", ["ACTLISCOUUS", "NEWLISCOUUS", "PENLISCOUUS", "PRIREDCOUUS", "MEDDAYONMARUS", "MEDLISPRIUS", "MEDLISPRIPERSQUFEEUS", "TOTLISCOUUS", "PRIINCCOUUS"]),
    ("sales, supply and the mortgage rate", ["MORTGAGE30US", "EXHOSLUSM495S", "HSN1F", "MSACSR", "HOUST", "PERMIT", "FIXHAI"]),
]


def clean(text):
    text = re.sub(r"[\w.+-]+\x40[\w-]+\.[\w.-]+", "***", str(text))
    text = re.sub(r"(?i)(api_?key|token|auth)=[^&\s\"']+", r"\1=***", text)
    text = re.sub(r"https?://[\w.-]*workers\.dev[^\s\"']*", "<edge>", text)
    return re.sub(r"\b\d{12}\b", "<account>", text).replace("\n", " ")


def ask(url, cap=6_000_000, binary=False):
    time.sleep(1.0)
    try:
        with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": UA, "Accept": "*/*"}), timeout=40) as r:
            body = r.read(cap)
            return r.status, (body if binary else body.decode("utf-8", "ignore")), dict(r.headers)
    except urllib.error.HTTPError as e:
        return "HTTP %s" % e.code, (b"" if binary else ""), dict(e.headers or {})
    except Exception as e:  # noqa: BLE001
        return "%s: %s" % (type(e).__name__, str(getattr(e, "reason", e))[:90]), (b"" if binary else ""), {}


def workbook(raw):
    """{sheet name: [[cell, ...], ...]} of an .xlsx, with the standard library only."""
    z = zipfile.ZipFile(io.BytesIO(raw))
    shared = []
    if "xl/sharedStrings.xml" in z.namelist():
        for si in ET.fromstring(z.read("xl/sharedStrings.xml")).findall("m:si", NS):
            shared.append("".join(t.text or "" for t in si.iter("{%s}t" % NS["m"])))
    book = ET.fromstring(z.read("xl/workbook.xml"))
    rels = ET.fromstring(z.read("xl/_rels/workbook.xml.rels"))
    target = {r.get("Id"): r.get("Target") for r in rels}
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


def pick(row):
    return (row[0], row[1]) if isinstance(row, list) else (row.get("time") or row.get("date"), row.get("close", row.get("value")))


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    now = datetime.now(timezone.utc)
    fails = []
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(clean(text)[:1400])
            if not ok:
                fails.append(text)
            return ok

        r.heading("ops 7316 - rents and housing: the sources an engine may read (read only), %s UTC" % now.strftime("%Y-%m-%d %H:%M"))

        r.section("1. the Bureau of Labor Statistics' research rent indexes")
        status, robots, _ = ask("https://www.bls.gov/robots.txt", cap=200_000)
        lines = [ln.strip() for ln in robots.splitlines() if ln.strip() and not ln.strip().startswith("#")]
        barred = [ln for ln in lines if ln.lower().startswith("disallow") and any(p in ln for p in ("/cpi", "research-series"))]
        r.log("robots file: %s, %d rules; rules naming /cpi or research-series: %s; a blanket bar: %s" % (status, len(lines), barred[:6], any(ln.lower().replace(" ", "") == "disallow:/" for ln in lines)))
        status, page, _ = ask(BLS_PAGE, cap=600_000)
        links = sorted(set(re.findall(r'href="([^"]+\.xlsx)"', page)))
        r.log("the index page as an honest client: %s, %d bytes; workbooks linked: %d; the current one linked: %s" % (status, len(page), len(links), any(link.endswith("r-cpi-ntr-and-r-cpi-atr.xlsx") for link in links)))
        notice = re.sub(r"<[^>]+>", " ", " ".join(re.findall(r"(?is)<p[^>]*>(.*?(?:paus|defer|lapse|schedule).*?)</p>", page)[:3]))
        r.log("what it says about its schedule: %s" % clean(re.sub(r"\s+", " ", notice))[:700])
        status, raw, headers = ask(BLS_BOOK, binary=True)
        if check(status == 200 and raw[:2] == b"PK", "the workbook as an honest client: %s, %s bytes, last modified %s" % (status, format(len(raw), ","), headers.get("Last-Modified"))):
            sheets = workbook(raw)
            reduced = {}
            for name, rows in sheets.items():
                r.log("sheet '%s': %d rows, widest %d cells" % (name, len(rows), max((len(x) for x in rows), default=0)))
                for i, row in enumerate(rows[:9]):
                    r.log("   row %d: %s" % (i + 1, clean(json.dumps(row, ensure_ascii=False))[:420]))
                for row in rows[-3:]:
                    r.log("   ... %s" % clean(json.dumps(row, ensure_ascii=False))[:420])
                reduced[name] = rows
            text = json.dumps(reduced, ensure_ascii=False, separators=(",", ":"))
            packed = base64.b64encode(gzip.compress(text.encode("utf-8"), 9)).decode()
            r.lines.append("<!-- FILE bls-rent-research-workbook.json %d bytes" % len(text.encode("utf-8")))
            for i in range(0, len(packed), 3000):
                r.lines.append(packed[i:i + 3000])
            r.lines.append("FILE-END -->")
            r.log("the workbook reduced to rows and cells is attached (%s bytes of text)" % format(len(text), ","))

        r.section("2. the system's own series store")
        gauges = (ROOT / "aws" / "lambdas" / "justhodl-plumbing-gauges" / "source" / "lambda_function.py").read_text(encoding="utf-8")
        resolver = re.search(r'RESOLVER = os\.environ\.get\("JH_RESOLVER", "([^"]+)"\)', gauges).group(1)
        held, missing = 0, []
        for group, ids in SERIES:
            r.log("%s:" % group)
            for sid in ids:
                try:
                    with urllib.request.urlopen(urllib.request.Request(resolver + "/series?id=" + urllib.parse.quote("fred:" + sid), headers={"User-Agent": "JustHodl-ops/7316"}), timeout=45) as resp:
                        doc = json.loads(resp.read())
                    rows = doc.get("obs") or doc.get("bars") or []
                    if rows:
                        held += 1
                        first, last = pick(rows[0]), pick(rows[-1])
                        r.log("   %s: %d observations, %s .. %s (last %s); %s" % (sid, len(rows), str(first[0])[:10], str(last[0])[:10], last[1], clean(str(doc.get("name") or doc.get("title") or ""))[:90]))
                    else:
                        missing.append(sid)
                        r.log("   %s: served, no observations (%s)" % (sid, clean(json.dumps({k: v for k, v in doc.items() if not isinstance(v, (list, dict))}))[:160]))
                except Exception as e:  # noqa: BLE001
                    missing.append(sid)
                    r.log("   %s: not served (%s)" % (sid, clean("%s %s" % (type(e).__name__, getattr(e, "code", "")))[:80]))
                time.sleep(0.15)
        check(held >= 10, "the store serves %d of %d candidate series; not served: %s" % (held, sum(len(ids) for _, ids in SERIES), missing))

        r.section("3. what the system already publishes on housing")
        for key in ("data/construction-housing.json", "data/reit-nav-discount.json"):
            try:
                obj = s3.get_object(Bucket=BUCKET, Key=key)
                doc = json.loads(obj["Body"].read())
                r.log("%s: written %s UTC, %s bytes; names %s" % (key, obj["LastModified"].strftime("%Y-%m-%d %H:%M"), format(obj["ContentLength"], ","), clean(json.dumps(sorted(doc))[:400])))
                if key.endswith("construction-housing.json"):
                    r.log("   regime %s; series %d; ids %s" % (doc.get("regime"), len(doc.get("series") or []), clean(json.dumps([s.get("id") or s.get("series_id") for s in (doc.get("series") or []) if isinstance(s, dict)]))[:500]))
            except Exception as e:  # noqa: BLE001
                r.log("%s: not read (%s)" % (key, type(e).__name__))
        try:
            found = s3.list_objects_v2(Bucket=BUCKET, Prefix="data/nyfed", MaxKeys=200).get("Contents") or []
            r.log("New York Fed documents under data/nyfed*: %s" % clean(json.dumps(sorted(o["Key"] for o in found if "sce" in o["Key"].lower() or "consumer" in o["Key"].lower())[:12])))
        except Exception as e:  # noqa: BLE001
            r.log("the New York Fed documents could not be listed (%s)" % type(e).__name__)

        r.section("Verdict")
        r.kv(status="GREEN" if not fails else "RED", failures=len(fails))
    if fails:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
