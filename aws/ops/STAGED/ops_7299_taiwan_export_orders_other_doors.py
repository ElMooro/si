#!/usr/bin/env python3
"""ops 7299 - read only, re-runnable: other official doors to the two Taiwan files the ministry's host now refuses.

ops 7298 found: service.moea.gov.tw answers 403 with a block page to this runner and to the engine (every run since at
least 2026-11-25), under any client string; the open-data platform (data.gov.tw) answers and lists both datasets
(146531 electronic-components production, 101580 export orders by region).

  A. the platform's own record of each dataset: its files, formats, fields, last change
  B. each file address asked directly, and the platform's own copies (its quality service)
  C. the ministry's statistics pages on its main site (a different host): are they reachable, do they link files
  D. whatever answered, read as the engine reads it: the months it gives

Nothing is written; no function is run; no key is read. About twenty-five requests to public government sites, with
an honest client string.
"""
from datetime import datetime, timezone
from pathlib import Path
import hashlib
import json
import re
import sys
import urllib.error
import urllib.parse
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7299_taiwan_export_orders_other_doors"
UA = "JustHodl-research/1.0 (+https://justhodl.ai)"
DATASETS = {"146531": "electronic-components production", "101580": "export orders by region"}
PAGES = ["https://www.moea.gov.tw/Mns/dos/home/Home.aspx", "https://www.moea.gov.tw/Mns/dos/content/SubMenu.aspx?menu_id=6819",
         "https://www.moea.gov.tw/Mns/dos/content/ContentLink.aspx?menu_id=6820", "https://dmz26.moea.gov.tw/GA/common/Common.aspx?code=A&no=1",
         "https://nstatdb.dgbas.gov.tw/dgbasall/webMain.aspx?k=engmain"]


def clean(text):
    text = re.sub(r"[\w.+-]+\x40[\w-]+\.[\w.-]+", "***", str(text))
    text = re.sub(r"\b\d{12}\b", "<account>", text)
    return text.replace("\n", " ").replace("\r", " ")


def quoted(url):
    p = urllib.parse.urlsplit(url)
    return urllib.parse.urlunsplit((p.scheme, p.netloc, urllib.parse.quote(p.path, safe="/%"), p.query, p.fragment))


def ask(url, headers=None, timeout=45, limit=6_000_000):
    req = urllib.request.Request(quoted(url), headers=dict({"User-Agent": UA, "Accept": "*/*"}, **(headers or {})))
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            body = r.read(limit)
            return r.status, r.headers.get("Content-Type"), body, r.geturl()
    except urllib.error.HTTPError as e:
        body = b""
        try:
            body = e.read(1500)
        except Exception:  # noqa: BLE001
            pass
        return "HTTP %s" % e.code, e.headers.get("Content-Type") if e.headers else None, body, url
    except Exception as e:  # noqa: BLE001
        return "%s: %s" % (type(e).__name__, str(getattr(e, "reason", e))[:120]), None, b"", url


def text_of(raw):
    for enc in ("utf-8-sig", "utf-8", "big5", "cp950"):
        try:
            return raw.decode(enc), enc
        except Exception:  # noqa: BLE001
            pass
    return raw.decode("utf-8", "ignore"), "utf-8 (lossy)"


def roc(period):
    period = str(period).strip()
    if len(period) < 4 or not period.isdigit():
        return None
    y, m = int(period[:-2]) + 1911, int(period[-2:])
    return "%04d-%02d" % (y, m) if 1 <= m <= 12 else None


def months_in(txt):
    """Every ROC or Gregorian month the text's rows carry, for a first look: (first, last, count)."""
    seen = set()
    for ln in txt.splitlines()[1:]:
        for cell in re.split(r"[,\t]", ln)[:6]:
            cell = cell.strip().strip('"')
            iso = roc(cell) if re.fullmatch(r"\d{4,5}", cell) else (cell[:7] if re.fullmatch(r"\d{4}-\d{2}(-\d{2})?", cell) else None)
            if iso and "1950" < iso < "2031":
                seen.add(iso)
    return (min(seen), max(seen), len(seen)) if seen else None


def main():
    from ops_report import report
    now = datetime.now(timezone.utc)
    good = {}
    with report(NAME) as r:
        r.heading("ops 7299 - other official doors to the two Taiwan files, %s UTC" % now.strftime("%Y-%m-%d %H:%M"))

        r.section("A. the open-data platform's record of each dataset")
        files = {}
        for nid, what in DATASETS.items():
            st, ct, body, _ = ask("https://data.gov.tw/api/v2/rest/dataset/%s" % nid, headers={"Accept": "application/json"})
            try:
                res = json.loads(body).get("result") or {}
            except Exception as e:  # noqa: BLE001
                r.warn("dataset %s (%s): %s, not read as JSON (%s)" % (nid, what, st, type(e).__name__))
                continue
            keep = {k: res.get(k) for k in ("title", "description", "license", "cost", "updateFrequency", "modifiedDate", "metadataModified", "coverageStartedDate", "coverageEndedDate",
                                            "landingPage", "numberOfData", "notes") if k in res}
            r.log("dataset %s (%s): %s" % (nid, what, clean(json.dumps(keep, ensure_ascii=False))[:700]))
            r.log("   its fields: %s" % sorted(res)[:40])
            for d in res.get("distribution") or []:
                url = d.get("resourceDownloadUrl") or d.get("resourceAccessUrl") or ""
                r.log("   file: format %s | changed %s | characters %s | fields %s | %s" % (d.get("resourceFormat"), d.get("resourceModifiedDate"), d.get("resourceCharacterEncoding"),
                                                                                           clean(json.dumps(d.get("resourceField"), ensure_ascii=False))[:160], clean(urllib.parse.unquote(url))[:220]))
                if url:
                    files.setdefault(nid, []).append((d.get("resourceFormat"), url, d.get("resourceID") or d.get("resourceId")))

        r.section("B. each file asked directly, and the platform's own copies")
        for nid, rows in files.items():
            for fmt, url, rid in rows:
                tries = [("direct", url)]
                md5 = hashlib.md5(url.encode("utf-8")).hexdigest()
                tries += [("platform copy, csv", "https://quality.data.gov.tw/dq_download_csv.php?nid=%s&md5_url=%s" % (nid, md5)),
                          ("platform copy, json", "https://quality.data.gov.tw/dq_download_json.php?nid=%s&md5_url=%s" % (nid, md5))]
                for label, u in tries:
                    st, ct, body, final = ask(u)
                    txt, enc = text_of(body[:200000]) if body else ("", "")
                    span = months_in(text_of(body)[0]) if st == 200 and body and "<html" not in txt[:300].lower() else None
                    r.log("%s %-20s -> %s | %s | %s bytes | months %s | %s" % (nid, label, st, ct, format(len(body), ","), span, clean(txt[:150])))
                    if st == 200 and span and span[2] >= 24:
                        good.setdefault(nid, []).append((label, u, len(body), span))

        r.section("C. the ministry's statistics pages on other hosts")
        for u in PAGES:
            st, ct, body, final = ask(u, timeout=30, limit=600_000)
            txt = text_of(body)[0] if body else ""
            title = re.search(r"<title[^>]*>(.*?)</title>", txt, re.S | re.I)
            links = sorted(set(m for m in re.findall(r"href=[\"']([^\"']+)[\"']", txt) if re.search(r"\.(csv|xlsx?|ods|json|xml|zip)(\?|$)|opendata|OpenData", m)))[:10]
            r.log("%s -> %s | %s | %s bytes | title %s | file links %s" % (u[:86], st, ct, format(len(body), ","), clean(title.group(1))[:60] if title else None, clean(json.dumps(links, ensure_ascii=False))[:400]))

        r.section("D. what answered with months")
        if not good:
            r.warn("no door gave the months of either file")
        for nid, rows in good.items():
            for label, u, size, span in rows:
                r.ok("%s (%s): %s gives %s months, %s to %s, in %s bytes | %s" % (nid, DATASETS[nid], label, span[2], span[0], span[1], format(size, ","), clean(urllib.parse.unquote(u))[:200]))
        r.ok("probe done: nothing written, no function run")
    return 0


if __name__ == "__main__":
    sys.exit(main())
