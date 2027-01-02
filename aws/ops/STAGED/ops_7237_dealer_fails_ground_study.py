#!/usr/bin/env python3
"""ops 7237 - read only, re-runnable: the ground for Treasury / primary-dealer fails on the Fails to deliver desk.

Khalid 2026-12-03: add Treasuries and primary dealers' fails to receive and fails to deliver (OFR Short-term Funding
Monitor chart 29: NYPD-PD_AFtD_TOT-A / NYPD-PD_AFtR_TOT-A) to the Fails to deliver desk, with history back to 1996.

What is asked here, once each (nothing is written, nothing invoked):
  A. the OFR bank we already keep (data/warm/ofr/series/): every dealer-fails series, first and last date, rows, peak;
  B. the New York Fed's dealer statistics service: its series breaks and every series whose description names fails,
     then the observations of each, so the reach of every break is known (the redesigned report starts April 2013);
  C. the New York Fed's historical fails page (July 1990 - March 2004): how it is laid out, first and last rows;
  D. what the existing settlement-fails research engine publishes, and the repo board's fails histories.
"""
from pathlib import Path
import gzip
import html
import io
import json
import re
import sys
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7237_dealer_fails_ground_study"
BUCKET = "justhodl-dashboard-live"
PD = "https://markets.newyorkfed.org/api/pd/"
OLD_PAGE = "https://www.newyorkfed.org/markets/pridealers_failsdata.html"
AGENT = "JustHodl-ops/7237 (research study; +https://justhodl.ai)"
_MASK = [(re.compile(r"(api_?key=|apikey=|token=|auth=|key=|secret=|password=|Bearer\s+)[^&\s\"']*", re.I), r"\1***"),
         (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***"),
         (re.compile(r"\b\d{12}\b"), "<account>")]


def clean(text):
    text = str(text)
    for pat, rep in _MASK:
        text = pat.sub(rep, text)
    return text.replace("\n", " ").strip()


def ask(url, timeout=60):
    req = urllib.request.Request(url, headers={"User-Agent": AGENT, "Accept": "*/*", "Accept-Encoding": "gzip"})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as res:
            raw = res.read()
            if raw[:2] == b"\x1f\x8b":
                raw = gzip.decompress(raw)
            return res.status, res.headers.get("Content-Type", ""), raw
    except urllib.error.HTTPError as e:
        return e.code, "", b""
    except Exception as e:  # noqa: BLE001
        return 0, type(e).__name__, b""


def span(rows):
    rows = sorted((str(d)[:10], v) for d, v in rows if v is not None)
    if not rows:
        return "no values"
    top = max(rows, key=lambda r: r[1])
    return "%s .. %s, %d rows, newest %s, peak %s on %s" % (rows[0][0], rows[-1][0], len(rows), format(rows[-1][1], ","), format(top[1], ","), top[0])


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")

    with report(NAME) as r:
        r.heading("ops 7237 - Treasury and primary-dealer fails: what is kept, what the sources hold (read only)")

        r.section("A. the OFR bank (data/warm/ofr/series/)")
        keys = []
        for page in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix="data/warm/ofr/series/"):
            keys += [(o["Key"], o["LastModified"]) for o in page.get("Contents") or []]
        fails = [(k, at) for k, at in keys if "AFt" in k]
        r.log("%d series files in the bank; %d name dealer fails" % (len(keys), len(fails)))
        for k, at in sorted(fails):
            try:
                doc = json.loads(gzip.decompress(s3.get_object(Bucket=BUCKET, Key=k)["Body"].read()))
                m = doc.get("mnemonic")
                body = (doc.get("payload") or {}).get(m) or {}
                ts = body.get("timeseries") or {}
                rows = [x for part in ts.values() if isinstance(part, list) for x in part if isinstance(x, list) and len(x) >= 2]
                meta = body.get("metadata") or {}
                desc = meta.get("description") or {}
                unit = meta.get("unit") or {}
                sched = meta.get("schedule") or {}
                r.log("  %-26s %s | %s | unit %s x%s | %s | written %s" % (
                    m, span(rows), clean(desc.get("name") or desc.get("description") or "")[:70], unit.get("name"), unit.get("magnitude"),
                    sched.get("observation_frequency"), str(at)[:10]))
                if m and m.endswith("AFtD_TOT-A"):
                    r.log("    metadata keys: %s; description keys: %s; aggregations: %s" % (sorted(meta), sorted(desc), sorted(ts)))
                    r.log("    notes: %s" % clean(desc.get("notes") or desc.get("description") or "")[:400])
            except Exception as e:  # noqa: BLE001
                r.log("  %s not read: %s" % (k.rsplit("/", 1)[-1], type(e).__name__))

        r.section("B. the New York Fed's dealer statistics service")
        code, _, raw = ask(PD + "list/seriesbreaks.json")
        breaks = []
        try:
            breaks = (json.loads(raw).get("pd") or {}).get("seriesbreaks") or []
        except Exception:  # noqa: BLE001
            pass
        r.log("series breaks: HTTP %s, %d" % (code, len(breaks)))
        for b in breaks:
            r.log("  %s" % clean(json.dumps(b))[:200])
        code, _, raw = ask(PD + "list/timeseries.json")
        cat = []
        try:
            cat = (json.loads(raw).get("pd") or {}).get("timeseries") or []
        except Exception:  # noqa: BLE001
            pass
        named = [c for c in cat if "FAIL" in str(c.get("description") or "").upper()]
        r.log("catalog: HTTP %s, %d series, %d name fails; catalog fields %s" % (code, len(cat), len(named), sorted(cat[0]) if cat else []))
        by_break = {}
        for c in named:
            by_break.setdefault(str(c.get("seriesbreak")), []).append(c)
        for b in sorted(by_break):
            r.log("  break %s: %d series" % (b, len(by_break[b])))
            for c in sorted(by_break[b], key=lambda c: str(c.get("keyid"))):
                r.log("    %-22s %s" % (c.get("keyid"), clean(c.get("description"))[:150]))
        ids = sorted({str(c.get("keyid")) for c in named})
        seen = {}
        for i in range(0, len(ids), 12):
            part = ids[i:i + 12]
            code, _, raw = ask(PD + "get/" + "_".join(part) + ".json", timeout=120)
            try:
                rows = (json.loads(raw).get("pd") or {}).get("timeseries") or []
            except Exception:  # noqa: BLE001
                rows = []
            r.log("  observations of %d series: HTTP %s, %d rows, %s B" % (len(part), code, len(rows), format(len(raw), ",")))
            for row in rows:
                v = row.get("value")
                try:
                    v = float(v)
                except (TypeError, ValueError):
                    v = None
                seen.setdefault(str(row.get("keyid")), []).append((row.get("asofdate"), v, row.get("value")))
        for k in ids:
            rows = seen.get(k) or []
            odd = sorted({str(x[2]) for x in rows if x[1] is None})[:4]
            r.log("    %-22s %s%s" % (k, span([(d, v) for d, v, _ in rows]), " | not numbers: %s (%d)" % (odd, sum(1 for x in rows if x[1] is None)) if odd else ""))

        r.section("C. the New York Fed's historical fails page (July 1990 - March 2004)")
        code, kind, raw = ask(OLD_PAGE)
        text = raw.decode("utf-8", "replace")
        r.log("HTTP %s, %s, %s B" % (code, kind, format(len(raw), ",")))
        links = sorted(set(re.findall(r'href="([^"]+\.(?:xls|xlsx|csv|txt|zip|pdf))"', text, re.I)))
        r.log("links to files: %s" % (links[:12] or "none"))
        trs = re.findall(r"<tr[^>]*>(.*?)</tr>", text, re.S | re.I)
        table = []
        for tr in trs:
            cells = [html.unescape(re.sub(r"<[^>]+>", " ", c)).strip() for c in re.findall(r"<t[dh][^>]*>(.*?)</t[dh]>", tr, re.S | re.I)]
            cells = [re.sub(r"\s+", " ", c) for c in cells]
            if any(cells):
                table.append(cells)
        r.log("table rows: %d; widths %s" % (len(table), sorted({len(t) for t in table})[:8]))
        for t in table[:8]:
            r.log("  head: %s" % clean(" | ".join(t))[:260])
        for t in table[-4:]:
            r.log("  tail: %s" % clean(" | ".join(t))[:260])
        if not table:
            body = re.sub(r"\s+", " ", html.unescape(re.sub(r"<(script|style)[^>]*>.*?</\1>", " ", text, flags=re.S | re.I)))
            body = re.sub(r"<[^>]+>", " ", body)
            r.log("  no table; text starts: %s" % clean(re.sub(r"\s+", " ", body))[:900])
        for link in links[:3]:
            url = link if link.startswith("http") else "https://www.newyorkfed.org" + (link if link.startswith("/") else "/markets/" + link)
            c2, k2, raw2 = ask(url)
            r.log("  %s: HTTP %s, %s, %s B, starts %s" % (clean(url)[:120], c2, k2, format(len(raw2), ","), raw2[:8].hex()))
            if raw2[:2] == b"PK":
                try:
                    import zipfile
                    r.log("    members: %s" % zipfile.ZipFile(io.BytesIO(raw2)).namelist()[:12])
                except Exception as e:  # noqa: BLE001
                    r.log("    not opened: %s" % type(e).__name__)
            elif raw2[:4] != bytes.fromhex("d0cf11e0") and raw2:
                for line in raw2.decode("utf-8", "replace").splitlines()[:8]:
                    r.log("    %s" % clean(line)[:240])
        for mod in ("xlrd", "openpyxl", "pandas"):
            try:
                __import__(mod)
                r.log("  runner has %s" % mod)
            except Exception:  # noqa: BLE001
                r.log("  runner has no %s" % mod)

        r.section("D. what is already published")
        try:
            doc = json.loads(s3.get_object(Bucket=BUCKET, Key="data/settlement-fails.json")["Body"].read())
            r.log("data/settlement-fails.json: keys %s" % sorted(doc)[:40])
            for k in ("contract", "generated_at", "as_of", "method", "status"):
                if k in doc:
                    r.log("  %s: %s" % (k, clean(json.dumps(doc[k]))[:200]))
            for k, v in doc.items():
                if isinstance(v, list) and v and isinstance(v[0], dict):
                    r.log("  %s: %d rows, fields %s, first %s, last %s" % (k, len(v), sorted(v[0])[:14], clean(json.dumps(v[0]))[:160], clean(json.dumps(v[-1]))[:160]))
                elif isinstance(v, dict):
                    r.log("  %s: {%s}" % (k, ", ".join(sorted(v)[:16])))
        except Exception as e:  # noqa: BLE001
            r.log("data/settlement-fails.json not read: %s" % type(e).__name__)
        n = 0
        for page in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix="data/fails-research/", PaginationConfig={"MaxItems": 3000}):
            n += len(page.get("Contents") or [])
        r.log("data/fails-research/: %d objects" % n)
        for sid in ("NYPD-PD_AFtD_T-A", "NYPD-PD_AFtR_T-A", "NYPD-PD_AFtD_TOT-A", "NYPD-PD_AFtD_AG_MBS-A", "DTCC-TREASURY-FAILS"):
            try:
                h = json.loads(s3.get_object(Bucket=BUCKET, Key="data/repo-history/%s.json" % sid)["Body"].read())
                rows = h.get("history") or h.get("rows") or h.get("observations") or (h if isinstance(h, list) else [])
                pairs = [(x[0], x[1]) if isinstance(x, list) else (x.get("date") or x.get("d"), x.get("value") if "value" in x else x.get("v")) for x in rows]
                r.log("  repo board history %-24s %s | keys %s" % (sid, span(pairs), sorted(h)[:10] if isinstance(h, dict) else "list"))
            except Exception as e:  # noqa: BLE001
                r.log("  repo board history %s not read: %s" % (sid, type(e).__name__))
        r.kv(ofr_fails_series=len(fails), nyfed_fails_series=len(named), nyfed_breaks=len(breaks), old_page_rows=len(table))


if __name__ == "__main__":
    main()
