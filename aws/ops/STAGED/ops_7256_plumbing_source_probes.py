#!/usr/bin/env python3
"""ops 7256 - read only, re-runnable: light probes of free official sources the system does not hold for plumbing stress.

One or two small requests to each source, under an honest client name; nothing is written to the bucket; no engine is
run. For each: does it answer, what shape is the data, how far back does it go.
"""
from datetime import datetime, timezone
from pathlib import Path
import gzip
import json
import re
import sys
import urllib.parse
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7256_plumbing_source_probes"
BUCKET = "justhodl-dashboard-live"
UA = {"User-Agent": "JustHodl-ops/1.0 (plumbing data study; https://justhodl.ai)", "Accept": "*/*"}


def clean(text):
    text = str(text)
    text = re.sub(r"[\w.+-]+\x40[\w-]+\.[\w.-]+", "***", text)
    text = re.sub(r"\b[0-9A-Z]{9}\b(?=,)", "<id>", text)                      # a security identifier in a price file
    text = re.sub(r"\b[A-Za-z0-9_\-]{40,}\b", "<long token>", text)
    return text.replace("\r", "").strip()


def ask(url, data=None, limit=3_000_000, timeout=45):
    req = urllib.request.Request(url, data=data, headers=dict(UA, **({"Content-Type": "application/x-www-form-urlencoded"} if data else {})))
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        raw = resp.read(limit)
        if raw[:2] == b"\x1f\x8b":
            raw = gzip.decompress(raw)
        return resp.status, resp.headers.get("Content-Type", ""), raw


def links(html, pattern):
    out = []
    for h in re.findall(r'href="([^"]+)"', html):
        if re.search(pattern, h, re.I) and h not in out:
            out.append(h)
    return out


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    with report(NAME) as r:
        r.heading("ops 7256 - probes of sources the system does not hold (read only)")

        def page(label, url, pattern, show=14):
            try:
                st, ct, raw = ask(url)
                html = raw.decode("utf-8", "replace")
                found = links(html, pattern)
                r.log("%s: HTTP %s, %s bytes; matching links %d: %s" % (label, st, format(len(raw), ","), len(found), clean(" | ".join(found[:show]))[:1500]))
                return html
            except Exception as e:  # noqa: BLE001
                r.log("%s: not read (%s %s)" % (label, type(e).__name__, clean(str(e))[:120]))
                return ""

        def text(label, url, head=14, tail=4, data=None):
            try:
                st, ct, raw = ask(url, data=data)
                body = raw.decode("utf-8", "replace")
                lines = [ln for ln in body.replace("\r", "").split("\n") if ln.strip()]
                r.log("%s: HTTP %s, %s, %s bytes, %d lines" % (label, st, ct[:40], format(len(raw), ","), len(lines)))
                for ln in lines[:head]:
                    r.log("    | " + clean(ln)[:190])
                if len(lines) > head + tail:
                    r.log("    | ...")
                for ln in lines[-tail:] if len(lines) > head else []:
                    r.log("    | " + clean(ln)[:190])
                return body
            except Exception as e:  # noqa: BLE001
                r.log("%s: not read (%s %s)" % (label, type(e).__name__, clean(str(e))[:120]))
                return ""

        r.section("1. New York Fed - reserve demand elasticity")
        html = page("the RDE page", "https://www.newyorkfed.org/research/reserve-demand-elasticity", r"\.(xlsx|xls|csv|json|zip)|medialibrary|Interactives|data")
        for m in sorted(set(re.findall(r'["\'](/[^"\']*(?:rde|elasticity)[^"\']*\.(?:xlsx|csv|json))["\']', html, re.I)))[:6]:
            r.log("    data file named in the page: %s" % m)
        for cand in ("https://www.newyorkfed.org/medialibrary/Research/Interactives/Data/elasticity/download-data",
                     "https://www.newyorkfed.org/medialibrary/media/research/data_indicators/rde-data.xlsx"):
            try:
                st, ct, raw = ask(cand, limit=400_000)
                r.log("    %s -> HTTP %s %s %s bytes, starts %s" % (cand, st, ct[:50], format(len(raw), ","), raw[:4]))
            except Exception as e:  # noqa: BLE001
                r.log("    %s -> %s %s" % (cand, type(e).__name__, clean(str(e))[:60]))

        r.section("2. Federal Reserve - daylight overdrafts")
        text("each two-week maintenance period", "https://www.federalreserve.gov/paymentsystems/files/psr_dlod.txt", head=16, tail=5)
        text("peak, quarterly", "https://www.federalreserve.gov/paymentsystems/files/psr_dlodpeakqtr.txt", head=10, tail=4)
        text("average, quarterly", "https://www.federalreserve.gov/paymentsystems/files/psr_dlodavgqtr.txt", head=6, tail=3)

        r.section("3. OFR - what its two public services list today")
        for label, url in (("short-term funding monitor", "https://data.financialresearch.gov/v1/metadata/mnemonics"),
                           ("hedge fund monitor", "https://data.financialresearch.gov/hf/v1/metadata/mnemonics")):
            try:
                st, ct, raw = ask(url, limit=8_000_000)
                doc = json.loads(raw)
                names = [d.get("mnemonic") if isinstance(d, dict) else d for d in doc]
                fam = {}
                for n in names:
                    fam[str(n).split("-")[0]] = fam.get(str(n).split("-")[0], 0) + 1
                r.log("%s: %d series; families %s" % (label, len(names), sorted(fam.items(), key=lambda kv: -kv[1])))
                odd = [n for n in names if str(n).split("-")[0] not in ("FNYR", "REPO", "NYPD", "MMF", "TYLD", "FPF", "TFF", "SCOOS", "FICC")]
                if odd:
                    r.log("    families the bank does not hold: %s" % odd[:40])
            except Exception as e:  # noqa: BLE001
                r.log("%s: not read (%s %s)" % (label, type(e).__name__, clean(str(e))[:100]))
        page("OFR bank systemic risk monitor", "https://www.financialresearch.gov/bank-systemic-risk-monitor/", r"\.(xlsx|xls|csv|json|zip)|data/|api")
        page("OFR financial stress index", "https://www.financialresearch.gov/financial-stress-index/", r"\.(xlsx|xls|csv|json|zip)")

        r.section("4. Treasury - end-of-day prices of every Treasury security (FedInvest)")
        for label, day in (("newest", (2026, 12, 4)), ("March 2020", (2020, 3, 18)), ("October 2008", (2008, 10, 10)), ("1996", (1996, 12, 31))):
            form = urllib.parse.urlencode({"priceDate.month": day[1], "priceDate.day": day[2], "priceDate.year": day[0], "submit": "CSV Format"}).encode()
            body = text("prices on %04d-%02d-%02d (%s)" % (day + (label,)), "https://www.treasurydirect.gov/GA-FI/FedInvest/selectSecurityPriceDate", head=3, tail=1, data=form)
            if body and "," in body:
                rows = [ln.split(",") for ln in body.replace("\r", "").split("\n") if ln.count(",") >= 6]
                kinds = {}
                for row in rows:
                    kinds[row[1].strip()] = kinds.get(row[1].strip(), 0) + 1
                r.log("    rows %d by kind %s" % (len(rows), sorted(kinds.items(), key=lambda kv: -kv[1])[:8]))

        r.section("5. Bank of Canada - overnight repo rate against its target")
        text("CORRA and the target, last days", "https://www.bankofcanada.ca/valet/observations/AVG.INTWO,V39079/json?recent=4", head=40, tail=0)
        text("the series' first days", "https://www.bankofcanada.ca/valet/observations/AVG.INTWO/json?start_date=1997-01-01&end_date=1997-12-31", head=8, tail=3)

        r.section("6. Cleveland Fed - systemic risk indicator")
        page("the indicator's page", "https://www.clevelandfed.org/indicators-and-data/systemic-risk-indicator", r"\.(xlsx|xls|csv|json|zip)|download|api")

        r.section("7. what the bucket holds for four things asked about")
        for prefix in ("data/fdic", "data/warm/fdic", "data/bank-fragility", "data/warm/boj-full/_state/", "data/warm/finra-full/src/", "data/warm/fiscaldata-full/src/"):
            try:
                rows = []
                for page_ in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=prefix, PaginationConfig={"MaxItems": 60}):
                    for o in page_.get("Contents") or []:
                        rows.append("%s %s %s" % (o["Key"][len(prefix):] or o["Key"], o["LastModified"].strftime("%m-%d"), format(o["Size"], ",")))
                r.log("%s (%d): %s" % (prefix, len(rows), clean("; ".join(rows[:44]))[:1900]))
            except Exception as e:  # noqa: BLE001
                r.log("%s not listed: %s" % (prefix, type(e).__name__))
        try:
            hits, seen = {}, 0
            for page_ in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix="data/warm/boj-full/_state/", PaginationConfig={"MaxItems": 40}):
                for o in page_.get("Contents") or []:
                    if o["Size"] > 12_000_000:
                        continue
                    raw = s3.get_object(Bucket=BUCKET, Key=o["Key"])["Body"].read()
                    if raw[:2] == b"\x1f\x8b":
                        raw = gzip.decompress(raw)
                    txt = raw.decode("utf-8", "replace")
                    seen += 1
                    for m in re.finditer(r'"([^"]{0,90}(?:[Ff]orward|FX [Ss]wap|[Ss]wap [Rr]ate|[Bb]asis)[^"]{0,90})"', txt):
                        hits[m.group(1)] = hits.get(m.group(1), 0) + 1
            r.log("the BoJ bank's state files (%d read): names with forward / swap / basis: %d" % (seen, len(hits)))
            for name in sorted(hits)[:30]:
                r.log("    " + clean(name)[:190])
        except Exception as e:  # noqa: BLE001
            r.log("the BoJ bank's state was not searched: %s" % type(e).__name__)
        for key in ("data/ici-flows.json", "data/treasury-noise.json", "data/fed-collateral.json", "data/warm/finra-full/manifest.json"):
            try:
                raw = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
                doc = json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
                flat = []
                for k, v in list(doc.items())[:22]:
                    flat.append("%s=%s" % (k, (str(v)[:60] if not isinstance(v, (dict, list)) else ("{%d}" % len(v) if isinstance(v, dict) else "[%d]" % len(v)))))
                r.log("%s: %s" % (key, clean("; ".join(flat))[:900]))
            except Exception as e:  # noqa: BLE001
                r.log("%s not read: %s" % (key, type(e).__name__))
        r.kv(at=datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"))


if __name__ == "__main__":
    main()
