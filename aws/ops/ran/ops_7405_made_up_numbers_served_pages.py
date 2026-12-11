#!/usr/bin/env python3
"""ops 7405 - read-only: what justhodl.ai actually serves for the four fixed pages (markers + cache headers), to explain
why the 7404 browser check saw the old sentiment page. GET only."""
from pathlib import Path
import sys
import urllib.request
import urllib.error

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report

MARKERS = {
    "sentiment.html": ["SEARCH FEAR INDEX", "data/google-trends.json", "ohmu2l54", "CRYPTO TRENDS", "/agent/trends"],
    "ofr.html": ["No model feeds this section", "generateMockHistoricalData", "jhNoModel"],
    "treasury-auctions.html": ["ops 7401", "fillMissingInstruments"],
    "archive/macroeconomic-platform.html": ["No model feeds this section", "generateRandomWalk", "/series?id=fred:"],
}


def get(url):
    req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0 JustHodl-Ops/1.0", "Cache-Control": "no-cache"})
    try:
        with urllib.request.urlopen(req, timeout=30) as r:
            return r.status, dict(r.headers), r.read().decode("utf-8", "replace")
    except urllib.error.HTTPError as e:
        return e.code, dict(e.headers), (e.read() or b"").decode("utf-8", "replace")


with report("ops_7405_made_up_numbers_served_pages") as r:
    r.heading("7405 - what the site serves for the made-up-numbers pages")
    for name, marks in MARKERS.items():
        for base in ("https://justhodl.ai/", "https://www.justhodl.ai/", "https://elmooro.github.io/si/"):
            for q in ("", "?nocache=7405"):
                code, h, body = get(base + name + q)
                keep = {k: v for k, v in h.items() if k.lower() in ("cf-cache-status", "age", "last-modified", "server", "x-github-request-id", "etag", "cache-control", "x-served-by", "location")}
                r.log("%s%s%s -> %s len=%d %s" % (base, name, q, code, len(body), keep))
                r.log("    markers: %s" % {m: (m in body) for m in marks})
    r.ok("read only")
