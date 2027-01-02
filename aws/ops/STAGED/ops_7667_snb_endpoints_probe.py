#!/usr/bin/env python3
"""ops 7667 - READ-ONLY probe: where the Swiss National Bank's data portal lists its cubes.

ops 7666 found data.snb.ch/api/cube/<id>/data/json/en answers (rendoblid 5.6 MB, snbbipo) but the topic pages are drawn by
script, so no cube ids were in the HTML.  This op reads the portal's sitemap, its script bundles (the API paths they call)
and a few likely listing paths, and writes nothing.
"""
from pathlib import Path
import re
import sys
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7667_snb_endpoints_probe"
UA = {"User-Agent": "JustHodl-ops/1.0 (research; personal use)", "Accept": "*/*"}
BASE = "https://data.snb.ch"


def get(url, timeout=40):
    try:
        with urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=timeout) as r:
            return r.status, r.read()
    except urllib.error.HTTPError as e:
        return e.code, e.read()[:300]
    except Exception as e:  # noqa: BLE001
        return 0, str(e).encode()[:300]


def main():
    from ops_report import report
    with report(NAME) as r:
        r.heading("ops 7667 - SNB portal listing endpoints (read-only)")
        for p in ("/sitemap.xml", "/robots.txt", "/en/sitemap.xml"):
            st, b = get(BASE + p)
            t = b.decode("utf-8", "replace")
            cubes = sorted(set(re.findall(r"/cube/([A-Za-z0-9_@.-]+)", t)))
            r.log("%s -> %s %d bytes, cube ids %d %s; head %s" % (p, st, len(b), len(cubes), cubes[:300], t[:300].replace("\n", " ")))
        st, b = get(BASE + "/en")
        html = b.decode("utf-8", "replace")
        scripts = re.findall(r'src="([^"]+\.js)"', html)
        r.log("index scripts: %s" % scripts)
        paths, ids = set(), set()
        for s in scripts:
            st, js = get(BASE + "/" + s.lstrip("/"), timeout=60)
            t = js.decode("utf-8", "replace")
            for m in re.findall(r"""["'`](/?(?:api|json|rest)/[A-Za-z0-9_/{}$.\-]+)""", t):
                paths.add(m)
            for m in re.findall(r"""cube/([a-z][a-z0-9@_]{3,24})""", t):
                ids.add(m)
            r.log("script %s -> %s %d bytes" % (s, st, len(js)))
        r.log("API paths in scripts (%d): %s" % (len(paths), sorted(paths)[:200]))
        r.log("cube ids in scripts (%d): %s" % (len(ids), sorted(ids)[:200]))
        for p in ("/api/topics/en", "/api/topic/en", "/api/cubes", "/json/topics/en", "/api/search/en?q=interest", "/api/cube/snbbipo/lastUpdate",
                  "/api/warehouse/cube/BSTA@SNB.MONA_US.BIL.AKT.TOT/data/json/en", "/api/cube/devkum/data/json/en", "/api/cube/zimoma/data/json/en"):
            st, b = get(BASE + p)
            r.log("%s -> %s %d bytes: %s" % (p, st, len(b), b[:400].decode("utf-8", "replace").replace("\n", " ")))


if __name__ == "__main__":
    main()
