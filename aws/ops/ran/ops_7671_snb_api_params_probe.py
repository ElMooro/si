#!/usr/bin/env python3
"""ops 7671 - READ-ONLY probe: how the Swiss National Bank portal's own JSON calls are made, so every cube can be listed.

ops 7667 found the paths the portal's script calls (json/structure/getNavigationTree, json/topic/getTopicsWithRootSubTopics,
json/table/getCubeInfo, ...) but not their parameters.  This op prints the script text around each call and tries likely
parameter forms.  It writes nothing.
"""
from pathlib import Path
import json
import re
import sys
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7671_snb_api_params_probe"
UA = {"User-Agent": "JustHodl-ops/1.0 (research; personal use)", "Accept": "application/json, text/plain, */*"}
BASE = "https://data.snb.ch"
CALLS = ("getNavigationTree", "getTopicsWithRootSubTopics", "getCubeInfo", "getCubeSpecification", "getFacetTree", "getSearchResult",
         "getTimeseriesMetadata", "getTopic", "getTableInfo", "json/file/cube", "getSubTopics", "getCubeIdsFor", "getTables")


def get(url, timeout=40, data=None, ctype=None):
    try:
        h = dict(UA)
        if ctype:
            h["Content-Type"] = ctype
        with urllib.request.urlopen(urllib.request.Request(url, headers=h, data=data), timeout=timeout) as r:
            return r.status, r.read()
    except urllib.error.HTTPError as e:
        return e.code, e.read()[:300]
    except Exception as e:  # noqa: BLE001
        return 0, str(e).encode()[:300]


def main():
    from ops_report import report
    with report(NAME) as r:
        r.heading("ops 7671 - SNB portal JSON parameters (read-only)")
        st, b = get(BASE + "/en")
        html = b.decode("utf-8", "replace")
        scripts = re.findall(r'src="([^"]+\.js)"', html)
        text = ""
        for s in scripts:
            st, js = get(BASE + "/" + s.lstrip("/"), timeout=60)
            text += js.decode("utf-8", "replace")
        r.log("scripts %s, %d chars" % (scripts, len(text)))
        for c in CALLS:
            hits = [m.start() for m in re.finditer(re.escape(c), text)][:3]
            for h in hits:
                r.log("[%s @%d] %s" % (c, h, text[max(0, h - 500):h + 500].replace("\n", " ")))
        base_hits = [m.start() for m in re.finditer(r"json/", text)][:2]
        for h in base_hits:
            r.log("[json/ base @%d] %s" % (h, text[max(0, h - 400):h + 200].replace("\n", " ")))
        tries = ["/json/structure/getNavigationTree", "/json/structure/getNavigationTree?lang=en", "/json/structure/getNavigationTree/en",
                 "/en/json/structure/getNavigationTree", "/json/topic/getTopicsWithRootSubTopics?lang=en", "/en/json/topic/getTopicsWithRootSubTopics",
                 "/json/table/getCubeInfo?cubeId=snbbipo&lang=en", "/en/json/table/getCubeInfo?cubeId=snbbipo", "/json/table/getCubeInfo?cubeId=snbbipo",
                 "/json/search/getSearchResult?q=interest&lang=en", "/json/list/getTimeseriesMetadata?cubeId=snbbipo&lang=en",
                 "/api/cube/snbbipo/dimensions/en", "/api/cube/snbbipo/metadata/en", "/en/topics"]
        for p in tries:
            st, b = get(BASE + p)
            t = b[:500].decode("utf-8", "replace").replace("\n", " ")
            ids = sorted(set(re.findall(r'"(?:cubeId|cube|id)"\s*:\s*"([a-z][a-z0-9@_]{3,30})"', b.decode("utf-8", "replace"))))
            r.log("GET %s -> %s %d bytes; ids %d %s; head %s" % (p, st, len(b), len(ids), ids[:80], t))
        for p, body in (("/json/structure/getNavigationTree", {"lang": "en"}), ("/json/topic/getTopicsWithRootSubTopics", {"lang": "en"}),
                        ("/json/table/getCubeInfo", {"cubeId": "snbbipo", "lang": "en"})):
            st, b = get(BASE + p, data=json.dumps(body).encode(), ctype="application/json")
            r.log("POST %s %s -> %s %d bytes: %s" % (p, body, st, len(b), b[:400].decode("utf-8", "replace").replace("\n", " ")))


if __name__ == "__main__":
    main()
