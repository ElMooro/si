#!/usr/bin/env python3
"""ops 7675 - READ-ONLY probe: the Swiss National Bank portal adds its own application properties to every JSON call.

ops 7671 showed the portal script builds each call as params = Se({lang, cache, ...}, properties) where properties come from
json/application/properties.  This op reads those properties, prints how Se and the properties object are built, and retries the
listing calls with them.  It writes nothing.
"""
from pathlib import Path
import json
import re
import sys
import urllib.error
import urllib.parse
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7675_snb_properties_probe"
UA = {"User-Agent": "JustHodl-ops/1.0 (research; personal use)", "Accept": "application/json, text/plain, */*"}
BASE = "https://data.snb.ch"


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


def cube_ids(b):
    t = b.decode("utf-8", "replace")
    return sorted(set(re.findall(r'"cubeId"\s*:\s*"([^"]{3,40})"', t)))


def main():
    from ops_report import report
    with report(NAME) as r:
        r.heading("ops 7675 - SNB portal properties and listing calls (read-only)")
        st, b = get(BASE + "/en")
        html = b.decode("utf-8", "replace")
        text = ""
        for s in re.findall(r'src="([^"]+\.js)"', html):
            st2, js = get(BASE + "/" + s.lstrip("/"), timeout=60)
            text += js.decode("utf-8", "replace")
        for pat in (r"function Se\(", r"[,;\s]Se=", r"fromPropertiesPO", r"class sg"):
            for m in list(re.finditer(pat, text))[:2]:
                r.log("[%s @%d] %s" % (pat, m.start(), text[max(0, m.start() - 300):m.start() + 700].replace("\n", " ")))
        props = {}
        for p in ("/json/application/properties", "/en/json/application/properties"):
            st, b = get(BASE + p)
            r.log("GET %s -> %s %d bytes: %s" % (p, st, len(b), b[:1500].decode("utf-8", "replace").replace("\n", " ")))
            if st == 200 and not props:
                try:
                    props = json.loads(b)
                except Exception:  # noqa: BLE001
                    pass
        flat = {k: v for k, v in props.items() if isinstance(v, (str, int, float, bool)) and v is not None}
        r.log("scalar properties: %s" % flat)
        sets = [
            ("pageViewTime only", {k: flat[k] for k in ("pageViewTime",) if k in flat}),
            ("all scalar properties", flat),
            ("pageViewTime+partVersionKey+stage blank", dict({k: flat[k] for k in ("pageViewTime",) if k in flat}, partVersionKey="", stage="")),
        ]
        for label, extra in sets:
            for path, base in (("/json/topic/getTopicsWithRootSubTopics", {"lang": "en", "cache": "true"}),
                               ("/json/structure/getNavigationTree", {"lang": "en", "cache": "true", "isWarehouse": "false", "topicId": "snb"}),
                               ("/json/table/getCubeInfo", {"lang": "en", "isWarehouse": "false", "cubeId": "snbbipo"})):
                q = dict(base)
                q.update({k: (str(v).lower() if isinstance(v, bool) else str(v)) for k, v in extra.items()})
                url = BASE + path + "?" + urllib.parse.urlencode(q)
                st, b = get(url)
                r.log("[%s] GET %s -> %s %d bytes; cubeIds %d %s; head %s" % (label, url[len(BASE):][:220], st, len(b), len(cube_ids(b)),
                      cube_ids(b)[:40], b[:600].decode("utf-8", "replace").replace("\n", " ")))
                if st == 200 and path.endswith("getTopicsWithRootSubTopics"):
                    try:
                        d = json.loads(b)
                        tops = d.get("publicationTopics") or []
                        wh = d.get("warehouseTopics") or []
                        r.log("topics: publication %d %s; warehouse %d %s" % (len(tops), [t.get("topicId") for t in tops][:40], len(wh),
                              [t.get("topicId") for t in wh][:40]))
                        for t in (tops + wh)[:3]:
                            r.log("topic sample %s" % json.dumps(t)[:1500])
                    except Exception as e:  # noqa: BLE001
                        r.log("parse topics failed %s" % e)


if __name__ == "__main__":
    main()
