"""ops 7972 (second pass: which query shapes are throttled) - read-only: how often does the PortWatch ArcGIS org answer a query instead of its org-wide
"429 API calls quota exceeded" (6000 request units per minute)? Samples one tiny query on three layers every
~6 s for ~4 minutes, and looks for a cached Hub download of Daily_Ports_Data (no feature-service queries)."""
from pathlib import Path
import json
import sys
import time
import urllib.parse
import urllib.request
from datetime import datetime, timezone

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
BASE = "https://services9.arcgis.com/weJ1QsnbMYJlCHdG/arcgis/rest/services"
UA = {"User-Agent": "JustHodl/1.0 (ops@justhodl.ai)"}


def get(url, params=None, timeout=30, method="GET"):
    full = url + ("?" + urllib.parse.urlencode(params) if params else "")
    req = urllib.request.Request(full, headers=UA, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read() if method == "GET" else b""
            return resp.getcode(), dict(resp.headers), raw
    except urllib.error.HTTPError as e:
        return e.code, dict(e.headers or {}), e.read()[:2000]
    except Exception as e:  # noqa: BLE001
        return None, {}, ("%s: %s" % (type(e).__name__, e)).encode()


def main():
    from ops_report import report
    with report("ops_7972_portwatch_throttle_sample") as r:
        r.heading("ops 7972 - PortWatch throttle sample")
        r.section("service item ids")
        items = {}
        for svc in ("Daily_Ports_Data", "PortWatch_ports_database"):
            code, h, raw = get(BASE + "/%s/FeatureServer" % svc, {"f": "pjson"})
            try:
                j = json.loads(raw)
                items[svc] = j.get("serviceItemId")
                r.log("%s http=%s serviceItemId=%s" % (svc, code, j.get("serviceItemId")))
            except Exception:  # noqa: BLE001
                r.log("%s http=%s %s" % (svc, code, raw[:200]))

        r.section("Hub cached download of Daily_Ports_Data")
        iid = items.get("Daily_Ports_Data")
        if iid:
            for url in ("https://hub.arcgis.com/api/download/v1/items/%s/csv?redirect=false&layers=0" % iid,
                        "https://www.arcgis.com/sharing/rest/content/items/%s?f=json" % iid):
                code, h, raw = get(url)
                r.log("%s -> http=%s %s" % (url[:110], code, raw[:700].decode("utf-8", "replace")))
                if code == 200 and "download" in url:
                    try:
                        res = json.loads(raw).get("resultUrl")
                        if res:
                            c2, h2, _ = get(res, method="HEAD")
                            r.log("   result HEAD http=%s len=%s lastmod=%s type=%s" % (c2, h2.get("Content-Length"), h2.get("Last-Modified"), h2.get("Content-Type")))
                    except Exception as exc:  # noqa: BLE001
                        r.log("   parse: %s" % exc)

        r.section("throttle sample")
        D = BASE + "/Daily_Ports_Data/FeatureServer/0/query"
        probes = {
            "engine_probe": (D, {"where": "1=1", "outFields": "*", "resultRecordCount": 1, "f": "pjson"}),
            "latest_ordered": (D, {"where": "1=1", "outFields": "*", "orderByFields": "date DESC", "resultRecordCount": 1, "returnGeometry": "false", "f": "pjson"}),
            "count": (D, {"where": "1=1", "returnCountOnly": "true", "f": "pjson"}),
            "one_field": (D, {"where": "1=1", "outFields": "portid", "resultRecordCount": 1, "f": "pjson"}),
            "catalog_ids": (BASE + "/PortWatch_ports_database/FeatureServer/0/query", {"where": "1=1", "returnIdsOnly": "true", "f": "pjson"}),
        }
        tally = {k: [0, 0] for k in probes}
        t_end = time.time() + 150
        while time.time() < t_end:
            line = []
            for k, (u, p) in probes.items():
                code, h, raw = get(u, p, timeout=20)
                txt = raw.decode("utf-8", "replace")
                ok = code == 200 and '"error"' not in txt
                tally[k][0 if ok else 1] += 1
                units = ""
                if "request units" in txt:
                    try:
                        units = txt.split("exceeded (")[1].split(" ")[0]
                    except Exception:  # noqa: BLE001
                        units = "?"
                line.append("%s=%s%s" % (k, "OK" if ok else "429", "(" + units + ")" if units else ""))
            r.log(datetime.now(timezone.utc).strftime("%H:%M:%S") + " " + " ".join(line))
            time.sleep(6)
        r.log("tally ok/throttled: %s" % json.dumps(tally))
        r.ok("done")


if __name__ == "__main__":
    main()
