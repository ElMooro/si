"""ops 7972 (third pass: Hub CSV size and which query kinds are throttled) - read-only: how often does the PortWatch ArcGIS org answer a query instead of its org-wide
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

        r.section("Hub cached CSV of Daily_Ports_Data: size, range support, head and tail")
        csv_url = "https://hub.arcgis.com/api/v3/datasets/83b1bbc7b3354c5fb1f40673bb8f852e_0/downloads/data?format=csv&spatialRefId=4326&where=1%3D1"
        try:
            req = urllib.request.Request(csv_url, headers={**UA, "Range": "bytes=0-1999"})
            with urllib.request.urlopen(req, timeout=60) as resp:
                r.log("range head http=%s final_url=%s headers=%s" % (resp.getcode(), resp.geturl()[:160], {k: v for k, v in resp.headers.items() if k in ("Content-Length", "Content-Range", "Accept-Ranges", "Last-Modified", "Content-Type", "ETag")}))
                head = resp.read(2000).decode("utf-8", "replace")
                r.log("head: " + head[:1200].replace("\n", " | "))
                total = None
                cr = resp.headers.get("Content-Range") or ""
                if "/" in cr and cr.split("/")[-1].isdigit():
                    total = int(cr.split("/")[-1])
            if total:
                req = urllib.request.Request(csv_url, headers={**UA, "Range": "bytes=%d-%d" % (total - 3000, total - 1)})
                with urllib.request.urlopen(req, timeout=60) as resp:
                    tail = resp.read().decode("utf-8", "replace")
                    r.log("tail http=%s: %s" % (resp.getcode(), tail[-1500:].replace("\n", " | ")))
                r.log("total bytes=%d (%.1f MB)" % (total, total / 1e6))
        except Exception as exc:  # noqa: BLE001
            r.warn("hub csv: %s" % str(exc)[:300])

        r.section("throttle sample")
        D = BASE + "/Daily_Ports_Data/FeatureServer/0/query"
        probes = {
            "engine_probe": (D, {"where": "1=1", "outFields": "*", "resultRecordCount": 1, "f": "pjson"}),
            "ids_window": (D, {"where": "date >= timestamp '2026-12-01' AND date <= timestamp '2026-12-04'", "returnIdsOnly": "true", "f": "pjson"}),
            "stats": (D, {"where": "date >= timestamp '2026-12-01' AND date <= timestamp '2026-12-04'", "outStatistics": json.dumps([{"statisticType": "sum", "onStatisticField": "import", "outStatisticFieldName": "imp"}]), "f": "pjson"}),
            "catalog_rows": (BASE + "/PortWatch_ports_database/FeatureServer/0/query", {"where": "1=1", "outFields": "*", "resultRecordCount": 1, "f": "pjson"}),
        }
        tally = {k: [0, 0] for k in probes}
        t_end = time.time() + 70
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
