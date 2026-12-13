#!/usr/bin/env python3
"""ops 7690 - READ-ONLY probe: how the SNB data portal serves its data warehouse cubes.

ops 7673: justhodl-snb listed 1,150 cube ids (912 from the data warehouse topics) but every warehouse id answered HTTP 400
on /api/warehouse/cube/<id>/dimensions/en. This probe tries the other shapes the portal may use for warehouse cubes and
reads the portal's script for the paths it builds. Writes nothing.
"""
from pathlib import Path
import json
import re
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7690_snb_warehouse_probe"
BASE = "https://data.snb.ch"
UA = {"User-Agent": "JustHodl-SNB/1.0 (personal research; non-commercial)", "Accept": "application/json, text/plain, */*"}
WH = ["BSTA@SNB.AUR_U.ODF", "BIZ@SNB.DDUM.FXD.FET.SPT", "BSTA@SNB.MONA_U.BIL.AKT.TOT", "BSTA@SNB.JAHR_K.BIL.AKT.TOT"]


def get(path, n=1500):
    t = time.time()
    try:
        with urllib.request.urlopen(urllib.request.Request(BASE + path, headers=UA), timeout=60) as r:
            b = r.read()
            return r.status, b, time.time() - t
    except urllib.error.HTTPError as e:
        return e.code, e.read()[:n], time.time() - t
    except Exception as e:  # noqa: BLE001
        return None, str(e)[:200].encode(), time.time() - t


def main():
    from ops_report import report
    with report(NAME) as r:
        r.heading("ops 7690 - SNB warehouse cube endpoints")
        st, b, _ = get("/json/application/properties")
        pvt = (json.loads(b).get("pageViewTime") if st == 200 else None) or ""
        r.log("pageViewTime %s" % pvt)
        st, b, _ = get("/en/")
        html = b.decode("utf-8", "replace")
        scripts = re.findall(r'src="([^"]+\.js)"', html)
        r.log("scripts %s" % scripts)
        for s in scripts:
            st, b, _ = get("/" + s.lstrip("/"))
            js = b.decode("utf-8", "replace")
            hits = sorted(set(re.findall(r'["\'`]((?:api|json)/[A-Za-z0-9_/\-\.${}]+)', js)))
            r.log("%s: %d bytes, paths %s" % (s, len(js), hits[:120]))
            for m in re.finditer(r"warehouse", js):
                r.log("  ...%s..." % js[max(0, m.start() - 160): m.start() + 160].replace("\n", " "))
                if m.start() > 0 and len([1 for _ in re.finditer("warehouse", js[:m.start()])]) > 25:
                    break
        # walk one warehouse topic tree to see which nodes are cubes
        q = urllib.parse.urlencode({"lang": "en", "cache": "true", "isWarehouse": "true", "topicId": "BSTA", "pageViewTime": pvt})
        st, b, _ = get("/json/structure/getNavigationTree?" + q, 400000)
        r.log("tree BSTA: %s %d bytes; head %s" % (st, len(b), b[:1500].decode("utf-8", "replace")))
        for cid in WH:
            r.section(cid)
            qc = urllib.parse.quote(cid, safe="")
            for path in ["/api/warehouse/cube/%s/dimensions/en" % cid, "/api/warehouse/cube/%s/dimensions/en" % qc,
                         "/api/warehouse/cube/%s/lastUpdate" % cid, "/api/warehouse/cube/%s/data/json/en" % cid,
                         "/api/warehouse/cube/%s/data/csv/en" % cid, "/api/cube/%s/dimensions/en" % cid,
                         "/json/table/getCubeInfo?" + urllib.parse.urlencode({"lang": "en", "isWarehouse": "true", "cubeId": cid, "pageViewTime": pvt}),
                         "/json/table/getTableData?" + urllib.parse.urlencode({"lang": "en", "isWarehouse": "true", "cubeId": cid, "pageViewTime": pvt}),
                         "/json/chart/getChartData?" + urllib.parse.urlencode({"lang": "en", "isWarehouse": "true", "cubeId": cid, "pageViewTime": pvt})]:
                st, b, sec = get(path)
                r.log("%s -> %s %d bytes %.1fs: %s" % (path[:150], st, len(b), sec, b[:400].decode("utf-8", "replace").replace("\n", " ")))
                time.sleep(0.7)
    return 0


if __name__ == "__main__":
    sys.exit(main())
