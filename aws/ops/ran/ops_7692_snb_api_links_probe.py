#!/usr/bin/env python3
"""ops 7692 - READ-ONLY probe: the SNB portal's own API links for warehouse cubes (ops 7690 follow-up).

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
NAME = "ops_7692_snb_api_links_probe"
BASE = "https://data.snb.ch"
UA = {"User-Agent": "JustHodl-SNB/1.0 (personal research; non-commercial)", "Accept": "application/json, text/plain, */*"}
WH = ["BSTA@SNB.AUR_U.ODF.ZIN", "BIZ@SNB.DDUM.FXD.FET.SPT", "BSTA@SNB.MONA_U.BIL.AKT.TOT", "snbbipo"]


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
        r.heading("ops 7692 - SNB API links for warehouse cubes")
        st, b, _ = get("/json/application/properties")
        pvt = (json.loads(b).get("pageViewTime") if st == 200 else None) or ""
        r.log("pageViewTime %s" % pvt)
        for cid in WH:
            r.section(cid)
            qc = urllib.parse.quote(cid, safe="")
            dot = cid.replace("@", ".")
            wh = "false" if "@" not in cid else "true"
            for path in ["/json/table/getApiLinks?" + urllib.parse.urlencode({"lang": "en", "isWarehouse": wh, "cubeId": cid, "pageViewTime": pvt}),
                         "/json/table/getCubeSpecification?" + urllib.parse.urlencode({"lang": "en", "isWarehouse": wh, "cubeId": cid, "pageViewTime": pvt}),
                         "/json/table/getTimeseriesHeader?" + urllib.parse.urlencode({"lang": "en", "isWarehouse": wh, "cubeId": cid, "pageViewTime": pvt}),
                         "/api/warehouse/cube/%s/data/json/en" % dot, "/api/warehouse/cube/%s/dimensions/en" % dot,
                         "/api/warehouse/cube/%s/data/json/en" % cid.split("@", 1)[-1]]:
                st, b, sec = get(path)
                r.log("%s -> %s %d bytes %.1fs: %s" % (path[:150], st, len(b), sec, b[:1500].decode("utf-8", "replace").replace("\n", " ")))
                time.sleep(0.7)
    return 0


if __name__ == "__main__":
    sys.exit(main())
