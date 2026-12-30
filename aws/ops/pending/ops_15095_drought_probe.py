"""Read only: can the US Drought Monitor's free data services feed a drought book (the missing part of WETR on the checklist)?
Asks the national, one state's and the DSCI series, and reads the Drought Monitor's own page on using its data."""
from pathlib import Path
import json
import re
import sys
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

API = "https://usdmdataservices.unl.edu/api/"
UA = {"User-Agent": "Mozilla/5.0 (research)", "Accept": "application/json"}


def get(url, accept="application/json", n=900):
    req = urllib.request.Request(url, headers={"User-Agent": UA["User-Agent"], "Accept": accept})
    with urllib.request.urlopen(req, timeout=60) as r:
        return r.status, r.headers.get("Content-Type"), r.read()


with report("ops_15095_drought_probe") as r:
    tests = [
        ("national pct 2000", API + "USStatistics/GetDroughtSeverityStatisticsByAreaPercent?aoi=us&startdate=1/1/2000&enddate=3/1/2000&statisticsType=1"),
        ("national pct latest", API + "USStatistics/GetDroughtSeverityStatisticsByAreaPercent?aoi=us&startdate=12/1/2026&enddate=12/30/2026&statisticsType=1"),
        ("Iowa pct latest", API + "StateStatistics/GetDroughtSeverityStatisticsByAreaPercent?aoi=IA&startdate=12/1/2026&enddate=12/30/2026&statisticsType=1"),
        ("Iowa by number", API + "StateStatistics/GetDroughtSeverityStatisticsByAreaPercent?aoi=19&startdate=12/1/2026&enddate=12/30/2026&statisticsType=1"),
        ("national DSCI", API + "USStatistics/GetDSCI?aoi=us&startdate=12/1/2026&enddate=12/30/2026&statisticsType=1"),
        ("county Polk IA", API + "CountyStatistics/GetDroughtSeverityStatisticsByAreaPercent?aoi=19153&startdate=12/1/2026&enddate=12/30/2026&statisticsType=1"),
        ("all states one week", API + "StateStatistics/GetDroughtSeverityStatisticsByAreaPercent?aoi=all&startdate=12/20/2026&enddate=12/30/2026&statisticsType=1"),
    ]
    for name, url in tests:
        try:
            st, ct, b = get(url)
            txt = b.decode("utf-8", "replace")
            r.log("%s: HTTP %s %s %d bytes | %s" % (name, st, ct, len(b), txt[:400].replace("\n", " ")))
        except Exception as e:  # noqa: BLE001
            r.log("%s: %s %s" % (name, type(e).__name__, str(e)[:150]))
    for name, url in (("data page", "https://droughtmonitor.unl.edu/DmData/DataDownload.aspx"),
                      ("about page", "https://droughtmonitor.unl.edu/About/WhatistheUSDM.aspx"),
                      ("ag in drought", "https://droughtmonitor.unl.edu/DmData/TimeSeries.aspx"),
                      ("usda ag in drought", "https://www.usda.gov/sites/default/files/documents/ag-in-drought.pdf")):
        try:
            st, ct, b = get(url, "text/html")
            t = re.sub(r"<[^>]+>", " ", b.decode("utf-8", "replace"))
            t = re.sub(r"\s+", " ", t)
            for w in ("public domain", "copyright", "credit", "permission", "freely", "terms", "cite", "Agriculture in Drought", "corn", "web service"):
                for m in list(re.finditer(re.escape(w), t, re.I))[:2]:
                    r.log("  %s [%s]: ...%s..." % (name, w, t[max(0, m.start() - 160): m.end() + 160]))
            r.log("%s: HTTP %s %d bytes" % (name, st, len(b)))
        except Exception as e:  # noqa: BLE001
            r.log("%s: %s %s" % (name, type(e).__name__, str(e)[:150]))
    r.ok("drought probe read")
