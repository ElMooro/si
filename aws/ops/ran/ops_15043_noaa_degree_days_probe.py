"""Read-only probe for build 9 (weather desk): NOAA Climate Prediction Center population- and gas-weighted degree days (years
available, file layout, regions). Changes nothing."""
from pathlib import Path
import re
import sys
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

UA = {"User-Agent": "JustHodl-WeatherBook/1.0"}
BASE = "https://ftp.cpc.ncep.noaa.gov/htdocs/degree_days/weighted/"


def get(url):
    with urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=60) as r:
        return r.read().decode("utf-8", "replace")


with report("ops_15043_noaa_degree_days_probe") as r:
    bad = 0
    for u in (BASE, BASE + "daily_data/", BASE + "daily_data/2026/", BASE + "daily_data/1996/", BASE + "daily_data/1981/"):
        try:
            links = re.findall(r'href="([^"?]+)"', get(u))
            r.log("OK %s links %d: %s" % (u, len(links), links[:40]))
        except Exception as e:  # noqa: BLE001
            bad += 1
            r.log("NO %s %s" % (u, repr(e)[:150]))
    for f in ("daily_data/2026/Population.Heating.txt", "daily_data/2026/Gas.Heating.txt", "daily_data/2026/Population.Cooling.txt", "daily_data/1996/Population.Heating.txt"):
        try:
            lines = get(BASE + f).splitlines()
            r.log("OK %s lines %d" % (f, len(lines)))
            for l in lines[:5]:
                r.log("   | " + l[:300])
            r.log("   regions: " + str([l.split("|")[0].strip() for l in lines if "|" in l][:20]))
        except Exception as e:  # noqa: BLE001
            r.log("NO %s %s" % (f, repr(e)[:150]))
    if bad >= 5:
        r.fail("nothing answered")
        sys.exit(1)
    r.ok("probe done")
