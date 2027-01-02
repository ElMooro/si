"""Read only, second drought look: the Drought Monitor's own Permission page (exact words), any agriculture-in-drought files it links,
and one state's whole history (size and first week)."""
from pathlib import Path
import re
import sys
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402


def get(url, accept="text/html"):
    req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0 (research)", "Accept": accept})
    with urllib.request.urlopen(req, timeout=90) as r:
        return r.status, r.read()


def text(b):
    t = re.sub(r"<script.*?</script>|<style.*?</style>", " ", b.decode("utf-8", "replace"), flags=re.S | re.I)
    return re.sub(r"\s+", " ", re.sub(r"<[^>]+>", " ", t))


with report("ops_15096_drought_terms") as r:
    for url in ("https://droughtmonitor.unl.edu/About/Permission.aspx", "https://droughtmonitor.unl.edu/About/AbouttheData.aspx"):
        try:
            st, b = get(url)
            t = text(b)
            i = t.find("Permission")
            j = max(t.find("Contact Us About the Data"), 0)
            body = t[j:j + 2500] if j else t[:2500]
            r.log("%s HTTP %s: %s" % (url, st, body))
        except Exception as e:  # noqa: BLE001
            r.log("%s: %s %s" % (url, type(e).__name__, str(e)[:120]))
    try:
        st, b = get("https://droughtmonitor.unl.edu/DmData/TimeSeries.aspx")
        links = sorted(set(re.findall(r'href="([^"]+)"', b.decode("utf-8", "replace"))))
        r.log("time series page links with ag/crop/csv: %s" % [x for x in links if re.search(r"ag|crop|csv|json|livestock|corn", x, re.I)][:40])
    except Exception as e:  # noqa: BLE001
        r.log("time series page: %s" % type(e).__name__)
    for url in ("https://droughtmonitor.unl.edu/Ag/AgInDrought.aspx", "https://www.drought.gov/sectors/agriculture",
                "https://droughtmonitor.unl.edu/Data/Timeseries.aspx"):
        try:
            st, b = get(url)
            t = text(b)
            m = re.search(r"(corn|soybean|wheat|cattle)[^.]{0,200}", t, re.I)
            links = sorted(set(re.findall(r'href="([^"]+(?:csv|xlsx|json|zip)[^"]*)"', b.decode("utf-8", "replace"), re.I)))
            r.log("%s HTTP %s | %s | files %s" % (url, st, m.group(0) if m else "-", links[:15]))
        except Exception as e:  # noqa: BLE001
            r.log("%s: %s %s" % (url, type(e).__name__, str(e)[:100]))
    try:
        st, b = get("https://usdmdataservices.unl.edu/api/StateStatistics/GetDroughtSeverityStatisticsByAreaPercent?aoi=19&startdate=1/1/2000&enddate=12/30/2026&statisticsType=1", "application/json")
        r.log("Iowa whole history: HTTP %s, %d bytes, weeks %d, first %s" % (st, len(b), b.count(b"mapDate"), b[-260:].decode()))
        st, b = get("https://usdmdataservices.unl.edu/api/StateStatistics/GetDroughtSeverityStatisticsByAreaPercent?aoi=19&startdate=1/1/2000&enddate=12/30/2026&statisticsType=2", "application/json")
        r.log("Iowa categorical: %s" % b[:300].decode())
    except Exception as e:  # noqa: BLE001
        r.log("state history: %s" % type(e).__name__)
    r.ok("drought terms read")
