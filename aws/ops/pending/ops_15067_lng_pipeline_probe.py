"""Read-only probe for gas on the energy map: EIA's liquefaction capacity file, the state-to-state pipeline capacity file and
LNG exports by terminal in EIA's open data service. Writes nothing."""
from pathlib import Path
import io
import json
import re
import sys
import urllib.parse
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-energy-map" / "source"))
from ops_report import report  # noqa: E402
import em_xl  # noqa: E402


def get(url, n=40_000_000):
    with urllib.request.urlopen(urllib.request.Request(url), timeout=90) as r:
        return r.read(n)


def key():
    import boto3
    return boto3.client("ssm", region_name="us-east-1").get_parameter(Name="/justhodl/eia/api-key", WithDecryption=True)["Parameter"]["Value"]


with report("ops_15067_lng_pipeline_probe") as r:
    good = 0
    for page in ("https://www.eia.gov/naturalgas/data.php", "https://www.eia.gov/naturalgas/pipelines/EIA-NaturalGasPipelineProjects.php", "https://www.eia.gov/naturalgas/ngqs/"):
        try:
            t = get(page).decode("utf-8", "replace")
            links = sorted(set(l for l in re.findall(r'href="([^"]+\.(?:xlsx?|csv|zip))"', t, re.I)))
            r.log("%s: %d links %s" % (page, len(links), [l for l in links if re.search(r"liquef|lng|state|pipeline|capacity|project", l, re.I)][:40]))
            good += 1
        except Exception as e:  # noqa: BLE001
            r.log("%s: %s" % (page, str(e)[:150]))
    for url in ("https://www.eia.gov/naturalgas/U.S.liquefactioncapacity.xlsx", "https://www.eia.gov/naturalgas/pipelines/EIA-StatetoStateCapacity.xlsx",
                "https://www.eia.gov/naturalgas/pipelines/EIA-NaturalGasPipelineProjects.xlsx"):
        try:
            b = get(url)
            rows = em_xl.first_sheet(b)
            r.log("%s: %d bytes, %d rows: %s" % (url, len(b), len(rows), [[str(x)[:28] for x in (row or [])[:12]] for row in rows[:8]]))
            good += 1
        except Exception as e:  # noqa: BLE001
            r.log("%s: %s" % (url, str(e)[:150]))
    try:
        k = key()
        for route in ("natural-gas/move/poe2", "natural-gas/move/expc"):
            m = json.loads(get("https://api.eia.gov/v2/%s?%s" % (route, urllib.parse.urlencode({"api_key": k}))))["response"]
            r.log("%s: %s to %s, facets %s" % (route, m.get("startPeriod"), m.get("endPeriod"), [f.get("id") for f in m.get("facets", [])]))
            q = [("api_key", k), ("frequency", "monthly"), ("data[]", "value"), ("start", "2026-06"), ("length", 40), ("sort[0][column]", "period"), ("sort[0][direction]", "desc")]
            d = json.loads(get("https://api.eia.gov/v2/%s/data/?%s" % (route, urllib.parse.urlencode(q))))["response"]
            r.log("%s rows: %s" % (route, json.dumps(d.get("data", [])[:12])[:2500]))
        good += 1
    except Exception as e:  # noqa: BLE001
        r.log("EIA API: %s" % str(e)[:200])
    if not good:
        r.fail("nothing answered")
        sys.exit(1)
    r.ok("probe done")
