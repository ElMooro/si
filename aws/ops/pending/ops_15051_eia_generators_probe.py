"""Read-only probe for build 10 (US power plant map): EIA API v2 electricity/operating-generator-capacity (EIA-860M): newest month,
data columns (latitude, longitude, capacity), statuses, first month, rows a month. The key is read from SSM and never printed."""
from pathlib import Path
import json
import sys
import urllib.parse
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
from ops_report import report  # noqa: E402

BASE = "https://api.eia.gov/v2/electricity/operating-generator-capacity"


def get(url):
    req = urllib.request.Request(url, headers={"User-Agent": "JustHodl Research"})
    with urllib.request.urlopen(req, timeout=60) as r:
        return json.loads(r.read())


with report("ops_15051_eia_generators_probe") as r:
    import boto3
    key = boto3.client("ssm", region_name="us-east-1").get_parameter(Name="/justhodl/eia/api-key", WithDecryption=True)["Parameter"]["Value"]
    meta = get(BASE + "?" + urllib.parse.urlencode({"api_key": key}))["response"]
    r.log("meta: start %s end %s freq %s" % (meta.get("startPeriod"), meta.get("endPeriod"), [f.get("id") for f in meta.get("frequency") or []]))
    r.log("data columns: %s" % list((meta.get("data") or {}).keys()))
    r.log("facets: %s" % [f.get("id") for f in meta.get("facets") or []])
    st = get(BASE + "/facet/status?" + urllib.parse.urlencode({"api_key": key}))["response"]
    r.log("statuses: %s" % [(f.get("id"), f.get("name")) for f in st.get("facets") or []])
    end = meta.get("endPeriod")
    q = [("api_key", key), ("frequency", "monthly"), ("start", end), ("end", end), ("length", 5), ("offset", 0)]
    for c in (meta.get("data") or {}):
        q.append(("data[]", c))
    d = get(BASE + "/data/?" + urllib.parse.urlencode(q))["response"]
    r.log("rows in %s: %s" % (end, d.get("total")))
    for row in (d.get("data") or [])[:5]:
        r.log("row: %s" % row)
    for per in ("2008-01", "2010-12", "2015-12"):
        d = get(BASE + "/data/?" + urllib.parse.urlencode([("api_key", key), ("frequency", "monthly"), ("start", per), ("end", per), ("length", 1)]))["response"]
        r.log("rows in %s: %s" % (per, d.get("total")))
    if not end:
        r.fail("no newest month")
        sys.exit(1)
    r.ok("probe done")
