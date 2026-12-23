"""Read-only: why justhodl-futures-curves gets HTTP 403 from the EIA API (round 1 of the Bloomberg ask, 2026-12-23). Lists the
environment variable NAMES of justhodl-futures-curves and justhodl-real-economy-collector (never values), then asks the EIA API
for one daily futures series with the collector's key from this runner and prints only the status and the error text. No key printed."""
from pathlib import Path
import json
import sys
import urllib.error
import urllib.parse
import urllib.request

import boto3

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

NAME = "ops_15021_eia_daily_futures_probe"

with report(NAME) as r:
    lam = boto3.client("lambda", region_name="us-east-1")
    envs = {}
    for fn in ("justhodl-futures-curves", "justhodl-real-economy-collector", "justhodl-eia-bank"):
        e = (lam.get_function_configuration(FunctionName=fn).get("Environment") or {}).get("Variables") or {}
        envs[fn] = e
        r.log("%s env names: %s; EIA_API_KEY set: %s, length %d" % (fn, sorted(e), bool(e.get("EIA_API_KEY")), len(e.get("EIA_API_KEY") or "")))
    key = envs["justhodl-real-economy-collector"].get("EIA_API_KEY") or envs["justhodl-eia-bank"].get("EIA_API_KEY")
    same = key and envs["justhodl-futures-curves"].get("EIA_API_KEY") == key
    r.log("futures-curves has the same key as the collector: %s" % same)
    ok = False
    for label, path, q in (("route daily", "petroleum/pri/fut/data/", [("frequency", "daily"), ("data[0]", "value"), ("facets[series][]", "RCLC1"), ("length", "3")]),
                           ("route weekly", "petroleum/pri/fut/data/", [("frequency", "weekly"), ("data[0]", "value"), ("facets[series][]", "RCLC1"), ("length", "3")]),
                           ("seriesid", "seriesid/PET.RCLC1.D", [("length", "3")])):
        url = "https://api.eia.gov/v2/" + path + "?" + urllib.parse.urlencode([("api_key", key)] + q)
        for ua in ("Mozilla/5.0 (JustHodl futures-curves)", None):
            try:
                req = urllib.request.Request(url, headers={"User-Agent": ua} if ua else {})
                with urllib.request.urlopen(req, timeout=30) as resp:
                    d = json.loads(resp.read())
                rows = ((d.get("response") or {}).get("data")) or []
                r.log("%s ua=%s: 200, %d rows, sample %s" % (label, bool(ua), len(rows), json.dumps(rows[:1])[:300]))
                ok = ok or bool(rows)
            except urllib.error.HTTPError as e:
                r.log("%s ua=%s: HTTP %s %s" % (label, bool(ua), e.code, e.read()[:300].decode("utf-8", "replace").replace(key or "#", "<key>")))
    if not ok:
        r.fail("no EIA call answered with rows")
        sys.exit(1)
    r.ok("probe done")
