"""Read only: which BEA GDP series (growth and contributions to growth) FRED carries, their titles, first and last quarter. Keys never printed."""
from pathlib import Path
import json
import sys
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
from ops_report import report  # noqa: E402

IDS = ("A191RL1Q225SBEA DPCERY2Q224SBEA DGDSRY2Q224SBEA DDURRY2Q224SBEA DNDGRY2Q224SBEA DSERRY2Q224SBEA A006RY2Q224SBEA A007RY2Q224SBEA A008RY2Q224SBEA "
       "A009RY2Q224SBEA Y033RY2Q224SBEA Y001RY2Q224SBEA A011RY2Q224SBEA A014RY2Q224SBEA A019RY2Q224SBEA A020RY2Q224SBEA A021RY2Q224SBEA A822RY2Q224SBEA "
       "A823RY2Q224SBEA A824RY2Q224SBEA A825RY2Q224SBEA A829RY2Q224SBEA A261RL1Q225SBEA LB0000031Q020SBEA A191RL1A225NBEA GDPNOW A191RO1Q156NBEA "
       "A190RL1Q225SBEA PB0000031Q225SBEA A712RL1Q225SBEA GDPC1 GDIC1 A353RL1Q225SBEA").split()

with report("ops_15126_gdp_parts_probe") as r:
    from managed_secret import managed_secret
    fk = managed_secret(("FRED_API_KEY", "FRED_KEY"), ("/justhodl/fred/api-key",)) or ""
    for f in IDS:
        try:
            with urllib.request.urlopen("https://api.stlouisfed.org/fred/series?series_id=%s&api_key=%s&file_type=json" % (f, fk), timeout=60) as rr:
                s = json.loads(rr.read())["seriess"][0]
            r.log("HAVE %s | %s | %s..%s | %s | %s" % (f, s["title"][:95], s["observation_start"], s["observation_end"], s["units_short"], s["frequency_short"]))
        except Exception as e:  # noqa: BLE001
            r.log("MISSING %s (%s)" % (f, type(e).__name__))
    r.ok("probe done")
