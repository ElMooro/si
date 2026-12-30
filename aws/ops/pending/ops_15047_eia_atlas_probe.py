"""Read-only probe for build 10 (energy sites map): which EIA U.S. Energy Atlas layers answer from a runner, their sizes and fields,
and a public-domain US states outline. Writes nothing."""
from pathlib import Path
import json
import sys
import urllib.parse
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

UA = {"User-Agent": "JustHodl Research raafouis@gmail.com"}


def get(url, n=4_000_000):
    req = urllib.request.Request(url, headers=UA)
    with urllib.request.urlopen(req, timeout=40) as r:
        return r.status, r.read(n)


with report("ops_15047_eia_atlas_probe") as r:
    org = "https://services7.arcgis.com/FGr1D95XCGALKXqM/arcgis/rest/services"
    names = []
    try:
        st, b = get(org + "?f=json")
        d = json.loads(b)
        names = [s["name"] for s in d.get("services") or []]
        r.log("EIA org services: %d" % len(names))
        want = [n for n in names if any(k in n.lower() for k in ("power_plant", "powerplant", "refiner", "lng", "processing", "storage", "pipeline", "terminal", "crude", "coal_mine", "wind", "solar", "nuclear", "ethanol", "strategic"))]
        r.log("matching: %s" % want[:80])
    except Exception as e:  # noqa: BLE001
        r.warn("org list: %s" % e)
        want = []
    for n in want[:40]:
        url = "%s/%s/FeatureServer/0" % (org, n)
        try:
            st, b = get(url + "?f=json")
            meta = json.loads(b)
            st2, c = get(url + "/query?where=1%3D1&returnCountOnly=true&f=json")
            cnt = json.loads(c).get("count")
            flds = [f["name"] for f in meta.get("fields") or []]
            r.log("%s | %s | count %s | max %s | fields %s" % (n, meta.get("name"), cnt, meta.get("maxRecordCount"), flds[:40]))
        except Exception as e:  # noqa: BLE001
            r.log("%s: %s" % (n, str(e)[:120]))
    for q in ("power plants", "petroleum refineries", "liquefied natural gas", "natural gas processing plants", "underground natural gas storage"):
        try:
            st, b = get("https://atlas.eia.gov/api/search/v1/collections/dataset/items?" + urllib.parse.urlencode({"q": q, "limit": 5}))
            d = json.loads(b)
            for f in (d.get("features") or [])[:5]:
                p = f.get("properties") or {}
                r.log("hub '%s': %s | %s" % (q, p.get("title"), p.get("url")))
        except Exception as e:  # noqa: BLE001
            r.log("hub %s: %s" % (q, str(e)[:120]))
    for u in ("https://www2.census.gov/geo/tiger/GENZ2023/shp/cb_2023_us_state_20m.zip", "https://raw.githubusercontent.com/PublicaMundi/MappingAPI/master/data/geojson/us-states.json"):
        try:
            st, b = get(u, 3_000_000)
            r.log("%s -> %s, %d bytes" % (u, st, len(b)))
        except Exception as e:  # noqa: BLE001
            r.log("%s: %s" % (u, str(e)[:120]))
    for fid, url in (("MUB", "https://www.ishares.com/us/products/239766/x/1467271812596.ajax?fileType=csv&fileName=MUB_holdings&dataType=fund"),
                     ("MUB2", "https://www.ishares.com/us/products/239766/x/latest-holdings.csv")):
        try:
            st, b = get(url, 6_000_000)
            t = b.decode("utf-8", "replace").splitlines()
            r.log("%s -> %s, %d lines; head %s" % (fid, st, len(t), [x[:220] for x in t[:12]]))
        except Exception as e:  # noqa: BLE001
            r.log("%s: %s" % (fid, str(e)[:120]))
    if not names:
        r.fail("EIA org answered no services")
        sys.exit(1)
    r.ok("probe done")
