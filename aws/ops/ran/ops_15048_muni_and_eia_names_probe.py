"""Read-only probe for builds 12 and 10: BlackRock's dated holdings of the iShares National Muni Bond fund (MUB, portfolio 239766)
by API, today and at past month ends, with its field list; and the names of every EIA energy atlas layer. Writes nothing."""
from pathlib import Path
import json
import sys
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

UA = {"User-Agent": "Mozilla/5.0 (JustHodl Research)"}
API = ("https://www.blackrock.com/varnish-api/blk-one01-product-data/product-data/api/v2/get-product-data?appType=PRODUCT_PAGE"
       "&appSubType=ISHARES&targetSite=us-ishares&locale=en_US&portfolioId=%d&userType=individual&component=holdings")


def get(url, n=30_000_000):
    req = urllib.request.Request(url, headers=UA)
    with urllib.request.urlopen(req, timeout=60) as r:
        return r.status, r.read(n)


with report("ops_15048_muni_and_eia_names_probe") as r:
    good = 0
    for day in (None, "20261130", "20201231", "20141231", "20081231", "20071231"):
        try:
            st, b = get(API % 239766 + ("&asOfDate=" + day if day else ""))
            p = json.loads(b)["componentsByNameMap"]["holdings"]["containersByNameMap"]["all"]["dataPointsByNameMap"]
            keys = sorted(p.keys())
            n = len((p.get("issueName") or {}).get("value") or [])
            r.log("MUB %s: %s bytes, %d rows, asOf %s" % (day, len(b), n, (p.get("asOfDate") or {}).get("value")))
            if day is None or day == "20081231":
                r.log("fields: %s" % keys)
                for i in range(min(6, n)):
                    r.log("row %d: %s" % (i, {k: ((p[k].get("value") or [None] * (i + 1))[i] if isinstance(p[k].get("value"), list) else None) for k in keys if isinstance(p[k].get("value"), list)}))
            if n:
                good += 1
        except Exception as e:  # noqa: BLE001
            r.log("MUB %s: %s" % (day, str(e)[:160]))
    try:
        st, b = get("https://services7.arcgis.com/FGr1D95XCGALKXqM/arcgis/rest/services?f=json")
        r.log("EIA layers: %s" % [s["name"] for s in json.loads(b).get("services") or []])
    except Exception as e:  # noqa: BLE001
        r.log("EIA: %s" % e)
    if not good:
        r.fail("no muni holdings read")
        sys.exit(1)
    r.ok("probe done")
