"""Read only: Census international trade API (imports by country and HS chapter: value and calculated duty), and the Monthly Treasury
Statement customs duties line; what comes back and since when. Keys are never printed."""
from pathlib import Path
import json
import sys
import time
import urllib.parse
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
from ops_report import report  # noqa: E402

UA = {"User-Agent": "Mozilla/5.0 (research)"}


def get(u):
    with urllib.request.urlopen(urllib.request.Request(u, headers=UA), timeout=90) as r:
        return json.loads(r.read())


with report("ops_15119_tariff_probe") as r:
    key = ""
    try:
        from managed_secret import managed_secret
        key = managed_secret(("CENSUS_API_KEY", "CENSUS_KEY"), ("/justhodl/census/api-key",)) or ""
    except Exception as e:  # noqa: BLE001
        r.log("no key helper: %s" % type(e).__name__)
    r.log("census key present: %s" % bool(key))
    base = "https://api.census.gov/data/timeseries/intltrade/imports/hs"
    tries = [
        {"get": "CTY_CODE,CTY_NAME,GEN_VAL_MO,CAL_DUT_MO,DUT_VAL_MO", "time": "2026-09", "COMM_LVL": "HS2", "I_COMMODITY": "-"},
        {"get": "CTY_CODE,CTY_NAME,GEN_VAL_MO,CAL_DUT_MO", "time": "2026-09"},
        {"get": "I_COMMODITY,I_COMMODITY_SDESC,GEN_VAL_MO,CAL_DUT_MO", "time": "2026-09", "COMM_LVL": "HS2", "CTY_CODE": "-"},
        {"get": "CTY_CODE,GEN_VAL_MO,CAL_DUT_MO", "time": "from 2013-01 to 2013-03", "CTY_CODE": "5700"},
        {"get": "CTY_CODE,GEN_VAL_MO,CAL_DUT_MO", "time": "2026-11", "CTY_CODE": "-"},
    ]
    for q in tries:
        qq = dict(q)
        if key:
            qq["key"] = key
        u = base + "?" + urllib.parse.urlencode(qq)
        t0 = time.time()
        try:
            d = get(u)
            r.log("%s -> %d rows %.0fs; head %s; sample %s" % ({k: v for k, v in q.items()}, len(d) - 1, time.time() - t0, d[0], d[1:4]))
            if "CTY_NAME" in d[0]:
                i = d[0].index("CTY_NAME")
                r.log("   names sample %s" % [row[i] for row in d[1:60]])
        except Exception as e:  # noqa: BLE001
            body = getattr(e, "read", lambda: b"")()[:300]
            r.log("%s -> %s %s" % (q, e, body))
    fd = "https://api.fiscaldata.treasury.gov/services/api/fiscal_service/v1/accounting/mts/mts_table_4?filter=classification_desc:eq:Customs%20Duties&sort=-record_date&page[size]=5"
    try:
        d = get(fd)
        r.log("MTS table 4 customs: %s" % json.dumps(d.get("data", [])[:3])[:900])
    except Exception as e:  # noqa: BLE001
        r.log("MTS: %s" % e)
    try:
        d = get("https://api.fiscaldata.treasury.gov/services/api/fiscal_service/v1/accounting/mts/mts_table_4?filter=classification_desc:eq:Customs%20Duties&sort=record_date&page[size]=3")
        r.log("MTS oldest: %s" % json.dumps(d.get("data", [])[:2])[:700])
    except Exception as e:  # noqa: BLE001
        r.log("MTS oldest: %s" % e)
    r.ok("probe done")
