"""Read only: which CPI item series the BLS API carries (seasonally adjusted CUSR0000 and unadjusted CUUR0000), their titles, first
year and newest month; and the Fed's price gauges on FRED. Keys are never printed."""
from pathlib import Path
import json
import sys
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
from ops_report import report  # noqa: E402

CODES = ("SA0 SA0L1E SA0E SAF1 SAF11 SAF111 SAF112 SAF113 SAF114 SAF115 SAF116 SEFV SACE SETB01 SETB SEHE SEHF SEHF01 SEHF02 SACL1E SACL1 "
         "SACL11 SACL2 SAD SAN SAN1D SAA SAA1 SAA2 SETA SETA01 SETA02 SETC SAM SAM1 SEMF01 SASLE SAS SASL2RS SAH SAH1 SEHA SEHC SEHC01 SEHB SAH2 SEHG "
         "SAH3 SAH31 SEHJ SEHH SAM2 SEMC SEMC01 SEMD SEMD01 SEME SAT SAS4 SETD SETE SETF SETG SETG01 SETF01 SAR SERA SERB SERC SERD SERE SERF SERG SAE "
         "SAE1 SEEB SEEB01 SAE2 SEEE SEED SEEC SAG SEGA SEGB SEGC SEGD SEGE SAS24 SAS2RS SAS367 SASL5 SAC SAF SA0L2 SA0L5 SA0L1 SAN1 SASL2 SEFJ SEFR SEFS SEFA SEFB SEFC SEFD SEFG SEFH SEFK SEFL SEFN SEFP").split()
FRED = ["MEDCPIM158SFRBCLE", "TRMMEANCPIM158SFRBCLE", "CORESTICKM159SFRBATL", "COREFLEXCPIM159SFRBATL", "STICKCPIM157SFRBATL", "PCETRIM12M159SFRBDAL", "PCEPILFE", "PCEPI"]


def post(body):
    req = urllib.request.Request("https://api.bls.gov/publicAPI/v2/timeseries/data/", data=json.dumps(body).encode(),
                                 headers={"Content-Type": "application/json", "User-Agent": "Mozilla/5.0 (research)"})
    with urllib.request.urlopen(req, timeout=120) as r:
        return json.loads(r.read())


with report("ops_15122_bls_cpi_probe") as r:
    import boto3
    key = boto3.client("ssm", region_name="us-east-1").get_parameter(Name="/justhodl/bls-api-key", WithDecryption=True)["Parameter"]["Value"]
    r.log("bls key present: %s" % bool(key))
    ids = ["CUSR0000" + c for c in CODES] + ["CUUR0000" + c for c in CODES]
    have = {}
    for i in range(0, len(ids), 50):
        d = post({"seriesid": ids[i:i + 50], "startyear": "2025", "endyear": "2026", "catalog": True, "registrationkey": key})
        r.log("batch %d status %s msgs %s" % (i, d.get("status"), [m[:80] for m in (d.get("message") or [])][:3]))
        for s in (d.get("Results") or {}).get("series", []):
            data = s.get("data") or []
            if data:
                cat = s.get("catalog") or {}
                have[s["seriesID"]] = (cat.get("series_title") or cat.get("item_name") or "")[:90], data[0]["year"] + "-" + data[0]["period"]
    for sid in ids:
        if sid in have:
            r.log("HAVE %s %s newest %s" % (sid, have[sid][0], have[sid][1]))
    r.log("missing %s" % [x for x in ids if x not in have])
    d = post({"seriesid": ["CUUR0000SA0", "CUUR0000SAH1", "CUSR0000SASL2RS"], "startyear": "1996", "endyear": "2015", "registrationkey": key})
    for s in (d.get("Results") or {}).get("series", []):
        data = s.get("data") or []
        r.log("depth %s %d rows, oldest %s" % (s["seriesID"], len(data), (data[-1]["year"] + "-" + data[-1]["period"]) if data else None))
    try:
        from managed_secret import managed_secret
        fk = managed_secret(("FRED_API_KEY", "FRED_KEY"), ("/justhodl/fred/api-key",)) or ""
        for f in FRED:
            u = "https://api.stlouisfed.org/fred/series?series_id=%s&api_key=%s&file_type=json" % (f, fk)
            with urllib.request.urlopen(u, timeout=60) as rr:
                s = json.loads(rr.read())["seriess"][0]
            r.log("FRED %s %s %s..%s %s" % (f, s["title"][:70], s["observation_start"], s["observation_end"], s["units_short"]))
    except Exception as e:  # noqa: BLE001
        r.log("fred: %s" % type(e).__name__)
    r.ok("probe done: %d series exist" % len(have))
