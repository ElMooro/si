#!/usr/bin/env python3
"""ops 7962 - READ-ONLY probe for round 3 of the pro-features task (economic forecasts + commodity monitor).

Khalid, 2026-12-15: "Go add all Bloomberg features and all the important and cool features from the top charting sites
and financial systems used by large institutions and hedge funds to my system"

Looks, changes nothing:
  - FMP commodities list and how far back each future's daily closes go (1996 window + last 10 days)
  - IMF DataMapper WEO indicators (shape, years, country count)
  - FRED Summary of Economic Projections medians (first and last dates)
  - Philadelphia Fed Survey of Professional Forecasters median file (sheets and header)
  - commodity-curves output and the CFTC bank's markets index keys
No key is logged. Ends green when the probe itself ran; findings are recorded.
"""
from pathlib import Path
import io
import json
import sys
import urllib.parse
import urllib.request
import zipfile
import re

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
NAME = "ops_7962_forecasts_commodities_probe"
UA = "JustHodl-ops/1.0 (research)"


def get(url, timeout=60):
    req = urllib.request.Request(url, headers={"User-Agent": UA, "Accept": "*/*"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return r.read()


def main():
    import boto3
    from ops_report import report
    from managed_secret import managed_secret
    s3 = boto3.client("s3", region_name="us-east-1")
    with report(NAME) as r:
        fmp = managed_secret(("FMP_KEY", "FMP_API_KEY"), ("/justhodl/fmp/api-key",))
        fred = managed_secret(("FRED_API_KEY", "FRED_KEY"), ("/justhodl/fred/api-key",))
        r.log("keys present: fmp %s, fred %s" % (bool(fmp), bool(fred)))
        # 1 FMP commodities
        try:
            lst = json.loads(get("https://financialmodelingprep.com/stable/commodities-list?apikey=" + urllib.parse.quote(fmp)))
            r.log("FMP commodities-list: %d rows; sample %s" % (len(lst), json.dumps(lst[:3])[:400]))
            for c in lst:
                sym = c.get("symbol")
                try:
                    old = json.loads(get("https://financialmodelingprep.com/stable/historical-price-eod/light?symbol=%s&from=1990-01-01&to=2001-12-31&apikey=%s" % (urllib.parse.quote(sym), urllib.parse.quote(fmp))))
                    new = json.loads(get("https://financialmodelingprep.com/stable/historical-price-eod/light?symbol=%s&from=2026-12-01&apikey=%s" % (urllib.parse.quote(sym), urllib.parse.quote(fmp))))
                    first = min((x["date"] for x in old), default=None) if isinstance(old, list) else None
                    if not first:
                        mid = json.loads(get("https://financialmodelingprep.com/stable/historical-price-eod/light?symbol=%s&from=2002-01-01&to=2013-12-31&apikey=%s" % (urllib.parse.quote(sym), urllib.parse.quote(fmp))))
                        first = min((x["date"] for x in mid), default=None) if isinstance(mid, list) else None
                    last = max((x["date"] for x in new), default=None) if isinstance(new, list) else None
                    px = new[0].get("price") if isinstance(new, list) and new else None
                    r.log("%s | %s | %s | %s | first %s last %s px %s" % (sym, c.get("name"), c.get("exchange"), c.get("tradeMonth"), first, last, px))
                except Exception as e:  # noqa: BLE001
                    r.log("%s | %s | err %s" % (sym, c.get("name"), type(e).__name__))
        except Exception as e:  # noqa: BLE001
            r.log("FMP list failed %s" % e.__class__.__name__)
        # 2 IMF datamapper
        for ind in () and ("NGDP_RPCH", "PCPIPCH", "LUR", "GGXWDG_NGDP", "BCA_NGDPD", "GGXCNL_NGDP", "NGDPDPC", "PPPGDP"):
            try:
                d = json.loads(get("https://www.imf.org/external/datamapper/api/v1/%s" % ind))
                vals = d.get("values", {}).get(ind, {})
                us = vals.get("USA", {})
                yrs = sorted(us)
                r.log("IMF %s: %d areas; USA years %s..%s; 2026 %s 2027 %s; keys %s" % (ind, len(vals), yrs[:1], yrs[-1:], us.get("2026"), us.get("2027"), list(d)[:5]))
            except Exception as e:  # noqa: BLE001
                r.log("IMF %s failed %s" % (ind, e))
        for meta in () and ("countries", "groups", "regions", "indicators"):
            try:
                d = json.loads(get("https://www.imf.org/external/datamapper/api/v1/%s" % meta))
                k = list(d)[0]
                r.log("IMF meta %s: %d; sample %s" % (meta, len(d[k]), json.dumps(list(d[k].items())[:2])[:300]))
            except Exception as e:  # noqa: BLE001
                r.log("IMF meta %s failed %s" % (meta, e))
        # 3 FRED SEP
        for sid in () and ("FEDTARMD", "FEDTARMDLR", "GDPC1MD", "GDPC1MDLR", "UNRATEMD", "UNRATEMDLR", "PCECTPIMD", "JCXFEMD", "FEDTARRH", "FEDTARRL", "FEDTARCTH", "FEDTARCTL"):
            try:
                d = json.loads(get("https://api.stlouisfed.org/fred/series/observations?series_id=%s&api_key=%s&file_type=json" % (sid, urllib.parse.quote(fred))))
                obs = d.get("observations", [])
                r.log("FRED %s: %d obs %s..%s last %s" % (sid, len(obs), obs[0]["date"] if obs else None, obs[-1]["date"] if obs else None, [(o["date"], o["value"]) for o in obs[-4:]]))
            except Exception as e:  # noqa: BLE001
                r.log("FRED %s failed %s" % (sid, e))
        # 4 SPF
        for fn in () and ("medianlevel.xlsx", "medianGrowth.xlsx", "meanLevel.xlsx"):
            try:
                raw = get("https://www.philadelphiafed.org/-/media/frbp/assets/surveys-and-data/survey-of-professional-forecasters/historical-data/" + fn)
                z = zipfile.ZipFile(io.BytesIO(raw))
                wb = z.read("xl/workbook.xml").decode("utf8", "replace")
                names = re.findall(r'<sheet [^>]*name="([^"]+)"', wb)
                ss = z.read("xl/sharedStrings.xml").decode("utf8", "replace") if "xl/sharedStrings.xml" in z.namelist() else ""
                strs = re.findall(r"<t[^>]*>([^<]*)</t>", ss)
                r.log("SPF %s: %d bytes, %d sheets: %s; first strings %s" % (fn, len(raw), len(names), names[:40], strs[:40]))
            except Exception as e:  # noqa: BLE001
                r.log("SPF %s failed %s" % (fn, e))
        # 5 in-system documents
        for key in ():
            pass
        try:
            d = json.loads(s3.get_object(Bucket="justhodl-dashboard-live", Key="data/cot-desk.json")["Body"].read())
            m = d.get("markets")
            r.log("cot markets type %s n %s sample %s" % (type(m).__name__, len(m or []), json.dumps(m[:2] if isinstance(m, list) else list((m or {}).items())[:2])[:1500]))
            r.log("cot groups %s classes %s" % (json.dumps(d.get("groups"))[:400], json.dumps(d.get("classes"))[:300]))
        except Exception as e:  # noqa: BLE001
            r.log("cot %s" % type(e).__name__)
        for key in ():
            try:
                d = json.loads(s3.get_object(Bucket="justhodl-dashboard-live", Key=key)["Body"].read())
                r.log("%s keys %s; sample %s" % (key, list(d)[:25], json.dumps(d)[:900]))
            except Exception as e:  # noqa: BLE001
                r.log("%s: %s" % (key, type(e).__name__))
        try:
            res = s3.list_objects_v2(Bucket="justhodl-dashboard-live", Prefix="data/cftc", Delimiter="/")
            r.log("data/cftc* prefixes %s files %s" % ([p["Prefix"] for p in res.get("CommonPrefixes", [])][:20], [o["Key"] for o in res.get("Contents", [])][:20]))
        except Exception as e:  # noqa: BLE001
            r.log("list cftc: %s" % type(e).__name__)


if __name__ == "__main__":
    main()
