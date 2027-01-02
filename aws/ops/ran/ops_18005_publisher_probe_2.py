#!/usr/bin/env python3
"""ops 18005 - second look at publisher addresses: file links on pages, the Labor Department's national claims form, and the
services that were busy the first time (read-only, nothing stored)."""
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import re
import sys
import time
import urllib.parse
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
UA = {"User-Agent": "Mozilla/5.0 (compatible; research data reader)", "Accept": "*/*"}
PH = "https://www.philadelphiafed.org/surveys-and-data/real-time-data-research/"
PAGES = [PH + x for x in "employ ipt pcpi pcpix hstarts ruc cut m2 pconx".split()] + [
    "https://home.treasury.gov/data/treasury-coupon-issues-and-corporate-bond-yield-curve/corporate-bond-yield-curve", "https://www.kansascityfed.org/data-and-trends/kansas-city-financial-stress-index/",
    "https://www.atlantafed.org/cqer/research/gdpnow", "https://www.nber.org/research/data/us-business-cycle-expansions-and-contractions", "https://www.dallasfed.org/research/igrea",
    "https://www.bts.gov/transportation-economic-trends/tsi-data", "https://dataverse.nl/dataset.xhtml?persistentId=doi:10.34894/FABVLR", "https://www.rug.nl/ggdc/productivity/pwt/", "https://www.philadelphiafed.org/surveys-and-data/regional-economic-analysis/state-coincident-indexes",
    "https://www.stlouisfed.org/on-the-economy", "https://oui.doleta.gov/unemploy/wkclaims/report.asp", "https://www.cassinfo.com/freight-audit-payment/cass-transportation-indexes"]
RAW = ["https://data.bts.gov/resource/bw6n-ddqk.csv?$limit=5", "https://data.bts.gov/api/views/bw6n-ddqk/rows.csv?accessType=DOWNLOAD", "https://stats.bis.org/api/v1/data/WS_EER/M.N.B.US/all?format=csv",
       "https://data-api.ecb.europa.eu/service/data/EST/B.EU000A2X2A25.WT?format=csvdata&lastNObservations=2", "https://markets.newyorkfed.org/api/rates/all/search.json?startDate=2026-12-18&endDate=2026-12-24&type=rate",
       "https://markets.newyorkfed.org/api/rates/secured/sofrai/search.json?startDate=2026-12-18&endDate=2026-12-24", "https://markets.newyorkfed.org/api/rp/reverserepo/propositions/search.json?startDate=2026-12-18",
       "https://markets.newyorkfed.org/api/rp/results/search.json?startDate=2026-12-18", "https://www.eia.gov/dnav/ng/hist_xls/RNGWHHDd.xls",
       "https://api.fiscaldata.treasury.gov/services/api/fiscal_service/v1/accounting/mts/mts_table_1?page[size]=3&sort=-record_date"]


def get(u, data=None, n=3000000):
    with urllib.request.urlopen(urllib.request.Request(u, headers=UA, data=data), timeout=60) as r:
        return r.read(n)


def page(u):
    try:
        t = get(u).decode("utf-8", "replace")
    except Exception as e:  # noqa: BLE001
        return u, "%s %s" % (type(e).__name__, str(e)[:100])
    links = sorted(set(re.findall(r'(?:href|src|data-url|action)="([^"]+\.(?:csv|xlsx?|zip|txt|json)[^"]*)"', t, re.I) + re.findall(r'https?://[^\s"\'<>]+\.(?:csv|xlsx?)', t)))
    out = " ; ".join(links)[:1800]
    if "wkclaims" in u:
        out += " FORM " + re.sub(r"\s+", " ", " ".join(re.findall(r"<form.*?</form>", t, re.S | re.I)))[:2500]
    return u, out or "no file links; %d characters" % len(t)


def raw(u):
    try:
        return u, get(u, n=60000).decode("utf-8", "replace")[:700].replace("\n", " / ")
    except Exception as e:  # noqa: BLE001
        return u, "%s %s" % (type(e).__name__, str(e)[:100])


def limited(fn, items, secs):
    """each answer within secs, or a note that the site never finished; a slow site holds nobody up."""
    import threading
    out = {}
    ts = [threading.Thread(target=lambda u=u: out.__setitem__(u, fn(u)), daemon=True) for u in items]
    for t in ts:
        t.start()
    end = time.time() + secs
    for t in ts:
        t.join(max(0.1, end - time.time()))
    return [out.get(u) or (u, "no answer in %d seconds" % secs) for u in items]


def claims(ft):
    try:
        b = get("https://oui.doleta.gov/unemploy/wkclaims/report.asp", urllib.parse.urlencode({"level": "us", "final_yr": "2026", "strtdate": "2026", "enddate": "2026", "filetype": ft, "submit": "Submit"}).encode())
        return ft, "%d bytes %s" % (len(b), re.sub(r"\s+", " ", b.decode("latin-1"))[:1500])
    except Exception as e:  # noqa: BLE001
        return ft, repr(e)


def main():
    from ops_report import report
    with report("ops_18005_publisher_probe_2") as r:
        for title, fn, items in (("pages", page, PAGES), ("answers", raw, RAW), ("claims form", claims, ["xls", "xml", "html"])):
            r.section(title)
            for u, s in limited(fn, items, 75):
                r.lines.append("- **%s** %s" % (u, s))


if __name__ == "__main__":
    main()
    sys.stdout.flush()
    import os
    os._exit(0)
