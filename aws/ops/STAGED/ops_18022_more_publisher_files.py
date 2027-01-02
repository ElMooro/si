#!/usr/bin/env python3
"""ops 18022 - read-only look at the publishers' own pages and lists for the numbers that still come only from FRED: which files
they offer and how these are laid out. Reads public pages only; writes nothing but the report. Prints no keys."""
from pathlib import Path
import io
import json
import re
import sys
import urllib.parse
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "scripts" / "direct_sources"))
import boto3
import match as M
R = M.R


def get(u, n=None, t=90):
    with urllib.request.urlopen(urllib.request.Request(u, headers=M.UA), timeout=t) as r:
        return r.read(n) if n else r.read()


PAGES = {"pwt": "https://www.rug.nl/ggdc/productivity/pwt/pwt-releases/pwt110", "fhwa": "https://www.fhwa.dot.gov/policyinformation/travel_monitoring/tvt.cfm",
         "fdic": "https://www.fdic.gov/quarterly-banking-profile/quarterly-banking-profile-q4-2025", "lmci": "https://www.kansascityfed.org/data-and-trends/labor-market-conditions-indicators/",
         "housedebt": "https://www.federalreserve.gov/releases/housedebt/default.htm", "newres": "https://www.census.gov/construction/nrs/data/series.html", "nber": "https://www.nber.org/research/data/nber-macrohistory-xiv-money-and-banking",
         "dallas_twvd": "https://www.dallasfed.org/research/econdata/rtwvd", "dallas_pce": "https://www.dallasfed.org/research/pce", "ft900": "https://www.census.gov/foreign-trade/statistics/historical/index.html",
         "bistc": "https://data.bis.org/bulkdownload", "conf": "https://www.census.gov/data/tables/time-series/demo/popest/2020s-state-total.html"}


def main():
    from ops_report import report
    with report("ops_18022_more_publisher_files") as r:
        say = r.lines.append
        r.section("files the pages link to")
        for k, u in PAGES.items():
            try:
                h = get(u).decode("utf-8", "replace")
                a = sorted({urllib.parse.urljoin(u, x) for x in re.findall(r"""href=["']([^"']+?\.(?:xlsx?|csv|zip|txt|dat|dta|db)(?:\?[^"']*)?|[^"']*(?:dataverse|datafile|doi\.org)[^"']*)["']""", h, re.I)})
                say("- %s: %d bytes, %d files: %s" % (k, len(h), len(a), " ; ".join(a)[:2600]))
            except Exception as e:  # noqa: BLE001
                say("- %s: %r" % (k, e))
        r.section("OECD lists")
        for ag in ("OECD.SDD.STES", "OECD.SDD.TPS", "OECD.SDD.NAD"):
            try:
                x = get("https://sdmx.oecd.org/public/rest/dataflow/%s/all/latest?detail=allstubs" % ag).decode("utf-8", "replace")
                f = re.findall(r'<structure:Dataflow id="([^"]+)" agencyID="[^"]+" version="([^"]+)".*?<common:Name xml:lang="en">([^<]*)<', x, re.S)
                if not f:
                    f = [(a, b, "") for a, b in re.findall(r'Dataflow [^>]*?id="([^"]+)"[^>]*?version="([^"]+)"', x)]
                say("- %s: %d: %s" % (ag, len(f), " ; ".join("%s %s %s" % t for t in f)[:9000]))
            except Exception as e:  # noqa: BLE001
                say("- %s: %r" % (ag, e))
        r.section("Penn World Table")
        for u in ("https://dataverse.nl/api/datasets/:persistentId/?persistentId=doi:10.34894/FABVLR", "https://dataverse.nl/api/access/datafile/554105"):
            try:
                b = get(u)
                if b[:1] == b"{":
                    d = json.loads(b)["data"]["latestVersion"]
                    say("- list: " + str([(f["dataFile"]["id"], f["dataFile"]["filename"], f["dataFile"]["filesize"]) for f in d["files"]]))
                else:
                    s = dict(R.sheets(b)) if b[:2] == b"PK" else {}
                    say("- %s: %d bytes %r; sheets %s" % (u, len(b), b[:40], [(n, len(v), v[0][:12] if v else None, v[1][:12] if len(v) > 1 else None) for n, v in s.items()]))
            except Exception as e:  # noqa: BLE001
                say("- %s: %r" % (u, e))
        r.section("BEA")
        ssm = boto3.client("ssm", region_name="us-east-1")
        try:
            key = ssm.get_parameter(Name="/justhodl/bea-api-key", WithDecryption=True)["Parameter"]["Value"]

            def bea(**q):
                d = json.loads(get("https://apps.bea.gov/api/data?" + urllib.parse.urlencode(dict(q, UserID=key, ResultFormat="JSON"))))["BEAAPI"]["Results"]
                return d[0] if isinstance(d, list) else d
            for q in (dict(method="GetData", datasetname="ITA", Indicator="BalCurrAcct,BalCapAcct,BalGds", AreaOrCountry="AllCountries", Frequency="QSA", Year="ALL"),
                      dict(method="GetData", datasetname="IIP", TypeOfInvestment="Net", Component="Pos", Frequency="QNSA", Year="ALL"),
                      dict(method="GetParameterValues", datasetname="GDPbyIndustry", ParameterName="TableID"),
                      dict(method="GetData", datasetname="GDPbyIndustry", TableID="1", Industry="42,44RT", Frequency="Q", Year="ALL"),
                      dict(method="GetData", datasetname="GDPbyIndustry", TableID="15", Industry="ALL", Frequency="Q", Year="2026")):
                try:
                    d = bea(**q)
                    say("- %s: %s" % ({k: v for k, v in q.items() if k != "method"}, json.dumps(d.get("Data", d.get("ParamValue", d)))[:900]))
                except Exception as e:  # noqa: BLE001
                    say("- %s: %s" % (q.get("datasetname"), str(e).replace(key, "[key]")[:200]))
        except Exception as e:  # noqa: BLE001
            say("- BEA key: %s" % type(e).__name__)
        r.section("other answers")
        for u in ("https://stats.bis.org/api/v1/data/WS_CPP/Q.US?format=csv&lastNObservations=2", "https://api.imf.org/external/sdmx/2.1/dataflow/IMF.STA/all/latest?detail=allstubs",
                  M.FD + "v1/accounting/tb/fd1_summary_federal_debt?page[size]=3&sort=-record_date", M.FD + "v1/accounting/tb/ofs1_distribution_federal_securities_class_investors_type_issues?page[size]=14&sort=-record_date",
                  "https://data.nber.org/databases/macrohistory/rectdata/14/m14187a.dat", "https://api.fdic.gov/banks/summary?limit=1", "https://www.dallasfed.org/-/media/documents/research/pce/pcedata.xlsx",
                  "https://kcresearch-share.kansascityfed.org/", "https://download.bls.gov/pub/time.series/sm/"):
            try:
                b = get(u)
                t = b.decode("latin-1")
                if "dataflow/IMF" in u:
                    t = " ; ".join("%s %s" % x for x in re.findall(r'Dataflow [^>]*?id="([^"]+)"[^>]*?>.*?<(?:com|common):Name xml:lang="en">([^<]*)<', t, re.S))
                say("- %s: %d: %s" % (u[:110], len(b), " ".join(t.split())[:3000] if b[:2] != b"PK" else [(n, len(v), v[:6]) for n, v in R.sheets(b)][:3]))
            except Exception as e:  # noqa: BLE001
                say("- %s: %r" % (u[:110], e))


if __name__ == "__main__":
    main()
