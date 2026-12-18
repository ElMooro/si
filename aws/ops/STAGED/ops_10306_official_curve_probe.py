"""ops 10306 - probe free official daily government yield curves for the sovereign tenors on the watchlist (read-only).

TradingView's bar feed stopped in October, so TVC:DE05Y, TVC:GB02Y and other foreign tenors either error or stop in
October.  Central banks publish the same yields free: Bank of Canada (Valet), RBA table F2, Japan MOF JGB curve,
Bundesbank (SDMX, BBSIS term structure), Bank of England database.  This probe reads each candidate series' latest points
so the symdir alias lane can be pointed only at series that answer.  Khalid, 2026-12-17: "Fix and map everything so they
can show on my watchlist".
"""
from pathlib import Path
import csv
import io
import json
import sys
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

UA = {"User-Agent": "Mozilla/5.0 (JustHodl personal research)", "Accept": "*/*"}


def http(url, timeout=60):
    try:
        with urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=timeout) as h:
            return h.status, h.read()
    except urllib.error.HTTPError as e:
        return e.code, e.read()[:300]
    except Exception as e:  # noqa: BLE001
        return type(e).__name__, str(e)[:200].encode()


def main():
    with report("ops_10306_official_curve_probe") as r:
        r.section("Bank of Canada")
        for s in ("BD.CDN.2YR.DQ.YLD", "BD.CDN.3YR.DQ.YLD", "BD.CDN.5YR.DQ.YLD", "BD.CDN.7YR.DQ.YLD", "BD.CDN.10YR.DQ.YLD", "BD.CDN.LONG.DQ.YLD",
                  "V39065", "V80691303"):
            st, raw = http("https://www.bankofcanada.ca/valet/observations/%s/json?recent=3" % s)
            try:
                obs = json.loads(raw).get("observations") or []
                r.log("%s %s first? last %s" % (s, st, [(o.get("d"), (o.get(s) or {}).get("v")) for o in obs[-2:]]))
            except Exception:  # noqa: BLE001
                r.log("%s %s %s" % (s, st, raw[:120]))
        r.section("RBA F2")
        st, raw = http("https://www.rba.gov.au/statistics/tables/csv/f2-data.csv")
        lines = list(csv.reader(io.StringIO(raw.decode("utf-8-sig", "replace")))) if st == 200 else []
        sid = next((l for l in lines if l and l[0] == "Series ID"), [])
        titles = next((l for l in lines if l and l[0] in ("Title", "F2 CAPITAL MARKET YIELDS - GOVERNMENT BONDS - DAILY")), [])
        last = [l for l in lines if l and len(l[0]) == 11 and l[0][2] == "-"][-1:] if lines else []
        r.log("RBA %s ids %s" % (st, sid))
        r.log("RBA titles %s" % titles)
        r.log("RBA last row %s" % last)
        r.section("Japan MOF")
        st, raw = http("https://www.mof.go.jp/english/policy/jgbs/reference/interest_rate/jgbcme.csv", 90)
        lines = list(csv.reader(io.StringIO(raw.decode("latin-1", "replace")))) if st == 200 else []
        r.log("MOF %s header %s" % (st, next((l for l in lines if l and l[0] == "Date"), None)))
        r.log("MOF last %s" % (lines[-1] if lines else None))
        r.section("Bundesbank")
        for t in ("R01XX", "R02XX", "R03XX", "R05XX", "R07XX", "R10XX", "R15XX", "R20XX", "R30XX"):
            key = "BBSIS/D.I.ZST.ZI.EUR.S1311.B.A604.%s.R.A.A._Z._Z.A" % t
            st, raw = http("https://api.statistiken.bundesbank.de/rest/data/%s?format=csv&lang=en&lastNObservations=3" % key)
            txt = raw.decode("utf-8", "replace")
            rows = [l for l in txt.splitlines() if l[:4].isdigit()]
            r.log("%s %s %s" % (key, st, rows[-2:] if rows else txt[:160].replace("\n", " ")))
        r.section("Bank of England")
        for s in ("IUDSNPY", "IUDMNPY", "IUDLNPY", "IUDSNZC", "IUDMNZC", "IUDLNZC", "IUDVNZC", "IUDSOIA", "IUDBEDR"):
            st, raw = http("https://www.bankofengland.co.uk/boeapps/database/_iadb-fromshowcolumns.asp?csv.x=yes&Datefrom=01/Nov/2026"
                           "&Dateto=now&SeriesCodes=%s&CSVF=TN&UsingCodes=Y&VPD=Y&VFD=N" % s)
            txt = raw.decode("utf-8", "replace")
            r.log("%s %s %s" % (s, st, txt.strip().splitlines()[-2:] if txt.strip() else ""))


if __name__ == "__main__":
    main()
