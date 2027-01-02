#!/usr/bin/env python3
"""ops 7582 - read only: pull the data the manufacturing engine and the metals test need, and look inside the
Treasury investor class files and the Richmond Fed survey workbook.

Khalid, 2026-12-12: "I was thinking manufacturing and capacity utilization and industrial output should have their own
engine and also would metals demand for ex help us predict which industries are booming and ehich are bust ... check
for me if anything else we should add to ... us treasury auctions ..."

Runs the strong vs weak industries engine's own fetch (FRED, BLS CES and JOLTS, the M3 bank, Census trade), adds the
manufacturing and metals series from FRED, the OECD production lines from the warehouse, the Richmond Fed manufacturing
workbook and the Treasury investor class allotment workbooks, and hands everything back as FILE blocks so the test and
the engine can be built against real data. Nothing is written to the bucket. No key is logged.
"""
from datetime import datetime, timezone
from pathlib import Path
import base64
import csv
import gzip
import io
import json
import re
import sys
import time
import urllib.error
import urllib.request
import zipfile

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-industry-cycle" / "source"))
NAME = "ops_7582_manufacturing_data_pull"
BUCKET = "justhodl-dashboard-live"
BROWSER_UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0 Safari/537.36"

EXTRA_FRED = ("INDPRO IPMAN IPMANSICS IPDMAN IPNMAN IPMINE IPUTIL IPB50001N IPCONGD IPBUSEQ IPMAT IPDCONGD IPNCONGD "
              "IPFINAL IPB51110S IPG331S IPG3311A2S IPG3314S IPG2122S TCU MCUMFN CAPUTLG3311A2S CAPUTLHITEK2S CUMFNS "
              "CAPUTLX4HTK2S CAPUTLG21S CAPUTLG2211A2S CAPUTLGMFDS CAPUTLGMFNS CAPB50001S CAPG331S CAPUTLG331S "
              "AMTMNO AMTMUO AMTMTI AMTMVS DGORDER ADXTNO NEWORDER ACOGNO ANDENO AMDMUO AMDMTI AMDMVS A33SNO A33DNO "
              "A31SNO A31STI AMNMNO MNFCTRIRSA ISRATIO MANEMP AWHMAN AWOTMAN CES3000000008 "
              "GACDISA066MSFRBNY NOCDISA066MSFRBNY SHCDISA066MSFRBNY NECDISA066MSFRBNY PPCDISA066MSFRBNY GAFDISA066MSFRBNY "
              "GACDFSA066MSFRBPHI NOCDFSA066MSFRBPHI SHCDFSA066MSFRBPHI NECDFSA066MSFRBPHI PPCDFSA066MSFRBPHI GAFDFSA066MSFRBPHI "
              "BACTSAMFRBDAL BACTUAMFRBDAL FRGSHPUSM649NCIS FRGEXPUSM649NCIS RAILFRTCARLOADSD11 "
              "PCOPPUSDM PALUMUSDM PNICKUSDM PZINCUSDM PLEADUSDM PTINUSDM PIORECRUSDM PMETAINDEXM WPU101 WPU102 WPU1017 "
              "WPU10 USREC").split()
KEI_AREAS = {"USA", "CHN", "DEU", "JPN", "KOR", "GBR", "FRA", "ITA", "CAN", "MEX", "IND", "BRA", "ESP", "TUR", "POL",
             "EA20", "EU27_2020", "OECD", "G7", "G20"}


def get(url, timeout=90, tries=2):
    last = None
    for i in range(tries):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": BROWSER_UA, "Accept": "*/*"})
            with urllib.request.urlopen(req, timeout=timeout) as r:
                return r.status, r.read()
        except urllib.error.HTTPError as e:
            last = "HTTP %s" % e.code
            if e.code in (400, 401, 403, 404):
                return e.code, b""
        except Exception as e:  # noqa: BLE001
            last = type(e).__name__
        time.sleep(3 * (i + 1))
    return None, (last or "no answer").encode()


def block(r, name, obj):
    blob = base64.b64encode(gzip.compress(json.dumps(obj, separators=(",", ":"), default=str).encode("utf-8"), 9)).decode()
    r.lines.append("<!-- FILE %s %d characters" % (name, len(blob)))
    for i in range(0, len(blob), 3000):
        r.lines.append(blob[i:i + 3000])
    r.lines.append("FILE-END -->")
    r.log("handed back %s: %s characters" % (name, format(len(blob), ",")))


def xlsx_rows(body, max_rows=40, max_sheets=6):
    """A plain reading of an xlsx workbook with the standard library: sheet names and the first rows of each."""
    z = zipfile.ZipFile(io.BytesIO(body))
    shared = []
    if "xl/sharedStrings.xml" in z.namelist():
        x = z.read("xl/sharedStrings.xml").decode("utf-8", "replace")
        for si in re.findall(r"<si>(.*?)</si>", x, re.S):
            shared.append("".join(re.findall(r"<t[^>]*>(.*?)</t>", si, re.S)))
    wb = z.read("xl/workbook.xml").decode("utf-8", "replace")
    names = re.findall(r'<sheet [^>]*name="([^"]+)"', wb)
    out = {}
    sheets = sorted([n for n in z.namelist() if re.match(r"xl/worksheets/sheet\d+\.xml", n)],
                    key=lambda s: int(re.findall(r"\d+", s)[-1]))
    for idx, sn in enumerate(sheets[:max_sheets]):
        x = z.read(sn).decode("utf-8", "replace")
        rows = []
        for row in re.findall(r"<row[^>]*>(.*?)</row>", x, re.S):
            cells = []
            for c in re.finditer(r'<c r="([A-Z]+)\d+"([^>]*?)(?:/>|>(.*?)</c>)', row, re.S):
                ref, attrs, inner = c.group(1), c.group(2), c.group(3) or ""
                v = re.search(r"<v>(.*?)</v>", inner, re.S)
                t = re.search(r't="(\w+)"', attrs)
                val = v.group(1) if v else "".join(re.findall(r"<t[^>]*>(.*?)</t>", inner, re.S))
                if t and t.group(1) == "s" and val.isdigit() and int(val) < len(shared):
                    val = shared[int(val)]
                cells.append((ref, val))
            rows.append(cells)
        out[names[idx] if idx < len(names) else sn] = {"n_rows": len(rows), "head": rows[:max_rows], "tail": rows[-5:]}
    return out


def main():
    from ops_report import report
    import boto3
    import ic_fetch as F
    import lambda_function as L
    s3 = boto3.client("s3", region_name="us-east-1")
    with report(NAME) as r:
        r.heading("ops 7582 - manufacturing engine and metals test: data pull (read only)")
        logs = []
        src = L.fetch_all(log=logs.append, s3=s3)
        for line in logs:
            r.log(line[:300])
        from managed_secret import managed_secret
        key = managed_secret(("FRED_API_KEY", "FRED_KEY"), ("/justhodl/fred/api-key",))
        extra, miss = F.fred([s for s in EXTRA_FRED if s not in src["fred"]], key, start="1960-01-01", log=r.log)
        r.log("extra FRED missing: %s" % miss)
        block(r, "ic-src.json", {"fred": src["fred"], "ces": src["ces"], "jolts": src["jolts"], "m3": src["m3"],
                                 "trade": src["trade"], "missing": src["missing"]})
        block(r, "mfg-fred.json", {"fred": extra, "missing": miss})

        r.section("OECD production (warehouse)")
        try:
            raw = gzip.decompress(s3.get_object(Bucket=BUCKET, Key="data/warm/oecd/cycle/DF_KEI.csv.gz")["Body"].read())
            rd = csv.reader(io.StringIO(raw.decode("utf-8", "replace")))
            head = next(rd)
            ix = {h: i for i, h in enumerate(head)}
            combos, rows = {}, []
            for row in rd:
                if row[ix["MEASURE"]] != "PRVM" or row[ix["FREQ"]] != "M":
                    continue
                k = "|".join(row[ix[c]] for c in ("ACTIVITY", "UNIT_MEASURE", "ADJUSTMENT", "TRANSFORMATION"))
                combos[k] = combos.get(k, 0) + 1
                if row[ix["REF_AREA"]] in KEI_AREAS and row[ix["TRANSFORMATION"]] in ("_Z", "GY"):
                    rows.append([row[ix["REF_AREA"]], k, row[ix["TIME_PERIOD"]], row[ix["OBS_VALUE"]]])
            r.log("PRVM combos: %s" % json.dumps(combos))
            areas = sorted(set(x[0] for x in rows))
            r.log("areas: %s, rows %d" % (areas, len(rows)))
            block(r, "kei-prvm.json", {"combos": combos, "rows": rows})
        except Exception as e:  # noqa: BLE001
            r.warn("KEI: %s" % e)

        r.section("Richmond Fed manufacturing workbook")
        st, body = get("https://www.richmondfed.org/-/media/RichmondFedOrg/region_communities/regional_data_analysis/"
                       "regional_economy/surveys_of_business_conditions/manufacturing/data/mfg_historicaldata.xlsx")
        r.log("richmond -> %s, %d bytes" % (st, len(body or b"")))
        if st == 200 and body[:2] == b"PK":
            try:
                block(r, "richmond.json", xlsx_rows(body, max_rows=12))
            except Exception as e:  # noqa: BLE001
                r.warn("richmond parse: %s" % e)

        r.section("Treasury investor class allotments")
        st, body = get("https://home.treasury.gov/data/investor-class-auction-allotments")
        txt = (body or b"").decode("utf-8", "replace")
        links = sorted(set(re.findall(r'href=["\']?([^"\'\s>]+\.(?:xls|xlsx|csv|zip))', txt, re.I)))
        r.log("investor class page %s, %d file links: %s" % (st, len(links), links[:40]))
        ic = {"links": links, "files": {}}
        for u in links[:8]:
            full = u if u.startswith("http") else "https://home.treasury.gov" + (u if u.startswith("/") else "/" + u)
            st2, b2 = get(full, timeout=120)
            entry = {"status": st2, "bytes": len(b2 or b""), "magic": (b2 or b"")[:8].hex()}
            if st2 == 200 and b2[:2] == b"PK":
                try:
                    entry["sheets"] = xlsx_rows(b2, max_rows=14, max_sheets=3)
                except Exception as e:  # noqa: BLE001
                    entry["err"] = str(e)[:80]
            ic["files"][full] = entry
            r.log("  %s -> %s %s bytes magic %s" % (full[-90:], st2, entry["bytes"], entry["magic"]))
        if not links:
            ic["page_text"] = re.sub(r"<[^>]+>", " ", txt)[:6000]
        block(r, "investor-class.json", ic)
        r.kv(status="GREEN", fred=len(src["fred"]), extra=len(extra), m3=len(src["m3"]), ic_links=len(links))


if __name__ == "__main__":
    main()
