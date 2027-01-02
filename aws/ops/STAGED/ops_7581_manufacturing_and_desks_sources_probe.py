#!/usr/bin/env python3
"""ops 7581 - read only: free sources for the manufacturing engine, the metals test and the desk gaps.

Khalid, 2026-12-12: "What other important free data should we add to my system that would enhance its engines? I was
thinking manufacturing and capacity utilization and industrial output should have their own engine and also would
metals demand for ex help us predict which industries are booming and which are bust also what else should we add for
smart money ... etf inflows and outflows, stocks buying and selling, bonds buying and selling ... us treasury auctions
and how much treasuries fed is buying every week and overnight repo market"

Asks, once each: FRED (manufacturing, capacity use, regional Fed surveys, metals), the New York Fed (Treasury
operations, SOMA holdings), Treasury's investor class auction allotments page, DTCC's GCF repo index, AISI weekly steel,
and reads what the bucket already holds for these desks (freshness and shape). Hands samples back as a FILE block.
Nothing is written to the bucket. No key is logged.
"""
from datetime import datetime, timezone
from pathlib import Path
import base64
import gzip
import json
import re
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
NAME = "ops_7581_manufacturing_and_desks_sources_probe"
UA = "JustHodl-research/1.0 (+https://justhodl.ai)"
BROWSER_UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0 Safari/537.36"
BUCKET = "justhodl-dashboard-live"

FRED_MFG = ("INDPRO IPMAN IPMANSICS IPDMAN IPNMAN IPMINE IPUTIL IPB50001N IPCONGD IPBUSEQ IPMAT IPDCONGD IPNCONGD IPFINAL "
            "IPBUSEQ IPB51110S IPB53000S IPHITEK2 IPMANSICS IPG331S IPG3311A2S IPG3313A2S "
            "TCU MCUMFN CAPUTLB50001S CAPUTLG3311A2S CAPUTLHITEK2S CUMFNS CAPUTLB00004S CAPUTLX4HTK2S "
            "CAPUTLG21S CAPUTLG2211A2S CAPUTLGMFDS CAPUTLGMFNS CAPB50001S CAPG331S "
            "AMTMNO AMTMUO AMTMTI AMTMVS DGORDER ADXTNO NEWORDER ACOGNO ANDENO AMDMUO AMDMTI AMDMVS A33SNO A33DNO "
            "MNFCTRIRSA ISRATIO MANEMP AWHMAN AWOTMAN CES3000000008 "
            "GACDISA066MSFRBNY NOCDISA066MSFRBNY SHCDISA066MSFRBNY NECDISA066MSFRBNY PPCDISA066MSFRBNY GAFDISA066MSFRBNY "
            "GACDFSA066MSFRBPHI NOCDFSA066MSFRBPHI SHCDFSA066MSFRBPHI NECDFSA066MSFRBPHI PPCDFSA066MSFRBPHI GAFDFSA066MSFRBPHI "
            "BACTSAMFRBDAL BACTUAMFRBDAL "
            "FRGSHPUSM649NCIS FRGEXPUSM649NCIS RAILFRTCARLOADSD11 "
            "PCOPPUSDM PALUMUSDM PNICKUSDM PZINCUSDM PLEADUSDM PTINUSDM PIORECRUSDM PMETAINDEXM WPU101 WPU102 WPU1017 WPU10 "
            "IPG3311A2S IPG3313A2S IPG3314S IPG2122S CAPUTLG331S A31SNO A31STI AMNMNO").split()
FRED_MFG = list(dict.fromkeys(FRED_MFG))

NYFED = [
    "/tsy/all/results/summary/last/12.json",
    "/tsy/all/results/details/last/4.json",
    "/tsy/purchases/results/summary/last/12.json",
    "/tsy/all/results/summary/search.json?startDate=2025-11-01",
    "/tsy/all/results/details/search.json?startDate=2026-11-15",
    "/soma/summary.json",
    "/soma/asofdates/latest.json",
    "/soma/tsy/get/all/asof/2026-12-10.json",
    "/soma/tsy/wam/all/asof/2026-12-10.json",
    "/soma/tsy/get/monthly.json",
    "/tsy/all/operations/schedule.json",
]


def get(url, timeout=60, tries=2, headers=None):
    last = None
    for i in range(tries):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": UA, **(headers or {})})
            with urllib.request.urlopen(req, timeout=timeout) as r:
                raw = r.read()
                return r.status, (gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
        except urllib.error.HTTPError as e:
            last = "HTTP %s" % e.code
            if e.code in (400, 401, 403, 404, 410):
                try:
                    return e.code, e.read()[:1500]
                except Exception:  # noqa: BLE001
                    return e.code, b""
        except Exception as e:  # noqa: BLE001
            last = type(e).__name__ + " " + str(e)[:80]
        time.sleep(3 * (i + 1))
    return None, (last or "no answer").encode()


def block(r, name, obj):
    blob = base64.b64encode(gzip.compress(json.dumps(obj, separators=(",", ":"), default=str).encode("utf-8"), 9)).decode()
    r.lines.append("<!-- FILE %s %d characters" % (name, len(blob)))
    for i in range(0, len(blob), 3000):
        r.lines.append(blob[i:i + 3000])
    r.lines.append("FILE-END -->")
    r.log("handed back %s: %s characters" % (name, format(len(blob), ",")))


def shape(o, depth=0):
    if depth > 2:
        return type(o).__name__
    if isinstance(o, dict):
        return {k: shape(v, depth + 1) for k, v in list(o.items())[:25]}
    if isinstance(o, list):
        return [len(o), shape(o[0], depth + 1) if o else None]
    return type(o).__name__


def main():
    from ops_report import report
    from managed_secret import managed_secret
    import boto3
    s3 = boto3.client("s3", region_name="us-east-1")
    out = {"asked_at": datetime.now(timezone.utc).isoformat(), "fred": {}, "nyfed": {}, "web": {}, "bucket": {}}
    with report(NAME) as r:
        r.heading("ops 7581 - manufacturing engine, metals test, desk gaps: which free sources answer (read only)")
        key = managed_secret(("FRED_API_KEY", "FRED_KEY"), ("/justhodl/fred/api-key",))
        r.section("FRED")
        ok = 0
        for sid in FRED_MFG:
            url = "https://api.stlouisfed.org/fred/series?" + urllib.parse.urlencode({"series_id": sid, "api_key": key, "file_type": "json"})
            st, body = get(url, timeout=30)
            info = None
            if st == 200:
                try:
                    s = json.loads(body)["seriess"][0]
                    info = {"title": s.get("title"), "start": s.get("observation_start"), "end": s.get("observation_end"),
                            "freq": s.get("frequency_short"), "units": s.get("units_short"), "sa": s.get("seasonal_adjustment_short")}
                    ok += 1
                except Exception as e:  # noqa: BLE001
                    info = {"err": str(e)[:60]}
            out["fred"][sid] = {"status": st, "info": info}
            r.log("%s %s %s" % (sid, st, (info or {}).get("end") if info else ""))
            time.sleep(0.55)
        r.ok("FRED: %d of %d answered" % (ok, len(FRED_MFG)))

        r.section("New York Fed markets API")
        for p in NYFED:
            st, body = get("https://markets.newyorkfed.org/api" + p, timeout=60)
            entry = {"status": st, "bytes": len(body or b"")}
            if st == 200:
                try:
                    d = json.loads(body)
                    entry["shape"] = shape(d)
                    entry["sample"] = json.dumps(d)[:2500]
                except Exception:  # noqa: BLE001
                    entry["sample"] = body[:400].decode("utf-8", "replace")
            else:
                entry["sample"] = (body or b"")[:300].decode("utf-8", "replace")
            out["nyfed"][p] = entry
            r.log("nyfed %s -> %s, %s bytes" % (p, st, entry["bytes"]))

        r.section("Web sources")
        webs = {
            "treasury_ic_page": ("https://home.treasury.gov/data/investor-class-auction-allotments", BROWSER_UA),
            "dtcc_gcf": ("https://cms-prod.dtcc.com/data/gcfindex.csv?v=%d" % int(time.time() * 1000), BROWSER_UA),
            "dtcc_gcf_page": ("https://www.dtcc.com/charts/dtcc-gcf-repo-index", BROWSER_UA),
            "aisi_steel": ("https://www.steel.org/industry-data/", BROWSER_UA),
            "kc_fed_mfg": ("https://www.kansascityfed.org/surveys/manufacturing-survey/", BROWSER_UA),
            "richmond_fed_mfg": ("https://www.richmondfed.org/region_communities/regional_data_analysis/surveys/manufacturing", BROWSER_UA),
            "naaim": ("https://naaim.org/programs/naaim-exposure-index/", BROWSER_UA),
            "fiscaldata_auctions_soma": ("https://api.fiscaldata.treasury.gov/services/api/fiscal_service/v1/accounting/od/auctions_query?sort=-auction_date&page[size]=3", UA),
        }
        for k, (u, ua) in webs.items():
            st, body = get(u, timeout=60, headers={"User-Agent": ua, "Accept": "*/*"})
            txt = (body or b"")[:200000].decode("utf-8", "replace")
            entry = {"status": st, "bytes": len(body or b""), "head": txt[:1500]}
            links = sorted(set(re.findall(r'href="([^"]+\.(?:xls|xlsx|csv|zip)[^"]*)"', txt, re.I)))[:60]
            if links:
                entry["links"] = links
            if k == "aisi_steel":
                m = re.findall(r"[^.<>]{0,200}raw steel production[^<]{0,400}", txt, re.I)
                entry["snips"] = m[:4]
            out["web"][k] = entry
            r.log("web %s -> %s, %s bytes, %d file links" % (k, st, entry["bytes"], len(links)))
        # follow the investor class links (first few)
        ic = out["web"]["treasury_ic_page"].get("links") or []
        for u in ic[:6]:
            full = u if u.startswith("http") else "https://home.treasury.gov" + u
            st, body = get(full, timeout=90, headers={"User-Agent": BROWSER_UA})
            out["web"]["ic_file " + full] = {"status": st, "bytes": len(body or b""), "magic": (body or b"")[:8].hex()}
            if st == 200 and body and body[:2] == b"PK":
                import zipfile, io
                try:
                    z = zipfile.ZipFile(io.BytesIO(body))
                    names = z.namelist()
                    out["web"]["ic_file " + full]["names"] = names[:30]
                    for n in names:
                        if n.startswith("xl/worksheets/sheet1") or n == "xl/sharedStrings.xml" or n == "xl/workbook.xml":
                            out["web"]["ic_file " + full][n] = z.read(n)[:6000].decode("utf-8", "replace")
                except Exception as e:  # noqa: BLE001
                    out["web"]["ic_file " + full]["zerr"] = str(e)[:80]
            r.log("ic file %s -> %s %s bytes" % (full, st, len(body or b"")))
        g = out["web"].get("dtcc_gcf") or {}
        if g.get("status") == 200:
            out["web"]["dtcc_gcf"]["head"] = g["head"][:3000]

        r.section("Bucket")
        def head(key):
            try:
                h = s3.head_object(Bucket=BUCKET, Key=key)
                return {"size": h["ContentLength"], "modified": h["LastModified"].isoformat()}
            except Exception as e:  # noqa: BLE001
                return {"err": type(e).__name__}
        docs = ["data/auction-desk.json", "data/repo.json", "data/repo-market.json", "data/nyfed-primary-dealer.json",
                "data/ici-flows.json", "data/ici-fund-flows.json", "data/etf-true-flows.json", "data/etf-universe.json",
                "data/dark-pool-weekly.json", "data/smart-money-footprints.json", "data/ownership-feed.json",
                "data/fund-owners.json", "data/tic-flows.json", "data/margin-lending.json", "data/finra-short.json",
                "data/foreign-flows.json", "data/global-flows.json", "data/industry-cycle.json", "data/cycle-features.json",
                "data/warm/oecd/cycle/DF_KEI.csv.gz", "data/warm/oecd/data/DSD_KEI@DF_KEI.dat.gz",
                "data/warm/census-us/m3/full.json.gz", "data/warm/nyfed-markets/latest-summary.json",
                "data/warm/nyfed-markets/hist-state.json", "data/warm/treasury-auctions/history.json.gz",
                "data/plumbing-gauges.json", "data/cot-desk.json", "data/insider-trades-full.json",
                "data/congress-direct.json", "data/etf-bank.json", "data/institutions.json", "data/bond-trace.json",
                "data/finra-full.json", "data/providers/mof/weekly-securities.json", "data/metals-miners.json",
                "data/fed-collateral.json", "data/treasury-auctions.json"]
        for d in docs:
            out["bucket"][d] = head(d)
            r.log("%s %s" % (d, out["bucket"][d]))
        try:
            lst = s3.list_objects_v2(Bucket=BUCKET, Prefix="data/warm/nyfed-markets/hist/", MaxKeys=50)
            out["bucket"]["nyfed_hist_list"] = [(o["Key"], o["Size"], o["LastModified"].isoformat()) for o in lst.get("Contents", [])]
        except Exception as e:  # noqa: BLE001
            out["bucket"]["nyfed_hist_list"] = str(e)[:80]
        for k in ("data/warm/nyfed-markets/hist-state.json", "data/warm/nyfed-markets/latest-summary.json"):
            try:
                out["bucket"]["body " + k] = s3.get_object(Bucket=BUCKET, Key=k)["Body"].read()[:6000].decode("utf-8", "replace")
            except Exception as e:  # noqa: BLE001
                out["bucket"]["body " + k] = str(e)[:80]
        # tsy ops hist: show its shape
        for o in (out["bucket"].get("nyfed_hist_list") or []):
            if isinstance(o, (list, tuple)) and "tsy" in o[0]:
                try:
                    raw = s3.get_object(Bucket=BUCKET, Key=o[0])["Body"].read()
                    raw = gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw
                    d = json.loads(raw)
                    out["bucket"]["tsy_hist_shape " + o[0]] = shape(d)
                    out["bucket"]["tsy_hist_tail " + o[0]] = json.dumps(d)[-4000:]
                except Exception as e:  # noqa: BLE001
                    out["bucket"]["tsy_hist_shape " + o[0]] = str(e)[:80]
        # auction history sample (soma field)
        try:
            raw = s3.get_object(Bucket=BUCKET, Key="data/warm/treasury-auctions/history.json.gz")["Body"].read()
            d = json.loads(gzip.decompress(raw))
            out["bucket"]["auction_hist_shape"] = shape(d)
            recs = d if isinstance(d, list) else (d.get("records") or d.get("auctions") or [])
            out["bucket"]["auction_hist_tail"] = recs[-3:] if isinstance(recs, list) else None
        except Exception as e:  # noqa: BLE001
            out["bucket"]["auction_hist_shape"] = str(e)[:80]
        try:
            d = json.loads(s3.get_object(Bucket=BUCKET, Key="data/auction-desk.json")["Body"].read())
            out["bucket"]["auction_desk_keys"] = shape(d)
        except Exception as e:  # noqa: BLE001
            out["bucket"]["auction_desk_keys"] = str(e)[:80]
        try:
            d = json.loads(s3.get_object(Bucket=BUCKET, Key="data/repo-market.json")["Body"].read())
            out["bucket"]["repo_market_keys"] = shape(d)
        except Exception as e:  # noqa: BLE001
            out["bucket"]["repo_market_keys"] = str(e)[:80]
        try:
            raw = s3.get_object(Bucket=BUCKET, Key="data/warm/oecd/cycle/DF_KEI.csv.gz")["Body"].read()
            txt = gzip.decompress(raw).decode("utf-8", "replace")
            lines = txt.splitlines()
            prv = [ln for ln in lines if ",PRVM," in ln or "PRVM" in ln]
            out["bucket"]["kei"] = {"lines": len(lines), "header": lines[0][:800], "prvm_lines": len(prv), "prvm_sample": prv[:5],
                                   "prvm_tail": prv[-5:]}
        except Exception as e:  # noqa: BLE001
            out["bucket"]["kei"] = str(e)[:80]
        block(r, "sources.json", out)
        r.ok("probe done")
    sys.exit(0)


if __name__ == "__main__":
    main()
