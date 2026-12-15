"""ops 7995 - read-only probe: free sources for the biggest groups of watchlist ids that still show nothing.

Asks each candidate source for a few recent values and lays them beside TradingView's current value for the
same watchlist id, so a later op can wire only what matches. Writes nothing anywhere but its report.

  A. IMF SDMX (api.imf.org): which dataflows exist (WEO government debt, MFS money, IRFCL reserves)
  B. CoinGecko /global: crypto dominance vs CRYPTOCAP:*.D
  C. Nasdaq Data Link MULTPL datasets (key from Parameter Store, never printed) + Yale Shiller file
  D. DBnomics ISM
  E. Our own data/global-sovereign.json (worldgovernmentbonds, already in the system): tenors per country
  F. Central bank daily yields: Bank of Canada, RBA, Japan MOF, ECB, Bundesbank; FRED DGS30 vs TVC:TYX
  G. CSI (csindex.com.cn, the index provider) for the SSE/CSI index ids
  H. What breadth inputs the bucket already holds
"""
from pathlib import Path
import csv
import importlib.util
import io
import json
import re
import sys
import time
import urllib.parse

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))


def load(name, path):
    spec = importlib.util.spec_from_file_location(name, ROOT / path)
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


def main():
    from ops_report import report
    import boto3
    A = load("embedmod", "aws/ops/STAGED/ops_6846_sp500_chart_route_audit.py")
    P = load("p7987", "aws/ops/STAGED/ops_7987_alias_map_build_warm.py")
    s3 = boto3.client("s3")
    ssm = boto3.client("ssm", region_name="us-east-1")
    out = {}

    def get(url, headers=None, timeout=40, data=None):
        try:
            return P.http(url, data=data, headers=headers, timeout=timeout)
        except Exception as e:  # noqa: BLE001
            code = getattr(e, "code", None)
            return ("ERR %s %s" % (code or type(e).__name__, str(e)[:80])).encode()

    with report("ops_7995_blank_groups_free_probe") as r:
        tvids = ["CRYPTOCAP:" + x for x in ("BTC.D", "ETH.D", "USDT.D", "USDC.D", "DOGE.D", "SHIB.D", "OTHERS.D",
                                             "TOTAL", "TOTAL2", "TOTAL3", "STABLE.C.D", "TOTALDEFI.D", "MATIC.D", "CRV.D")]
        tvids += ["TVC:" + x for x in ("TYX", "CA02Y", "CA10Y", "AU02Y", "AU10Y", "JP02Y", "JP10Y", "DE02Y", "DE10Y",
                                       "EU02Y", "EU10Y", "GB02Y", "GB10Y", "HK02Y", "HK10Y", "CN10Y", "CN02Y", "IT02Y",
                                       "SG02Y", "SG10Y", "KR02Y", "IN10Y", "TR10Y", "PALLADIUM", "PLATINUM", "BR10Y",
                                       "FR02Y", "ES02Y", "NL02Y", "CH02Y", "SE02Y", "NZ02Y", "TW02Y", "PE10Y", "ID10Y")]
        tvids += ["SSE:" + x for x in ("000300", "000013", "000050", "000016", "000905", "000852", "000922")]
        tvids += ["MULTPL:SHILLER_PE_RATIO_MONTH", "MULTPL:SP500_PE_RATIO_MONTH", "MULTPL:SP500_EARNINGS_YIELD_MONTH",
                  "ISM:MAN_PMI", "ISM:MAN_EMPL", "ISM:MAN_PROD"]
        tv = P.tv_scan(tvids)
        out["tv"] = tv
        r.section("TradingView values")
        r.log(json.dumps({k: v[0] for k, v in tv.items()}))

        r.section("A. IMF dataflows")
        raw = get("https://api.imf.org/external/sdmx/2.1/dataflow", timeout=90)
        flows = []
        for tag in re.findall(rb"<(?:str:|structure:)?Dataflow\s[^>]*>", raw):
            at = dict(re.findall(rb'(\w+)="([^"]*)"', tag))
            if b"id" in at:
                flows.append("%s,%s,%s" % (at.get(b"agencyID", b"").decode(), at[b"id"].decode(), at.get(b"version", b"").decode()))
        r.log("dataflows %d; raw head %s" % (len(flows), raw[:120]))
        hit = [f for f in flows if re.search(r"WEO|MFS|IRFCL|GFS|FM\b|IFS", f)]
        r.log("relevant: %s" % hit[:40])
        out["imf_flows"] = flows
        for f in hit:
            if ",WEO," in f:
                for key in ("USA.GGXWDG_NGDP.A", "USA.GGXWDG_NGDP", "JPN.GGXWDG_NGDP.A"):
                    u = "https://api.imf.org/external/sdmx/2.1/data/%s/%s?lastNObservations=3" % (f, key)
                    b = get(u, timeout=60)
                    r.log("WEO %s -> %s" % (key, b[:300]))

        r.section("B. CoinGecko global")
        b = get("https://api.coingecko.com/api/v3/global")
        try:
            g = json.loads(b)["data"]
            pct = g["market_cap_percentage"]
            out["cg"] = {"pct": pct, "total_usd": g["total_market_cap"]["usd"]}
            r.log("CG pct %s total %s" % ({k: round(v, 3) for k, v in pct.items()}, g["total_market_cap"]["usd"]))
        except Exception as e:  # noqa: BLE001
            r.log("CG fail %s %s" % (type(e).__name__, b[:200]))

        r.section("C. MULTPL / Shiller")
        key = ""
        try:
            key = ssm.get_parameter(Name="/justhodl/nasdaq-datalink/api-key", WithDecryption=True)["Parameter"]["Value"].strip()
        except Exception as e:  # noqa: BLE001
            r.log("no key %s" % type(e).__name__)
        for ds in ("MULTPL/SHILLER_PE_RATIO_MONTH", "MULTPL/SP500_PE_RATIO_MONTH"):
            for k in ([key] if key else []) + [""]:
                u = "https://data.nasdaq.com/api/v3/datasets/%s/data.json?rows=3" % ds + ("&api_key=" + k if k else "")
                b = get(u)
                r.log("%s keyed=%s -> %s" % (ds, bool(k), b[:220].decode("utf-8", "replace").replace(k, "***") if k else b[:220]))
        for u in ("https://img1.wsimg.com/blobby/go/e5e77e0b-59d1-4e5c-b0a4-de6d5d4bd8e2/downloads/ie_data.xls",
                  "http://www.econ.yale.edu/~shiller/data/ie_data.xls", "https://www.multpl.com/shiller-pe/table/by-month"):
            b = get(u, timeout=60)
            r.log("%s -> %d bytes, head %s" % (u, len(b), b[:60]))
            if b"multpl" in u.encode() and len(b) > 1000:
                rows = re.findall(rb"<td>([A-Z][a-z]{2} \d+, \d{4})</td>\s*<td>\s*([\d.]+)", b)[:4]
                r.log("multpl rows %s" % rows)

        r.section("D. DBnomics ISM")
        for u in ("https://api.db.nomics.world/v22/datasets/ISM?limit=50",
                  "https://api.db.nomics.world/v22/series/ISM/pmi?observations=1&limit=5"):
            b = get(u)
            try:
                d = json.loads(b)
                if "datasets" in d:
                    r.log("ISM datasets %s" % [(x.get("code"), x.get("nb_series")) for x in d["datasets"]["docs"]])
                else:
                    for s in d["series"]["docs"]:
                        r.log("ISM %s %s last %s=%s" % (s.get("series_code"), s.get("series_name"),
                                                        (s.get("period") or [None])[-1], (s.get("value") or [None])[-1]))
            except Exception as e:  # noqa: BLE001
                r.log("ISM fail %s %s" % (type(e).__name__, b[:200]))

        r.section("E. global-sovereign.json")
        try:
            d = json.loads(s3.get_object(Bucket=P.BUCKET, Key="data/global-sovereign.json")["Body"].read())
            r.log("top keys %s" % list(d)[:30])
            rows = d.get("countries") or d.get("rows") or d.get("data")
            r.log("rows type %s len %s sample %s" % (type(rows).__name__, len(rows or []), json.dumps(rows[0] if isinstance(rows, list) and rows else (list(rows.items())[0] if isinstance(rows, dict) and rows else None))[:900]))
            h = json.loads(s3.get_object(Bucket=P.BUCKET, Key="data/global-sovereign-history.json")["Body"].read())
            r.log("history keys %s; sample %s" % (list(h)[:10], json.dumps(h)[:600]))
        except Exception as e:  # noqa: BLE001
            r.log("sov fail %s %s" % (type(e).__name__, e))

        r.section("F. central bank yields")
        F = {}
        b = get("https://www.bankofcanada.ca/valet/observations/BD.CDN.2YR.DQ.YLD,BD.CDN.10YR.DQ.YLD/json?recent=3")
        r.log("BoC %s" % b[-400:])
        b = get("https://www.rba.gov.au/statistics/tables/csv/f2-data.csv", timeout=60)
        lines = b.decode("latin-1", "replace").splitlines()
        r.log("RBA F2 %d lines; title %s; tail %s" % (len(lines), [l[:160] for l in lines[:2]], lines[-2:]))
        b = get("https://www.mof.go.jp/english/policy/jgbs/reference/interest_rate/jgbcme.csv", timeout=60)
        lines = b.decode("latin-1", "replace").splitlines()
        r.log("MOF %d lines head %s tail %s" % (len(lines), lines[:2], lines[-2:]))
        for k in ("SR_2Y", "SR_10Y"):
            b = get("https://data-api.ecb.europa.eu/service/data/YC/B.U2.EUR.4F.G_N_A.SV_C_YM.%s?lastNObservations=2&format=csvdata" % k)
            r.log("ECB AAA %s %s" % (k, b.decode("utf-8", "replace").splitlines()[-2:]))
        b = get("https://api.statistiken.bundesbank.de/rest/data/BBSIS/D.I.ZST.ZI.EUR.S1311.B.A604.R02XX.R.A.A._Z._Z.A?lastNObservations=2&format=csv",
                headers={"Accept": "text/csv"})
        r.log("BBk 2Y %s" % b.decode("utf-8", "replace").splitlines()[-3:])
        b = get(P.PROXY + "/series?id=" + urllib.parse.quote("FRED:DGS30", safe=""), timeout=60)
        try:
            d = json.loads(b)
            r.log("FRED DGS30 rows %d last %s" % (len(d.get("ohlc") or []), (d.get("ohlc") or [None])[-1]))
        except Exception:  # noqa: BLE001
            r.log("DGS30 %s" % b[:200])
        for sym in ("^TYX", "PA=F", "PL=F"):
            try:
                c = P.yahoo_closes(sym)
                r.log("yahoo %s n=%d last %s" % (sym, len(c), c[-3:]))
            except Exception as e:  # noqa: BLE001
                r.log("yahoo %s fail %s" % (sym, type(e).__name__))

        r.section("G. CSI index provider")
        for code in ("000300", "000013", "000922"):
            u = ("https://www.csindex.com.cn/csindex-home/perf/index-perf?indexCode=%s&startDate=20251201&endDate=20261231" % code)
            b = get(u, headers={"Referer": "https://www.csindex.com.cn/"})
            try:
                d = json.loads(b)
                rows = d.get("data") or []
                r.log("CSI %s rows %d last %s" % (code, len(rows), rows[-1] if rows else None))
            except Exception as e:  # noqa: BLE001
                r.log("CSI %s fail %s %s" % (code, type(e).__name__, b[:160]))

        r.section("H. breadth inputs in the bucket")
        for pre in ("data/breadth", "data/evidence/warehouse/", "data/evidence/polygon/", "data/market-breadth"):
            try:
                resp = s3.list_objects_v2(Bucket=P.BUCKET, Prefix=pre, MaxKeys=15, Delimiter="/")
                r.log("%s -> %s | %s" % (pre, [o["Key"] for o in resp.get("Contents") or []][:10],
                                         [p["Prefix"] for p in resp.get("CommonPrefixes") or []][:15]))
            except Exception as e:  # noqa: BLE001
                r.log("%s fail %s" % (pre, e))
        A.embed(r, "probe", out)
        r.ok("probe ran")


if __name__ == "__main__":
    main()
