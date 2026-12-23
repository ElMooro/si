"""ops 15800 - READ-ONLY at every source.  Inputs for four baskets (Khalid Dec 23 03:47 UTC: "Add metrics to gauge emerging
markets currencies as a basket and emerging markets bonds as a basket and frontier markets currenciens as a basket and
frontier markets bonds as a basket").  Asks each candidate source once and keeps the answers in working files for this task
only (data/em-baskets/_dev/): iShares' dated holdings of its dollar and local sovereign bond funds, the BIS's daily and
monthly exchange rates, MSCI's own list of past reclassifications, fund price histories, central banks' EMBI spreads, the
IMF's government bond yields and the yields a public scanner lists for frontier countries."""
import base64
import gzip
import json
import pathlib
import re
import sys
import time
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
BUCKET, DEV = "justhodl-dashboard-live", "data/em-baskets/_dev/"
UA = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0 Safari/537.36",
      "Accept-Encoding": "gzip"}
FUNDS = {"EMB": 239572, "LEMB": 239528, "EMHY": 239527}


def ask(url, data=None, headers=None, cap=40_000_000, timeout=90):
    h = dict(UA, **(headers or {}))
    try:
        with urllib.request.urlopen(urllib.request.Request(url, data=data, headers=h), timeout=timeout) as r:
            b = r.read(cap)
            if b[:2] == b"\x1f\x8b":
                b = gzip.decompress(b)
            return {"s": r.status, "ct": (r.headers.get("Content-Type") or "")[:60], "n": len(b), "b": b}
    except Exception as ex:  # noqa: BLE001
        x = ""
        try:
            x = ex.read(300).decode("utf-8", "replace")
        except Exception:  # noqa: BLE001
            pass
        return {"s": getattr(ex, "code", None) or type(ex).__name__, "e": (str(ex) + " " + x)[:300], "b": b""}


def text(v, n=None):
    t = v["b"].decode("utf-8-sig", "replace")
    return t[:n] if n else t


def holdings(out):
    """what a dated holdings file looks like, and how far back the dates answer"""
    base = "https://www.ishares.com/us/products/%d/x/%s"
    tries = [("latest", "latest-holdings.csv"),
             ("latest_asof", "latest-holdings.csv?asOfDate=20200131"),
             ("ajax", "1467271812596.ajax?fileType=csv&fileName=%s_holdings&dataType=fund"),
             ("ajax_2020", "1467271812596.ajax?fileType=csv&fileName=%s_holdings&dataType=fund&asOfDate=20200131"),
             ("ajax_2015", "1467271812596.ajax?fileType=csv&fileName=%s_holdings&dataType=fund&asOfDate=20150130")]
    api = ("https://www.blackrock.com/varnish-api/blk-one01-product-data/product-data/api/v1/get-fund-document?appSubType=ISHARES"
           "&appType=PRODUCT_PAGE&component=holdings&locale=en_US&portfolioId=%d&targetSite=us-ishares&userType=individual&asOfDate=20200131")
    for t, pid in FUNDS.items():
        for name, tail in tries:
            u = base % (pid, tail % t if "%s" in tail else tail)
            v = ask(u)
            out["%s:%s" % (t, name)] = {"s": v["s"], "ct": v.get("ct"), "n": v.get("n"), "e": v.get("e"), "h": text(v, 2500)}
            time.sleep(1.5)
        if t == "EMB":
            v = ask(api % pid)
            out["EMB:api_asof"] = {"s": v["s"], "ct": v.get("ct"), "n": v.get("n"), "e": v.get("e"), "h": text(v, 1500)}


API2 = ("https://www.blackrock.com/varnish-api/blk-one01-product-data/product-data/api/v2/get-product-data?appType=PRODUCT_PAGE"
        "&appSubType=ISHARES&targetSite=us-ishares&locale=en_US&portfolioId=%d&userType=individual&component=holdings")


def dated(out, days):
    """the same product data by date: which dates it lists, which it answers, and its fields"""
    def one(job):
        t, day = job
        v = ask(API2 % FUNDS[t] + ("&asOfDate=" + day if day else ""), timeout=60)
        row = {"s": v["s"], "n": v.get("n"), "e": v.get("e")}
        try:
            pts = json.loads(v["b"])["componentsByNameMap"]["holdings"]["containersByNameMap"]["all"]["dataPointsByNameMap"]
            row["asOf"] = (pts.get("asOfDate") or {}).get("value")
            row["fields"] = {k: (x or {}).get("value")[:3] if isinstance((x or {}).get("value"), list) else (x or {}).get("value") for k, x in pts.items()}
            row["rows"] = len((pts.get("issueName") or {}).get("value") or [])
            row["dates"] = (pts.get("dateList") or {}).get("value")
        except Exception as ex:  # noqa: BLE001
            row["bad"] = repr(ex)[:100]
            row["h"] = v["b"][:300].decode("utf-8", "replace")
        return "%s:%s" % (t, day or "now"), row, v["b"]
    keep_full = {}
    with ThreadPoolExecutor(3) as ex:
        for k, row, b in ex.map(one, [(t, d) for t in FUNDS for d in days]):
            out[k] = row
            if k in ("EMB:now", "EMB:20150130", "LEMB:now"):
                keep_full[k] = json.loads(b) if b[:1] == b"{" else None
    return keep_full


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", "us-east-1")

    def keep(name, doc):
        b = json.dumps(doc, separators=(",", ":"), default=str).encode()
        s3.put_object(Bucket=BUCKET, Key=DEV + name + ".json", Body=b, ContentType="application/json", CacheControl="no-cache")
        return len(b)

    with report("ops_15800_em_baskets_probe") as r:
        out = {}
        r.heading("Holdings files")
        try:
            holdings(out)
        except Exception as ex:  # noqa: BLE001
            r.warn(repr(ex)[:200])
        for k, v in out.items():
            r.log("%s %s %s %s" % (k, v["s"], v.get("ct"), v.get("n")))
        keep("p_holdings", out)
        dd = {}
        full = dated(dd, [None, "20071231", "20081231", "20101231", "20120131", "20130130", "20150130", "20180131", "20200131", "20200115", "20251231", "20261130"])
        for k, v in dd.items():
            r.log("%s %s bytes %s as of %s rows %s dates %s %s" % (k, v["s"], v.get("n"), v.get("asOf"), v.get("rows"), len(v.get("dates") or []), v.get("bad") or ""))
        keep("p_dated", dd)
        keep("p_dated_full", full)

        jobs = {
            "bis_d_keys": "https://stats.bis.org/api/v1/data/WS_XRU/D.../all?lastNObservations=1&format=csv",
            "bis_m_1990": "https://stats.bis.org/api/v1/data/WS_XRU/M.../all?startPeriod=1994-12&endPeriod=2000-02&format=csv",
            "msci_xlsx": "https://www.msci.com/documents/1296102/38728093/Previous+Market+Reclassifications.xlsx",
            "bcrp_embig": "https://estadisticas.bcrp.gob.pe/estadisticas/series/api/PD04701XD-PD04702XD-PD04703XD-PD04704XD-PD04705XD-PD04706XD-PD04707XD-PD04708XD-PD04709XD-PD04710XD/json/2026-12-1/2026-12-22/ing",
            "bcrp_embig_2": "https://estadisticas.bcrp.gob.pe/estadisticas/series/api/PN01129XM-PN01130XM-PN01131XM-PN01132XM-PN01133XM-PN01134XM-PN01135XM-PN01136XM-PN01137XM/json/1997-1/2026-12/ing",
            "bcrd_embi": "https://cdn.bancentral.gov.do/documents/entorno-internacional/documents/Serie_Historica_Spread_del_EMBI.xlsx",
            "imf_mfs_ir_dsd": "https://api.imf.org/external/sdmx/2.1/dataflow",
        }
        for t in ("FNMIX", "PREMX", "PEBIX", "SCEMX", "AGDAX", "MGEMX", "EMB", "PCY", "VWOB", "EMLC", "LEMB", "EBND", "ELD", "PELBX", "PLMIX", "GAMDX", "EMHY", "HYEM",
                  "CEW", "VEMY", "JEMB", "XEMD", "EADOX", "IEF", "^GSPC", "BZF", "FM"):
            jobs["y_" + t] = "https://query1.finance.yahoo.com/v8/finance/chart/%s?period1=0&period2=%d&interval=1mo&events=div" % (urllib.parse.quote(t), int(time.time()))
        for i, q in enumerate(("frontier markets bond", "frontier bond", "global evolution frontier", "aberdeen frontier bond", "frontier local markets", "emerging frontier debt", "frontier debt fund")):
            jobs["ys_%d" % i] = "https://query2.finance.yahoo.com/v1/finance/search?q=%s&quotesCount=40&newsCount=0" % urllib.parse.quote(q)

        def one(kv):
            k, u = kv
            v = ask(u)
            b = v.pop("b")
            if k in ("msci_xlsx", "bcrd_embi"):
                v["b64"] = base64.b64encode(b).decode()
            else:
                v["t"] = b.decode("utf-8-sig", "replace")
            return k, v
        with ThreadPoolExecutor(4) as ex:
            res = dict(ex.map(one, jobs.items()))
        r.heading("Other sources")
        for k, v in res.items():
            r.log("%s %s %s %s" % (k, v["s"], v.get("ct"), v.get("n") or v.get("e")))
        keep("p_yahoo", {k: v for k, v in res.items() if k.startswith("y")})
        keep("p_official", {k: v for k, v in res.items() if not k.startswith("y")})

        r.heading("Yields a public scanner lists")
        H = {"Content-Type": "application/json", "Origin": "https://www.tradingview.com", "Referer": "https://www.tradingview.com/"}
        cc = ("AO AR AM AZ BH BD BJ BO BW BG CM CR CI HR DO EC EG SV ET GA GE GH GT HN IS IQ JM JO KZ KE KW LB LK MA MU MN MZ NA NG NI OM PK PA PY RO RW SA "
              "SN RS SI SR TJ TN UA UG UY UZ VE VN ZM ZW AE QA BR CL CN CO CZ HU IN ID KR MY MX PE PH PL ZA TW TH TR GR RU").split()
        ticks = ["TVC:%s%s" % (c, m) for c in cc for m in ("10Y", "05Y", "03Y", "02Y", "01Y", "20Y", "15Y", "07Y", "06MY", "03MY")]
        got = []
        for i in range(0, len(ticks), 300):
            body = json.dumps({"symbols": {"tickers": ticks[i:i + 300]}, "columns": ["close", "change_abs", "description", "Perf.Y"]}).encode()
            v = ask("https://scanner.tradingview.com/global/scan", body, H)
            try:
                got += [[d["s"]] + d["d"] for d in json.loads(v["b"]).get("data", [])]
            except Exception:  # noqa: BLE001
                r.warn("scan %s %s" % (v["s"], v.get("e")))
            time.sleep(1)
        r.log("%d yields listed: %s" % (len(got), " ".join(sorted({g[0][4:6] for g in got}))))
        keep("p_scan", got)
        r.ok("done")


if __name__ == "__main__":
    main()
    sys.exit(0)
