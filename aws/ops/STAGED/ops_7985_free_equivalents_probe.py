"""ops 7985 - read-only probe: which still-blank watchlist ids have an exact free equivalent?

Khalid 2026-12-15: "maybe they are just under a different name or symbol ... tradingview sometimes use
different tickers".  For every id still blank after ops 7735 and the FRED lane (ops 7983 list minus
data/warm/free-lanes/fred-map.json) this probe gathers the evidence needed for EXACT matches only:

 1. TradingView's own scanner: today's close, name and currency for each id (the reference value).
 2. Yahoo daily closes (through the system's data proxy /yf-ohlc) for rule-built spellings of the same
    instrument (^CODE, venue suffix, futures root=F, FX pair=X, plus a short table of known renames).
 3. FMP's whole index list with names and today's prices (one call each).
 4. Whether Stooq still answers, whether Shiller's ie_data.xls is reachable, and the IMF flows banked
    under data/warm/imf-full/.

A spelling counts as a candidate only when one of its last five closes is within 0.15% of TradingView's
close; the build step then checks names before anything is wired.  Writes nothing anywhere but its report.
Keys are never printed.
"""
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor
import json
import re
import sys
import time
import urllib.parse
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))

PROXY = "https://justhodl-data-proxy.raafouis.workers.dev"
UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/128 Safari/537.36"
BUCKET = "justhodl-dashboard-live"

# known renames TradingView code -> Yahoo spelling (each still has to pass the price check)
KNOWN = {
    "FTSE:UKX": ["^FTSE"], "FTSE:MCX": ["^FTMC"], "FTSE:NMX": ["^FTLC"], "FTSE:ASX": ["^FTAS"],
    "FTSE:SMX": ["^FTSC"], "FTSE:AXX": ["^FTAI"], "FTSE:FTSEMIB": ["FTSEMIB.MI"], "FTSE:FBMKLCI": ["^KLSE"],
    "FTSE:NMXS": [], "HSI:HSI": ["^HSI"], "HSI:HSCEI": ["^HSCE"], "HSI:HSCCI": ["^HSCC"],
    "HSI:HSTECH": ["HSTECH.HK", "^HSTECH"], "NYSE:NYA": ["^NYA"], "TVC:NYA": ["^NYA"], "NYSE:XII": ["^XII"],
    "DJCFD:DJU": ["^DJU"], "DJCFD:DWCPF": ["^DWCF"], "DJCFD:DE30": ["^GDAXI"], "DJ:DWCF": ["^DWCF"],
    "SPCFD:SPXTR": ["^SP500TR"], "SPCFD:SVX": ["^SVX"], "SPCFD:SPGSCI": ["^SPGSCI"], "SPCFD:SP500LVOL": ["^SP5LVI"],
    "SPCFD:S5CONS": ["^SP500-30"], "SPCFD:S5HLTH": ["^SP500-35"], "SPCFD:S5INDU": ["^SP500-20"],
    "SPCFD:S5MATR": ["^SP500-15"], "SPCFD:S5REAS": ["^SP500-60"], "SPCFD:S5TELS": ["^SP500-50"],
    "SPCFD:S5UTIL": ["^SP500-55"], "EURONEXT:N100": ["^N100"], "EURONEXT:BEL20": ["^BFX"],
    "TVC:DXY": ["DX-Y.NYB"], "ICEUS:DX1!": ["DX=F", "DX-Y.NYB"], "CBOE:SKEW": ["^SKEW"], "CBOE:IRX.P": ["^IRX"],
    "TVC:UKOIL": ["BZ=F"], "TVC:USOIL": ["CL=F"], "ICEEUR:BRN1!": ["BZ=F"], "FX:UK100": ["^FTSE"],
    "FX:NAS100": ["^NDX"], "INDEX:BDI": ["^BDI"], "SIX:SPIEX": ["^SSHI"], "SIX:SLCI": ["^SLI"],
    "SIX:SMIC": ["^SSMI"], "RUS:IRUS": ["IMOEX.ME"], "CBOE:VX1!": ["VX=F"], "CBOE:BXN": ["^BXN"],
    "CBOE:PTLT": [], "CBOE:OET": [],
}
VENUE_SUFFIX = {"SSE": ".SS", "SZSE": ".SZ", "HKEX": ".HK", "TSX": ".TO", "TSE": ".T", "LSE": ".L",
                "MIL": ".MI", "XETR": ".DE", "SIX": ".SW", "ASX": ".AX", "NSE": ".NS", "BSE": ".BO",
                "KRX": ".KS", "TWSE": ".TW", "OMXSTO": ".ST", "OSL": ".OL", "OMXCOP": ".CO", "OMXHEX": ".HE",
                "BME": ".MC", "BMFBOVESPA": ".SA", "JSE": ".JO", "BIST": ".IS", "SGX": ".SI", "FWB": ".F",
                "BER": ".BE", "MUN": ".MU", "SWB": ".SG", "TRADEGATE": ".DE", "GETTEX": ".MU", "LUXSE": ".LU",
                "ADX": ".AE", "DFM": ".AE", "CSEMA": ".CA", "VIE": ".VI", "EURONEXT": ".PA"}
FUT_VENUES = {"CME", "CBOT", "NYMEX", "COMEX", "ICEUS", "ICEEUR", "EUREX", "CME_MINI", "SGX", "CBOE"}
FX_VENUES = {"FX", "FX_IDC", "OANDA", "FOREXCOM", "PEPPERSTONE", "CAPITALCOM", "VANTAGE", "SAXO"}


def http(url, data=None, headers=None, timeout=40):
    req = urllib.request.Request(url, data=data, headers=dict({"User-Agent": UA}, **(headers or {})))
    with urllib.request.urlopen(req, timeout=timeout) as h:
        return h.read()


def is_expr(i):
    return bool(re.search(r"[-+/*()]", i.split(":", 1)[1] if ":" in i else i)) and not re.search(r"^[A-Z0-9_]+:[A-Z0-9_.]+-[A-Z]{2,}$", i)


def candidates(i):
    ns, code = i.split(":", 1)
    out = list(KNOWN.get(i, []))
    if re.fullmatch(r"[A-Z0-9]{2,10}", code):
        out.append("^" + code)
    suf = VENUE_SUFFIX.get(ns)
    if suf and re.fullmatch(r"[A-Z0-9.]{1,12}", code):
        out.append(code + suf)
    m = re.fullmatch(r"([A-Z0-9]{1,5})1!", code)
    if m and ns in FUT_VENUES:
        out.append(m.group(1) + "=F")
    if ns in FX_VENUES and re.fullmatch(r"[A-Z]{6}", code):
        out.append(code + "=X")
    seen, res = set(), []
    for c in out:
        if c not in seen:
            seen.add(c)
            res.append(c)
    return res[:5]


def tv_scan(ids, r):
    got = {}
    cols = ["close", "description", "currency", "type", "update_mode"]
    for k in range(0, len(ids), 200):
        part = ids[k:k + 200]
        body = json.dumps({"symbols": {"tickers": part, "query": {"types": []}}, "columns": cols}).encode()
        try:
            d = json.loads(http("https://scanner.tradingview.com/global/scan", body,
                                {"Content-Type": "application/json", "Origin": "https://www.tradingview.com",
                                 "Referer": "https://www.tradingview.com/"}))
            for row in d.get("data") or []:
                v = row.get("d") or []
                if v and v[0] is not None:
                    got[row.get("s")] = v
        except Exception as e:  # noqa: BLE001
            r.log(f"scanner batch {k}: {type(e).__name__} {str(e)[:120]}")
        time.sleep(1.0)
    return got


def yahoo(sym):
    try:
        d = json.loads(http(PROXY + "/yf-ohlc?symbol=" + urllib.parse.quote(sym, safe="") +
                            "&range=5d&interval=1d&nowarehouse=1", timeout=30))
        res = ((d.get("chart") or {}).get("result") or [None])[0]
        if not res:
            return None
        cl = [c for c in (((res.get("indicators") or {}).get("quote") or [{}])[0].get("close") or []) if c is not None]
        meta = res.get("meta") or {}
        if not cl:
            return None
        return {"c": cl[-5:], "n": (meta.get("longName") or meta.get("shortName") or "")[:60],
                "cur": meta.get("currency"), "t": (res.get("timestamp") or [0])[-1]}
    except Exception:  # noqa: BLE001
        return None


def close_enough(ref, closes, tol=0.0015):
    try:
        ref = float(ref)
        return ref != 0 and any(abs(float(c) / ref - 1) <= tol for c in closes)
    except Exception:  # noqa: BLE001
        return False


def main():
    from ops_report import report
    import importlib.util
    spec = importlib.util.spec_from_file_location("ops6846", str(ROOT / "aws/ops/STAGED/ops_6846_sp500_chart_route_audit.py"))
    A = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(A)
    import boto3
    from managed_secret import managed_secret
    with report("ops_7985_free_equivalents_probe") as r:
        try:
            s3 = boto3.client("s3")
            blank = json.loads((ROOT / "aws/ops/STAGED/ops_7983_still_blank_after_7735.json").read_text())
            blank = blank if isinstance(blank, list) else blank.get("ids", [])
            fm = json.loads(s3.get_object(Bucket=BUCKET, Key="data/warm/free-lanes/fred-map.json")["Body"].read())
            fred = {k.upper() for k in (fm.get("map") or {})}
            left = [i for i in blank if i.upper() not in fred]
            plain = [i for i in left if ":" in i and not is_expr(i)]
            r.kv(still_blank_7983=len(blank), fred_mapped=len(fred), left=len(left), plain_ids=len(plain))

            tv = tv_scan(plain, r)
            r.kv(tv_scanner_has_value=len(tv))
            by_ns = {}
            for i in plain:
                ns = i.split(":")[0]
                a = by_ns.setdefault(ns, [0, 0])
                a[0] += 1
                a[1] += i in tv
            r.log("namespace: ids / scanner value: " + json.dumps(sorted(by_ns.items(), key=lambda x: -x[1][0])[:45]))

            jobs = [(i, c) for i in plain if i.split(":")[0] != "ECONOMICS" for c in candidates(i)]
            r.kv(yahoo_candidates=len(jobs))
            ys = {}
            uniq = sorted({c for _, c in jobs})
            with ThreadPoolExecutor(8) as ex:
                for c, v in zip(uniq, ex.map(yahoo, uniq)):
                    if v:
                        ys[c] = v
            r.kv(yahoo_answered=len(ys))
            ymatch, yunver = {}, {}
            for i, c in jobs:
                v = ys.get(c)
                if not v:
                    continue
                if i in tv and close_enough(tv[i][0], v["c"]):
                    ymatch.setdefault(i, []).append([c, v["n"], v["cur"], v["c"][-1]])
                elif i not in tv:
                    yunver.setdefault(i, []).append([c, v["n"], v["cur"], v["c"][-1]])
            r.kv(yahoo_price_matched=len(ymatch), yahoo_unverified=len(yunver))

            fkey = managed_secret(("FMP_KEY", "FMP_API_KEY"), ("/justhodl/fmp/api-key",))
            fidx, fq = [], []
            for path, sink in (("index-list", fidx), ("batch-index-quotes", fq)):
                try:
                    d = json.loads(http("https://financialmodelingprep.com/stable/" + path + "?apikey=" + fkey, timeout=60))
                    sink.extend(d if isinstance(d, list) else [])
                except Exception as e:  # noqa: BLE001
                    r.log(f"fmp {path}: {type(e).__name__}")
            r.kv(fmp_index_list=len(fidx), fmp_index_quotes=len(fq))
            fname = {x.get("symbol"): x.get("name") for x in fidx}
            fpx = {x.get("symbol"): x.get("price") for x in fq if x.get("price")}
            fmatch = {}
            for i, v in tv.items():
                if i.split(":")[0] == "ECONOMICS":
                    continue
                for s, p in fpx.items():
                    if close_enough(v[0], [p], 0.001):
                        fmatch.setdefault(i, []).append([s, (fname.get(s) or "")[:60], p])
            r.kv(fmp_price_matched=len(fmatch))

            extra = {}
            for name, url in (("stooq", "https://stooq.com/q/d/l/?s=^ukx&i=d"),
                              ("shiller", "http://www.econ.yale.edu/~shiller/data/ie_data.xls")):
                try:
                    b = http(url, timeout=40)
                    extra[name] = [len(b), b[:80].decode("latin-1")]
                except Exception as e:  # noqa: BLE001
                    extra[name] = [0, f"{type(e).__name__} {str(e)[:80]}"]
            try:
                man = json.loads(s3.get_object(Bucket=BUCKET, Key="data/warm/imf-full/manifest.json")["Body"].read())
                extra["imf_full"] = {k: (v if not isinstance(v, (dict, list)) else str(v)[:200])
                                     for k, v in list(man.items())[:40]} if isinstance(man, dict) else str(man)[:2000]
            except Exception as e:  # noqa: BLE001
                extra["imf_full"] = f"{type(e).__name__}"
            r.log("extra: " + json.dumps(extra)[:3000])

            for i in list(ymatch)[:60]:
                r.log(f"{i} tv={tv[i][0]} {str(tv[i][1])[:40]} -> {ymatch[i]}")
            pack = {"tv": tv, "ymatch": ymatch, "yunver": yunver, "fmatch": fmatch,
                    "fidx": [[x.get("symbol"), x.get("name")] for x in fidx], "left": left, "extra": extra}
            A.embed(r, "pack", pack)
            r.ok("read only")
        except Exception as e:  # noqa: BLE001
            import traceback
            r.fail(f"{type(e).__name__}: {e}")
            r.log(traceback.format_exc()[-1500:])


if __name__ == "__main__":
    main()
