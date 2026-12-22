"""justhodl-symbol-feed v1.0 ops4136 — bulk yahoo-chart resolver for the
classes FinViz can't price: intl equities (suffix map), OANDA FX (=X),
SSE numerics (.SS), major indices. Rotating 700/run cap; self-completing.
Writes data/symbol-feed.json keyed by BARE symbol."""
import json
import re
import time
import urllib.request
from datetime import datetime, timezone

import boto3

MARKER = "symbol-feed v1.8 ops4210 root-admit"
S3 = boto3.client("s3")
BUCKET = "justhodl-dashboard-live"
UA = {"User-Agent": "Mozilla/5.0 (X11; Linux x86_64)"}

SUFFIX = {"SGX": ".SI", "LSE": ".L", "SIX": ".SW", "SWB": ".SG",
          "TRADEGATE": ".DE", "XETR": ".DE", "FWB": ".F", "TWSE": ".TW",
          "TPEX": ".TWO", "HKEX": ".HK", "KRX": ".KS", "TSE": ".T",
          "JPX": ".T", "ASX": ".AX", "TSX": ".TO", "TSXV": ".V",
          "BMV": ".MX", "BIST": ".IS", "OMXSTO": ".ST", "OMXHEX": ".HE",
          "OMXCOP": ".CO", "OSL": ".OL", "BME": ".MC", "MIL": ".MI",
          "SSE": ".SS", "SZSE": ".SZ", "NSE": ".NS", "BSE": ".BO",
          "IDX": ".JK", "SET": ".BK", "MYX": ".KL", "HOSE": ".VN",
          "TASE": ".TA", "EGX": ".CA", "JSE": ".JO", "BVMF": ".SA",
          "BCBA": ".BA", "BVL": ".LM", "WSE": ".WA", "GPW": ".WA"}
EURONEXT_TRY = (".PA", ".AS", ".BR", ".LS")
INDEXY = {"FTSE", "DJ", "HSI", "USI", "SPCFD", "INDEX", "SP", "NASDAQ100"}
FUTEX = {"CME", "CME_MINI", "CBOT", "NYMEX", "COMEX", "ICEUS", "ICEEUR",
         "EUREX", "CBOT_MINI", "COMEX_MINI", "NYMEX_MINI"}
FUT_ROOT = {"BRN": "BZ", "GAS": "NG", "GOLD": "GC", "SILVER": "SI"}
CRYPTX = {"BINANCE", "COINBASE", "BITSTAMP", "KRAKEN", "BYBIT", "OKX",
          "BITFINEX", "GEMINI", "CRYPTO"}
INDEX_MAP = {"FTSE:UKX": "^FTSE", "DJ:DJI": "^DJI", "HSI:HSI": "^HSI",
             "SSE:000001": "000001.SS", "XETR:DAX": "^GDAXI",
             "TVC:NI225": "^N225", "TVC:SPX": "^GSPC"}


_D = {"ms": 500}
_EO = {}
EOMAP = {"LSE": ".LSE", "XETR": ".XETRA", "FWB": ".F", "SIX": ".SW",
         "TSX": ".TO", "TSXV": ".V", "ASX": ".AU", "NSE": ".NSE",
         "BSE": ".BSE", "HKEX": ".HK", "TWSE": ".TW", "KRX": ".KO",
         "TSE": ".TSE", "JPX": ".TSE", "BME": ".MC", "BIT": ".MI",
         "OMXSTO": ".ST", "OMXCOP": ".CO", "OMXHEX": ".HE",
         "OSL": ".OL", "WSE": ".WAR", "BMV": ".MX", "BOVESPA": ".SA",
         "B3": ".SA", "JSE": ".JSE", "TADAWUL": ".SR", "IDX": ".JK",
         "SET": ".BK", "MYX": ".KLSE", "SGX": ".SG"}


def eodhd_price(code):
    import boto3 as _b3
    if "k" not in _EO:
        try:
            _EO["k"] = _b3.client("ssm").get_parameter(
                Name="/justhodl/eodhd_api",
                WithDecryption=True)["Parameter"]["Value"]
        except Exception:
            _EO["k"] = None
    if not _EO["k"]:
        return None
    try:
        req = urllib.request.Request(
            "https://eodhd.com/api/real-time/" + code
            + "?api_token=" + _EO["k"] + "&fmt=json",
            headers={"User-Agent": "Mozilla/5.0"})
        with urllib.request.urlopen(req, timeout=12) as r:
            j = json.loads(r.read().decode())
        c = j.get("close")
        if isinstance(c, (int, float)):
            return float(c)
    except Exception:
        pass
    return None



def quotes(batch):
    """{symbol: (price, day the market last traded it)} for up to 20 symbols in one call."""
    url = ("https://query1.finance.yahoo.com/v7/finance/spark?symbols="
           + ",".join(urllib.request.quote(s) for s in batch) + "&range=1d&interval=1d")
    with urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=15) as r:
        doc = json.loads(r.read().decode("utf-8", "ignore"))
    out = {}
    for row in ((doc.get("spark") or {}).get("result") or []):
        meta = ((row.get("response") or [{}])[0] or {}).get("meta") or {}
        px, at = meta.get("regularMarketPrice"), meta.get("regularMarketTime")
        if isinstance(px, (int, float)) and px and isinstance(at, (int, float)):
            out[row.get("symbol")] = (float(px), datetime.fromtimestamp(at, timezone.utc).isoformat()[:16])
    return out


def order(tg, store):
    """Never tried first, then whoever was tried longest ago: a symbol that fails
    goes to the back, so dead tickers can't hold the queue (they did from July)."""
    def last(k):
        r = store.get(k) or {}
        return str(r.get("tried") or r.get("asof") or "")
    return sorted(tg, key=last)


def chart_price(ysym):
    try:
        req = urllib.request.Request(
            "https://query1.finance.yahoo.com/v8/finance/chart/"
            + urllib.request.quote(ysym) + "?range=1d&interval=1d",
            headers=UA)
        with urllib.request.urlopen(req, timeout=8) as r:
            t = r.read().decode("utf-8", "ignore")
        m = re.search(r'"regularMarketPrice":([\d\.eE\+\-]+)', t)
        if m:
            _D["ms"] = max(350, int(_D["ms"] * 0.9))
            return float(m.group(1))
    except Exception:
        pass
    _D["ms"] = min(8000, _D["ms"] * 2)   # ops4160 AIMD: Yahoo walls bursts
    return None


def targets():
    wl = json.loads(S3.get_object(Bucket=BUCKET,
                                  Key="data/tv-watchlists.json")["Body"].read())
    lists = wl.get("lists") or wl.get("watchlists") or []
    out = {}
    for l in lists:
        for sy in l.get("symbols") or []:
            sy = str(sy)
            if ":" not in sy or sy in out:
                continue
            ex, bare = sy.split(":", 1)
            if sy in INDEX_MAP:
                out[sy] = [INDEX_MAP[sy]]
            elif ex == "OANDA" and re.fullmatch(r"[A-Z]{6}", bare):
                out[sy] = [bare + "=X"]
            elif ex == "EURONEXT":
                out[sy] = [bare + sfx for sfx in EURONEXT_TRY]
            elif ex in ("AMEX", "NASDAQ", "NYSE", "OTC", "BATS",
                        "CBOE", "ARCA"):
                cands = [bare]
                if "." in bare:
                    cands.append(bare.replace(".", "-"))
                out[sy] = cands
            elif ex in SUFFIX:
                out[sy] = [bare + SUFFIX[ex]]
            elif ex in INDEXY:
                cands = ["^" + bare]
                if bare.isdigit():
                    cands.append(bare + ".SS")
                out[sy] = cands
            elif ex in FUTEX:
                m3 = re.match(r"([A-Z0-9]{1,4})1!$", bare)
                if m3:
                    root = FUT_ROOT.get(m3.group(1), m3.group(1))
                    out[sy] = [root + "=F"]
            elif ex in CRYPTX:
                m4 = re.match(r"([A-Z0-9]{2,10}?)(USDT|USD|PERP)$", bare)
                if m4:
                    out[sy] = [m4.group(1) + "-USD"]
    return out


def lambda_handler(event, context):
    t0 = time.time()
    try:
        prev = json.loads(S3.get_object(
            Bucket=BUCKET, Key="data/symbol-feed.json")["Body"].read())
        store = prev.get("prices") or {}
    except Exception:
        store = {}
    tg = targets()
    # ops4210 root admission: artifact-NFS bare futures roots
    try:
        art = json.loads(S3.get_object(
            Bucket=BUCKET, Key="data/tradingview.json")["Body"].read())
        for r9 in art.get("symbols") or []:
            s9 = str(r9.get("symbol") or "")
            m9 = re.match(r"^([A-Z0-9]{1,4})1!$", s9)
            if m9 and r9.get("status") in ("NO_FREE_SOURCE",
                                           "PENDING_RESOLUTION") \
                    and s9 not in tg:
                root9 = m9.group(1)
                cands9 = [root9 + "=F", "^" + root9]
                if root9 == "DX":
                    cands9 = ["DX-Y.NYB", "DX=F"]
                if root9 == "DJIA":
                    cands9 = ["^DJI"]
                tg[s9] = cands9
    except Exception:
        pass
    todo = order(tg, store)
    ok = err = walls = 0
    # Twenty symbols a call: the whole list is read every day in about 230 calls.
    pairs = [(full, y) for full in todo for y in (tg[full] if (store.get(full) or {}).get("ysym") not in tg[full]
                                                  else [(store.get(full) or {})["ysym"]])]
    done, stamp = set(), datetime.now(timezone.utc).isoformat()[:16]
    for i in range(0, len(pairs), 20):
        if time.time() - t0 > 170 or walls >= 4:
            break
        chunk = [p for p in pairs[i:i + 20] if p[0] not in done]
        if not chunk:
            continue
        try:
            got = quotes(sorted({y for _, y in chunk}))
            walls = 0
        except Exception as e:
            walls += 1
            err += 1
            if err <= 3:
                print("[symbol-feed] batch refused: %s" % str(e)[:90])
            time.sleep(4 * walls)
            continue
        for full, y in chunk:
            bare = full.split(":", 1)[1] if ":" in full else full
            if y in got and full not in done:
                done.add(full)
                ok += 1
                store[full] = {"value": round(got[y][0], 4), "ysym": y, "asof": got[y][1], "tried": stamp}
                store[bare] = store[full]
            elif full not in done:
                store.setdefault(full, {"miss": True})["tried"] = stamp
        time.sleep(0.25)
    print("[symbol-feed] batches: %d prices, %d refused" % (ok, err))
    singles = [k for k in todo if k not in done and (store.get(k) or {}).get("tried") != stamp]
    for full in singles[:500]:
        time.sleep(_D["ms"] / 1000.0)
        if time.time() - t0 > 215:
            break
        # ops4210 admits bare futures roots ("ES1!") with no EXCHANGE: prefix; splitting on ":"
        # raised IndexError on the first such key and killed every daily run (21/21 errors, Oct 2026).
        bare = full.split(":", 1)[1] if ":" in full else full
        pv = None
        used = None
        for ysym in tg[full]:
            pv = chart_price(ysym)
            if pv is not None:
                used = ysym
                break
        if pv is None:
            err += 1
            store.setdefault(full, {"miss": True})["tried"] = stamp
            store.setdefault(bare, {"miss": True})
            continue
        ok += 1
        store[full] = {"value": round(pv, 4), "ysym": used,
                       "asof": datetime.now(timezone.utc)
                       .isoformat()[:16], "tried": stamp}
        store[bare] = store[full]
    # ops4200 EODHD miss-retry tier
    retried = 0
    for full in list(store):
        if time.time() - t0 > 235 or retried >= 300:
            break
        v0 = store.get(full)
        if not (isinstance(v0, dict) and v0.get("miss")
                and ":" in full):
            continue
        ex0, bare0 = full.split(":", 1)
        eoc = None
        if ex0 in EOMAP:
            eoc = bare0 + EOMAP[ex0]
        elif ex0 in ("FTSE", "DJ", "USI", "SPCFD", "INDEX"):
            eoc = bare0 + ".INDX"
        elif bare0.isdigit() and len(bare0) == 6:
            eoc = bare0 + (".SHE" if bare0.startswith(("0", "3"))
                           else ".SHG")
        if not eoc:
            continue
        retried += 1
        pv = eodhd_price(eoc)
        if pv is not None:
            rec0 = {"value": round(pv, 4), "ysym": "eodhd:" + eoc,
                    "asof": datetime.now(timezone.utc).isoformat()[:16]}
            store[full] = rec0
            store[bare0] = rec0
            ok += 1
        time.sleep(0.15)
    doc = {"generated_at": datetime.now(timezone.utc).isoformat(),
           "marker": MARKER, "targets": len(tg),
           "resolved": sum(1 for v in store.values()
                           if isinstance(v, dict) and "value" in v),
           "prices": store, "run_ok": ok, "run_err": err,
           "elapsed_s": round(time.time() - t0, 1)}
    S3.put_object(Bucket=BUCKET, Key="data/symbol-feed.json",
                  Body=json.dumps(doc).encode(),
                  ContentType="application/json", CacheControl="max-age=600")
    print("[symbol-feed] ok=%d err=%d resolved=%d/%d %.0fs"
          % (ok, err, doc["resolved"], len(tg), doc["elapsed_s"]))
    return {"ok": ok, "err": err, "resolved": doc["resolved"]}
