"""FMP lane for TradingView-style watchlist ids (v1.0, 2026-12-13).

Khalid's watchlists hold thousands of TradingView ids that no free feed charts: non-US listings
(XETR:SXR8, TSX:ZLC, KRX:005930), world indexes (TVC:NI225, SIX:SMI), currency crosses
(FX_IDC:NOKHKD) and Cboe / Nasdaq index codes.  His paid FMP plan (Ultimate, already billed)
carries most of them.  This module turns one TradingView id into the FMP spellings of the SAME
instrument, best first, reads FMP's daily history and banks it in S3 so the chart and the
watchlist's price column get exact-id OHLC bars.

Rules:
- Only the same instrument: the same listing (or, for German regional venues FMP does not carry,
  the same security on Xetra/Frankfurt in the same currency), the same index, the same pair.
  Never a proxy ETF, a future for an index, or a different index with a similar name.
- Spreads, futures and economic codes are not handled here.
- The FMP key never leaves this module and is never logged.
"""
import gzip
import json
import os
import re
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timedelta, timezone

VERSION = "fmp-lane.v1.1"
STABLE = "https://financialmodelingprep.com/stable"
ROOT = "data/warm/fmp-tv/"          # banked FMP histories, one gzip JSON per TradingView id
FRESH_S = 6 * 3600                  # a bank younger than this is served without asking FMP
NEG_S = 24 * 3600                   # an id FMP does not carry is not asked again for a day

# venue -> FMP suffixes, best first.  German regional venues fall back to the Xetra / Frankfurt
# listing of the same security (same ISIN, same currency) when FMP has no row for the venue.
SUFFIX = {
    "LSE": [".L"], "LSIN": [".L"], "AQUISUK": [], "XETR": [".DE", ".F"], "FWB": [".F", ".DE"],
    "BER": [".BE", ".DE", ".F"], "SWB": [".SG", ".DE", ".F"], "MUN": [".MU", ".DE", ".F"],
    "DUS": [".DU", ".DE", ".F"], "HAM": [".HM", ".DE", ".F"], "HAN": [".HA", ".DE", ".F"],
    "TRADEGATE": [".DE", ".F"], "GETTEX": [".MU", ".DE", ".F"], "LS": [".DE", ".F"], "LSX": [".DE", ".F"],
    "EURONEXT": [".PA", ".AS", ".BR", ".LS", ".IR", ".OL"], "MIL": [".MI"], "EUROTLX": [".MI"],
    "BME": [".MC"], "SIX": [".SW"], "VIE": [".VI"], "OMXSTO": [".ST"], "OMXCOP": [".CO"],
    "OMXHEX": [".HE"], "OMXICE": [".IC"], "OSL": [".OL"], "GPW": [".WA"], "PSECZ": [".PR"],
    "ATHEX": [".AT"], "BET": [".BD"], "TSX": [".TO"], "TSXV": [".V"], "CSE": [".CN"], "NEO": [".NE"],
    "ASX": [".AX"], "NZX": [".NZ"], "HKEX": [".HK"], "TSE": [".T"], "KRX": [".KS", ".KQ"],
    "TWSE": [".TW"], "TPEX": [".TWO"], "SSE": [".SS"], "SZSE": [".SZ"], "NSE": [".NS"],
    "BSE": [".BO"], "SGX": [".SI"], "MYX": [".KL"], "SET": [".BK"], "IDX": [".JK"],
    "BMFBOVESPA": [".SA"], "BMV": [".MX"], "JSE": [".JO"], "TASE": [".TA"], "TADAWUL": [".SR"],
    "BIST": [".IS"], "BCBA": [".BA"], "BCS": [".SN"], "HOSE": [".VN"], "HNX": [".VN"],
    "LUXSE": [], "QSE": [".QA"], "DFM": [".AE"], "ADX": [".AE"],
}
US_VENUES = {"NASDAQ", "NYSE", "AMEX", "NYSEARCA", "ARCA", "BATS", "CBOE", "OTC", "NYSEMKT", "IEX"}
FX_VENUES = {"FX", "FX_IDC", "OANDA", "FOREXCOM", "SAXO", "FXCM", "PEPPERSTONE", "CAPITALCOM", "ICMARKETS",
             "VANTAGE", "CMCMARKETS", "ACTIVTRADES", "EIGHTCAP", "BLACKBULL", "FXOPEN", "GLOBALPRIME",
             "SWISSQUOTE", "IBKR", "EASYMARKETS", "TVC", "SPREADEX", "MARKETSCOM", "KRAKEN"}
# the same index under TradingView's code and FMP's symbol (checked against FMP's index list)
INDEX = {
    # ids whose chart bank stopped on 2026-12-15 with the held TradingView engine; their newer days come from FMP
    "I:SPX": "^GSPC", "I:NDX": "^NDX", "TVC:US10Y": "^TNX", "US:^TNX": "^TNX", "US:^TYX": "^TYX", "US:^IRX": "^IRX", "US:^MOVE": "^MOVE",
    "SP:SPX": "^GSPC", "SPCFD:SPX": "^GSPC", "TVC:SPX": "^GSPC", "CBOE:SPX": "^GSPC", "INDEX:SPX": "^GSPC",
    "DJ:DJI": "^DJI", "TVC:DJI": "^DJI", "DJCFD:DJI": "^DJI", "DJ:DJT": "^DJT", "DJ:DJU": "^DJU",
    "NASDAQ:NDX": "^NDX", "TVC:NDX": "^NDX", "NASDAQ:IXIC": "^IXIC", "TVC:IXIC": "^IXIC",
    "RUSSELL:RUT": "^RUT", "TVC:RUT": "^RUT", "RUSSELL:RUI": "^RUI", "RUSSELL:RUA": "^RUA",
    "CBOE:VIX": "^VIX", "TVC:VIX": "^VIX", "CBOE:VIX3M": "^VIX3M", "CBOE:VVIX": "^VVIX", "CBOE:SKEW": "^SKEW",
    "CBOE:VIX9D": "^VIX9D", "CBOE:VIX1D": "^VIX1D", "CBOE:VXN": "^VXN", "CBOE:OVX": "^OVX", "CBOE:GVZ": "^GVZ",
    "CBOE:RVX": "^RVX", "CBOE:VXD": "^VXD", "CBOE:BXM": "^BXM", "CBOE:PUT": "^PUT",
    "TVC:UKX": "^FTSE", "FTSE:UKX": "^FTSE", "FTSE:MCX": "^FTMC", "FTSE:ASX": "^FTAS", "FTSE:NMX": "^FTLC",
    "TVC:DAX": "^GDAXI", "XETR:DAX": "^GDAXI", "XETR:MDAX": "^MDAXI", "XETR:SDAX": "^SDAXI", "XETR:TDXP": "^TECDAX",
    "TVC:DEU40": "^GDAXI", "TVC:CAC40": "^FCHI", "EURONEXT:PX1": "^FCHI", "TVC:CAC": "^FCHI",
    "TVC:SX5E": "^STOXX50E", "STOXX:SX5E": "^STOXX50E", "TVC:SXXP": "^STOXX", "STOXX:SXXP": "^STOXX",
    "TVC:NI225": "^N225", "INDEX:NKY": "^N225", "TVC:NKY": "^N225", "TSE:TOPIX": "^TOPX", "TVC:TOPIX": "^TOPX",
    "TVC:HSI": "^HSI", "HSI:HSI": "^HSI", "HSI:HSCEI": "^HSCE", "HSI:HSTECH": "^HSTECH",
    "TVC:KOSPI": "^KS11", "KRX:KOSPI": "^KS11", "KRX:KOSDAQ": "^KQ11", "KRX:KOSPI200": "^KS200",
    "TWSE:TAIEX": "^TWII", "TVC:TAIEX": "^TWII", "TWSE:IX0001": "^TWII",
    "TVC:SHCOMP": "000001.SS", "SSE:000001": "000001.SS", "SSE:000300": "000300.SS", "SZSE:399001": "399001.SZ",
    "SZSE:399006": "399006.SZ", "NSE:NIFTY": "^NSEI", "NSE:BANKNIFTY": "^NSEBANK", "NSE:INDIAVIX": "^INDIAVIX",
    "NSE:CNXSMALLCAP": "^CNXSC", "BSE:SENSEX": "^BSESN", "TVC:SENSEX": "^BSESN",
    "ASX:XJO": "^AXJO", "ASX:XAO": "^AORD", "TVC:XJO": "^AXJO", "TSX:TSX": "^GSPTSE", "TVC:TSX": "^GSPTSE",
    "BMFBOVESPA:IBOV": "^BVSP", "TVC:IBOV": "^BVSP", "BMV:ME": "^MXX", "SIX:SMI": "^SSMI", "TVC:SMI": "^SSMI",
    "SIX:SPIEX": "^SSHI", "EURONEXT:AEX": "^AEX", "TVC:AEX": "^AEX", "EURONEXT:BEL20": "^BFX",
    "EURONEXT:PSI20": "PSI20.LS", "BME:IBC": "^IBEX", "TVC:IBEX35": "^IBEX", "MIL:FTSEMIB": "FTSEMIB.MI",
    "OMXSTO:OMXS30": "^OMX", "OMXCOP:OMXC25": "^OMXC25", "OMXHEX:OMXH25": "^OMXH25", "TVC:STI": "^STI",
    "SET:SET": "^SET.BK", "IDX:COMPOSITE": "^JKSE", "MYX:FBMKLCI": "^KLSE", "NZX:NZ50": "^NZ50",
    "TASE:TA125": "^TA125.TA", "BIST:XU100": "XU100.IS", "VIE:ATX": "^ATX", "TVC:DXY": "DX-Y.NYB",
    "CAPITALCOM:US30": "^DJI", "CAPITALCOM:HK50": "^HSI", "PEPPERSTONE:HK50": "^HSI", "CAPITALCOM:EU50": "^STOXX50E",
    "OANDA:DE30EUR": "^GDAXI", "OANDA:HK33HKD": "^HSI", "OANDA:AU200AUD": "^AXJO", "CAPITALCOM:HSTECH": "^HSTECH",
    "TVC:GOLD": "XAUUSD", "TVC:SILVER": "XAGUSD", "FOREXCOM:XAUUSD": "XAUUSD", "FOREXCOM:XAGUSD": "XAGUSD",
}
_NUM = re.compile(r"^\d+$")


def plain(tv_id):
    """True for a single EXCHANGE:SYMBOL id this lane may try (no spreads, no futures)."""
    if not isinstance(tv_id, str) or ":" not in tv_id or len(tv_id) > 60:
        return False
    if re.search(r"[\s/*+()]", tv_id) or re.search(r"-[A-Z0-9_]+:", tv_id) or tv_id[0].isdigit():
        return False
    bare = tv_id.split(":", 1)[1]
    return bool(bare) and not bare.endswith("!") and not re.search(r"[FGHJKMNQUVXZ]20\d\d$", bare)


def candidates(tv_id):
    """FMP spellings of the same instrument, best first (empty when this lane does not apply)."""
    tv = (tv_id or "").strip().upper()
    if not plain(tv):
        return []
    if tv in INDEX:
        return [INDEX[tv]]
    ex, bare = tv.split(":", 1)
    out = []
    if ex in US_VENUES:
        out.append(bare.replace(".", "-").replace("/", "-"))
        if ex in ("CBOE", "NASDAQ") and re.match(r"^[A-Z0-9]{2,12}$", bare):
            out.append("^" + bare)                       # Cboe and Nasdaq index codes are FMP's codes after ^
    elif ex in FX_VENUES:
        if re.match(r"^[A-Z]{6}$", bare):
            out.append(bare)
    elif ex in SUFFIX:
        sym = bare
        if ex == "HKEX" and _NUM.match(sym):
            sym = sym.lstrip("0").zfill(4)
        if ex in ("LSE", "SIX", "TSX", "NEO", "TSXV") and "." in sym:
            head, _, tail = sym.partition(".")
            sym = head if tail in ("USD", "EUR", "GBP", "CHF", "CAD") else head + "-" + tail
        sym = sym.replace(".", "-")
        for suf in SUFFIX[ex]:
            out.append(sym + suf)
    seen, uniq = set(), []
    for s in out:
        if s and s not in seen:
            seen.add(s)
            uniq.append(s)
    return uniq


CHANGES = "data/ticker-changes.json"     # old ticker -> the one the same listing trades under now (justhodl-reference-shelf, daily)
_CHANGED = {"at": 0.0, "map": {}}


def now_called(s3, bucket, tv_id):
    """The ticker a US listing trades under today when it only changed its letters (NYSE:BK -> BNY since 2026-05-21), else None."""
    ex, _, bare = str(tv_id or "").upper().partition(":")
    if ex not in US_VENUES or not bare:
        return None
    if time.time() - _CHANGED["at"] > 3600:
        _CHANGED["at"] = time.time()
        try:
            raw = s3.get_object(Bucket=bucket, Key=CHANGES)["Body"].read()
            _CHANGED["map"] = json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw).get("renamed") or {}
        except Exception:  # noqa: BLE001 - without the list an id is asked under its own letters, as before
            pass
    to = (_CHANGED["map"].get(bare) or {}).get("to")
    return str(to).replace(".", "-") if to else None


def _before_the_change(rows, old):
    """FMP usually moves a listing's whole history to the new ticker; for some (PSKY to SKYD) the new one starts on the day of the
    change.  Then the days before come from the old ticker, only when its last close sits next to the new ticker's first one."""
    if not rows or rows[0][0] < _CHANGED["map"].get(old.replace("-", "."), {}).get("on", "9999"):
        return rows
    try:
        older = [r for r in history(old) if r[0] < rows[0][0]]
    except RuntimeError:
        return rows
    if not older:
        return rows
    away = (datetime.fromisoformat(rows[0][0]) - datetime.fromisoformat(older[-1][0])).days
    return older + rows if away <= 7 and abs(rows[0][4] / older[-1][4] - 1) <= 0.25 else rows


def key():
    return os.environ.get("FMP_KEY") or os.environ.get("FMP_API_KEY") or ""


def _get(path, params, timeout=20):
    k = key()
    if not k:
        raise RuntimeError("FMP key not configured")
    qs = urllib.parse.urlencode(dict(params, apikey=k))
    req = urllib.request.Request("%s/%s?%s" % (STABLE, path, qs), headers={"User-Agent": "justhodl-symdir-fmp-lane"})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as h:
            return json.loads(h.read() or b"null")
    except urllib.error.HTTPError as e:              # never echo the URL (it carries the key)
        raise RuntimeError("FMP HTTP %s on %s" % (e.code, path)) from None
    except Exception as e:  # noqa: BLE001
        raise RuntimeError("FMP %s on %s" % (type(e).__name__, path)) from None


def _page(fmp_symbol, to=None):
    params = {"symbol": fmp_symbol, "from": "1980-01-01"}
    if to:
        params["to"] = to
    rows = _get("historical-price-eod/full", params)
    if isinstance(rows, dict):
        rows = rows.get("historical") or []
    return rows or []


def history(fmp_symbol, pages=4):
    """FMP daily history as OHLC rows [YYYY-MM-DD, o, h, l, c, vol], oldest first; [] when FMP has none.
    FMP answers at most 5,000 rows a call (about 20 years), so a full page asks again for the years before it."""
    rows = _page(fmp_symbol)
    batch = rows
    for _ in range(pages - 1):
        if len(batch) < 4900:
            break
        first = min(str(r.get("date"))[:10] for r in batch if isinstance(r, dict) and r.get("date"))
        prev = (datetime.fromisoformat(first) - timedelta(days=1)).date().isoformat()
        try:
            batch = _page(fmp_symbol, to=prev)
        except RuntimeError:
            break
        rows = list(rows) + list(batch)
    out = {}
    for r in rows or []:
        try:
            d = str(r["date"])[:10]
            o, h, lo, c = (float(r[x]) for x in ("open", "high", "low", "close"))
        except Exception:  # noqa: BLE001
            continue
        if not (c > 0 and h >= lo):
            continue
        o = o if o > 0 else c
        h, lo = max(h, o, c), min(lo, o, c)
        v = r.get("volume")
        out[d] = [d, o, h, lo, c, float(v) if isinstance(v, (int, float)) else None]
    return [out[d] for d in sorted(out)]


def batch_quote(symbols):
    """{fmp_symbol: quote row} for the symbols FMP knows (100 per call)."""
    got = {}
    syms = [s for s in symbols if s]
    for i in range(0, len(syms), 100):
        part = syms[i:i + 100]
        try:
            rows = _get("batch-quote", {"symbols": ",".join(part)}, timeout=30)
        except RuntimeError:
            rows = []
        for r in rows or []:
            if isinstance(r, dict) and r.get("symbol"):
                got[r["symbol"].upper()] = r
        time.sleep(0.15)
    return got


def _s3_key(tv_id):
    return ROOT + re.sub(r"[^A-Za-z0-9_.\-!]", "__", tv_id.upper()) + ".json.gz"


def _read(s3, bucket, tv_id):
    try:
        o = s3.get_object(Bucket=bucket, Key=_s3_key(tv_id))
        doc = json.loads(gzip.decompress(o["Body"].read()))
        return doc, (datetime.now(timezone.utc) - o["LastModified"]).total_seconds()
    except Exception:  # noqa: BLE001
        return None, None


def _write(s3, bucket, tv_id, doc):
    try:
        s3.put_object(Bucket=bucket, Key=_s3_key(tv_id), Body=gzip.compress(json.dumps(doc, separators=(",", ":")).encode()),
                      ContentType="application/json", ContentEncoding="gzip", CacheControl="max-age=3600")
    except Exception:  # noqa: BLE001
        pass


def bars(s3, bucket, tv_id, refresh=False):
    """The banked FMP history for one TradingView id: {"fmp_symbol", "ohlc", "as_of"} or None.

    Serves a bank younger than FRESH_S; otherwise asks FMP (each candidate in order, first with 8+
    bars wins) and re-banks.  When FMP fails, an older bank is still served.  An id FMP does not
    carry is remembered for NEG_S so the watchlist does not ask FMP again on every refresh."""
    cands = candidates(tv_id)
    if not cands:
        return None
    to = now_called(s3, bucket, tv_id)
    if to:
        cands = [to] + [c for c in cands if c != to]    # the same company or fund: its whole history now sits under the new letters
    doc, age = _read(s3, bucket, tv_id)
    if doc is not None and to and doc.get("fmp_symbol") != to:
        age = None                                      # banked under the old letters, where it stopped
    if doc is not None and age is not None and not refresh:
        if doc.get("ohlc") and age < FRESH_S:
            return doc
        if not doc.get("ohlc") and age < NEG_S:
            return None
    if not key():
        return doc if doc and doc.get("ohlc") else None
    tried = []
    for sym in cands:
        try:
            rows = history(sym)
        except RuntimeError as e:
            tried.append("%s: %s" % (sym, str(e)[:60]))
            if doc and doc.get("ohlc"):
                return doc                              # FMP unreachable: the older bank still answers
            continue
        if sym == to:
            rows = _before_the_change(rows, tv_id.split(":", 1)[1].upper().replace(".", "-"))
        if len(rows) >= 8:
            new = {"tv_symbol": tv_id.upper(), "fmp_symbol": sym, "ohlc": rows, "as_of": datetime.now(timezone.utc).isoformat(timespec="seconds"),
                   "version": VERSION, "source": "FMP daily history (%s)" % sym}
            _write(s3, bucket, tv_id, new)
            return new
        tried.append("%s: %d bars" % (sym, len(rows)))
    if doc and doc.get("ohlc"):
        return doc
    _write(s3, bucket, tv_id, {"tv_symbol": tv_id.upper(), "ohlc": [], "tried": tried, "as_of": datetime.now(timezone.utc).isoformat(timespec="seconds"), "version": VERSION})
    return None
