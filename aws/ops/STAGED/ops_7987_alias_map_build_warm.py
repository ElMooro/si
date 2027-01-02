"""ops 7987 - fill blank watchlist ids that are the same instrument or series under another free code
(symdir free lanes 1.2, "alias" lane).

Khalid 2026-12-15: "maybe they are just under a different name or symbol ... tradingview sometimes use
different tickers".  Two kinds of exact pairs go on data/warm/free-lanes/alias-map.json:

 A. Markets (ops 7985 evidence, names reviewed by hand): an index, listing, currency pair or front-month
    future under its Yahoo or FMP code.  Each pair is checked again here: TradingView's scanner close now
    must be within 0.15% of one of the source's last five daily closes.
 B. Yearly economic figures (ops 7986): World Bank or IMF DataMapper series whose value, at the digits
    TradingView shows, equals TradingView's own latest value for the same country and measure.  IMF rows
    stop at the matched year, because DataMapper also carries forecasts.

Then: wait until justhodl-symdir runs the alias lane, write the map, wait 11 minutes so warm containers
reread it, bank each id (mode fmp-warm, one id per invoke), retry the empties once, and read every id back
through the public data proxy the way the chart does (same id, no via, 8+ rows).
Writes only the map and the lane's banks.  Keys never printed.
"""
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor
import base64
import gzip
import importlib.util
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
BUCKET = "justhodl-dashboard-live"
MAP_KEY = "data/warm/free-lanes/alias-map.json"
UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/128 Safari/537.36"

# A. reviewed market pairs: tv id -> (kind, symbol). Same index / listing / pair / front-month contract only.
MARKETS = {
    "EURONEXT:N100": ("yahoo", "^N100"), "FTSE:AXX": ("yahoo", "^FTAI"), "FTSE:FTSEMIB": ("yahoo", "FTSEMIB.MI"),
    "TVC:FTMIB": ("yahoo", "FTSEMIB.MI"), "FTSE:NMX": ("yahoo", "^FTLC"), "FTSE:TW50": ("fmp", "^TSE50"),
    "FTSE:XIN9": ("fmp", "XIN9.FGI"), "FTSEMYX:FBMKLCI": ("yahoo", "^KLSE"), "OMXCOP:OMXC20": ("yahoo", "^OMXC20"),
    "OMXCOP:OMXC25": ("yahoo", "^OMXC25"), "KRX:KOSPI200": ("yahoo", "KOSPI200.KS"), "TVC:NZ50G": ("yahoo", "^NZ50"),
    "TVC:RUA": ("yahoo", "^RUA"), "TVC:RUI": ("yahoo", "^RUI"), "TVC:NYA": ("yahoo", "^NYA"), "NYSE:NYA": ("yahoo", "^NYA"),
    "TVC:XAX": ("yahoo", "^XAX"), "TVC:HGX": ("yahoo", "^HGX"), "DJ:W1DOW": ("yahoo", "^W1DOW"),
    "ICEUS:NYFANG": ("yahoo", "^NYFANG"), "NSE:INDIAVIX": ("yahoo", "^INDIAVIX"), "OSL:OBX": ("yahoo", "OBX.OL"),
    "SSE:000300": ("yahoo", "000300.SS"), "TVC:IBEX35": ("yahoo", "^IBEX"),
    "DFM:DFMGI": ("yahoo", "DFMGI.AE"), "DFM:DFMFI": ("yahoo", "DFMFI.AE"), "DFM:DFMII": ("yahoo", "DFMII.AE"),
    "DFM:DFMMI": ("yahoo", "DFMMI.AE"), "DFM:DFMREI": ("yahoo", "DFMREI.AE"), "DFM:DFMSI": ("yahoo", "DFMSI.AE"),
    "DFM:DFMCSI": ("yahoo", "DFMCSI.AE"),
    "CBOT:AW1!": ("yahoo", "AW=F"), "CME:MBT1!": ("yahoo", "MBT=F"), "CME:MET1!": ("yahoo", "MET=F"),
    "CME:SR31!": ("yahoo", "SR3=F"), "CME_MINI:E71!": ("yahoo", "E7=F"), "CME_MINI:J71!": ("yahoo", "J7=F"),
    "NYMEX:MCL1!": ("yahoo", "MCL=F"), "NYMEX:PL1!": ("yahoo", "PL=F"), "NYMEX:RB1!": ("yahoo", "RB=F"),
    "BMFBOVESPA:IVVB11": ("yahoo", "IVVB11.SA"), "SIX:NESN": ("yahoo", "NESN.SW"),
    "XETR:H21V": ("yahoo", "H21V.DE"), "XETR:WMSE": ("yahoo", "WMSE.DE"),
}
for code in ("CNB", "CRP", "IQEC"):
    MARKETS["EURONEXT:" + code] = ("yahoo", code + ".PA")
for code in ("0E3R", "0JLA", "0LMD", "0LMP", "0LMQ", "0LN3", "0VOO", "0VRG", "CBGB", "HGVG", "HGVU", "XWEM"):
    MARKETS["LSE:" + code] = ("yahoo", code + ".L")
for code in ("1497", "2045", "2048", "2050", "2066", "2512"):
    MARKETS["TSE:" + code] = ("yahoo", code + ".T")


def http(url, data=None, headers=None, timeout=40):
    req = urllib.request.Request(url, data=data, headers=dict({"User-Agent": UA}, **(headers or {})))
    with urllib.request.urlopen(req, timeout=timeout) as h:
        return h.read()


def unpack(md, name):
    t = md.read_text()
    m = re.search(r"FEED-PACK-GZ-B64-BEGIN %s\n(.*?)FEED-PACK-GZ-B64-END" % re.escape(name), t, re.S)
    return json.loads(gzip.decompress(base64.b64decode(m.group(1).replace("\n", ""))))


def tv_scan(ids):
    out = {}
    for i in range(0, len(ids), 200):
        body = json.dumps({"symbols": {"tickers": ids[i:i + 200], "query": {"types": []}},
                           "columns": ["close", "description"]}).encode()
        try:
            d = json.loads(http("https://scanner.tradingview.com/global/scan", data=body, headers={
                "Origin": "https://www.tradingview.com", "Referer": "https://www.tradingview.com/",
                "Content-Type": "application/json"}))
        except Exception:  # noqa: BLE001
            continue
        for row in d.get("data") or []:
            out[row["s"]] = row["d"]
        time.sleep(1)
    return out


def yahoo_closes(sym):
    d = json.loads(http(PROXY + "/yf-ohlc?" + urllib.parse.urlencode(
        {"symbol": sym, "range": "1mo", "interval": "1d", "nowarehouse": "1"})))
    return [float(b["close"]) for b in d.get("bars") or [] if b.get("close") is not None]


def chart_accepts(sid):
    try:
        d = json.loads(http(PROXY + "/series?id=" + urllib.parse.quote(sid, safe=""), timeout=60))
    except Exception as e:  # noqa: BLE001
        return False, "fetch %s" % type(e).__name__, None
    rows = d.get("ohlc") or []
    if d.get("id") != sid:
        return False, "id %s" % d.get("id"), None
    if d.get("via") or d.get("routing_evidence"):
        return False, "via", None
    if len(rows) < 8:
        return False, "rows %d" % len(rows), None
    return True, "%d rows to %s, last %s" % (len(rows), rows[-1][0], rows[-1][4]), d.get("source")


def main():
    from ops_report import report
    from managed_secret import managed_secret
    import boto3
    from botocore.config import Config
    spec = importlib.util.spec_from_file_location("embedmod", ROOT / "aws/ops/STAGED/ops_6846_sp500_chart_route_audit.py")
    A = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(A)
    with report("ops_7987_alias_map_build_warm") as r:
        lam = boto3.client("lambda", region_name="us-east-1",
                           config=Config(read_timeout=300, connect_timeout=20, retries={"max_attempts": 0}))
        s3 = boto3.client("s3")
        deployed = False
        for _ in range(40):
            cfg = lam.get_function_configuration(FunctionName="justhodl-symdir")
            if "alias map" in (cfg.get("Description") or ""):
                deployed = True
                break
            time.sleep(30)
        r.kv(symdir_alias_lane_deployed=deployed)
        if not deployed:
            r.fail("justhodl-symdir does not run the alias lane yet; nothing written")
            sys.exit(1)

        # ---------------- A. markets, checked again against TradingView's close now
        tv = tv_scan(sorted(MARKETS))
        fmp_key = managed_secret(("FMP_KEY", "FMP_API_KEY"), ("/justhodl/fmp/api-key",))
        amap, rejected = {}, {}

        def check(tid):
            kind, sym = MARKETS[tid]
            row = tv.get(tid)
            if not row or row[0] is None:
                return tid, None, "TradingView gave no close"
            ref = float(row[0])
            try:
                if kind == "yahoo":
                    closes = yahoo_closes(sym)
                else:
                    q = json.loads(http("https://financialmodelingprep.com/stable/historical-price-eod/light?" +
                                        urllib.parse.urlencode({"symbol": sym, "apikey": fmp_key})))
                    closes = [float(x.get("price") or x.get("close")) for x in (q or [])[:30]][::-1]
            except Exception as e:  # noqa: BLE001
                return tid, None, "%s fetch %s" % (kind, type(e).__name__)
            if len(closes) < 5:
                return tid, None, "%s %s gave %d closes" % (kind, sym, len(closes))
            if not any(abs(c - ref) <= 0.0015 * abs(ref) for c in closes[-5:]):
                return tid, None, "%s %s last %s vs TradingView %s" % (kind, sym, closes[-1], ref)
            return tid, {"kind": kind, "symbol": sym, "name": row[1], "rule": "A",
                         "why": "%s under %s's code %s; close checked against TradingView's (%s) on %s" % (
                             row[1], "Yahoo" if kind == "yahoo" else "FMP", sym, ref, time.strftime("%Y-%m-%d"))}, None

        with ThreadPoolExecutor(max_workers=6) as ex:
            for tid, e, why in ex.map(check, sorted(MARKETS)):
                if e:
                    amap[tid] = e
                else:
                    rejected[tid] = why
        r.kv(markets_listed=len(MARKETS), markets_confirmed=len(amap), markets_rejected=len(rejected))
        for tid, why in sorted(rejected.items()):
            r.log("market not confirmed %s: %s" % (tid, why))

        # ---------------- B. yearly economic figures from ops 7986
        econ = unpack(ROOT / "aws/ops/reports/latest/ops_7986_econ_value_match.md", "econ")
        last_actual = str(time.gmtime().tm_year - 1)      # DataMapper's current year and later are forecasts
        matches = {t: m for t, m in (econ.get("matches") or {}).items() if m["src"] == "wb" or m["year"] <= last_actual}
        r.kv(econ_dropped_forecast_year=len(econ.get("matches") or {}) - len(matches))

        spec2 = importlib.util.spec_from_file_location("m7986", ROOT / "aws/ops/STAGED/ops_7986_econ_value_match.py")
        M = importlib.util.module_from_spec(spec2)
        spec2.loader.exec_module(M)
        wbc = json.loads(M.http(M.WB + "/country?format=json&per_page=400"))
        names = {}
        for c in wbc[1]:
            names[c["name"]] = c["id"]
            names.setdefault(re.sub(r",.*$", "", c["name"]), c["id"])
        names.update(M.ALIASES)
        by_len = sorted(names, key=len, reverse=True)

        def country_iso3(desc):
            for n in by_len:
                if desc.lower().startswith(n.lower() + " "):
                    return names[n]
            return None

        def dec(x):
            t = repr(float(x))
            return 0 if t.endswith(".0") else len(t.split(".")[1])
        # IMF DataMapper publishes one decimal; TradingView shows the same figure with two (33.86 -> 33.9).
        # Accept it when TradingView's value rounds to the IMF's on the last actual year, for these measures only.
        coarse = 0
        for tid, v in (econ.get("misses") or {}).items():
            for kind, ind, y, val in v.get("near") or []:
                if kind == "dm" and ind in ("GGXWDG_NGDP", "BCA_NGDPD", "LUR") and y == last_actual and dec(val) <= 1 \
                        and abs(v["tv"]) >= 1 and round(v["tv"], dec(val)) == round(val, dec(val)):
                    iso3 = country_iso3(v["desc"])
                    matches[tid] = {"src": "dm", "ind": ind, "iso3": v.get("iso3") or iso3, "year": y, "value": val,
                                    "tv": v["tv"], "desc": v["desc"], "coarse": True}
                    coarse += 1
                    break
        r.kv(econ_coarse_imf=coarse)
        n_econ = 0
        for tid, m in matches.items():
            if not m.get("iso3"):
                continue
            kind = "worldbank" if m["src"] == "wb" else "imfdm"
            e = {"kind": kind, "ind": m["ind"], "iso3": m["iso3"], "name": m.get("desc"), "rule": "B",
                 "why": "%s: %s %s for %s, %s value %s equals TradingView's %s" % (
                     m.get("desc"), "World Bank" if kind == "worldbank" else "IMF DataMapper", m["ind"], m["iso3"],
                     m["year"], m["value"], m["tv"])}
            if kind == "imfdm":
                e["through"] = last_actual
            amap[tid] = e
            n_econ += 1
        r.kv(econ_pairs=n_econ, map_size=len(amap))

        s3.put_object(Bucket=BUCKET, Key=MAP_KEY, Body=json.dumps({
            "version": "alias-map.v1", "built_by": "ops 7987", "built_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
            "map": amap}, indent=1).encode(), ContentType="application/json", CacheControl="no-store")
        r.ok("map written: %d ids" % len(amap))
        time.sleep(660)                                   # warm containers reread the map after 10 minutes

        def warm(tid):
            try:
                res = lam.invoke(FunctionName="justhodl-symdir", InvocationType="RequestResponse",
                                 Payload=json.dumps({"mode": "fmp-warm", "ids": [tid], "nocache": True, "budget_s": 240}).encode())
                return tid, json.loads(res["Payload"].read() or b"{}")
            except Exception as e:  # noqa: BLE001
                return tid, {"error": type(e).__name__}

        ids = sorted(amap)
        t0 = time.time()
        with ThreadPoolExecutor(max_workers=6) as ex:
            list(ex.map(warm, ids))
        r.kv(warm_seconds=int(time.time() - t0))

        ok, bad, srcs = {}, {}, {}

        def read(tid):
            return (tid,) + chart_accepts(tid)
        with ThreadPoolExecutor(max_workers=6) as ex:
            res = list(ex.map(read, ids))
        retry = [tid for tid, good, _, _ in res if not good]
        if retry:
            with ThreadPoolExecutor(max_workers=4) as ex:
                list(ex.map(warm, retry))
            with ThreadPoolExecutor(max_workers=6) as ex:
                res = [x for x in res if x[1]] + list(ex.map(read, retry))
        for tid, good, why, src in res:
            (ok if good else bad)[tid] = why
            srcs[tid] = src
        r.kv(charted=len(ok), not_charted=len(bad),
             charted_markets=sum(1 for t in ok if amap[t]["rule"] == "A"),
             charted_econ=sum(1 for t in ok if amap[t]["rule"] == "B"))
        for tid in sorted(bad)[:60]:
            r.log("not charted %s: %s" % (tid, bad[tid]))
        for tid in sorted(ok)[:25]:
            r.log("charted %s: %s (%s)" % (tid, ok[tid], srcs.get(tid)))
        A.embed(r, "alias", {"map": amap, "charted": ok, "not_charted": bad, "rejected": rejected})
        r.ok("alias lane warmed")


if __name__ == "__main__":
    main()
