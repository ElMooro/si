"""
justhodl-market-map v1.0 — Finviz-class Market Map + Sector Groups
==================================================================
The two iconic Finviz tools, rebuilt on the desk's own plumbing:

MAP   S&P 500 treemap — tile area = real market cap (Polygon reference,
      weekly-cached), color = % change over the selected window, sectors
      from FMP constituents. Timeframes (1D/1W/1M/3M/6M/1Y) come FREE from
      the upside-radar close-rings (no new market fetches).
GROUPS  11 SPDR sector ETFs × {1D,1W,1M,3M,6M,1Y,YTD} performance, RS rank
      vs SPY, plus per-sector breadth (advancers/decliners) aggregated from
      the map tiles.
"""

try:  # no stock or fund goes out as a buy while Copp says no (Khalid, 2027-01-02; aws/shared/copp_gate_docs.py)
    import copp_gate_docs
    copp_gate_docs.install()
except ImportError:
    pass
try:  # bank-first Polygon (aws/shared/polygon_bankfirst): /v2/aggs daily bars answered from the warehouse when complete, else live
    from polygon_bankfirst import install as _polygon_bankfirst_install
    _polygon_bankfirst_install()
except Exception:  # noqa: BLE001 - the shim never blocks the engine
    pass

try:  # bank-first FMP (aws/shared/fmp_bankfirst): /stable answered from the warehouse banks when fresh, else live
    from fmp_bankfirst import install as _fmp_bankfirst_install
    _fmp_bankfirst_install()
except Exception:  # noqa: BLE001 - the shim never blocks the engine
    pass
import json, os, time, gzip, urllib.request
from datetime import datetime, timezone, timedelta
from zoneinfo import ZoneInfo
import boto3
from decimal import Decimal
import split_heal   # aws/shared: closes put on the newest share count
from managed_secret import managed_secret  # audit 2026-09-08 INST-06: no literal credentials

S3 = boto3.client("s3", region_name="us-east-1")
DDB = boto3.resource("dynamodb", region_name="us-east-1")
BUCKET = "justhodl-dashboard-live"
MAP_KEY = "data/market-map.json"
GRP_KEY = "data/sector-groups.json"
STATE_KEY = "data/_map/state.json"
UP_STATE = "data/_upside/state.json.gz"
TODAY_KEY = "data/warm/polygon-full/today.json.gz"   # justhodl-polygon-today: today's forming bar for every US name
NY = ZoneInfo("America/New_York")


def live_note(stamp):
    """Say what the forming-bar prices are: still trading, or the close."""
    try:
        t = datetime.fromisoformat(str(stamp).replace("Z", "+00:00")).astimezone(NY)
    except Exception:
        return "today's session prices"
    if (t.hour, t.minute) >= (16, 0):
        return "closing prices of the session"
    return "today's session still trading: prices about 15 minutes delayed"
POLY_KEY = managed_secret(('POLYGON_KEY', 'POLYGON_API_KEY', 'POLY_KEY'), ("/justhodl/polygon/api-key",))
FMP_KEY = managed_secret(('FMP_KEY', 'FMP_API_KEY'), ("/justhodl/fmp/api-key",))
VERSION = "1.4.2"   # 1.4.2 (2026-12-23): sector and industry funds put on today's share count (ITA, 3 for 1 on 2026-11-05, read -65%); volume compared on finished sessions only
DIAG = []
SPLITS = {"recorded": None, "found": []}
SECTOR_ETFS = [("XLK", "Technology"), ("XLF", "Financials"), ("XLV", "Health Care"),
                ("XLY", "Consumer Discretionary"), ("XLC", "Communication Services"),
                ("XLI", "Industrials"), ("XLP", "Consumer Staples"), ("XLE", "Energy"),
                ("XLU", "Utilities"), ("XLRE", "Real Estate"), ("XLB", "Materials")]
WINDOWS = [("c", 1), ("w", 5), ("m1", 21), ("m3", 63), ("m6", 126), ("y1", 251)]
SECTOR_ALIAS = {"Financial Services": "Financials", "Consumer Cyclical":
                 "Consumer Discretionary", "Healthcare": "Health Care",
                 "Consumer Defensive": "Consumer Staples",
                 "Basic Materials": "Materials"}
DUAL_DROP = {"GOOG": "GOOGL", "FOX": "FOXA", "NWS": "NWSA"}
INDUSTRY_ETFS = [("SMH","Semiconductors"),("IGV","Software"),("XBI","Biotech"),
  ("KRE","Regional Banks"),("XHB","Homebuilders"),("GDX","Gold Miners"),
  ("URA","Uranium"),("ITA","Aerospace & Defense"),("XOP","Oil & Gas E&P"),
  ("TAN","Solar"),("JETS","Airlines"),("ARKK","Innovation")]
THEMES = {
  "AI Leaders": ["NVDA","MSFT","GOOGL","META","AVGO","ORCL","PLTR","SNOW","CRWD","ANET"],
  "Semiconductors": ["NVDA","AVGO","AMD","TSM","MU","AMAT","LRCX","KLAC","MRVL","ASML"],
  "Crypto Equities": ["COIN","MSTR","MARA","RIOT","CLSK","HOOD"],
  "China ADRs": ["BABA","PDD","JD","BIDU","NTES","TME"],
  "Energy": ["XOM","CVX","OXY","FANG","DVN","HAL","SLB"],
  "Biotech Rotation": ["VRTX","REGN","AMGN","MRNA","BIIB","ALNY","SRPT"],
  "Homebuilders": ["DHI","LEN","PHM","NVR","TOL"],
  "Uranium": ["CCJ","UEC","NXE","DNN","UUUU"],
}
THEMES_KEY = "data/themes.json"


def jget(url, timeout=35, headers=None):
    req = urllib.request.Request(url, headers=headers or
                                  {"User-Agent": "JustHodl Research admin@justhodl.ai"})
    return json.loads(urllib.request.urlopen(req, timeout=timeout).read())


def constituents():
    try:
        j = jget(f"https://financialmodelingprep.com/stable/sp500-constituent?apikey={FMP_KEY}")
        out = {r["symbol"]: SECTOR_ALIAS.get(r.get("sector") or "Other", r.get("sector") or "Other") for r in j if r.get("symbol")}
        for d_, keep in DUAL_DROP.items():
            if d_ in out and keep in out:
                del out[d_]
        DIAG.append(f"sp500 constituents: {len(out)}")
        return out
    except Exception as e:
        DIAG.append(f"constituents: {str(e)[:60]}")
        return {}


def mcap_state(tickers):
    """Weekly-cached real market caps via Polygon reference details."""
    try:
        st = json.loads(S3.get_object(Bucket=BUCKET, Key=STATE_KEY)["Body"].read())
    except Exception:
        st = {"mcap": {}, "asof": ""}
    fresh = st.get("asof", "") >= (datetime.now(timezone.utc)
                                     - timedelta(days=7)).date().isoformat()
    missing = [t for t in tickers if t not in st["mcap"]]
    todo = missing if fresh else list(tickers)
    t0 = time.time()
    got = 0
    for t in todo:
        if time.time() - t0 > 420:
            DIAG.append(f"mcap budget hit ({got} fetched, {len(todo)-got} remain)")
            break
        try:
            j = jget(f"https://api.polygon.io/v3/reference/tickers/{t}?apiKey={POLY_KEY}",
                      timeout=12)
            mc = (j.get("results") or {}).get("market_cap")
            if mc:
                st["mcap"][t] = mc
            got += 1
            time.sleep(0.04)
        except Exception:
            pass
    if got:
        st["asof"] = datetime.now(timezone.utc).date().isoformat()
        S3.put_object(Bucket=BUCKET, Key=STATE_KEY, Body=json.dumps(st).encode(),
                      ContentType="application/json")
    DIAG.append(f"mcap cache: {len(st['mcap'])} cached, {got} refreshed")
    # ── revenue TTM cache (weekly; FMP income-statement quarterly×4, annual fallback) ──
    st.setdefault("rev", {})
    if "rev_ccy_guard" not in st:
        # one-time purge: theme ADRs may have cached local-currency revenue (TWD/CNY)
        for tl in THEMES.values():
            for t_ in tl:
                st["rev"].pop(t_, None)
        st["rev_ccy_guard"] = True
        DIAG.append("rev cache: ccy guard purge applied (theme members refetch)")
    rev_fresh = st.get("rev_asof", "") >= (datetime.now(timezone.utc)
                                             - timedelta(days=7)).date().isoformat()
    rmissing = [t for t in tickers if t not in st["rev"]]
    rtodo = rmissing if rev_fresh else (rmissing + [t for t in tickers if t in st["rev"]])
    r0 = time.time()
    rgot = 0
    for t in rtodo:
        if time.time() - r0 > 300:
            DIAG.append(f"rev budget hit ({rgot} fetched, {len(rtodo)-rgot} remain)")
            break
        rv = None
        try:
            q = jget(f"https://financialmodelingprep.com/stable/income-statement?symbol={t}"
                      f"&period=quarter&limit=4&apikey={FMP_KEY}", timeout=12)
            if isinstance(q, list) and q:
                if str(q[0].get("reportedCurrency") or "USD").upper() == "USD":
                    vs = [x.get("revenue") for x in q if isinstance(x.get("revenue"), (int, float))]
                    if vs:
                        rv = float(sum(vs[:4]))
            if rv is None:
                a = jget(f"https://financialmodelingprep.com/stable/income-statement?symbol={t}"
                          f"&period=annual&limit=1&apikey={FMP_KEY}", timeout=12)
                if (isinstance(a, list) and a
                        and str(a[0].get("reportedCurrency") or "USD").upper() == "USD"
                        and isinstance(a[0].get("revenue"), (int, float))):
                    rv = float(a[0]["revenue"])
        except Exception:
            pass
        if rv and rv > 0:
            st["rev"][t] = rv
        rgot += 1
        time.sleep(0.12)
    if rgot:
        st["rev_asof"] = datetime.now(timezone.utc).date().isoformat()
        S3.put_object(Bucket=BUCKET, Key=STATE_KEY, Body=json.dumps(st).encode(),
                      ContentType="application/json")
    DIAG.append(f"rev cache: {len(st['rev'])} cached, {rgot} refreshed (asof {st.get('rev_asof')})")
    return st["mcap"], st["rev"]


def ring_symbol(t, rings):
    """The close-ring key for an FMP constituent symbol: FMP writes class shares with a dash (BRK-B), the rings and
    the day bar with a dot (BRK.B). Returns the key found, else the dot form."""
    for k in (t, t.replace("-", "."), t.replace("-", "")):
        if k in rings:
            return k
    return t.replace("-", ".")


def fmp_quotes(symbols):
    """{symbol: {mc, px, chg, ts}} from FMP's batch quote, 100 symbols a call. marketCap is the company's whole value
    (every share class) at the quote's price - 2026-12-14 audit: Polygon's reference cap counted one class only for
    some names (IBKR 35bn vs 134bn, BX 90bn vs 129bn) and lagged mergers (KMB)."""
    out = {}
    syms = sorted(set(symbols))
    for i in range(0, len(syms), 100):
        try:
            j = jget("https://financialmodelingprep.com/stable/batch-quote?symbols=%s&apikey=%s"
                     % (",".join(syms[i:i + 100]), FMP_KEY), timeout=30)
            for q in j if isinstance(j, list) else []:
                if q.get("symbol"):
                    out[q["symbol"]] = {"mc": q.get("marketCap"), "px": q.get("price"),
                                        "chg": q.get("changePercentage", q.get("changesPercentage")),
                                        "ts": q.get("timestamp")}
        except Exception as e:
            DIAG.append(f"fmp batch-quote {i}: {str(e)[:50]}")
    DIAG.append(f"fmp quotes: {len(out)} of {len(syms)}")
    return out


def live_bar(as_of):
    """({ring symbol: last price}, session, as_of stamp) from today's forming bar, only when it is a NEWER session than
    the close rings and its prices were stamped after the 09:30 New York open. Else ({}, None, None)."""
    try:
        d = json.loads(gzip.decompress(S3.get_object(Bucket=BUCKET, Key=TODAY_KEY)["Body"].read()))
    except Exception as e:
        DIAG.append(f"today bar: {str(e)[:60]}")
        return {}, None, None
    session = d.get("session")
    if not session or (as_of and session <= as_of):
        return {}, None, None
    fields = d.get("fields") or ["o", "h", "l", "c", "v", "vw", "updated_ms"]
    ic, iu = fields.index("c"), (fields.index("updated_ms") if "updated_ms" in fields else None)
    px = {}
    for t, row in (d.get("rows") or {}).items():
        try:
            c = float(row[ic])
        except (TypeError, ValueError, IndexError):
            continue
        if iu is not None and row[iu]:
            st = datetime.fromtimestamp(row[iu] / 1000.0, tz=NY)
            if st.date().isoformat() != session or (st.hour, st.minute) < (9, 30):
                continue
        if c > 0:
            px[t] = c
    DIAG.append(f"today bar: session {session}, {len(px)} prices after the open (as of {d.get('as_of')})")
    return (px, session, d.get("as_of")) if len(px) > 1000 else ({}, None, None)


def poly_closes(t, days=420):
    end = datetime.now(timezone.utc).date().isoformat()
    start = (datetime.now(timezone.utc) - timedelta(days=days)).date().isoformat()
    try:
        j = jget(f"https://api.polygon.io/v2/aggs/ticker/{t}/range/1/day/{start}/{end}"
                  f"?adjusted=true&sort=asc&limit=50000&apiKey={POLY_KEY}", timeout=40)
        rows = [(datetime.fromtimestamp(r["t"] / 1000, tz=NY).date().isoformat(),
                 float(r["c"]), float(r.get("v") or 0)) for r in (j.get("results") or [])]
        days, closes, vols = [r[0] for r in rows], [r[1] for r in rows], [r[2] for r in rows]
        for ev in split_heal.heal_closes(t, days, closes, vols, SPLITS["recorded"]):
            SPLITS["found"].append(dict(ev, ticker=t))
        return list(zip(days, closes, vols))
    except Exception as e:
        DIAG.append(f"poly {t}: {str(e)[:40]}")
        return []


def vol_x_20d(rows, now=None):
    """The last finished session's volume over the 20 sessions before it. A session still trading holds part of a day's
    volume (0.14 to 0.42 of normal at midday for every fund), so it is left out until 16:20 New York."""
    now = (now or datetime.now(timezone.utc)).astimezone(NY)
    if rows and rows[-1][0] == now.date().isoformat() and (now.hour, now.minute) < (16, 20):
        rows = rows[:-1]
    vols = [r[2] for r in rows]
    return round(vols[-1] / (sum(vols[-21:-1]) / 20), 2) if len(vols) > 25 and sum(vols[-21:-1]) else None


def lambda_handler(event=None, context=None):
    t0 = time.time()
    DIAG.clear()
    SPLITS.update(recorded=split_heal.load_recorded(S3, BUCKET), found=[])
    sec = constituents()
    rings = {}
    as_of = None
    try:
        raw = S3.get_object(Bucket=BUCKET, Key=UP_STATE)["Body"].read()
        up = json.loads(gzip.decompress(raw))
        rings = up.get("rings") or {}
        as_of = up.get("last_date")
        DIAG.append(f"upside rings: {len(rings)} as of {as_of}")
    except Exception as e:
        DIAG.append(f"upside state: {str(e)[:60]}")
    # class shares the rings don't carry (BRK.B, BF.B were missing from the map before 1.3.0): closes from the bank
    for t in sec:
        k = ring_symbol(t, rings)
        if k not in rings:
            ser = poly_closes(k)
            if as_of:
                ser = [row for row in ser if row[0] <= as_of]   # the bank also returns today's forming bar; rings stop at as_of
            if len(ser) >= 6:
                rings[k] = [row[1] for row in ser][-260:]
                DIAG.append(f"ring for {t} from bank closes ({len(rings[k])})")
            else:
                DIAG.append(f"no closes for {t}")
    cache_universe = sorted({ring_symbol(t, rings) for t in sec if ring_symbol(t, rings) in rings}
                              | {t for tl in THEMES.values() for t in tl if t in rings})
    mcap, revs = mcap_state(cache_universe)
    quotes = fmp_quotes(list(sec))
    live_px, live_session, live_stamp = live_bar(as_of)
    spy_r = rings.get("SPY") or []
    spy63 = (spy_r[-1] / spy_r[-64] - 1) * 100 if len(spy_r) > 64 else None

    tiles = []
    n_live = n_fmp_mc = 0
    for t, sct in sec.items():
        k = ring_symbol(t, rings)
        r = rings.get(k)
        if not r or len(r) < 6:
            continue
        lp = live_px.get(k) if live_session else None
        if lp:
            r = list(r) + [lp]          # today's session, still forming: 1D is today against Friday's close, etc.
            n_live += 1
        q = quotes.get(t) or {}
        mc_fmp = q.get("mc") if isinstance(q.get("mc"), (int, float)) and q.get("mc") > 0 else None
        mc_poly = mcap.get(k)
        if mc_fmp:
            n_fmp_mc += 1
        elif mc_poly and lp and rings.get(k):
            mc_poly = mc_poly * lp / rings[k][-1]
        tile = {"t": k, "s": sct, "mc": mc_fmp or mc_poly}
        if not lp and live_session:
            tile["stale"] = True
        for key, off in WINDOWS:
            if len(r) > off and r[-1 - off]:
                tile[key] = round((r[-1] / r[-1 - off] - 1) * 100, 2)
        look = r[-min(len(r), 252):]
        tile["hi"] = round((r[-1] / max(look) - 1) * 100, 2) if look else None
        mc_real = tile["mc"]
        rv_ = revs.get(k)
        tile["ps"] = round(mc_real / rv_, 2) if (mc_real and rv_ and rv_ > 0) else None
        if spy63 is not None and "m3" in tile:
            tile["rs"] = round(tile["m3"] - spy63, 2)
        if "c" in tile:
            tiles.append(tile)
    as_of_rings = as_of
    if live_session:
        as_of = live_session
    DIAG.append(f"tiles: {len(tiles)}, FMP market caps {n_fmp_mc}, live prices {n_live}")
    # dv-size fallback flag
    n_mc = sum(1 for x in tiles if x.get("mc"))
    size_mode = "market_cap" if n_mc >= len(tiles) * 0.8 else "dollar_volume_proxy"
    if size_mode != "market_cap":
        dv = (up.get("dv") or {}) if rings else {}
        for x in tiles:
            x["mc"] = x.get("mc") or dv.get(x["t"]) or 1e9

    sector_agg = {}
    adv = dec = 0
    for x in tiles:
        a = sector_agg.setdefault(x["s"], {"mc": 0.0, "adv": 0, "dec": 0, "_ps": [],
                                             "wsum": 0.0, "n": 0})
        a["mc"] += x["mc"] or 0
        a["n"] += 1
        if x["c"] > 0:
            a["adv"] += 1; adv += 1
        elif x["c"] < 0:
            a["dec"] += 1; dec += 1
        a["wsum"] += (x["c"] or 0) * (x["mc"] or 0)
        if x.get("ps") and 0 < x["ps"] < 200:
            a["_ps"].append(x["ps"])
    for s_, a in sector_agg.items():
        a["chg_mcap_weighted"] = round(a["wsum"] / a["mc"], 2) if a["mc"] else None
        ps_l = sorted(a.pop("_ps"))
        a["ps_median"] = round(ps_l[len(ps_l) // 2], 2) if len(ps_l) >= 5 else None
        del a["wsum"]
    spx_w = round(sum((x["c"] or 0) * (x["mc"] or 0) for x in tiles)
                   / max(sum(x["mc"] or 0 for x in tiles), 1), 2)

    # 💎 value-pump candidates: cheap vs OWN SECTOR (bottom quintile P/S),
    # momentum confirming (3M>0), not a falling knife (within 40% of 52w-hi), >$2bn.
    by_sec_ps = {}
    for x in tiles:
        if x.get("ps") and 0 < x["ps"] < 200:
            by_sec_ps.setdefault(x["s"], []).append(x["ps"])
    cheap = []
    for x in tiles:
        lst = sorted(by_sec_ps.get(x["s"], []))
        if len(lst) < 10 or not x.get("ps"):
            continue
        med = lst[len(lst) // 2]
        q20 = lst[max(0, int(len(lst) * 0.2) - 1)]
        mc_real = x.get("mc") or 0
        if (x["ps"] <= q20 and x["ps"] > 0.05 and (x.get("m3") or 0) > 0
                and (x.get("hi") if x.get("hi") is not None else -100) > -40
                and mc_real > 2e9):
            disc = round((1 - x["ps"] / med) * 100, 0)
            score = round(disc * 0.5 + min(x.get("m3") or 0, 40), 1)
            cheap.append({"t": x["t"], "s": x["s"], "ps": x["ps"],
                           "sector_ps_median": med, "discount_pct": disc,
                           "m3": x.get("m3"), "rs": x.get("rs"), "hi": x.get("hi"),
                           "mc": mc_real, "score": score})
    cheap.sort(key=lambda c: -c["score"])
    cheap = cheap[:25]
    DIAG.append(f"cheap candidates: {len(cheap)} (sector-relative P/S q20 + momentum)")
    logged_ps = []
    try:
        if cheap:
            c0 = cheap[0]
            r0_ = rings.get(c0["t"]) or []
            if r0_:
                nowt = datetime.now(timezone.utc)
                today_ = nowt.date().isoformat()
                DDB.Table("justhodl-signals").put_item(Item={
                    "signal_id": f"ps_value_momentum#{c0[chr(116)]}#{today_}",
                    "signal_type": "ps_value_momentum",
                    "predicted_direction": "UP", "confidence": Decimal("0.55"),
                    "baseline_price": Decimal(str(round(r0_[-1], 4))),
                    "measure_against": "ticker", "ticker": c0["t"], "benchmark": "SPY",
                    "horizon_days_primary": 63, "check_windows": [21, 63],
                    "status": "pending", "logged_epoch": int(nowt.timestamp()),
                    "ttl": int(nowt.timestamp()) + 150 * 86400,
                    "rationale": (f"P/S {c0[chr(112)+chr(115)]} vs sector median "
                                   f"{c0[chr(115)+chr(101)+chr(99)+chr(116)+chr(111)+chr(114)+chr(95)+chr(112)+chr(115)+chr(95)+chr(109)+chr(101)+chr(100)+chr(105)+chr(97)+chr(110)]} "
                                   f"({c0[chr(100)+chr(105)+chr(115)+chr(99)+chr(111)+chr(117)+chr(110)+chr(116)+chr(95)+chr(112)+chr(99)+chr(116)]:.0f}% discount), 3M {c0[chr(109)+chr(51)]}%"),
                }, ConditionExpression="attribute_not_exists(signal_id)")
                logged_ps.append(c0["t"])
    except Exception as e:
        if "ConditionalCheckFailed" not in str(e):
            DIAG.append(f"ps loop: {str(e)[:50]}")

    map_out = {"engine": "market-map", "version": VERSION,
                "generated_at": datetime.now(timezone.utc).isoformat(),
                "as_of_session": as_of, "size_mode": size_mode,
                "live": ({"session": live_session, "as_of": live_stamp, "n": n_live,
                          "note": live_note(live_stamp)}
                         if live_session else None),
                "size_source": ("FMP quote market cap (whole company, every share class), "
                                 "Polygon reference cap where FMP has none") if n_fmp_mc else "Polygon reference cap",
                "n_tiles": len(tiles), "tiles": tiles,
                "sector_agg": sector_agg,
                "cheap_candidates": cheap, "ps_logged": logged_ps,
                "ps_coverage": sum(1 for x in tiles if x.get("ps")),
                "breadth": {"advancers": adv, "decliners": dec,
                             "mcap_weighted_chg": spx_w},
                "diagnostics": list(DIAG),
                "methodology": ("S&P 500 treemap: area = market cap from FMP's quote (whole company, all share "
                                 "classes; Polygon reference cap as the fallback, dollar-volume proxy only if both "
                                 "are missing - labeled), color = % change per window from the desk's close rings, "
                                 "with today's forming bar appended while the market is open (about 15 minutes "
                                 "delayed); sectors from FMP constituents normalized to SPDR names. A company with "
                                 "two listed classes is one tile under its larger class (GOOGL for Alphabet, FOXA, "
                                 "NWSA); BRK.B and BF.B shown with closes from the bank.")}

    # ── GROUPS ──
    def trim(ser):
        return [row for row in ser if not as_of or row[0] <= as_of]
    spy_ser = trim(poly_closes("SPY"))
    spy = {row[0]: row[1] for row in spy_ser}
    spy_dates = sorted(spy)
    ytd0 = next((d for d in spy_dates if d >= f"{spy_dates[-1][:4]}-01-01"), None)
    groups = []
    for etf, name in SECTOR_ETFS:
        ser3 = trim(poly_closes(etf))
        ser = [(row[0], row[1]) for row in ser3]
        vol_x = vol_x_20d(ser3)
        if len(ser) < 260:
            continue
        d = dict(ser)
        ds = [x for x, _ in ser]
        c = ser[-1][1]
        perf = {}
        for key, off in WINDOWS:
            if len(ser) > off:
                perf[key] = round((c / ser[-1 - off][1] - 1) * 100, 2)
        if ytd0 and ytd0 in d:
            perf["ytd"] = round((c / d[ytd0] - 1) * 100, 2)
        rs63 = None
        if len(ser) > 63 and spy_dates and len(spy_dates) > 63:
            rs63 = round(perf.get("m3", 0) - (spy[spy_dates[-1]] / spy[spy_dates[-64]] - 1) * 100, 2)
        ba = sector_agg.get(name) or {}
        groups.append({"etf": etf, "sector": name, "perf": perf, "rs_3m_vs_spy": rs63, "vol_x_20d": vol_x, "ps_median": ba.get("ps_median"),
                        "breadth": {"adv": ba.get("adv"), "dec": ba.get("dec"),
                                     "n": ba.get("n")}})
        time.sleep(0.05)
    industries = []
    for etf, name in INDUSTRY_ETFS:
        ser3 = trim(poly_closes(etf))
        if len(ser3) < 260:
            continue
        ser = [(row[0], row[1]) for row in ser3]
        c = ser[-1][1]
        perf = {}
        for key, off in WINDOWS:
            if len(ser) > off:
                perf[key] = round((c / ser[-1 - off][1] - 1) * 100, 2)
        vol_x = vol_x_20d(ser3)
        rs63 = None
        if len(ser) > 63 and len(spy_ser) > 64:
            rs63 = round(perf.get("m3", 0) - (spy[spy_ser[-1][0]] / spy[spy_ser[-64][0]] - 1) * 100, 2)
        industries.append({"etf": etf, "industry": name, "perf": perf,
                            "rs_3m_vs_spy": rs63, "vol_x_20d": vol_x})
        time.sleep(0.05)
    industries.sort(key=lambda g: -(g["perf"].get("m1") or -99))
    for i_, g in enumerate(industries):
        g["rank_1m"] = i_ + 1

    groups.sort(key=lambda g: -(g["perf"].get("m1") or -99))
    for i, g in enumerate(groups):
        g["rank_1m"] = i + 1
    grp_out = {"engine": "sector-groups", "version": VERSION,
                "generated_at": map_out["generated_at"], "as_of_session": as_of,
                "groups": groups, "industries": industries,
                "splits_adjusted": SPLITS["found"],
                "leadership": {"top_1m": groups[0]["sector"] if groups else None,
                                "bottom_1m": groups[-1]["sector"] if groups else None},
                "methodology": ("11 SPDR sector ETFs, performance across 1D/1W/1M/3M/"
                                 "6M/1Y/YTD, 3M relative strength vs SPY, breadth from "
                                 "the map's constituent tiles.")}

    themes = []
    for tname, tick_list in THEMES.items():
        rows = []
        for t in tick_list:
            r = rings.get(t)
            if not r or len(r) < 70:
                continue
            row = {"t": t}
            for key, off in WINDOWS:
                if len(r) > off:
                    row[key] = round((r[-1] / r[-1 - off] - 1) * 100, 2)
            look = r[-min(len(r), 252):]
            row["hi"] = round((r[-1] / max(look) - 1) * 100, 2)
            mcr_ = mcap.get(t); rvr_ = revs.get(t)
            row["ps"] = round(mcr_ / rvr_, 2) if (mcr_ and rvr_ and rvr_ > 0) else None
            rows.append(row)
        if len(rows) < 3:
            continue
        def avg(k):
            xs = [x[k] for x in rows if x.get(k) is not None]
            return round(sum(xs) / len(xs), 2) if xs else None
        adv = sum(1 for x in rows if (x.get("c") or 0) > 0)
        srt = sorted(rows, key=lambda x: -(x.get("m1") or -99))
        psl = sorted(x["ps"] for x in rows if x.get("ps") and 0 < x["ps"] < 200)
        ps_med = round(psl[len(psl) // 2], 2) if len(psl) >= 3 else None
        themes.append({"theme": tname, "n": len(rows),
                        "perf": {k: avg(k) for k, _ in WINDOWS},
                        "rs_3m_vs_spy": (round((avg("m3") or 0) - spy63, 2)
                                          if spy63 is not None and avg("m3") is not None else None),
                        "ps_median": ps_med,
                        "breadth_1d": f"{adv}/{len(rows) - adv}",
                        "leader_1m": srt[0]["t"], "laggard_1m": srt[-1]["t"],
                        "members": rows})
    themes.sort(key=lambda x: -(x["perf"].get("m1") or -99))
    th_out = {"engine": "themes", "version": VERSION,
               "generated_at": map_out["generated_at"], "as_of_session": as_of,
               "themes": themes,
               "methodology": ("Curated thematic watchlists computed from the desk's own "
                                "close-rings: equal-weight performance per window, breadth, "
                                "1M leader/laggard, 3M RS vs SPY. Last-session EOD.")}

    for key, payload in ((MAP_KEY, map_out), (GRP_KEY, grp_out), (THEMES_KEY, th_out)):
        clean = json.loads(json.dumps(payload, default=str), parse_constant=lambda c: None)
        S3.put_object(Bucket=BUCKET, Key=key, Body=json.dumps(clean).encode(),
                      ContentType="application/json", CacheControl="public, max-age=1800")
    # 2026-12-14 (Khalid: "Add another heatmaps that show each industry leaders"): the industry leaders heat map rides
    # the same 5-minute lane; it can never stop the S&P 500 map.
    try:
        import leaders_map
        n_lt, n_ll, l_sess = leaders_map.build(S3)
        print(f"[leaders-map] tiles={n_lt} live={n_ll} session={l_sess}")
    except Exception as e:
        print(f"[leaders-map] skipped: {str(e)[:160]}")
    # 2026-12-14 (Khalid: "add Momentum heatmap ... and another heatmap for stocks and etfs ... money flowing in and
    # flowing out"): both read documents the system already makes; neither can stop the S&P 500 map.
    try:
        import heat_extras
        n_mt, n_ml = heat_extras.build_momentum(S3)
        print(f"[momentum-map] tiles={n_mt} live={n_ml}")
    except Exception as e:
        print(f"[momentum-map] skipped: {str(e)[:160]}")
    try:
        import heat_extras
        r_f = heat_extras.build_flows(S3)
        print(f"[money-flow-map] {'unchanged' if r_f is None else r_f}")
    except Exception as e:
        print(f"[money-flow-map] skipped: {str(e)[:160]}")
    try:
        # ETF, bond, commodity and crypto treemaps (Khalid 2026-12-16); never allowed to stop the S&P 500 map.
        import asset_maps
        print(f"[asset-maps] {asset_maps.build_all(S3, rings, live_px, live_session, as_of, jget, FMP_KEY)}")
    except Exception as e:
        print(f"[asset-maps] skipped: {str(e)[:160]}")
    try:
        # the phone app's small file of the running session (Khalid 2027-01-01); last, and never allowed to stop the maps.
        import phone_live
        print(f"[phone-live] {phone_live.build(S3, rings, (up.get('dv') or {}) if rings else {}, as_of_rings, [x['t'] for x in tiles], SPLITS['recorded'], up.get('etf') if rings else ())}")
    except Exception as e:
        print(f"[phone-live] skipped: {str(e)[:160]}")
    dur = round(time.time() - t0, 1)
    print(f"[map] tiles={len(tiles)} size={size_mode} breadth {adv}/{dec} "
          f"groups={len(groups)} {dur}s")
    return {"statusCode": 200, "body": json.dumps({"tiles": len(tiles),
                                                     "groups": len(groups)})}
