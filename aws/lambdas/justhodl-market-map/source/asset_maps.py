"""ETF, bond, commodity and crypto heat maps (Khalid, 2026-12-16: "In market cap - s&p500 treemap you should also add
etf, commodities, crypto, bonds to each their own heatmap").

Four treemaps drawn the same way as the S&P 500 map: tile area = size, colour = % change over the chosen window,
largest first. Every figure is READ from documents the system already makes; nothing is guessed, a missing figure
stays null and the page says so.

  data/etf-map.json        every plain (not geared, not inverse) US-listed ETF with $1B or more in assets. Size = assets
                           (justhodl-smart-money-footprints, issuer's own asset class and category). Returns from the
                           upside desk's close rings plus today's forming bar once the market opens (same rule as the
                           S&P 500 map). Creations / redemptions over 5 sessions shown in the tooltip.
  data/bond-map.json       every plain bond ETF with $250M or more in assets, grouped into Treasuries, inflation-
                           protected, mortgage & securitized, investment-grade corporate, high yield, loans & CLOs,
                           municipals, aggregate, international & EM and strategy. Same returns rule.
  data/commodity-map.json  the commodity desk's futures (justhodl-commodity-monitor, daily): size = CFTC open interest
                           in dollars (latest weekly report), colour = the desk's returns; today's move from FMP's live
                           commodity quotes when they are newer than the desk's close.
  data/crypto-map.json     the largest coins by CoinMarketCap rank, sized by market value, from the listing the provider bank keeps
                           (daily, no new CMC calls); stablecoins and wrapped copies left out. Today's move and value
                           from FMP's live crypto quotes when present, else CMC's 24h figures.
"""
from __future__ import annotations

import gzip
import json
from datetime import datetime, timedelta, timezone

BUCKET = "justhodl-dashboard-live"
VERSION = "1.0.1"
SM_ETFS_KEY = "data/smart-money-footprints/etfs.json"
COMMOD_KEY = "data/commodity-monitor.json"
CMC_PREFIX = "data/warm/provider-bank/cmc/listings-latest/daily/"
KEYS = {"etf": "data/etf-map.json", "bond": "data/bond-map.json",
        "commodity": "data/commodity-map.json", "crypto": "data/crypto-map.json"}
WINDOWS = [("c", 1), ("w", 5), ("m1", 21), ("m3", 63), ("m6", 126), ("y1", 251)]
MIN_ETF_AUM = 1e9
MIN_BOND_AUM = 2.5e8
N_COINS = 150

ETF_CLASS_ORDER = ["Equity", "Fixed Income", "Commodities", "Multi Asset", "Real Estate", "Currency", "Alternatives",
                   "Other"]
BOND_BUCKETS = ["Treasuries", "Inflation-protected", "Mortgage & securitized", "Investment-grade corporate",
                "High yield", "Loans & CLOs", "Municipals", "Aggregate", "International & EM", "Strategy & other"]
COMMOD_GROUPS = ["Energy", "Metals", "Grains", "Softs", "Livestock"]
STABLE_TAGS = {"stablecoin", "fiat-stablecoin", "asset-backed-stablecoin", "algorithmic-stablecoin",
               "usd-stablecoin", "eur-stablecoin", "stablecoins"}
WRAPPED_TAGS = {"wrapped-tokens", "liquid-staking-derivatives", "bridged-tokens", "tokenized-gold"}
CRYPTO_GROUPS = [   # first match wins; order = how the page lists them
    ("Bitcoin", {"__btc__"}),
    ("Exchange tokens", {"centralized-exchange", "cex", "exchange-based-tokens", "centralized-exchange-token-cex"}),
    ("Memes", {"memes", "doggone-doggerel", "meme"}),
    ("Privacy coins", {"privacy"}),
    ("Layer 1 chains", {"layer-1", "smart-contracts"}),
    ("Layer 2 & scaling", {"layer-2", "scaling", "rollups", "zero-knowledge-proofs"}),
    ("Payments", {"payments", "medium-of-exchange", "store-of-value"}),
    ("DeFi", {"defi", "decentralized-exchange-dex-token", "yield-farming", "lending-borowing", "dex",
              "derivatives", "oracles"}),
    ("AI & data", {"ai-big-data", "ai-agents", "artificial-intelligence", "generative-ai", "depin", "storage",
                   "filesharing", "distributed-computing"}),
    ("Gaming & metaverse", {"gaming", "metaverse", "play-to-earn", "collectibles-nfts"}),
]


def _num(v, nd=2):
    try:
        f = float(v)
    except (TypeError, ValueError):
        return None
    if f != f or f in (float("inf"), float("-inf")):
        return None
    return round(f, nd)


def _get(s3, key):
    raw = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
    if key.endswith(".gz"):
        raw = gzip.decompress(raw)
    return json.loads(raw)


def _put(s3, key, doc):
    body = json.dumps(doc, separators=(",", ":"), default=str).encode()
    s3.put_object(Bucket=BUCKET, Key=key, Body=body, ContentType="application/json",
                  CacheControl="public, max-age=300")


def _now():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _pct(q):
    """% change of a FMP quote row (field name differs between FMP endpoints)."""
    for k in ("changePercentage", "changesPercentage"):
        v = _num(q.get(k), 3)
        if v is not None:
            return v
    px, ch = _num(q.get("price"), 8), _num(q.get("change"), 8)
    if px and ch is not None and px - ch:
        return round(ch / (px - ch) * 100, 3)
    return None


def _ret_tile(r, lp):
    """Window returns from a close ring (+ today's forming price)."""
    if lp:
        r = list(r) + [lp]
    out = {}
    for key, off in WINDOWS:
        if len(r) > off and r[-1 - off]:
            out[key] = round((r[-1] / r[-1 - off] - 1) * 100, 2)
    return out, r[-1]


def _summary(tiles, gkey="g"):
    """Size-weighted move per group and in all, per window."""
    groups = {}
    for x in tiles:
        groups.setdefault(x[gkey], []).append(x)

    def wavg(arr, k):
        num = den = 0.0
        for x in arr:
            v = x.get(k)
            if isinstance(v, (int, float)) and x.get("sz"):
                num += v * x["sz"]
                den += x["sz"]
        return round(num / den, 2) if den else None

    gl = []
    for g, arr in groups.items():
        row = {"g": g, "n": len(arr), "sz": round(sum(x["sz"] or 0 for x in arr), 0),
               "up": sum(1 for x in arr if (x.get("c") or 0) > 0), "down": sum(1 for x in arr if (x.get("c") or 0) < 0)}
        for k, _ in WINDOWS:
            row[k] = wavg(arr, k)
        gl.append(row)
    gl.sort(key=lambda r: -r["sz"])
    tot = {"n": len(tiles), "sz": round(sum(x["sz"] or 0 for x in tiles), 0),
           "up": sum(1 for x in tiles if (x.get("c") or 0) > 0), "down": sum(1 for x in tiles if (x.get("c") or 0) < 0)}
    for k, _ in WINDOWS:
        tot[k] = wavg(tiles, k)
    return gl, tot


def _doc(kind, title, size_label, tiles, as_of, live, methodology, sources, order=None, extra=None):
    tiles.sort(key=lambda x: -(x["sz"] or 0))
    groups, total = _summary(tiles)
    if order:
        rank = {g: i for i, g in enumerate(order)}
        groups.sort(key=lambda r: (rank.get(r["g"], 99), -r["sz"]))
    d = {"engine": "justhodl-market-map", "module": "asset_maps", "version": VERSION, "kind": kind, "title": title,
         "generated_at": _now(), "as_of": as_of, "live": live, "size_label": size_label,
         "windows": [k for k, _ in WINDOWS], "total": total, "groups": groups, "tiles": tiles,
         "methodology": methodology, "sources": sources}
    if extra:
        d.update(extra)
    return d


def _bond_bucket(cat, focus, name):
    cat, focus, nm = cat or "", focus or "", (name or "").lower()
    if "clo" in nm.split() or " clo " in f" {nm} " or "collateralized loan" in nm or focus == "Loans":
        return "Loans & CLOs"
    if focus == "High Yield" or "high yield" in nm:
        return "High yield"
    if cat == "Municipals" or "muni" in nm:
        return "Municipals"
    if focus in ("TIPS", "Inflation-Protected") or "tips" in nm.split() or "inflation" in nm:
        return "Inflation-protected"
    if focus in ("Agency MBS", "Asset-Backed", "Agencies") or "mortgage" in nm or "mbs" in nm.split():
        return "Mortgage & securitized"
    if cat == "Sovereign" or "emerging" in nm or "international" in nm or "global" in nm or "world" in nm:
        return "International & EM"
    if cat == "U.S. Government" or (cat == "Strategy" and focus == "Treasury") or "treasury" in nm:
        return "Treasuries"
    if cat == "Corporate":
        return "Investment-grade corporate"
    if cat in ("Broad Debt", "Broad Market") and focus in ("Investment Grade", "Broad Debt", "Broad Market"):
        return "Aggregate"
    return "Strategy & other"


def _etf_rows(s3):
    d = _get(s3, SM_ETFS_KEY)
    c = d.get("columns") or []
    return [dict(zip(c, r)) for r in d.get("rows") or []], d.get("as_of") or d.get("generated_at")


def _fund_tiles(rows, rings, live_px, live_session, min_aum, classes, group_fn):
    tiles, n_live, missing = [], 0, 0
    for r in rows:
        aum = r.get("aum")
        if r.get("cls") not in classes or not isinstance(aum, (int, float)) or aum < min_aum:
            continue
        if r.get("lev") or r.get("bear"):
            continue
        t = r.get("t")
        ring = rings.get(t)
        if not ring or len(ring) < 6:
            missing += 1
            continue
        lp = live_px.get(t) if live_session else None
        n_live += 1 if lp else 0
        rets, px = _ret_tile(ring, lp)
        if "c" not in rets:
            missing += 1
            continue
        g, g2 = group_fn(r)
        tile = {"t": t, "n": r.get("n"), "g": g, "g2": g2, "sz": round(aum, 0), "px": _num(px, 4), **rets}
        fl = r.get("w5")
        if isinstance(fl, (int, float)):
            tile["f5"] = round(fl / 1e6, 1)      # creations (+) / redemptions (-) over 5 sessions, $ millions
        if live_session and not lp:
            tile["stale"] = True
        tiles.append(tile)
    return tiles, n_live, missing


def build_etf_bond(s3, rings, live_px, live_session, as_of):
    rows, fp_asof = _etf_rows(s3)
    live = bool(live_session)
    src = [{"name": "Fund assets, asset class and category: justhodl-smart-money-footprints (issuer data)",
            "doc": SM_ETFS_KEY, "as_of": fp_asof},
           {"name": "Prices: upside desk close rings + today's forming bar (Massive / Polygon)",
            "doc": "data/_upside/state.json.gz", "as_of": as_of}]
    out = {}
    classes = set(ETF_CLASS_ORDER) | {None}
    et, nl, miss = _fund_tiles(rows, rings, live_px, live_session, MIN_ETF_AUM, classes,
                               lambda r: (r.get("cls") or "Other", r.get("cat") or "Other"))
    out["etf"] = _doc("etf", "ETF market map", "Fund assets", et, live_session or as_of, live,
                      "Every plain US-listed ETF with $1B or more in assets (geared and inverse funds left out). "
                      "Tile area = fund assets; colour = % change over the chosen window from closing prices, with "
                      "today's move from the forming bar once the market opens. Grouped by the issuer's asset class, "
                      "then category. f5 = creations minus redemptions over the last 5 sessions ($M).",
                      src, order=ETF_CLASS_ORDER, extra={"n_live": nl, "n_no_price": miss})
    bt, nl2, miss2 = _fund_tiles(rows, rings, live_px, live_session, MIN_BOND_AUM, {"Fixed Income"},
                                 lambda r: (_bond_bucket(r.get("cat"), r.get("focus"), r.get("n")),
                                            " / ".join(x for x in (r.get("cat"), r.get("focus")) if x) or "Other"))
    out["bond"] = _doc("bond", "Bond market map", "Fund assets", bt, live_session or as_of, live,
                       "Every plain bond ETF with $250M or more in assets, as the public market for bonds. Tile area "
                       "= fund assets; colour = % change of the fund's price (interest paid out is not added). "
                       "Grouped into Treasuries, inflation-protected, mortgage & securitized, investment-grade "
                       "corporate, high yield, loans & CLOs, municipals, aggregate, international & EM and strategy, "
                       "from the issuer's category and the fund's name.",
                       src, order=BOND_BUCKETS, extra={"n_live": nl2, "n_no_price": miss2})
    return out


def _fmp_batch(jget, url):
    try:
        j = jget(url, timeout=25)
        return {q["symbol"]: q for q in j if isinstance(q, dict) and q.get("symbol")} if isinstance(j, list) else {}
    except Exception:
        return {}


def build_commodity(s3, jget, fmp_key):
    d = _get(s3, COMMOD_KEY)
    rows = [r for r in d.get("rows") or [] if r.get("group") in COMMOD_GROUPS]
    live = _fmp_batch(jget, f"https://financialmodelingprep.com/stable/batch-commodity-quotes?short=false&apikey={fmp_key}") \
        if fmp_key else {}
    tiles, n_live, no_oi = [], 0, 0
    oi_known = sorted(r["cot"]["oi_usd"] for r in rows if (r.get("cot") or {}).get("oi_usd"))
    floor = oi_known[0] * 0.5 if oi_known else 1e9
    for r in rows:
        ret = r.get("ret") or {}
        cot = r.get("cot") or {}
        oi = cot.get("oi_usd")
        tile = {"t": r.get("sym"), "n": r.get("name"), "g": r.get("group"), "g2": r.get("unit"),
                "px": _num(r.get("last"), 4), "d": r.get("date"),
                "c": _num(ret.get("1d")), "w": _num(ret.get("1w")), "m1": _num(ret.get("1m")),
                "m3": _num(ret.get("3m")), "m6": _num(ret.get("6m")), "y1": _num(ret.get("1y")),
                "ytd": _num(ret.get("ytd")),
                "sz": round(oi, 0) if oi else round(floor, 0)}
        if not oi:
            tile["no_oi"] = True
            no_oi += 1
        if cot.get("net_pct") is not None:
            tile["cot"] = {"who": cot.get("who"), "net": _num(cot.get("net_pct")), "p3y": _num(cot.get("p3y")),
                           "date": cot.get("date")}
        if r.get("stale"):
            tile["stale"] = True
        q = live.get(r.get("sym") or "")
        qts = q.get("timestamp") if q else None
        if q and _pct(q) is not None and qts:
            qd = datetime.fromtimestamp(qts, tz=timezone.utc).date().isoformat()
            px = _num(q.get("price"), 4)
            if qd >= (r.get("date") or "") and px:
                last = r.get("last")
                # Window returns re-based on the live price (the desk's returns run to its own close).
                if last and px != last:
                    for k in ("w", "m1", "m3", "m6", "y1", "ytd"):
                        v = tile.get(k)
                        if v is not None:
                            tile[k] = round(((1 + v / 100) * px / last - 1) * 100, 2)
                tile["c"], tile["px"], tile["d"], tile["lv"] = _pct(q), px, qd, True
                n_live += 1
        if tile["c"] is None and tile["w"] is None:
            continue
        tiles.append(tile)
    src = [{"name": "Futures prices, returns and CFTC positioning: justhodl-commodity-monitor (FMP, CFTC)",
            "doc": COMMOD_KEY, "as_of": d.get("as_of"), "cot_report": d.get("cot_report")},
           {"name": "Today's move: FMP live commodity quotes", "n": n_live}]
    as_of = max([t["d"] for t in tiles if t.get("lv") and t.get("d")] or [d.get("as_of") or ""]) or None
    return _doc("commodity", "Commodity market map", "Futures open interest ($)", tiles, as_of,
                n_live > 0,
                "The commodity desk's futures (energy, metals, grains, softs, livestock). Tile area = open interest "
                "in dollars from the latest weekly CFTC report (how much money is in each market); colour = % change "
                "of the front contract over the chosen window. Markets the CFTC report doesn't value are drawn at a "
                "small fixed size and marked. Today's move from FMP's live quotes when newer than the desk's close.",
                src, order=COMMOD_GROUPS, extra={"n_live": n_live, "n_no_open_interest": no_oi})


def _cmc_listing(s3):
    today = datetime.now(timezone.utc).date()
    for back in range(0, 4):
        key = f"{CMC_PREFIX}{(today - timedelta(days=back)).isoformat()}.json.gz"
        try:
            d = _get(s3, key)
            obj = s3.head_object(Bucket=BUCKET, Key=key)
            return d, key, obj["LastModified"].strftime("%Y-%m-%dT%H:%M:%SZ")
        except Exception:
            continue
    return None, None, None


def _coin_group(sym, tags):
    if sym == "BTC":
        return "Bitcoin"
    ts = {str(t).lower() for t in tags or []}
    for g, want in CRYPTO_GROUPS:
        if ts & want:
            return g
    return "Other"


def build_crypto(s3, jget, fmp_key):
    d, key, written = _cmc_listing(s3)
    if not d:
        raise RuntimeError("no CMC listing in the provider bank in the last 4 days")
    rows = d.get("data") if isinstance(d, dict) else d
    coins = []
    for r in rows or []:
        tags = [str(t).lower() for t in (r.get("tags") or [])]
        if set(tags) & (STABLE_TAGS | WRAPPED_TAGS):
            continue
        q = ((r.get("quote") or {}).get("USD")) or {}
        mc = q.get("market_cap")
        if not isinstance(mc, (int, float)) or mc <= 0:
            continue
        coins.append((r, q, tags))
    # CMC's own rank, not the raw market value: a thinly traded coin can show a large value on supply CMC has not
    # checked (a rank-201 coin showed $10B on 2026-12-15). The tiles are still sized by market value.
    coins.sort(key=lambda x: (x[0].get("cmc_rank") or 10 ** 9))
    coins = coins[:N_COINS]
    live = {}
    if fmp_key:
        live = _fmp_batch(jget, f"https://financialmodelingprep.com/stable/batch-crypto-quotes?short=false&apikey={fmp_key}")
    tiles, n_live = [], 0
    for r, q, tags in coins:
        sym = r.get("symbol")
        px, mc = q.get("price"), q.get("market_cap")
        tile = {"t": sym, "n": r.get("name"), "g": _coin_group(sym, tags), "g2": ", ".join(tags[:3]),
                "rk": r.get("cmc_rank"), "px": _num(px, 8), "sz": round(mc, 0),
                "c": _num(q.get("percent_change_24h")), "w": _num(q.get("percent_change_7d")),
                "m1": _num(q.get("percent_change_30d")), "m3": _num(q.get("percent_change_90d")),
                "m6": None, "y1": None, "h1": _num(q.get("percent_change_1h"))}
        lq = live.get(f"{sym}USD")
        lpx = _num(lq.get("price"), 8) if lq else None
        # A live quote is used only when its price sits within 15% of CMC's (same coin, not a ticker clash).
        if lpx and px and abs(lpx / px - 1) < 0.15 and _pct(lq) is not None:
            for k in ("w", "m1", "m3"):
                v = tile.get(k)
                if v is not None:
                    tile[k] = round(((1 + v / 100) * lpx / px - 1) * 100, 2)
            tile["sz"] = round(mc * lpx / px, 0)
            tile["c"], tile["px"], tile["lv"] = _pct(lq), lpx, True
            n_live += 1
        tiles.append(tile)
    order = [g for g, _ in CRYPTO_GROUPS] + ["Other"]
    src = [{"name": "Coins, market value and returns: CoinMarketCap listing (provider bank, daily)",
            "doc": key, "written": written},
           {"name": "Today's move: FMP live crypto quotes", "n": n_live}]
    as_of = datetime.now(timezone.utc).date().isoformat() if n_live else (written[:10] if written else None)
    return _doc("crypto", "Crypto market map", "Market value", tiles, as_of, n_live > 0,
                f"The {N_COINS} largest coins by CoinMarketCap rank (stablecoins and wrapped or staked copies left out). "
                "Tile area = market value; colour = % change over the chosen window (1D = last 24 hours; CMC gives "
                "no 6-month or 1-year change, so those windows are blank). Live price and 24h move from FMP's crypto "
                "quotes when they agree with CMC's price within 15%. Grouped by CMC's own tags.",
                src, order=order, extra={"n_live": n_live, "listing_written": written})


def build_all(s3, rings, live_px, live_session, as_of, jget, fmp_key):
    """Write the four maps; each one on its own so one failure never stops the others. Returns a short log."""
    log = []
    try:
        for kind, doc in build_etf_bond(s3, rings, live_px, live_session, as_of).items():
            _put(s3, KEYS[kind], doc)
            log.append(f"{kind} {len(doc['tiles'])}")
    except Exception as e:
        log.append(f"etf/bond skipped: {str(e)[:100]}")
    for kind, fn in (("commodity", build_commodity), ("crypto", build_crypto)):
        try:
            doc = fn(s3, jget, fmp_key)
            _put(s3, KEYS[kind], doc)
            log.append(f"{kind} {len(doc['tiles'])} live {doc.get('n_live')}")
        except Exception as e:
            log.append(f"{kind} skipped: {str(e)[:100]}")
    return "; ".join(log)
