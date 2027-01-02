"""justhodl-stat-arb - pairs and baskets scanner inside the S&P 500 (cointegration, z-score, half-life, record since 1996).

Khalid, 2026-12-17 05:06 UTC: "I like these build all of them" (item 9 of the list: "Pairs and stat-arb scanner:
cointegrated pairs and baskets, flagged when the spread drifts beyond a set z-score, with half-life").

Universe: the 12 largest S&P 500 members of each of the 11 sectors (data/sp500.json), the 11 sector SPDR funds, SPY
and the equal-weight RSP. Three kinds of spread:
  pair    two members of the same sector (66 per sector)
  fund    a member against its sector fund
  basket  a member against an equal-weight basket of the other 11 sector leaders
  index   the S&P 500 (SPY) against its equal-weight twin (RSP), always first
Prices: FMP daily closes adjusted for splits and dividends, from 1990 where they exist, banked privately under
stat-arb-bank/v1/ and topped up each day (re-read whole when a dividend re-bases the adjusted history).

Writes data/stat-arb.json (board, every spread, sector heat map, years since 1996), data/stat-arb/p/<id>.json
(chart detail for setups, watch rows and the most tightly tied spreads) and data/stat-arb/_state.json.
Starts nothing and logs no signal.
"""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from itertools import combinations
import gzip
import json
import os
import re
import time
import urllib.parse
import urllib.request

import sa_build as B
import steady_line as SL
import fmp_guard; fmp_guard.install()                   # every FMP request of this engine: one refusal is enough, the last good documents stay (aws/shared/fmp_guard.py)

ENGINE = "justhodl-stat-arb"
VERSION = "1.0.2"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
DOC = "data/stat-arb.json"
DETAIL = "data/stat-arb/p/%s.json"
STATE = "data/stat-arb/_state.json"
BANK = "stat-arb-bank/v1/px/%s.json.gz"
FMP = "https://financialmodelingprep.com/stable/"
PER_SECTOR = 12
SECTOR_FUND = {"Technology": "XLK", "Healthcare": "XLV", "Financial Services": "XLF", "Consumer Cyclical": "XLY",
               "Communication Services": "XLC", "Industrials": "XLI", "Consumer Defensive": "XLP", "Energy": "XLE",
               "Utilities": "XLU", "Real Estate": "XLRE", "Basic Materials": "XLB"}
FUND_NAME = {"XLK": "Technology Select Sector SPDR", "XLV": "Health Care Select Sector SPDR", "XLF": "Financial Select Sector SPDR",
             "XLY": "Consumer Discretionary Select Sector SPDR", "XLC": "Communication Services Select Sector SPDR",
             "XLI": "Industrial Select Sector SPDR", "XLP": "Consumer Staples Select Sector SPDR", "XLE": "Energy Select Sector SPDR",
             "XLU": "Utilities Select Sector SPDR", "XLRE": "Real Estate Select Sector SPDR", "XLB": "Materials Select Sector SPDR",
             "SPY": "S&P 500 (SPY)", "RSP": "S&P 500 Equal Weight (RSP)"}
SOURCE = [{"name": "Financial Modeling Prep", "url": "https://site.financialmodelingprep.com/developer/docs",
           "note": "Daily closes adjusted for splits and dividends; S&P 500 members and names."}]
METHOD = [
    "Hedge ratio: least squares of the log price of A on the log price of B over the last 504 sessions (about two years). Spread = log A minus the fitted log B.",
    "z-score = today's spread over its standard deviation in the same 504 sessions. Above +2: A is rich against B (sell A, buy B times the hedge ratio). Below -2: the other way.",
    "Cointegration: Engle-Granger test, augmented Dickey-Fuller t on the spread with one lag; -3.34 is the 5% level and -3.90 the 1% level for two series.",
    "Half-life: days for half of a gap to close, from an AR(1) fit of the spread's daily change on its level. A setup needs cointegration at 5%, a half-life of 2 to 60 days and |z| of 2 or more; watch is |z| 1.5 to 2.",
    "Record (walk-forward, no look-ahead): each day the hedge ratio and spread are fitted on the 252 sessions before it. When |z| reaches 2 the fit is frozen and the trade followed: reverted when |z| falls to 0.5, stopped at 4, timed out after 63 sessions. Profit is the spread's log move per unit of gross exposure, before costs.",
    "Basket: an equal-weight, daily rebalanced index of the other 11 sector leaders. Fund: the sector's SPDR fund (XLC starts in 2018, XLRE in 2015).",
]
LIMITS = [
    "Today's members are used for the whole history, so the record leaves out companies that left the index (survivorship).",
    "A spread can stay apart longer than a trade can wait: a merger, a spin-off or a change in a business breaks the tie. The record counts those as stopped or timed out.",
    "Costs, borrow fees and dividends paid on short legs are not taken off.",
]


def s3():
    import boto3
    return boto3.client("s3")


def fmp_key():
    from managed_secret import managed_secret
    return managed_secret(("FMP_KEY", "FMP_API_KEY"), ("/justhodl/fmp/api-key",))


def http_json(url, timeout=40, tries=3):
    last = None
    for k in range(tries):
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": "JustHodl-StatArb/1.0"}), timeout=timeout) as r:
                return json.loads(r.read())
        except Exception as e:  # noqa: BLE001
            last = e
            code = getattr(e, "code", None)
            if code in (400, 401, 402, 403, 404):
                break
            time.sleep(15 if code == 429 else 2.0 * (k + 1))
    raise last


def get_json(c, key, gz=False):
    try:
        raw = c.get_object(Bucket=BUCKET, Key=key)["Body"].read()
        return json.loads(gzip.decompress(raw) if gz or raw[:2] == b"\x1f\x8b" else raw)
    except Exception:  # noqa: BLE001
        return None


def put_json(c, key, obj, gz=False, max_age=600):
    body = json.dumps(obj, separators=(",", ":"), allow_nan=False).encode()
    extra = {"ContentType": "application/json", "CacheControl": "max-age=%d" % max_age}
    if gz:
        body = gzip.compress(body)
        extra = {"ContentType": "application/gzip"}
    c.put_object(Bucket=BUCKET, Key=key, Body=body, **extra)
    return len(body)


def fmp_sym(t):
    return t.replace(".", "-")


def _window(key, sym, start, end, path):
    q = urllib.parse.urlencode({"symbol": fmp_sym(sym), "from": start, "to": end, "apikey": key})
    try:
        return B.parse_fmp_rows(http_json(FMP + path + "?" + q))
    except Exception:  # noqa: BLE001
        return []


def prices(key, sym, start):
    """FMP answers at most 5,000 rows a call, so long reads go in windows of 15 years (about 3,800 sessions).
    Closes adjusted for dividends and splits; unadjusted closes only when the adjusted series is missing altogether,
    so the two are never spliced."""
    end = datetime.now(timezone.utc).date()
    spans, s0 = [], datetime.fromisoformat(start).date()
    while s0 <= end:
        e0 = min(end, s0.replace(year=s0.year + 15) - timedelta(days=1))
        spans.append((s0.isoformat(), e0.isoformat()))
        s0 = e0 + timedelta(days=1)
    for path in ("historical-price-eod/dividend-adjusted", "historical-price-eod/full"):
        out = {}
        for a, b in spans:
            for d, v in _window(key, sym, a, b, path):
                out[d] = v
        if out:
            return [[d, out[d]] for d in sorted(out)]
    return []


def refresh(c, key, sym, today):
    bank = get_json(c, BANK % sym, gz=True) or {}
    old = bank.get("rows") or []
    how = "kept"
    try:
        if not old:
            rows, how = prices(key, sym, "1990-01-01"), "full"
        elif old[-1][0] >= today:
            rows = old
        else:
            start = (datetime.fromisoformat(old[-1][0]) - timedelta(days=20)).date().isoformat()
            new = prices(key, sym, start)
            rows, _ = SL.join(old, new)          # a payout or split moves every earlier close by one factor: past days keep their moves
            rows, how = ([list(r) for r in rows], "topped up") if rows else (prices(key, sym, "1990-01-01"), "re-read (no days in common)")
        if rows and rows != old:
            put_json(c, BANK % sym, {"sym": sym, "rows": rows, "updated": today}, gz=True)
        return sym, rows, how
    except Exception as e:  # noqa: BLE001
        return sym, old, "error %s" % type(e).__name__


def universe(c, key, notes):
    sp = get_json(c, "data/sp500.json") or {}
    mem = sp.get("members") or {}
    names = {}
    try:
        for r in http_json(FMP + "sp500-constituent?apikey=" + key) or []:
            names[(r.get("symbol") or "").replace("-", ".")] = r.get("name")
    except Exception as e:  # noqa: BLE001
        notes.append("names: %s" % type(e).__name__)
    by = {}
    for t, v in mem.items():
        if not isinstance(v, list) or len(v) < 3 or not v[1] or not v[2]:
            continue
        by.setdefault(v[1], []).append((t, float(v[2])))
    sectors = {}
    for s, rows in by.items():
        if s not in SECTOR_FUND:
            continue
        rows.sort(key=lambda x: -x[1])
        sectors[s] = rows[:PER_SECTOR]
    mcap = {t: m for rows in sectors.values() for t, m in rows}
    return sectors, mcap, names


def rnd(v, k=2):
    return None if v is None else round(v, k)


def analyse(kind, sector, a, b, sa, sb, mcap, names):
    ds, ya, xb = B.align(sa, sb)
    m = B.live(ds, ya, xb)
    if not m:
        return None, None
    tr = B.record(ds, ya, xb)
    st = B.state(m)
    row = {"id": re.sub(r"[^A-Za-z0-9]+", "_", a) + "__" + re.sub(r"[^A-Za-z0-9]+", "_", b),
           "kind": kind, "sector": sector, "a": a, "b": b, "a_name": names.get(a) or FUND_NAME.get(a) or a,
           "b_name": names.get(b) or FUND_NAME.get(b) or ("Equal-weight basket of the other %s leaders" % sector if kind == "basket" else b),
           "z": rnd(m["z"]), "z_5d": rnd(m["z_5d"]), "z_20d": rnd(m["z_20d"]), "beta": rnd(m["beta"], 3),
           "half_life": rnd(m["half_life"], 1), "adf_t": rnd(m["adf_t"]), "coint": m["coint"], "coint_1pct": m["coint_1pct"],
           "corr": rnd(m["corr"]), "spread_sd_pct": rnd(m["spread_sd_pct"]), "state": st, "legs": B.legs(a, b, m),
           "since": ds[0], "sessions": len(ds), "mcap": max(mcap.get(a) or 0, mcap.get(b) or 0) or None,
           "record": B.summarize(tr), "open_trade": (tr[-1] if tr and tr[-1]["out"] == "open" else None)}
    return row, (ds, ya, xb, m, tr)


def detail(row, pack):
    ds, ya, xb, m, tr = pack
    import math as _m
    n = len(ds)
    pa, pb = [], []
    for i in range(n):
        if i >= n - 520 or i % 5 == 0:
            pa.append([ds[i], round(_m.exp(ya[i]), 4)])
            pb.append([ds[i], round(_m.exp(xb[i]), 4)])
    return {"engine": ENGINE, "id": row["id"], "row": row, "z_live": B.zpath(ds, ya, xb, m), "z_walk": B.rolling_z(ds, ya, xb),
            "price_a": pa, "price_b": pb, "trades": tr[-60:], "entry": B.ENTRY, "exit": B.EXIT, "stop": B.STOP}


def run(event=None):
    t0 = time.time()
    c = s3()
    key = fmp_key()
    now = datetime.now(timezone.utc)
    today = now.date().isoformat()
    notes = []
    sectors, mcap, names = universe(c, key, notes)
    syms = sorted({t for rows in sectors.values() for t, _ in rows} | set(SECTOR_FUND.values()) | {"SPY", "RSP"})
    px, how = {}, {}
    with ThreadPoolExecutor(8) as ex:
        for sym, rows, h in ex.map(lambda s: refresh(c, key, s, today), syms):
            px[sym] = rows
            how[h.split(" ")[0]] = how.get(h.split(" ")[0], 0) + 1
            if h.startswith("error"):
                notes.append("%s: %s" % (sym, h))
    rows, packs, all_tr = [], {}, []

    def add(kind, sector, a, b, sa, sb):
        if not sa or not sb:
            return
        r, p = analyse(kind, sector, a, b, sa, sb, mcap, names)
        if r:
            rows.append(r)
            packs[r["id"]] = p
            all_tr.extend(p[4])

    add("index", "S&P 500", "SPY", "RSP", px.get("SPY"), px.get("RSP"))
    for s, members in sectors.items():
        tick = [t for t, _ in members if px.get(t)]
        for a, b in combinations(tick, 2):          # members are in market-value order, so a is the larger
            add("pair", s, a, b, px[a], px[b])
        fund = SECTOR_FUND[s]
        for a in tick:
            add("fund", s, a, fund, px[a], px.get(fund))
            others = [px[t] for t in tick if t != a]
            if len(others) >= 3:
                add("basket", s, a, "basket:" + s, px[a], B.basket(others))
    order = {"setup": 0, "watch": 1, "in range": 2, "not cointegrated": 3, "no fit": 4}
    rows.sort(key=lambda r: (0 if r["kind"] == "index" else 1, order.get(r["state"], 5), -(r["mcap"] or 0)))
    board = [r for r in rows if r["kind"] == "index" or r["state"] in ("setup", "watch")]
    heat = []
    for s, members in sorted(sectors.items(), key=lambda kv: -sum(m for _, m in kv[1])):
        cells = []
        for t, mc in members:
            f = next((r for r in rows if r["kind"] == "fund" and r["a"] == t), None)
            k = next((r for r in rows if r["kind"] == "basket" and r["a"] == t), None)
            if f or k:
                cells.append({"t": t, "name": names.get(t) or t, "mcap": mc, "z_fund": f and f["z"], "z_basket": k and k["z"],
                              "state_fund": f and f["state"], "state_basket": k and k["state"]})
        heat.append({"sector": s, "fund": SECTOR_FUND[s], "cells": cells})
    keep = {r["id"] for r in board}
    keep |= {r["id"] for r in sorted([r for r in rows if r["coint"]], key=lambda r: r["adf_t"] or 0)[:40]}
    written = 0
    for rid in keep:
        r = next(x for x in rows if x["id"] == rid)
        put_json(c, DETAIL % rid, detail(r, packs[rid]))
        written += 1
    yrs = [y for y in B.years(all_tr) if y["year"] >= "1996"]
    counts = {k: sum(1 for r in rows if r["state"] == k) for k in order}
    per_kind = {k: sum(1 for r in rows if r["kind"] == k) for k in ("index", "pair", "fund", "basket")}
    allrec = B.summarize([x for x in all_tr if x["d"] >= "1996"])
    spx = rows[0] if rows and rows[0]["kind"] == "index" else None
    doc = {"engine": ENGINE, "version": VERSION, "generated_at": now.isoformat(timespec="seconds"),
           "as_of": max((px[s][-1][0] for s in px if px[s]), default=None),
           "counts": counts, "kinds": per_kind, "universe": {"sectors": len(sectors), "symbols": len(syms), "per_sector": PER_SECTOR},
           "record_all": allrec, "index_row": spx, "board": board,
           "rows": [{k: r[k] for k in ("id", "kind", "sector", "a", "b", "z", "z_5d", "half_life", "adf_t", "coint", "state", "beta", "corr", "mcap", "since")}
                    | {"rate": r["record"].get("rate"), "n": r["record"].get("n")} for r in rows],
           "heat": heat, "years": yrs, "detail_ids": sorted(keep),
           "thresholds": {"entry": B.ENTRY, "exit": B.EXIT, "stop": B.STOP, "max_hold": B.MAX_HOLD, "half_life": [B.HL_MIN, B.HL_MAX],
                          "eg_crit": B.EG_CRIT, "form": B.FORM, "roll": B.ROLL},
           "source": SOURCE, "method": METHOD, "limitations": LIMITS, "notes": notes[:40]}
    doc["reading"] = reading(doc)
    size = put_json(c, DOC, doc)
    put_json(c, STATE, {"engine": ENGINE, "version": VERSION, "updated": now.isoformat(timespec="seconds"), "prices": how,
                        "elapsed_s": round(time.time() - t0, 1), "bytes": size, "details": written}, max_age=60)
    return {"ok": True, "rows": len(rows), "setups": counts["setup"], "watch": counts["watch"], "bytes": size,
            "prices": how, "details": written, "elapsed_s": round(time.time() - t0, 1)}


def reading(doc):
    c = doc["counts"]
    parts = ["%d setups (|z| 2 or more on a cointegrated spread) and %d on watch among %d spreads." % (c["setup"], c["watch"], len(doc["rows"]))]
    ix = doc.get("index_row")
    if ix:
        parts.append("S&P 500 against its equal-weight twin: z %+.2f (%s)." % (ix["z"], ix["state"]))
    ra = doc.get("record_all") or {}
    if ra.get("n"):
        parts.append("Since 1996, %s of %d two-sigma signals reverted to half a sigma (%.0f%%)." % (ra["reverted"], ra["n"], ra["rate"]))
    return " ".join(parts)


def lambda_handler(event, context):
    return run(event or {})
