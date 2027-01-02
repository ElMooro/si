"""Industry leaders heat map (Khalid, 2026-12-14: "Add another heatmaps that show each industry leaders").

A READER. Takes the leaders desk's own set (data/leaders.json, justhodl-leaders: the largest companies of every FMP
industry, daily) and lays it out for a treemap grouped sector -> industry -> leaders, sized by market value. The day
change comes from today's forming bar (data/warm/polygon-full/today.json.gz) when that bar is a newer session than the
leaders file and the name traded after the 09:30 New York open; otherwise it is the leaders file's own last day. Every
longer window (1W..1Y), the change against the S&P 500, strength, accumulation / distribution and the smart money read
are the leaders desk's figures as of its close, stamped with that date. Nothing is guessed: a missing figure is null.
Writes data/industry-leaders-map.json.
"""
from __future__ import annotations

import gzip
import json
from datetime import datetime, timezone
from zoneinfo import ZoneInfo

BUCKET = "justhodl-dashboard-live"
LEADERS_KEY = "data/leaders.json"
TODAY_KEY = "data/warm/polygon-full/today.json.gz"
OUT_KEY = "data/industry-leaders-map.json"
NY = ZoneInfo("America/New_York")
VERSION = "1.0.0"
WIN = ("d", "w", "m", "q", "h", "y")


def _num(v, nd=2):
    try:
        f = float(v)
    except (TypeError, ValueError):
        return None
    if f != f or f in (float("inf"), float("-inf")):
        return None
    return round(f, nd)


def _today(s3, after):
    """({symbol: last price}, session, stamp, in_session) for a session newer than `after`, or ({}, None, None, False)."""
    try:
        d = json.loads(gzip.decompress(s3.get_object(Bucket=BUCKET, Key=TODAY_KEY)["Body"].read()))
    except Exception:
        return {}, None, None, False
    session = d.get("session")
    if not session or (after and session <= after):
        return {}, None, None, False
    fields = d.get("fields") or ["o", "h", "l", "c", "v", "vw", "updated_ms"]
    ic = fields.index("c")
    iu = fields.index("updated_ms") if "updated_ms" in fields else None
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
    if len(px) < 1000:
        return {}, None, None, False
    now = datetime.now(NY)
    in_session = now.date().isoformat() == session and (9, 30) <= (now.hour, now.minute) < (16, 0) and now.weekday() < 5
    return px, session, d.get("as_of"), in_session


def _live(px, t):
    for k in (t, t.replace("-", "."), t.replace(".", "-")):
        if k in px:
            return px[k]
    return None


def build(s3):
    L = json.loads(s3.get_object(Bucket=BUCKET, Key=LEADERS_KEY)["Body"].read())
    as_of = L.get("as_of")
    px, session, stamp, in_session = _today(s3, as_of)
    bm = L.get("benchmark") or {}
    bh = bm.get("h") or {}
    spy_live = _live(px, "SPY") if session else None
    spy_d = _num((spy_live / bm["px"] - 1) * 100) if spy_live and bm.get("px") else (None if session else _num(bh.get("d")))
    bench = {"t": "SPY", "name": "S&P 500", "px": spy_live or bm.get("px"), "d": spy_d,
             **{k: _num(bh.get(k)) for k in WIN if k != "d"}, "ad_label": (bm.get("ad") or {}).get("label"),
             "off_high_pct": _num(bm.get("off_high_pct"))}
    tiles, n_live = [], 0
    for r in L.get("rows") or []:
        t, mc = r.get("ticker"), r.get("mcap")
        if not t or not mc or mc <= 0:
            continue
        h, vs = r.get("h") or {}, r.get("vs") or {}
        if session:
            lp = _live(px, t)
            d = _num((lp / r["px"] - 1) * 100) if lp and r.get("px") else None
            n_live += 1 if d is not None else 0
            if d is not None:
                mc = mc * lp / r["px"]   # market value at today's price
        else:
            d = _num(h.get("d"))
        ad, sm, cr = r.get("ad") or {}, r.get("smart") or {}, r.get("cross") or {}
        tiles.append({
            "t": t, "n": r.get("name"), "sec": r.get("sector") or "Other", "ind": r.get("industry") or "Other",
            "mc": round(mc), "rank": r.get("rank"), "rank_us": r.get("rank_us"), "adr": bool(r.get("adr")),
            "country": r.get("country"), "px": _num(r.get("px"), 4), "d": d,
            **{k: _num(h.get(k)) for k in WIN if k != "d"},
            "vs_d": (_num(d - spy_d) if d is not None and spy_d is not None else None),
            **{"vs_" + k: _num(vs.get(k)) for k in WIN if k != "d"},
            "strength": _num(r.get("strength"), 1), "ad": _num(ad.get("score"), 1), "ad_label": ad.get("label"),
            "smart": sm.get("verdict"), "cross": cr.get("type") if cr.get("fresh") else None,
            "off_high_pct": _num(r.get("off_high_pct")), "ind_rank": r.get("industry_rank"),
            "stale": bool(r.get("stale")) or (bool(session) and d is None),
        })
    inds = []
    for i in L.get("industries") or []:
        ef = (i.get("etf_flow") or {}).get("w21") or {}
        inds.append({"ind": i.get("industry"), "sec": i.get("sector"), "mc": i.get("mcap_usd"),
                     "n_members": i.get("n_members"), "leader": i.get("leader"), "strength": _num(i.get("strength"), 1),
                     "rank": i.get("rank"), "ad_label": (i.get("ad") or {}).get("label"),
                     "smart_buying": (i.get("smart") or {}).get("buying"), "smart_selling": (i.get("smart") or {}).get("selling"),
                     "etfs": i.get("etfs") or [], "etf_flow_21_pct": _num(ef.get("pct_aum"))})
    out = {
        "engine": "industry-leaders-map", "version": VERSION,
        "generated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "leaders_as_of": as_of, "leaders_generated_at": L.get("generated_at"),
        "session": session or as_of, "live": bool(session) and in_session,
        "day_source": ("today's bar, " + (session or "") + (" (live, about 15 min delayed)" if in_session else " (close)"))
                      if session else "leaders desk close of " + str(as_of),
        "today_as_of": stamp, "n_day_live": n_live,
        "benchmark": bench, "industries": inds, "tiles": tiles, "n_tiles": len(tiles),
        "n_industries": len({x["ind"] for x in tiles}),
        "method": ("The leaders desk's set: the largest companies of every industry (five, plus the largest US-listed "
                   "names when ADRs lead), sized by market value and grouped sector, then industry. Day change from "
                   "today's quotes once the market opens; longer windows, the change against the S&P 500, strength, "
                   "accumulation / distribution and smart money are the leaders desk's figures as of its last close. "
                   "Not a recommendation."),
    }
    s3.put_object(Bucket=BUCKET, Key=OUT_KEY, Body=json.dumps(out, separators=(",", ":")).encode(),
                  ContentType="application/json", CacheControl="public, max-age=300")
    return len(tiles), n_live, session
