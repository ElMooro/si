"""Momentum heat map and money flow heat map (Khalid, 2026-12-14: "add Momentum heatmap that shows sectors and stocks
with most and least momentum also add another heatmap for stocks and etfs concentration and which are they buying and
selling the most the ones with money flowing in and flowing out of").

Both are READERS of documents the system already makes; nothing here is guessed and a missing figure stays null.

Momentum (data/momentum-map.json) reads the strength desk's whole-market table (data/strength-wide.json, justhodl-strength,
daily): every listed stock and plain ETF, its return against the S&P 500 over 1 week, 1, 3 and 6 months, and the desk's
momentum rank (a percentile of those excess returns weighted 10 / 20 / 30 / 25 / 15 over 1 / 5 / 21 / 63 / 126 sessions)
with the rank one session earlier. Stocks shown: the S&P 500 and every other stock worth $1B or more; ETFs shown: those
trading $5M a day or more. Rows the desk sets aside (pinned by a deal, geared funds, unexplained jumps, thin) are left out.
Today's move comes from today's forming bar once the market opens (same rule as the S&P 500 map).

Money flow (data/money-flow-map.json) reads the smart money footprints engine (justhodl-smart-money-footprints, daily):
data/smart-money-footprints/stocks.json (footprint score from tape accumulation, 13F managers, insiders, mutual funds,
5% holders, campaign marks, ETF creations, short interest, buybacks) and /etfs.json (creations and redemptions in dollars
over 1, 5, 20 sessions, tape, 13F). Geared and inverse funds are shown but kept out of the totals. Rebuilt only when
either input changes.
"""
from __future__ import annotations

import json
import statistics
from datetime import datetime, timezone

BUCKET = "justhodl-dashboard-live"
STRENGTH_KEY = "data/strength-wide.json"
SM_STOCKS_KEY = "data/smart-money-footprints/stocks.json"
SM_ETFS_KEY = "data/smart-money-footprints/etfs.json"
MOM_KEY = "data/momentum-map.json"
FLOW_KEY = "data/money-flow-map.json"
VERSION = "1.0.0"
MIN_MCAP = 1e9
MIN_ETF_ADV = 5e6


def _num(v, nd=2):
    try:
        f = float(v)
    except (TypeError, ValueError):
        return None
    if f != f or f in (float("inf"), float("-inf")):
        return None
    return round(f, nd)


def _m(v):
    """Dollars -> millions, one decimal (keeps the page documents small); None stays None."""
    return round(v / 1e6, 1) if isinstance(v, (int, float)) and v == v else None


def _get(s3, key):
    return json.loads(s3.get_object(Bucket=BUCKET, Key=key)["Body"].read())


def _put(s3, key, doc, meta=None):
    # Plain JSON like every other page document (the site's proxy and offline cache expect it).
    kw = {"Metadata": meta} if meta else {}
    body = json.dumps(doc, separators=(",", ":"), default=str).encode()
    s3.put_object(Bucket=BUCKET, Key=key, Body=body, ContentType="application/json",
                  CacheControl="public, max-age=300", **kw)


def _live(px, t):
    for k in (t, t.replace("-", "."), t.replace(".", "-")):
        if k in px:
            return px[k]
    return None


def _etf_groups(s3):
    """{ticker: (asset class, category)} from the footprints engine's ETF file (the issuer's own classing)."""
    try:
        d = _get(s3, SM_ETFS_KEY)
    except Exception:
        return {}
    c = d.get("columns") or []
    it, ic, ia, iu = c.index("t"), c.index("cls"), c.index("cat"), c.index("aum")
    return {r[it]: (r[ic] or "Other", r[ia] or "Other", r[iu]) for r in d.get("rows") or []}


def _median(a):
    a = [x for x in a if x is not None]
    return round(statistics.median(a), 1) if a else None


# ---------------------------------------------------------------- momentum
def build_momentum(s3):
    S = _get(s3, STRENGTH_KEY)
    cols = S.get("cols") or []
    rows = [dict(zip(cols, r)) for r in S.get("rows") or []]
    as_of = S.get("as_of")
    try:
        from leaders_map import _today
        px, session, stamp, in_session = _today(s3, as_of)
    except Exception:
        px, session, stamp, in_session = {}, None, None, False
    use_live = bool(px) and bool(session) and (not as_of or session > as_of)
    bm = S.get("benchmark") or {}
    spy_live = _live(px, "SPY") if use_live else None
    spy_d = _num((spy_live / bm["c"] - 1) * 100) if spy_live and bm.get("c") else (None if use_live else _num((bm.get("h_ret") or {}).get("d")))
    eg = _etf_groups(s3)
    sp_names = {r.get("name") for r in rows if r.get("sp") and r.get("kind") == "stock"}
    tiles, n_live = [], 0
    for r in rows:
        if r.get("why") or r.get("rs") is None:
            continue
        kind = r.get("kind")
        mc = r.get("mcap") or 0
        if kind == "stock":
            if not (r.get("sp") or mc >= MIN_MCAP):
                continue
            if not r.get("sp") and r.get("name") in sp_names:
                continue          # the other share class of an S&P 500 company (BRK.A beside BRK.B) is shown once
            g1, g2 = r.get("sector") or "Other", r.get("industry") or "Other"
            size = mc
        elif kind == "etf":
            if (r.get("adv") or 0) < MIN_ETF_ADV or r.get("cls") in ("volatility", "leveraged"):
                continue
            g1, g2, aum = eg.get(r["t"], ((r.get("cls") or "other").replace("_", " ").title(), "Other", None))
            size = aum or r.get("adv")       # ETFs: sized by fund size (footprints file), else dollars traded a day
        else:
            continue
        if not size or size <= 0:
            continue
        d = None
        if use_live:
            lp = _live(px, r["t"])
            if lp and r.get("c"):
                d = _num((lp / r["c"] - 1) * 100)
                n_live += 1
                if kind == "stock":
                    size = size * lp / r["c"]
        else:
            d = _num((r.get("x1") or 0) + (bm.get("h_ret") or {}).get("d", 0)) if r.get("x1") is not None else None
        rs, rsp = _num(r.get("rs"), 1), _num(r.get("rsp"), 1)
        tiles.append({
            "t": r["t"], "n": r.get("name"), "k": "s" if kind == "stock" else "e", "g1": g1, "g2": g2,
            "sz": round(size / 1e6), "sp": bool(r.get("sp")), "rs": rs, "drs": _num(rs - rsp, 1) if rs is not None and rsp is not None else None,
            "x5": _num(r.get("x5")), "x21": _num(r.get("x21")), "x63": _num(r.get("x63")), "x126": _num(r.get("x126")),
            "p52": _num(r.get("p52"), 1), "ma": r.get("ma"), "d": d,
            "vd": _num(d - spy_d) if d is not None and spy_d is not None else None,
            "stale": bool(use_live and d is None),
        })
    stocks = [t for t in tiles if t["k"] == "s"]

    def group_stats(arr, key):
        by = {}
        for t in arr:
            by.setdefault(t[key], []).append(t)
        out = []
        for name, a in by.items():
            a_sorted = sorted(a, key=lambda x: -x["rs"])
            w = sum(x["sz"] for x in a)
            out.append({
                "name": name, "n": len(a), "mc": round(w),     # $ millions
                "median_rs": _median([x["rs"] for x in a]),
                "cap_rs": round(sum(x["rs"] * x["sz"] for x in a) / w, 1) if w else None,
                "median_drs": _median([x["drs"] for x in a]),
                "strong_pct": round(100 * sum(1 for x in a if x["rs"] >= 80) / len(a), 1),
                "weak_pct": round(100 * sum(1 for x in a if x["rs"] <= 20) / len(a), 1),
                "median_x63": _median([x["x63"] for x in a]),
                "top": [x["t"] for x in a_sorted[:5]], "bottom": [x["t"] for x in a_sorted[::-1][:5]],
                "sector": a[0]["g1"],
            })
        return sorted(out, key=lambda x: -(x["median_rs"] or 0))

    sectors = group_stats(stocks, "g1")
    for s in sectors:
        s.pop("sector", None)
    industries = [i for i in group_stats(stocks, "g2") if i["n"] >= 5]
    big = [t for t in stocks if t["sz"] >= 1e4 or t["sp"]]
    sp = [t for t in stocks if t["sp"]]
    lists = {
        "most": [t["t"] for t in sorted(big, key=lambda x: -x["rs"])[:25]],
        "least": [t["t"] for t in sorted(big, key=lambda x: x["rs"])[:25]],
        "gaining": [t["t"] for t in sorted([t for t in big if t["drs"] is not None], key=lambda x: -x["drs"])[:15]],
        "losing": [t["t"] for t in sorted([t for t in big if t["drs"] is not None], key=lambda x: x["drs"])[:15]],
        "etf_most": [t["t"] for t in sorted([t for t in tiles if t["k"] == "e"], key=lambda x: -x["rs"])[:15]],
        "etf_least": [t["t"] for t in sorted([t for t in tiles if t["k"] == "e"], key=lambda x: x["rs"])[:15]],
    }
    bh = bm.get("h_ret") or {}
    out = {
        "engine": "momentum-map", "version": VERSION, "generated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "as_of": as_of, "strength_generated_at": S.get("generated_at"),
        "session": session if use_live else as_of, "live": bool(use_live and in_session), "today_as_of": stamp if use_live else None,
        "n_day_live": n_live,
        "benchmark": {"t": "SPY", "name": "S&P 500", "d": spy_d, "w": _num(bh.get("w")), "m": _num(bh.get("m")),
                      "q": _num(bh.get("q")), "h": _num(bh.get("h")), "y": _num(bh.get("y")),
                      "sp500_median_rs": _median([t["rs"] for t in sp]),
                      "sp500_strong_pct": round(100 * sum(1 for t in sp if t["rs"] >= 80) / len(sp), 1) if sp else None,
                      "sp500_weak_pct": round(100 * sum(1 for t in sp if t["rs"] <= 20) / len(sp), 1) if sp else None},
        "sectors": sectors, "industries": industries, "lists": lists,
        "units": "sz and mc are in $ millions (stocks: market value; ETFs: fund size).",
        "tiles": tiles, "n_stocks": len(stocks), "n_etfs": len(tiles) - len(stocks),
        "method": ("Momentum rank 0-100 is the strength desk's composite: each name's return minus the S&P 500's over "
                   "1 week, 1, 3 and 6 months (weights 10/20/30/25/15 over 1/5/21/63/126 sessions), z-scored across the "
                   "market and turned into a percentile among stocks or among ETFs. 100 = the strongest momentum, 0 = the "
                   "weakest. Change = the rank now minus one session earlier. Stocks: the S&P 500 and every other stock "
                   "worth $1B or more; ETFs: those trading $5M a day or more, sized by fund size. Rows the desk sets "
                   "aside (pending deals, geared funds, unexplained jumps, thin trading) are left out. Not a recommendation."),
    }
    _put(s3, MOM_KEY, out)
    return len(tiles), n_live


# ---------------------------------------------------------------- money flow
def _stamps(s3):
    out = []
    for k in (SM_STOCKS_KEY, SM_ETFS_KEY):
        try:
            out.append(s3.head_object(Bucket=BUCKET, Key=k)["LastModified"].strftime("%Y%m%dT%H%M%S"))
        except Exception:
            out.append("none")
    return "|".join(out)


def build_flows(s3, force=False):
    src = _stamps(s3)
    if not force:
        try:
            if s3.head_object(Bucket=BUCKET, Key=FLOW_KEY).get("Metadata", {}).get("src") == src + "|" + VERSION:
                return None
        except Exception:
            pass
    St, Et = _get(s3, SM_STOCKS_KEY), _get(s3, SM_ETFS_KEY)
    sp = set()
    try:
        S = _get(s3, STRENGTH_KEY)
        isp, it = S["cols"].index("sp"), S["cols"].index("t")
        sp = {r[it] for r in S["rows"] if r[isp]}
    except Exception:
        pass
    norm = lambda t: str(t).replace("-", ".")          # the footprints file writes BRK-B, the strength desk BRK.B
    sp = {norm(t) for t in sp}
    sc = St.get("columns") or []
    xs = [dict(zip(sc, r)) for r in St.get("rows") or []]
    sp_names = {x.get("n") for x in xs if norm(x["t"]) in sp}
    stocks = []
    for x in xs:
        mc = x.get("mcap") or 0
        on_sp = norm(x["t"]) in sp
        if x.get("score") is None or not (on_sp or mc >= MIN_MCAP):
            continue
        if not on_sp and x.get("n") in sp_names:
            continue              # the other share class of an S&P 500 company is shown once
        stocks.append({
            "t": x["t"], "n": x.get("n"), "g1": x.get("sec") or "Other", "g2": x.get("ind") or "Other", "sz": round(mc / 1e6),
            "sp": on_sp, "score": _num(x.get("score"), 1), "prev": _num(x.get("prev_score"), 1), "v": x.get("verdict"),
            "legs": x.get("n_legs"), "nb": x.get("n_buy"), "ns": x.get("n_sell"),
            "tape": _num(x.get("tape"), 1), "d21": _num(x.get("d21"), 1),
            "inst": _m(x.get("inst_net")), "inst_dh": _num(x.get("inst_dh"), 1), "fund": _m(x.get("fund_net")),
            "ins": _m(x.get("ins_net")), "etf20": _m(x.get("etf20")), "stakes": x.get("stakes_new"),
            "si": _num(x.get("si_chg"), 2), "sh": _num(x.get("sh_yoy"), 2), "marks": x.get("marks"),
        })
    ec = Et.get("columns") or []
    etfs = []
    for r in Et.get("rows") or []:
        x = dict(zip(ec, r))
        aum = x.get("aum") or 0
        if not aum or aum < 1e8:
            continue
        etfs.append({
            "t": x["t"], "n": x.get("n"), "g1": x.get("cls") or "Other", "g2": x.get("cat") or "Other",
            "focus": x.get("focus"), "sz": round(aum / 1e6), "geared": bool(x.get("lev") or x.get("bear")),
            "score": _num(x.get("score"), 1), "v": x.get("verdict"), "tape": _num(x.get("tape"), 1),
            "w1": _m(x.get("w1")), "w5": _m(x.get("w5")), "w20": _m(x.get("w20")), "w60": _m(x.get("w60")),
            "p5": _num(x.get("p5"), 2), "p20": _num(x.get("p20"), 2), "inst": _m(x.get("inst_net")), "fund": _m(x.get("fund_net")),
        })

    plain = [e for e in etfs if not e["geared"] and isinstance(e["w20"], (int, float))]
    inflow = sorted([e for e in plain if e["w20"] > 0], key=lambda e: -e["w20"])
    outflow = sorted([e for e in plain if e["w20"] < 0], key=lambda e: e["w20"])
    tin, tout = sum(e["w20"] for e in inflow), sum(e["w20"] for e in outflow)

    def by(arr, key, val):
        g = {}
        for e in arr:
            v = e.get(val)
            if isinstance(v, (int, float)):
                g.setdefault(e[key], [0, 0, 0])
                g[e[key]][0] += v
                g[e[key]][1] += 1
                g[e[key]][2] += e["sz"]
        return sorted([{"name": k, "net": round(v[0], 1), "n": v[1], "size": round(v[2])} for k, v in g.items()], key=lambda x: -x["net"])

    def sect(arr):
        g = {}
        for s in arr:
            d = g.setdefault(s["g1"], {"name": s["g1"], "n": 0, "buying": 0, "selling": 0, "w": 0, "ws": 0, "inst": 0, "etf20": 0})
            d["n"] += 1
            d["buying"] += 1 if s["score"] >= 15 else 0
            d["selling"] += 1 if s["score"] <= -15 else 0
            d["w"] += s["sz"]
            d["ws"] += s["score"] * s["sz"]
            d["inst"] += s["inst"] or 0
            d["etf20"] += s["etf20"] or 0
        out = []
        for d in g.values():
            d["cap_score"] = round(d.pop("ws") / d["w"], 1) if d["w"] else None
            d["mc"] = round(d.pop("w"))
            d["inst"], d["etf20"] = round(d["inst"], 1), round(d["etf20"], 1)
            out.append(d)
        return sorted(out, key=lambda x: -(x["cap_score"] or 0))

    big = [s for s in stocks if s["sz"] >= 1e4 or s["sp"]]
    spx = [s for s in stocks if s["sp"]]
    spy = next((e for e in etfs if e["t"] == "SPY"), None)
    sp500_funds = [e for e in etfs if e["t"] in ("SPY", "IVV", "VOO", "SPLG", "RSP")]
    out = {
        "engine": "money-flow-map", "version": VERSION, "generated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "as_of": St.get("as_of") or Et.get("as_of"), "footprints_generated_at": St.get("generated_at"),
        "benchmark": {
            "t": "SPY", "name": "S&P 500",
            "members": len(spx),
            "cap_score": round(sum(s["score"] * s["sz"] for s in spx) / sum(s["sz"] for s in spx), 1) if spx else None,
            "buying": sum(1 for s in spx if s["score"] >= 15), "selling": sum(1 for s in spx if s["score"] <= -15),
            "funds_w5": round(sum(e["w5"] or 0 for e in sp500_funds), 1), "funds_w20": round(sum(e["w20"] or 0 for e in sp500_funds), 1),
            "funds": [e["t"] for e in sp500_funds], "spy": spy,
        },
        "concentration": {
            "etf_inflow_20": round(tin, 1), "etf_outflow_20": round(tout, 1), "etf_net_20": round(tin + tout, 1),
            "top10_in_share": round(100 * sum(e["w20"] for e in inflow[:10]) / tin, 1) if tin else None,
            "top10_out_share": round(100 * sum(e["w20"] for e in outflow[:10]) / tout, 1) if tout else None,
            "n_in": len(inflow), "n_out": len(outflow),
            "by_class": by(plain, "g1", "w20"), "by_category": by(plain, "g2", "w20")[:40],
            "by_category_out": sorted(by(plain, "g2", "w20"), key=lambda x: x["net"])[:20],
            "stock_sectors": sect(stocks),
        },
        "lists": {
            "etf_in": [e["t"] for e in inflow[:25]], "etf_out": [e["t"] for e in outflow[:25]],
            "etf_in_pct": [e["t"] for e in sorted([e for e in plain if e["p20"] is not None and e["sz"] >= 1e3], key=lambda e: -e["p20"])[:15]],
            "etf_out_pct": [e["t"] for e in sorted([e for e in plain if e["p20"] is not None and e["sz"] >= 1e3], key=lambda e: e["p20"])[:15]],
            "stock_buy": [s["t"] for s in sorted(big, key=lambda s: -s["score"])[:25]],
            "stock_sell": [s["t"] for s in sorted(big, key=lambda s: s["score"])[:25]],
            "stock_inst_in": [s["t"] for s in sorted([s for s in big if isinstance(s["inst"], (int, float))], key=lambda s: -s["inst"])[:15]],
            "stock_inst_out": [s["t"] for s in sorted([s for s in big if isinstance(s["inst"], (int, float))], key=lambda s: s["inst"])[:15]],
            "turning_up": [s["t"] for s in sorted([s for s in big if s["prev"] is not None], key=lambda s: -(s["score"] - s["prev"]))[:10]],
        },
        "units": "Dollar figures (sz, mc, size, net, inst, fund, ins, etf20, w1..w60, funds_*, etf_*_20) are in $ millions.",
        "stocks": stocks, "etfs": etfs, "n_stocks": len(stocks), "n_etfs": len(etfs),
        "method": ("Stocks: the smart money footprint, -100 to +100, a weighted read of tape accumulation (22%), 13F "
                   "managers (18%), insiders (12%), mutual funds (10%), 5% holders (10%), campaign marks (10%), ETF "
                   "creations (6%), short interest (6%) and buybacks (6%); STRONG BUYING at +40, BUYING +15, SELLING -15, "
                   "STRONG SELLING -40. 13F and fund dollars are from the latest quarterly filings (45 to 60 days late). "
                   "ETFs: creations and redemptions in dollars over 1, 5 and 20 sessions and as a share of fund size; "
                   "geared and inverse funds are shown but kept out of the totals. Funds under $100M are left out. "
                   "Not a recommendation."),
    }
    _put(s3, FLOW_KEY, out, meta={"src": src + "|" + VERSION})
    return len(stocks), len(etfs)
