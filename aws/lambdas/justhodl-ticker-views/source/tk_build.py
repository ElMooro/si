"""Pure building blocks of the ticker views: for every stock and fund, what each JustHodl engine says about it today, in one place, each
beside that engine's own test record (from the tool verdicts engine), the way a research platform's tearsheet gathers every model on one
name. Reads only documents other engines already publish; no prices are copied. No network here."""
from __future__ import annotations

SOURCES = {
    "pick": "data/pick-models/stocks.json",
    "score": "data/combined-score/stocks.json",
    "sell": "data/sell-signals.json",
    "boom": "data/boom-signs/stocks.json",
    "hide": "data/where-to-hide/all.json",
    "boom_x": "data/explosive.json",
    "style": "data/fund-style.json",
    "rr": "data/risk-reward/picks.json",
    "best": "data/best-trades.json",
    "rb": "data/regime-board/picks.json",
    "finder": "data/opportunity-finder/signals.json",
    "ideas": "data/asset-picker/ideas.json",
    "etf": "data/etf-universe/stocks.json",
    "verdicts": "data/tool-verdicts.json",
    "ratios": "data/warm/sec-ratios/latest.json.gz",
}

# comparable companies: ratio field in the SEC ratios bank -> (short name, higher is better?, scale)
COMPS = [("priceToEarningsRatioTTM", "P/E", False, 1), ("evToEBITDATTM", "EV/EBITDA", False, 1), ("priceToSalesRatioTTM", "P/S", False, 1),
         ("priceToFreeCashFlowRatioTTM", "P/FCF", False, 1), ("freeCashFlowYieldTTM", "FCF yield %", True, 100), ("grossProfitMarginTTM", "Gross margin %", True, 100),
         ("operatingProfitMarginTTM", "Operating margin %", True, 100), ("returnOnEquityTTM", "ROE %", True, 100), ("debtToEquityRatioTTM", "Debt/equity", False, 1),
         ("dividendYieldTTM", "Dividend yield %", True, 100)]

# engine view -> (title, tool id in the tool verdicts engine, page)
VIEWS = {
    "pick": ("Value + momentum + quality (picking models)", "vmq", "/pick-models.html#s-stocks"),
    "score": ("Combined score, S&P 500 stocks", "cs_stocks", "/combined-score.html#s-stocks"),
    "drift": ("Earnings surprise drift", "drift", "/combined-score.html#s-earn"),
    "sell": ("Sell rules", "sell", "/sell.html"),
    "boom": ("Booms and busts ahead: its industry", "boomsigns", "/boom-signs.html"),
    "best": ("Best trades today", "best", "/best-trades.html"),
    "rb": ("Regime board picks", "rb_stk", "/regime-board.html"),
    "finder": ("Opportunity finder", "finder", "/opportunity-finder.html"),
    "ideas": ("Asset picker ideas", "ap_stk", "/asset-picker.html"),
    "explosive": ("Most explosive", "explosive", "/explosive.html"),
    "hide": ("Where to hide in a crisis", None, "/where-to-hide.html"),
    "style": ("Fund style and performance against the S&P 500", None, "/fund-style.html#s-perf"),
    "rr": ("Risk and reward over 3 months", None, "/risk-reward.html"),
    "etf": ("Held by ETFs", None, "/institutional-money.html"),
    "comps": ("Compared with its peers (SEC filings)", None, "/symbol.html?tab=peers"),
}
ORDER = ["pick", "score", "drift", "sell", "boom", "best", "rb", "finder", "ideas", "explosive", "hide", "style", "rr", "etf", "comps"]


def num(x):
    return isinstance(x, (int, float)) and not isinstance(x, bool) and x == x


def cols_rows(doc, fields_key="fields"):
    """[(dict row), ...] from a document with column names and list rows"""
    if not isinstance(doc, dict):
        return []
    cols = doc.get(fields_key) or doc.get("cols") or doc.get("columns")
    rows = doc.get("rows")
    if isinstance(rows, list) and cols:
        return [dict(zip(cols, r)) for r in rows if isinstance(r, list)]
    if isinstance(rows, list):
        return [r for r in rows if isinstance(r, dict)]
    return []


def put(out, t, key, val):
    if not isinstance(t, str) or not t or len(t) > 12 or val is None:
        return
    out.setdefault(t.upper(), {})[key] = val


def verdicts(doc):
    out = {}
    for r in (doc or {}).get("tools") or []:
        if isinstance(r, dict) and r.get("id"):
            txt = r.get("text") or r.get("line") or (r.get("rec") or {}).get("text") if isinstance(r.get("rec"), dict) else r.get("text") or r.get("line")
            out[r["id"]] = {"v": r.get("verdict"), "n": r.get("name"), "text": (txt or "")[:300]}
    return out


def tickers_of(doc, *keys):
    """every ticker named in a document's lists (best trades, regime board, asset picker): a shallow walk"""
    found = set()

    def walk(o, d):
        if d > 5:
            return
        if isinstance(o, dict):
            for k in keys:
                v = o.get(k)
                if isinstance(v, str) and 0 < len(v) <= 12:
                    found.add(v.upper())
            for v in o.values():
                if isinstance(v, (dict, list)):
                    walk(v, d + 1)
        elif isinstance(o, list):
            for v in o[:3000]:
                if isinstance(v, (dict, list)):
                    walk(v, d + 1)
    walk(doc, 0)
    return found


def pctile(vals, x):
    if not vals or x is None:
        return None
    below = sum(1 for v in vals if v < x)
    same = sum(1 for v in vals if v == x)
    return round(100 * (below + 0.5 * same) / len(vals))


def median(vals):
    v = sorted(vals)
    n = len(v)
    return None if not n else v[n // 2] if n % 2 else (v[n // 2 - 1] + v[n // 2]) / 2


def comps(ratios, industry_of):
    """{ticker: {"industry", "n", "m": [[name, value, peer median, percentile among peers], ...], "peers": [[t, cap, P/E, EV/EBITDA, ROE %], ...]}}
    Peers are the companies in the same industry (Booms and busts ahead's list) that the SEC ratios bank covers; a ratio that makes no sense
    (negative earnings for P/E, say) is left out of the peer figures rather than counted."""
    by_ind = {}
    for t, r in ratios.items():
        ind = industry_of.get(t)
        if ind is not None and isinstance(r, dict) and num(r.get("marketCap")) and r["marketCap"] > 0:
            by_ind.setdefault(ind, []).append(t)
    out = {}
    for ind, ts in by_ind.items():
        if len(ts) < 4:
            continue
        col = {}
        for f, nm, hi, sc in COMPS:
            vals = []
            for t in ts:
                v = ratios[t].get(f)
                if num(v) and not (not hi and f != "debtToEquityRatioTTM" and v <= 0) and abs(v) < 1e5:
                    vals.append(v)
            col[f] = vals
        for t in ts:
            r = ratios[t]
            rows = []
            for f, nm, hi, sc in COMPS:
                v = r.get(f)
                ok = num(v) and not (not hi and f != "debtToEquityRatioTTM" and v <= 0) and abs(v) < 1e5
                vals = col[f]
                if len(vals) < 4:
                    continue
                md = median(vals)
                rows.append([nm, round(v * sc, 2) if ok else None, round(md * sc, 2) if md is not None else None, pctile(vals, v) if ok else None])
            cap = r["marketCap"]
            near = sorted((x for x in ts if x != t), key=lambda x: abs(__import__("math").log(ratios[x]["marketCap"] / cap)))[:6]
            peers = []
            for x in sorted(near, key=lambda x: -ratios[x]["marketCap"]):
                q = ratios[x]
                pe, ee, roe = q.get("priceToEarningsRatioTTM"), q.get("evToEBITDATTM"), q.get("returnOnEquityTTM")
                peers.append([x, round(q["marketCap"] / 1e9, 1), round(pe, 1) if num(pe) and pe > 0 else None, round(ee, 1) if num(ee) and ee > 0 else None,
                              round(100 * roe, 1) if num(roe) else None])
            out[t] = {"industry": ind, "n": len(ts), "cap_b": round(cap / 1e9, 1), "m": rows, "peers": peers}
    return out


def build(docs, today):
    out = {}
    # picking models (S&P 500 members): rank of the value + momentum + quality blend, defensive blend, traps
    p = docs.get("pick") or {}
    rows = [r for r in p.get("rows") or [] if isinstance(r, dict)]
    n = len(rows)
    for r in rows:
        rk = r.get("rank")
        lean = None
        if num(rk) and n:
            lean = 1 if rk <= n / 5 else -1 if rk > 0.8 * n else 0
        put(out, r.get("t"), "pick", {"rank": rk, "of": n, "traps": (r.get("traps") or [])[:4], "sector": r.get("sector"), "lean": lean})
    # combined score and earnings surprise drift
    for r in (docs.get("score") or {}).get("rows") or []:
        if not isinstance(r, dict):
            continue
        s = r.get("score")
        rd = str(r.get("read") or "").lower()
        put(out, r.get("t"), "score", {"score": round(s, 1) if num(s) else None, "read": r.get("read"),
                                       "lean": 1 if "buy" in rd else -1 if "sell" in rd else 0 if rd else None})
        if num(r.get("sue")):
            put(out, r.get("t"), "drift", {"sue": round(r["sue"], 2), "date": r.get("sue_date"), "lean": 1 if r["sue"] > 1 else -1 if r["sue"] < -1 else 0})
    # sell rules
    sd = docs.get("sell") or {}
    rname = {x.get("id"): x.get("name") for x in sd.get("rules") or [] if isinstance(x, dict)}
    for r in sd.get("rows") or []:
        if not isinstance(r, dict):
            continue
        v = r.get("v")
        put(out, r.get("t"), "sell", {"v": v, "why": (r.get("why") or "")[:160] if isinstance(r.get("why"), str) else None, "fire": [rname.get(f, f) for f in (r.get("fire") or [])[:6]],
                                      "cls": r.get("cls"), "lean": -1 if v == "Sell" else 0 if v == "Watch" else 1 if v == "Hold" else None})
    worked = sd.get("worked") or {}
    # booms and busts ahead: the stock's industry and its rank among the industries
    b = docs.get("boom") or {}
    inds = b.get("industries") or []
    ni = len(inds)
    for t, i in (b.get("t") or {}).items():
        if isinstance(i, int) and 0 <= i < ni:
            row = inds[i]
            put(out, t, "boom", {"industry": row[0], "score": row[1], "place": i + 1, "of": ni, "lean": 1 if i < ni / 10 else -1 if i >= ni - ni / 10 else 0})
    for t, v in (b.get("funds") or {}).items():
        i = v[0] if isinstance(v, list) and v else None
        if isinstance(i, int) and 0 <= i < ni:
            put(out, t, "boom", {"industry": inds[i][0], "score": inds[i][1], "place": i + 1, "of": ni, "lean": 1 if i < ni / 10 else -1 if i >= ni - ni / 10 else 0})
    # where to hide: crisis score (100 = fell like the S&P 500, lower = fell less)
    for r in cols_rows(docs.get("hide"), "cols"):
        if num(r.get("score")):
            put(out, r.get("t"), "hide", {"score": round(r["score"]), "worst": r.get("worst"), "ranked": r.get("ranked"), "lean": None})
    # most explosive
    for r in cols_rows(docs.get("boom_x"), "fields"):
        if num(r.get("score")):
            nowv = r.get("now")
            put(out, r.get("t"), "explosive", {"score": round(r["score"]), "now": nowv if isinstance(nowv, str) else None, "lean": -1 if nowv in ("pump", "pumping") else None})
    # fund style and performance against the S&P 500
    st = docs.get("style") or {}
    pc = st.get("perf_cols") or []
    fac = [f.get("n") for f in st.get("factors") or []]
    for t, p3 in (st.get("perf") or {}).items():
        d = dict(zip(pc, p3)) if isinstance(p3, list) else {}
        w = (st.get("rows") or {}).get(t)
        mix = None
        if isinstance(w, list) and fac:
            pairs = sorted(((w[i], fac[i]) for i in range(min(len(fac), len(w))) if num(w[i])), reverse=True)
            mix = ", ".join("%s %d%%" % (nm, round(100 * x)) for x, nm in pairs[:2] if x >= 0.1)
        put(out, t, "style", {"beta": d.get("beta"), "up": d.get("up"), "down": d.get("down"), "maxdd": d.get("maxdd"), "under": d.get("under"), "mix": mix, "lean": None})
    # risk and reward over 3 months (chance of a rise, gain to loss)
    for r in (docs.get("rr") or {}).get("symbols") or []:
        if isinstance(r, dict) and r.get("s"):
            srcs = sorted({p.get("src") for p in r.get("picks") or [] if isinstance(p, dict) and p.get("src")})
            put(out, r["s"], "rr", {"p_up3": r.get("p_up3"), "omega3": r.get("omega3"), "from": srcs[:4], "lean": None})
    # lists: best trades today, regime board, opportunity finder, asset picker ideas
    for key, doc, fields in (("best", docs.get("best"), ("t",)), ("rb", docs.get("rb"), ("t", "s", "sym")), ("ideas", docs.get("ideas"), ("sym",))):
        for t in tickers_of(doc, *fields):
            put(out, t, key, {"listed": True, "lean": 1})
    for r in (docs.get("finder") or {}).get("rows") or []:
        if isinstance(r, dict) and r.get("s"):
            put(out, r["s"], "finder", {"listed": True, "p_target": r.get("p_target"), "lean": 1})
    # held by ETFs
    for r in cols_rows(docs.get("etf"), "columns"):
        t = r.get("ticker") or r.get("t")
        pct = r.get("pct_of_shares_out")
        if t and num(pct):
            put(out, t, "etf", {"pct": round(pct, 1), "n_funds": r.get("n_funds"), "lean": None})
    # comparable companies from the SEC ratios bank, peers by industry
    rt = (docs.get("ratios") or {}).get("tickers") or {}
    ind_of = {}
    for t, i in (b.get("t") or {}).items():
        if isinstance(i, int) and 0 <= i < ni:
            ind_of[t.upper()] = inds[i][0]
    for t, c in comps({k.upper(): v for k, v in rt.items()}, ind_of).items():
        put(out, t, "comps", dict(c, lean=None))
    vd = verdicts(docs.get("verdicts"))
    tools = {}
    for k in ORDER:
        title, tid, href = VIEWS[k]
        v = vd.get(tid) if tid else None
        tools[k] = {"title": title, "href": href, "tool": tid, "verdict": (v or {}).get("v"), "text": (v or {}).get("text")}
    shards = {}
    for t, views in out.items():
        leaning = [k for k, x in views.items() if x.get("lean") is not None]
        proven = [k for k in leaning if tools[k]["verdict"] in ("edge", "risk")]
        views["_sum"] = {"views": len(views), "leaning": len(leaning), "up_all": sum(1 for k in leaning if views[k]["lean"] > 0),
                         "down_all": sum(1 for k in leaning if views[k]["lean"] < 0), "proven": len(proven),
                         "up": sum(1 for k in proven if views[k]["lean"] > 0), "down": sum(1 for k in proven if views[k]["lean"] < 0)}
        shards.setdefault(shard(t), {})[t] = views
    index = {"generated_at": today, "tickers": len(out), "tools": tools, "order": ORDER, "shards": sorted(shards), "sell_worked": worked,
             "sources": SOURCES}
    return index, shards


def shard(t):
    c = t[:1].upper()
    return c if "A" <= c <= "Z" else "_"
