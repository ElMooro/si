"""rr_build - one symbol's whole risk versus reward record, and the picks read from the site's pickers. Pure Python.

build_symbol() turns banked dividend-adjusted closes into the detail document the page opens for a symbol and the one row
the board shows. Nothing here reads a file or the network."""
from __future__ import annotations

import math
import re

import rr_math as M
import rr_universe as U

SYM_RE = re.compile(r"^(?:[A-Z0-9][A-Z0-9.\-=^]{0,14}|FX:[A-Z]{3})$")
SYM_KEYS = ("sym", "symbol", "ticker", "t", "s")
TARGET_KEYS = ("target", "target_price", "targetPrice", "tp", "take_profit", "takeProfit", "t1", "upside_target")
STOP_KEYS = ("stop", "stop_price", "stopPrice", "stop_loss", "stopLoss", "sl", "invalidation")
ENTRY_KEYS = ("entry", "entry_price", "entryPrice", "price", "px", "last", "close")
HORIZON_KEYS = ("horizon_days", "horizon", "hold_days", "holding_days", "days", "h")
NAME_KEYS = ("name", "n", "title")
# a picker that gives a range of outcomes instead of levels (the asset picker's 10th and 90th percentile of the next
# 12 months): its own range becomes the stop and the target
LOW_KEYS = ("p10", "lo", "low")
HIGH_KEYS = ("p90", "hi", "high")


LR_SCALE = 100000


def _num(x):
    if isinstance(x, bool):
        return None
    if isinstance(x, (int, float)) and math.isfinite(x):
        return float(x)
    if isinstance(x, str):
        try:
            v = float(x.replace(",", "").replace("$", ""))
            return v if math.isfinite(v) else None
        except ValueError:
            return None
    return None


def _first(d, keys, conv=_num):
    for k in keys:
        if k in d:
            v = conv(d[k]) if conv else d[k]
            if v is not None:
                return v
    return None


def _sym(d):
    for k in SYM_KEYS:
        v = d.get(k)
        if isinstance(v, str):
            v = v.strip().upper().replace("/", "")
            if SYM_RE.match(v):
                return v
    return None


def pick_rows(doc, source, limit=U.MAX_PICKS):
    """Every row in a picker's document that names a symbol, with any entry, target, stop and horizon it gives.
    Reads lists of objects anywhere in the document and column tables ({"columns": [...], "rows": [[...]]})."""
    out, seen = [], set()

    def take(d, path):
        s = _sym(d)
        if not s:
            return False
        tgt, stp = _first(d, TARGET_KEYS), _first(d, STOP_KEYS)
        ent = _first(d, ENTRY_KEYS)
        hz = _first(d, HORIZON_KEYS)
        key = (s, path, tgt, stp)
        if key in seen:
            return True
        seen.add(key)
        out.append({"s": s, "src": source, "list": path, "entry": ent, "target": tgt, "stop": stp,
                    "h": int(hz) if hz and 1 <= hz <= 1000 else None,
                    "n": _first(d, NAME_KEYS, conv=lambda v: v if isinstance(v, str) else None),
                    "lo": _first(d, LOW_KEYS), "hi": _first(d, HIGH_KEYS)})
        return True

    def walk(x, path, depth):
        if len(out) >= limit or depth > 6:
            return
        if isinstance(x, dict):
            cols, rows = x.get("columns"), x.get("rows")
            table = isinstance(cols, list) and isinstance(rows, list) and rows and isinstance(rows[0], list)
            if table:
                for r in rows:
                    if len(out) >= limit:
                        break
                    take(dict(zip(cols, r)), path)
            elif take(x, path):
                return
            for k, v in x.items():
                if table and k in ("columns", "rows"):
                    continue
                if isinstance(v, (dict, list)):
                    walk(v, (path + "." + str(k)) if path else str(k), depth + 1)
        elif isinstance(x, list):
            for v in x:
                if len(out) >= limit:
                    break
                walk(v, path, depth + 1)
    walk(doc, "", 0)
    return out


def level_plan(px, target, stop, entry=None):
    """Reward to risk of a pick's own levels from the price now (and from its entry, when given)."""
    if px and target and stop and target < px < stop:          # a short or sell plan: target below, stop above
        out = {"ok": True, "side": "short", "rr": (px - target) / (stop - px), "up": px / target - 1.0,
               "down": px / stop - 1.0}
        if entry and target < entry < stop:
            out["rr_entry"] = (entry - target) / (stop - entry)
        return out
    if not (px and target and stop) or not (stop < px < target):
        why = None
        if px and target and px >= target:
            why = "price is at or above the target"
        elif px and stop and px <= stop:
            why = "price is at or below the stop"
        elif target and stop and target <= stop:
            why = "target is not above the stop"
        return {"ok": False, "why": why or "levels missing"}
    out = {"ok": True, "side": "long", "rr": (target - px) / (px - stop), "up": target / px - 1.0,
           "down": stop / px - 1.0}
    if entry and stop < entry < target:
        out["rr_entry"] = (target - entry) / (entry - stop)
    return out


def _w(w):
    """A window's numbers for the wire (dates kept)."""
    if not w:
        return None
    keep = ("from", "to", "total", "ret", "vol", "sharpe", "sortino", "dd", "dd_peak", "dd_low", "dd_back", "calmar")
    o = {k: w.get(k) for k in keep}
    if w.get("cap"):
        c = w["cap"]
        o["cap"] = {k: c.get(k) for k in ("up", "down", "beta", "corr", "n_up", "n_down", "basis")}
    return o


def build_symbol(sym, rows, spy_rows, rf_points, picks=None, paths=U.MC_PATHS, seed_text=""):
    """(detail, row) for one symbol, or (None, reason). rows/spy_rows: [(date, adjusted close, ...)] oldest first."""
    pts = [(r[0], float(r[1])) for r in rows if r and r[1] and r[0] >= "1990-01-01"]
    pts = sorted({d: (d, c) for d, c in pts}.values())
    i0 = M.first_on_or_after([d for d, _ in pts], U.SINCE)
    if i0 > 0 and pts[i0 - 1][0] >= "1995-12-01":
        i0 -= 1
    pts = pts[max(0, i0 - 300):] if i0 else pts      # a year before the record for trailing volatility
    if len(pts) < 300:
        return None, "under 300 days of history"
    dates = [d for d, _ in pts]
    closes = [c for _, c in pts]
    A = M.per_year(dates)
    B = M.month_obs(A)
    rf = M.rf_daily(dates, rf_points, A)
    if spy_rows and sym != U.BENCH:
        sd = [r[0] for r in spy_rows]
        sc = [float(r[1]) for r in spy_rows]
        cd, ca, cb = M.common(dates, closes, sd, sc)
    elif sym == U.BENCH:
        cd, ca, cb = dates, closes, closes
    else:
        cd = ca = cb = None
    win = M.windows(dates, closes, rf, A, cd, ca, cb)
    j = len(dates) - 1
    prev = None
    if (M.years_back(dates[j], 2)) >= dates[0]:
        pe = M.first_on_or_after(dates, M.years_back(dates[j], 1))
        ps = M.first_on_or_after(dates, M.years_back(dates[pe], 1))
        if pe < len(dates) and ps < pe:
            prev = M.window(dates, closes, rf, A, ps, pe)
    yrs = M.years(dates, closes, rf, A, cd, ca, cb)
    roll = M.rolling(dates, closes, rf, A, 3)
    str_ = {}
    for m in U.MONTHS:
        H = B * m
        full = M.stretches(dates, closes, H)
        recent = M.stretches(dates, closes, H, since=M.years_back(dates[j], 5))
        if full:
            str_[str(m)] = {"all": full, "5y": recent}
    logr = M.log_returns(closes)
    sig_now = M.sigma_at(logr, j, 63)
    rec = logr[M.first_on_or_after(dates, U.SINCE) + 1:]
    sig_hist = M.stdev(rec) if len(rec) > 60 else None
    px = closes[-1]
    plans = []
    mc_levels = []
    for p in U.PLANS:
        H = B * p["m"]
        t = M.plan_test(dates, closes, H, p["mode"], p["a"], p["b"], keep=300 if p["id"] == U.HEAD_PLAN else 0)
        if t and p["id"] != U.HEAD_PLAN:
            t.pop("sample", None)
        now = None
        if p["mode"] == "pct" or sig_now:
            S, T = M.plan_levels(px, sig_now or 0.0, H, p["mode"], p["a"], p["b"])
            now = {"stop": S, "target": T, "down": S / px - 1.0, "up": T / px - 1.0, "rr": (T - px) / (px - S)}
            mc_levels.append((p["id"], p["m"], math.log(S / px), math.log(T / px)))
        plans.append({"id": p["id"], "name": p["name"], "mode": p["mode"], "a": p["a"], "b": p["b"], "m": p["m"],
                      "test": t, "now": now})
    pk_out, shorts = [], set()
    for k, pk in enumerate(picks or []):
        pk = dict(pk)
        lo, hi = pk.get("lo"), pk.get("hi")
        if not (pk.get("target") and pk.get("stop")) and isinstance(lo, (int, float)) and isinstance(hi, (int, float)) \
                and -0.95 < lo < 0 < hi < 10:
            pk["target"], pk["stop"] = px * (1.0 + hi), px * (1.0 + lo)
            pk["h"] = pk.get("h") or B * 12
            pk["range"] = True
        lp = level_plan(px, pk.get("target"), pk.get("stop"), pk.get("entry"))
        item = {"src": pk.get("src"), "list": pk.get("list"), "entry": pk.get("entry"), "target": pk.get("target"),
                "stop": pk.get("stop"), "h": pk.get("h"), "lv": lp}
        if pk.get("range"):
            item["from_range"] = True
        if lp.get("ok"):
            H = int(pk.get("h") or B * U.HEAD_MONTHS)
            a, b = -lp["down"], lp["up"]
            short = lp.get("side") == "short"
            # a short is tested on the inverse price (1 / close): its target is the inverse's rise, its stop the fall
            series = [1.0 / c for c in closes] if short else closes
            item["test"] = M.plan_test(dates, series, max(5, min(H, B * 24)), "pct", a, b, keep=0)
            if item["test"]:
                item["test"].pop("sample", None)
            m_h = max(1, min(12, int(round(H / float(B)))))
            if short:   # lower barrier is the target, upper the stop; odds and value flipped after the run
                mc_levels.append(("pick%d" % k, m_h, math.log(pk["target"] / px), math.log(pk["stop"] / px)))
                shorts.add("pick%d" % k)
            else:
                mc_levels.append(("pick%d" % k, m_h, math.log(1 + lp["down"]), math.log(1 + lp["up"])))
        pk_out.append(item)
    seed = M.fnv1a(sym + "|" + dates[-1] + "|" + seed_text)
    bl = M.blocks(logr[M.first_on_or_after(dates, U.SINCE):], B)
    hist_logr = logr[M.first_on_or_after(dates, U.SINCE):]
    lv = [(S, T) for _, _, S, T in mc_levels]
    mc = {"hist": M.monte_carlo(hist_logr, B, U.MONTHS, paths, seed, 1.0, lv, bl)}
    scale = (sig_now / sig_hist) if sig_now and sig_hist else None
    if scale:
        scale = max(0.4, min(2.5, scale))
        mc["now"] = M.monte_carlo(hist_logr, B, U.MONTHS, paths, seed + 1, scale, lv, bl)
    plan_ids = [x[0] for x in mc_levels]
    plan_m = {x[0]: x[1] for x in mc_levels}
    for key in list(mc):
        if not mc[key]:
            continue
        # keep each plan's odds only at its own horizon
        odds = {}
        for q, pid in enumerate(plan_ids):
            h = mc[key]["h"].get(str(plan_m[pid])) or mc[key]["h"].get(str(min(U.MONTHS, key=lambda m: abs(m - plan_m[pid]))))
            if h:
                o = dict(h["plans"][q], m=plan_m[pid])
                if pid in shorts:
                    o = {"target": o["stop"], "stop": o["target"], "ev": -o["ev"], "m": o["m"], "side": "short"}
                odds[pid] = o
        for h in mc[key]["h"].values():
            h.pop("plans", None)
        mc[key]["plans"] = odds
    # the daily log returns since 1996 (whole numbers in 1/100,000ths) so the page can run the same Monte Carlo and a
    # plan test on levels a reader types in, with the same seeded random numbers
    lr = {"from": dates[M.first_on_or_after(dates, U.SINCE)], "scale": LR_SCALE, "block": B,
          "v": [int(round(x * LR_SCALE)) for x in hist_logr]}
    me = M.month_ends(dates)
    monthly = [[dates[k], closes[k]] for k in me if dates[k] >= "1995-12-01"]
    detail = {"s": sym, "as_of": dates[-1], "first": dates[M.first_on_or_after(dates, U.SINCE)], "px": px,
              "per_year": A, "block": B, "sigma": {"now": sig_now, "hist": sig_hist, "scale": scale},
              "win": {k: _w(v) for k, v in win.items()}, "prev1y": _w(prev), "years": yrs, "roll": roll,
              "str": str_, "plans": plans, "picks": pk_out, "mc": mc, "monthly": monthly, "lr": lr,
              "ddnow": px / max(closes[M.first_on_or_after(dates, U.SINCE):]) - 1.0}
    return detail, summary_row(sym, detail)


def summary_row(sym, d):
    """The board's one row: the headline numbers for one symbol."""
    w = d["win"]
    g = lambda k, f: (w.get(k) or {}).get(f)
    cap = lambda k, f: ((w.get(k) or {}).get("cap") or {}).get(f)
    s3 = (d["str"].get(str(U.HEAD_MONTHS)) or {}).get("all") or {}
    head = next((p for p in d["plans"] if p["id"] == U.HEAD_PLAN), None) or {}
    ht = head.get("test") or {}
    mch = (d["mc"].get("now") or d["mc"].get("hist") or {})
    h3 = (mch.get("h") or {}).get(str(U.HEAD_MONTHS)) or {}
    h12 = (mch.get("h") or {}).get("12") or {}
    po = (mch.get("plans") or {}).get(U.HEAD_PLAN) or {}
    prev = d.get("prev1y") or {}
    row = {
        "s": sym, "px": d["px"], "d": d["as_of"], "first": d["first"],
        "p_up3": s3.get("p_up"), "gain3": s3.get("gain"), "loss3": s3.get("loss"), "ev3": s3.get("ev"),
        "omega3": s3.get("omega"), "payoff3": s3.get("payoff"),
        "pw": ht.get("win"), "pev": ht.get("ev_r"), "ptg": ht.get("hit_target"), "pst": ht.get("hit_stop"),
        "pmae": (ht.get("mae_r") or [None])[0], "pn": ht.get("n"),
        "pdn": (head.get("now") or {}).get("down"), "pup": (head.get("now") or {}).get("up"),
        "mtg": po.get("target"), "mst": po.get("stop"), "mev": po.get("ev"),
        "m3": [h3["p"][0], h3["p"][3], h3["p"][6]] if h3.get("p") else None, "ml3": h3.get("p_loss"),
        "ml10": h3.get("p_loss10"), "m12": [h12["p"][0], h12["p"][3], h12["p"][6]] if h12.get("p") else None,
        "dd3": (h3.get("dd") or [None, None])[1],
        "r1": g("1y", "total"), "r1p": prev.get("total"), "r3": g("3y", "ret"), "r5": g("5y", "ret"),
        "v1": g("1y", "vol"), "sh1": g("1y", "sharpe"), "sh1p": prev.get("sharpe"), "sh3": g("3y", "sharpe"),
        "sh5": g("5y", "sharpe"), "sh10": g("10y", "sharpe"), "sha": g("all", "sharpe"),
        "so1": g("1y", "sortino"), "so1p": prev.get("sortino"), "so3": g("3y", "sortino"), "so5": g("5y", "sortino"),
        "ca3": g("3y", "calmar"), "ca5": g("5y", "calmar"), "cal": g("all", "calmar"),
        "dd": g("all", "dd"), "dd5": g("5y", "dd"), "ddnow": d.get("ddnow"),
        "up5": cap("5y", "up"), "dn5": cap("5y", "down"), "up1": cap("1y", "up"), "dn1": cap("1y", "down"),
        "beta": cap("5y", "beta") if cap("5y", "beta") is not None else cap("3y", "beta"),
        "scale": d["sigma"].get("scale"),
    }
    return row
