"""bc_rules - Khalid's asset rules for the buy checklist and its screener, read from daily bars with the chart's own math (bc_tech).

His words (2026-12-21 16:59 and 17:03 UTC), and how each rule reads them. The page (jh-buy-check.js, assetRules) runs the same rules on
the chart's browser math; tests/buy-check-parity.test.js holds the two to the same answers.

  own      "analyze that stock own trend" - he names no direction, so it passes while the stock is not falling on the monthly and
           the weekly bars (a base or an uptrend; the Technical tab's 1M and 1W trends)
  sector   "analyze that sector etf and leaders trend: have to be in a clear uptrend" - the sector fund's trend (3-month bars, or
           monthly bars when the 3-month read is sideways) is ascending and at least half of the fund's leaders read ascending
  flows    "analyze etf inflow: have to have institutional inflow" - money into the stock through the funds that hold it (or into
           the fund itself) over the last month is positive
  base     "has to either be in accumulation or just breakout of accumulation preferably under 250 ma or at least 200 ma and in a
           very tight bollinger band or just exited one. Never ever touch a stock that already run too far from base" - four
           parts, all needed: accumulation (the Technical tab's money-flow score of 2+, or a Wyckoff accumulation phase) or a
           breakout above the prior 60-session range inside the last 10 sessions; price no more than 5% over the 250-day average
           (preferred) or the 200-day; Bollinger band width in the tightest tenth of its last 3 years now or in the last 10
           sessions; no more than 25% above the 3-month low and 10% above the 50-day average
  sr3m     "preferably if that stock sits at 3M support or resistence" - within 3% of a 3-month support or resistance level
           (preferred, not required)
  ath      "they have to be significantly down from their all time high at least 50%" (optional since 2026-12-23, at his word:
           shown, not required)
  tech     "check technicals rsi, macd, bollinger band, double tops, double bottoms, head and shoulders, inverse head and shoulders"
           - RSI under 70 (not overbought), MACD above its signal line, price not above the upper Bollinger band, and no double top
           or head and shoulders on the daily or weekly bars; a double bottom or inverse head and shoulders is reported as a plus
  resil    "it must be a stock that had held against sp500 dump in few sessions and recovered and went even higher as sp500
           recovred" (2026-12-21 17:45) - the deepest S&P 500 fall of 3% or more inside 10 sessions in the last 3 months: the
           asset fell less than half as much over the same sessions and now trades above where it stood before that fall;
           unanswered when the S&P 500 had no such fall
  theme    the hottest themes engine (justhodl-theme-heat, data/theme-heat/lookup.json): the asset's theme reads warm or hot
           (theme heat 55 or more, that engine's own warm line), or the asset's own heat when it has no theme; preferred, shown
           with its record, not counted in the verdict (added 2026-12-21 on the main chat's note: data already in the system)
"""
from __future__ import annotations

import bc_tech as T

# 2026-12-23 Khalid: "Make 50% under record high optional but still show it" (it failed the strict re-test on S&P 500 members as they
# were each month: 8.9% a year after costs against 12.2%, with deeper falls). Still read and shown on every asset, no longer blocking.
REQUIRED = ["own", "sector", "flows", "base", "resil", "tech"]
PREFERRED = ["sr3m", "theme", "ath"]
LABELS = {"own": "Its own trend", "sector": "Sector fund and its leaders in a clear uptrend", "flows": "Institutional money coming in through ETFs",
          "base": "In accumulation or just out of it, near the 250 or 200-day average, tight Bollinger band, not run from its base",
          "sr3m": "Sitting at 3-month support or resistance", "ath": "At least 50% below its all-time high",
          "tech": "Technicals: RSI, MACD, Bollinger band and chart patterns",
          "resil": "Held up in the last S&P 500 dump, then recovered higher", "theme": "Its theme is warm or hot (theme heat)"}
NUM = {"own": 9, "sector": 10, "flows": 11, "base": 12, "resil": 12.5, "sr3m": 13, "theme": 13.5, "ath": 15, "tech": 16}


def big_trend(d):
    """the 3-month trend, falling back to the monthly one when the 3-month read is sideways (his S&P 500 rule)."""
    q = T.trend_of(T.resample(d, "Q"), 12, 1)
    m = T.trend_of(T.resample(d, "M"), 12, 1)
    if q and q["dir"] != "Sideways":
        return {"dir": q["dir"], "tf": "3M", "q": q["dir"], "m": m["dir"] if m else None}
    if m:
        return {"dir": m["dir"], "tf": "1M", "q": q["dir"] if q else None, "m": m["dir"]}
    return {"dir": q["dir"] if q else None, "tf": "3M", "q": q["dir"] if q else None, "m": None}


def breakout(d):
    """a close above the prior 60-session range (that range no wider than 25%) inside the last 10 sessions."""
    n = len(d)
    if n < 75:
        return None
    base = d[n - 70:n - 10]
    hi = max(x["high"] for x in base)
    lo = min(x["low"] for x in base)
    if lo <= 0 or hi / lo - 1 > 0.25:
        return None
    for i in range(n - 10, n):
        if d[i]["close"] > hi and d[i - 1]["close"] <= hi:
            return {"level": hi, "time": d[i]["time"], "ago": n - 1 - i, "width": hi / lo - 1}
    return None


def squeeze_recent(d):
    """the Bollinger squeeze now, or on any of the last 10 sessions (each day read over its own 3 years)."""
    b = T.bollinger(d)
    if b["squeeze"]:
        return {"now": True, "ago": 0, "pctl": b["pctl"], "pb": b["pb"]}
    bw = b["bw"]
    n = len(bw)
    for back in range(1, 11):
        i = n - 1 - back
        if i < 40 or bw[i] is None:
            break
        hist = [x for x in bw[max(0, i + 1 - 756):i + 1] if T.fin(x)]
        if len(hist) > 20 and sum(1 for x in hist if x <= bw[i]) / len(hist) <= 0.1:
            return {"now": False, "ago": back, "pctl": b["pctl"], "pb": b["pb"]}
    return {"now": False, "ago": None, "pctl": b["pctl"], "pb": b["pb"]}


def res(rid, ok, why, data=None):
    return {"id": rid, "n": NUM[rid], "label": LABELS[rid], "ok": ok, "why": why, "data": data or {}, "required": rid in REQUIRED}


def pc(v):
    return "n/a" if not T.fin(v) else ("%+.1f%%" % (100 * v))


def day_key(t):
    return int(t) // 86400


def resilience(d, spx):
    """the deepest S&P 500 fall of 3%+ (a close against the highest close of the 10 sessions before it) in its last 63 sessions up to
    the asset's last bar, and how the asset did over the same sessions and since. None when there was no such fall."""
    last = day_key(d[-1]["time"])
    sp = [x for x in spx if day_key(x["time"]) <= last][-64:]
    if len(sp) < 20:
        return {"ok": None, "why": "not enough S&P 500 bars"}
    best = None
    for j in range(1, len(sp)):
        k0 = max(0, j - 10)
        pk = max(range(k0, j), key=lambda k: sp[k]["close"])
        f = sp[j]["close"] / sp[pk]["close"] - 1
        if best is None or f < best[0]:
            best = (f, pk, j)
    if best is None or best[0] > -0.03:
        return {"ok": None, "why": "no S&P 500 fall of 3% or more inside 10 sessions in the last 3 months", "spx_fall": best[0] if best else None}
    keys = [day_key(x["time"]) for x in d]

    def at(t):
        import bisect
        i = bisect.bisect_right(keys, day_key(t)) - 1
        return d[i]["close"] if i >= 0 else None
    f, pk, tr = best
    a0, a1, an = at(sp[pk]["time"]), at(sp[tr]["time"]), d[-1]["close"]
    if not a0 or not a1:
        return {"ok": None, "why": "no bars for it over the S&P 500 fall"}
    af, s_rec = a1 / a0 - 1, sp[-1]["close"] / sp[tr]["close"] - 1
    held, higher = af >= f / 2, an > a0 and an >= a1
    day = T.datetime.fromtimestamp(sp[tr]["time"], tz=T.timezone.utc).strftime("%Y-%m-%d")
    why = "S&P 500 %s into %s, it %s (%s); since then S&P 500 %s, it %s and %s its level before the fall" % (
        pc(f), day, "held" if held else "fell with it", pc(af), pc(s_rec), pc(an / a1 - 1), "above" if higher else "still under")
    return {"ok": bool(held and higher), "why": why, "spx_fall": f, "asset_fall": af, "spx_since": s_rec, "asset_since": an / a1 - 1,
            "vs_before": an / a0 - 1, "trough": day}


def asset_rules(d, ctx=None):
    """every asset rule for daily bars d. ctx: {"sector": {"etf", "dir", "leaders": [[t, dir]]}, "flow": {"usd", "basis"},
    "ath": {"high", "time", "since"}} - the parts the bars alone cannot answer. ok is True, False or None (not answerable)."""
    ctx = ctx or {}
    out = []
    n = len(d)
    if n < 60:
        return [res(r, None, "not enough daily bars (%d)" % n) for r in REQUIRED + PREFERRED]
    c = d[-1]["close"]
    fr = T.frames(d)
    m1, w1 = (fr["1M"] or {}).get("dir"), (fr["1W"] or {}).get("dir")
    if m1 is None or w1 is None:
        out.append(res("own", None, "not enough history for the monthly and weekly trends", {"frames": {k: (v or {}).get("dir") for k, v in fr.items()}}))
    else:
        ok = m1 != "Descending" and w1 != "Descending"
        out.append(res("own", ok, "monthly %s, weekly %s (3-month %s, daily %s)" % (m1.lower(), w1.lower(), ((fr["3M"] or {}).get("dir") or "n/a").lower(),
                       ((fr["1D"] or {}).get("dir") or "n/a").lower()), {"frames": {k: (v or {}).get("dir") for k, v in fr.items()}}))
    sec = ctx.get("sector")
    if not sec or not sec.get("etf"):
        out.append(res("sector", None, "no sector fund found"))
    else:
        L = sec.get("leaders") or []
        up = sum(1 for x in L if x[1] == "Ascending")
        ok = None if sec.get("dir") is None else (sec["dir"] == "Ascending" and (not L or up * 2 >= len(L)))
        out.append(res("sector", ok, "%s %s; leaders ascending %d of %d" % (sec["etf"], (sec.get("dir") or "n/a").lower(), up, len(L)),
                       {"etf": sec["etf"], "dir": sec.get("dir"), "leaders": L}))
    fl = ctx.get("flow")
    if not fl or not T.fin(fl.get("usd")):
        out.append(res("flows", None, (fl or {}).get("note") or "no ETF flow data for it"))
    else:
        out.append(res("flows", fl["usd"] > 0, "%s %s over %s" % ("in" if fl["usd"] > 0 else "out", money(fl["usd"]), fl.get("basis") or "the last month"), fl))
    # base
    cl = [x["close"] for x in d]
    m250, m200, m50 = T.last(T.sma(cl, 250)) if n >= 250 else None, T.last(T.sma(cl, 200)) if n >= 200 else None, T.last(T.sma(cl, 50))
    ad = T.acc_dist(d)
    ph = T.wyckoff_phase(d)
    bo = breakout(d)
    acc = ad["score"] >= 2 or ph.startswith("Accumulation") or ph.startswith("Re-accumulation")
    near250 = T.fin(m250) and c <= m250 * 1.05
    near200 = T.fin(m200) and c <= m200 * 1.05
    sq = squeeze_recent(d)
    tight = sq["ago"] is not None
    rn = T.runs(d)
    ext_ok = rn["fromLow3m"] <= 0.25 and (not T.fin(m50) or c <= m50 * 1.10)
    parts = {"accumulation": bool(acc), "breakout": bo, "money_score": ad["score"], "money_word": ad["word"], "wyckoff": ph,
             "ma250": m250, "ma200": m200, "ma50": m50, "near250": near250, "near200": near200, "bb_pctl": sq["pctl"], "bb_ago": sq["ago"],
             "from_low3m": rn["fromLow3m"], "over50": c / m50 - 1 if T.fin(m50) else None, "not_extended": ext_ok}
    if not T.fin(m200):
        out.append(res("base", None, "needs 200 days of bars", parts))
    else:
        ok = bool((acc or bo) and (near250 or near200) and tight and ext_ok)
        bits = ["accumulation (%s, money-flow score %+d)" % (ph.split(" (")[0], ad["score"]) if acc else ("breakout %d sessions ago" % bo["ago"]) if bo else "no accumulation or breakout",
                "%s the 250-day" % ("near or under" if near250 else "%s over" % pc(c / m250 - 1)) if T.fin(m250) else "no 250-day yet",
                "%s the 200-day" % ("near or under" if near200 else "%s over" % pc(c / m200 - 1)),
                "Bollinger squeeze %s" % ("now" if sq["now"] else ("%d sessions ago" % sq["ago"]) if tight else "no (width at %d%% of its 3 years)" % round(100 * (sq["pctl"] or 0))),
                "%s from the 3-month low, %s vs the 50-day%s" % (pc(rn["fromLow3m"]), pc(parts["over50"]), "" if ext_ok else ": run too far")]
        out.append(res("base", ok, "; ".join(bits), parts))
    if ctx.get("spx"):
        rs = resilience(d, ctx["spx"])
        out.append(res("resil", rs["ok"], rs["why"], {k: v for k, v in rs.items() if k not in ("ok", "why")}))
    else:
        out.append(res("resil", None, "no S&P 500 bars to compare with"))
    sr = T.sr_levels(d)
    lv = [("support", l["v"]) for l in sr["support"]] + [("resistance", l["v"]) for l in sr["resistance"]] + [("level", l["v"]) for l in sr["at"]]
    nearest = min(lv, key=lambda x: abs(x[1] / c - 1)) if lv else None
    if nearest is None:
        out.append(res("sr3m", None, "no 3-month levels"))
    else:
        dist = nearest[1] / c - 1
        out.append(res("sr3m", abs(dist) <= 0.03, "nearest 3-month %s %s (%s away)" % (nearest[0], px(nearest[1]), pc(dist)), {"kind": nearest[0], "level": nearest[1], "dist": dist}))
    th = ctx.get("theme") or {}
    th_h = th.get("theme_heat") if T.fin(th.get("theme_heat")) else None
    own_h = th.get("heat") if T.fin(th.get("heat")) else None
    if th_h is None and own_h is None:
        out.append(res("theme", None, "no theme heat for it"))
    else:
        v = th_h if th_h is not None else own_h
        rd = lambda x: "%d" % int(T.math.floor(x + 0.5))  # noqa: E731 - rounds halves up, as the page does
        bits = ["%s theme heat %s" % (th.get("theme_name") or "its", rd(th_h)) if th_h is not None else "no theme; its own heat %s" % rd(own_h)]
        if th_h is not None and own_h is not None:
            bits.append("its own heat %s" % rd(own_h))
        if th.get("state"):
            bits.append(str(th["state"]))
        out.append(res("theme", v >= 55, "; ".join(bits) + " (warm from 55, hot from 75)", {"theme_heat": th_h, "heat": own_h, "theme": th.get("theme_name")}))
    ath = ctx.get("ath") or {}
    hi = max(rn["ath"], ath.get("high") or 0)
    dd = c / hi - 1 if hi else None
    since = ath.get("since") or (T.datetime.fromtimestamp(d[0]["time"], tz=T.timezone.utc).strftime("%Y-%m-%d"))
    out.append(res("ath", dd is not None and dd <= -0.5, "%s from its all-time high %s (history since %s)" % (pc(dd), px(hi), since),
                   {"high": hi, "from_high": dd, "since": since}))
    r = T.rsi_read(d)
    mc = T.macd(d)
    b = T.bollinger(d)
    pats = T.all_patterns(d)
    bear = [p for p in pats if p["bear"]]
    bull = [p for p in pats if not p["bear"]]
    ok = T.fin(r["v"]) and r["v"] < 70 and T.fin(mc["h"]) and mc["h"] > 0 and not (T.fin(b["pb"]) and b["pb"] > 1) and not bear
    bits = ["RSI %.0f" % r["v"] if T.fin(r["v"]) else "RSI n/a", "MACD %s its signal" % ("above" if T.fin(mc["h"]) and mc["h"] > 0 else "below"),
            "Bollinger %%b %.2f" % b["pb"] if T.fin(b["pb"]) else "Bollinger n/a"]
    bits += ["%s %s (%s)" % (p["tf"].lower(), p["name"].lower(), "confirmed" if p["confirmed"] else "forming") for p in pats] or ["no chart pattern"]
    out.append(res("tech", bool(ok), "; ".join(bits), {"rsi": r["v"], "macd_h": mc["h"], "macd_cross": mc["cross"], "pb": b["pb"],
                                                        "patterns": [{k: p[k] for k in ("name", "tf", "bear", "confirmed", "neck", "target")} for p in pats],
                                                        "bear": len(bear), "bull": len(bull)}))
    return out


def px(v):
    """a price as the page writes it: whole above 100, cents above 1, four places below."""
    if not T.fin(v):
        return "n/a"
    a = abs(v)
    return "%.0f" % v if a >= 100 else "%.2f" % v if a >= 1 else "%.4f" % v


def money(v):
    a = abs(v)
    for div, u in ((1e12, "T"), (1e9, "B"), (1e6, "M"), (1e3, "K")):
        if a >= div:
            return "$%.1f%s" % (a / div, u)
    return "$%.0f" % a


def verdict(rules):
    """counts and the failed required rules (unanswerable rules are listed, not counted against)."""
    req = [x for x in rules if x["required"]]
    failed = [x for x in req if x["ok"] is False]
    unknown = [x for x in req if x["ok"] is None]
    passed = [x for x in req if x["ok"] is True]
    return {"pass": len(passed), "fail": len(failed), "unknown": len(unknown), "of": len(req), "ok": not failed and bool(passed),
            "failed": [x["id"] for x in failed], "unknown_ids": [x["id"] for x in unknown],
            "preferred": [x["id"] for x in rules if not x["required"] and x["ok"]]}
