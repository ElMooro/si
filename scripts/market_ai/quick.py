"""quick - the market AI's short predictions: a day, a week and a month ahead, for markets, conditions, plumbing and risk.

(Khalid, 2026-12-27 17:47 UTC: "it should grade its work and make predictions and learn when it gets the predictions wrong what went
wrong and why".) Grades of the older set take four weeks and more; these come within days. They are noisier: one day is mostly chance.

Every row is one trading day of the S&P 500 at its close. What is predicted is measured on the day it belongs to (tonight's VIX), what
the AI may know is only what had been published by then (last night's VIX), so a prediction can't be right just because the answer
was already in another market's close."""
from __future__ import annotations

import numpy as np

import features as F
import learn as L
import models as M
import series as Q

START = "1996-01-02"
H = {"day": 1, "week": 7, "month": 28}
AHEAD = {"day": "the next trading day", "week": "a week", "month": "four weeks"}
WINDOW = {"day": 1, "week": 5, "month": 20}                 # how many neighbouring rows tell the same story
# markets that trade in New York hours or around the clock; Asia's and Europe's closes come at other hours, so a day ahead would cheat
MARKETS = [("SPY", "The S&P 500"), ("QQQ", "The Nasdaq 100"), ("IWM", "US small companies"), ("EEM", "Emerging market stocks"), ("TLT", "Long US Treasuries"), ("HYG", "High yield bonds"), ("GOLD", "Gold"),
           ("OIL", "Crude oil"), ("DXY", "The US dollar"), ("BTC", "Bitcoin")]
LAG = {"fred:VIXCLS": 1, "fred:DGS10": 1, "ice:BAMLH0A0HYM2": 1, "gap:cp_bill": 1, "repo:gap": 2, "fred:WRESBAL": 2, "eng:liquidity-history:weekly/net": 2}
SUBJECT = {"market": "Markets", "conditions": "Financial conditions", "plumbing": "Financial plumbing", "risk": "Risk"}
CORE = ["px:SPY", "px:QQQ", "px:IWM", "px:EEM", "px:TLT", "px:IEF", "px:LQD", "px:HYG", "px:GOLD", "px:SILVER", "px:COPPER", "px:OIL", "px:DXY", "px:BTC", "px:SMH", "px:XLU", "px:XLF", "px:HSI", "px:GDAXI",
        "fred:VIXCLS", "fred:VXVCLS", "gap:vix_term", "calc:swings", "calc:swings_year", "calc:vix_over_swings", "ice:BAMLH0A0HYM2", "ice:BAMLC0A0CM", "fred:BAA10Y", "fred:DGS10", "fred:DGS2", "gap:10y3m", "gap:10y2y",
        "fred:T10YIE", "fred:DFII10", "fred:DFF", "gap:cp_bill", "gap:sofr_iorb", "repo:gap", "repo:rrp", "repo:ft", "eng:liquidity-history:weekly/net", "fred:WRESBAL", "fred:WALCL", "fred:WTREGEN", "fred:ICSA",
        "eng:smart-money-reads/history:cols/crowd", "eng:smart-money-reads/history:cols/fear", "web:sf_news", "web:epu", "web:gpr:gprd"]
# more that his brain notes link to these predictions (focus.py): looked at only by the two ways that give his notes more weight
EXTRA = ["fred:DEXJPUS", "fred:DEXCHUS", "fred:M2SL:12m", "fred:TOTBKCR", "fred:BUSLOANS", "fred:WRMFNS", "fred:SWPT", "fred:WLCFLPCL", "fred:DGS3MO", "fred:DGS30", "ice:BAMLH0A3HYC", "px:N225", "px:XLK", "px:XLE", "px:XLP", "px:XLY", "px:XLV", "px:XLI", "px:XLB", "px:EMB", "px:EFA",
         "px:NATGAS", "px:ETH", "fred:CPIAUCSL:12m", "fred:CPILFESL:12m", "fred:PAYEMS:3m", "fred:INDPRO:12m", "fred:UNRATE:3m", "fred:UMCSENT:3m", "fred:RSAFS:12m", "fred:HOUST:12m", "fred:PERMIT:12m", "fred:NEWORDER:12m"]
LOOK, _EXTRA = (1, 7, 28, 91), set(EXTRA)
MIN_PAST = 250


def rows(P):
    t = np.array([Q.dn(d) for d, _ in P["px"]["SPY"]], dtype=np.int64)
    return t[t >= Q.dn(START)]


def _scaled(x, center=True):
    n, m, sd = F.expanding(x)
    with np.errstate(all="ignore"):
        z = (x - (m if center else 0)) / sd
    z[(n < MIN_PAST) | ~np.isfinite(z)] = np.nan
    return np.clip(z, -4, 4)


CAL = ("turn of the month", "quarter's last days", "options expiry week", "Monday", "Friday")


def calendar(days):
    """what the calendar alone says about the next trading day; known years ahead."""
    from datetime import date
    out = np.zeros((len(days), len(CAL)))
    for i, d in enumerate(days):
        a = date.fromordinal(int(d) + Q.EPOCH)
        b = date.fromordinal(int(d) + Q.EPOCH + 4)
        out[i] = [float(b.month != a.month or a.day <= 3), float(b.month != a.month and a.month % 3 == 0), float(a.weekday() < 5 and 15 <= a.day + (4 - a.weekday()) <= 21), a.weekday() == 0, a.weekday() == 4]
    return out


def table(P, days):
    """-> (matrix, ["reading|transform"]). Each reading scaled by its own past only."""
    ser, cols, names = P["ser"], [], []
    for sid in CORE + EXTRA:
        s = ser.get(sid)
        if s is None:
            continue
        st = F.stale_days(s)
        lg = F.pricelike(s)
        f = (lambda d, s=s, st=st: np.log(np.maximum(s.at(d, st), 1e-12))) if lg else (lambda d, s=s, st=st: s.at(d, st))  # noqa: E731
        now = f(days)
        if not lg:
            cols.append(_scaled(now[:, None])[:, 0])
            names.append(sid + "|level")
        for k in LOOK:
            cols.append(_scaled((now - f(days - (k if k > 1 else np.diff(days, prepend=days[0] - 1))))[:, None], False)[:, 0])
            names.append("%s|chg%d" % (sid, k))
    c = calendar(days)
    cols += [c[:, i] for i in range(c.shape[1])]
    names += ["cal:%s|level" % x for x in CAL]
    return np.column_stack(cols).astype(np.float32), names


def _seen(s, lag):
    """the series on the days its values belong to, not the days they were published."""
    o = Q.Series(s.id, s.group, s.name, s.source, [])
    o.t, o.v = s.t - lag, s.v
    return o


def _to(days, h):
    """the day each prediction is checked. The next trading day for h = "day"."""
    if h == "day":
        return np.append(days[1:], np.iinfo(np.int64).max // 4)
    return days + H[h]


def _past_sd(x, step, n=250):
    """how large such a change usually is: the spread of the last n changes already known."""
    out = np.full(len(x), np.nan)
    v = np.where(np.isfinite(x), x, 0.0)
    ok = np.isfinite(x).astype(float)
    a, b, c = np.append(0, np.cumsum(v * v)), np.append(0, np.cumsum(ok)), len(x)
    for i in range(c):
        hi = max(0, i - step + 1)
        lo = max(0, hi - n)
        k = b[hi] - b[lo]
        if k >= 60:
            out[i] = np.sqrt((a[hi] - a[lo]) / k)
    return out


def targets(P, days):
    """[{id, subject, h, name, y (0/1/nan), x (what it did), sd (its usual size), unit, own (its own readings), to}]."""
    ser, px, out = P["ser"], P["px"], []

    def add(tid, subject, h, name, x, own, unit, y=None, sd=None):
        yy = np.where(np.isfinite(x), (x > 0).astype(float), np.nan) if y is None else y
        out.append({"id": "%s_%s" % (tid, h), "subject": subject, "h": h, "name": name, "y": yy, "x": x, "sd": _past_sd(x, WINDOW[h]) if sd is None else sd, "unit": unit, "own": own, "to": _to(days, h)})

    def ret(sid, h):
        s = Q.Series("p", "", "", "", px[sid])
        to = _to(days, h)
        r = s.at(to, 12) / s.at(days, 12) - 1
        r[to > s.t[-1]] = np.nan
        return r

    def move(sid, h):
        s = _seen(ser[sid], LAG[sid])
        to = _to(days, h)
        st = F.stale_days(ser[sid])
        d = s.at(to, st) - s.at(days, st)
        d[to > s.t[-1]] = np.nan
        return d
    for h in H:
        for sid, nm in MARKETS:
            if sid in px:
                add("up_" + sid, "market", h, "%s higher" % nm, ret(sid, h), ("px:" + sid,), "%")
    spy, last = px["SPY"], ret("SPY", "day")
    drop = {"day": last}
    for h, lim in (("week", .025), ("month", .05)):
        t = np.array([Q.dn(d) for d, _ in spy])
        v = np.array([p for _, p in spy])
        w = np.full(len(days), np.nan)
        for i, d in enumerate(days):
            if d + H[h] <= t[-1]:
                a, b = np.searchsorted(t, d, "right") - 1, np.searchsorted(t, d + H[h], "right")
                if b > a + 1:
                    w[i] = v[a + 1:b].min() / v[a] - 1
        drop[h] = w
    for h, lim in (("day", .01), ("week", .025), ("month", .05)):
        add("fall_SPY", "risk", h, "The S&P 500 falls %g%% or more" % (100 * lim), drop[h], ("px:SPY", "fred:VIXCLS", "calc:swings"), "%", y=np.where(np.isfinite(drop[h]), (drop[h] <= -lim).astype(float), np.nan))
    for h in H:
        if "fred:VIXCLS" in ser:
            add("vix", "risk", h, "The VIX higher", move("fred:VIXCLS", h), ("fred:VIXCLS", "px:SPY"), "points")
        if "fred:DGS10" in ser:
            add("y10", "conditions", h, "The 10-year Treasury yield higher", move("fred:DGS10", h), ("fred:DGS10",), "points of yield")
        if "ice:BAMLH0A0HYM2" in ser:
            add("hy", "conditions", h, "The high yield spread wider", move("ice:BAMLH0A0HYM2", h), ("ice:BAMLH0A0HYM2", "px:SPY"), "points of yield")
        t = tight(P, days, h)
        if t is not None:
            add("tight", "conditions", h, "Financial conditions tighter", t, ("px:SPY", "ice:BAMLH0A0HYM2", "fred:DGS10", "px:DXY", "fred:VIXCLS"), "of a usual move")
    for h in ("week", "month"):
        for tid, sid, nm, u in (("repo", "repo:gap", "The repo rate higher against the Fed's rate on reserves", "points of yield"), ("cp", "gap:cp_bill", "Banks pay more to borrow for 3 months, against bills", "points of yield"),
                                ("reserves", "fred:WRESBAL", "Bank reserves at the Fed higher", ""), ("netliq", "eng:liquidity-history:weekly/net", "Fed net liquidity higher", "")):
            if sid in ser:
                add(tid, "plumbing", h, nm, move(sid, h), (sid,), u)
    return out


def tight(P, days, h):
    """conditions tighten when stocks fall, credit spreads widen, the 10-year yield, the dollar and the VIX rise: each move against its
    own usual size, averaged. Four of the five must be there."""
    ser, z = P["ser"], []
    to = _to(days, h)

    def one(a, sign):
        z.append(sign * a / _past_sd(a, WINDOW[h]))
    for sid, sg in (("SPY", -1), ("DXY", 1)):
        if sid in P["px"]:
            s = Q.Series("p", "", "", "", P["px"][sid])
            r = s.at(to, 12) / s.at(days, 12) - 1
            r[to > s.t[-1]] = np.nan
            one(r, sg)
    for sid in ("ice:BAMLH0A0HYM2", "fred:DGS10", "fred:VIXCLS"):
        if sid in ser:
            s = _seen(ser[sid], LAG[sid])
            d = s.at(to, 12) - s.at(days, 12)
            d[to > s.t[-1]] = np.nan
            one(d, 1)
    if len(z) < 4:
        return None
    a = np.stack(z)
    n = np.isfinite(a).sum(0)
    with np.errstate(all="ignore"):
        m = np.nanmean(a, 0)
    return np.where((n >= 4), m, np.nan)


# ---------------------------------------------------------------- methods
def line(lam):
    """every reading with a small weight; solved over the readings, because there are more days than readings here."""
    def fit(X, y, seed=0):
        X = L._fill(X)
        mu, ym = X.mean(0), float(y.mean())
        Z = X - mu
        K = Z.T @ Z
        w = np.linalg.solve(K + lam * len(y) * np.eye(K.shape[0]), Z.T @ (y - ym))
        f = lambda N: (L._fill(N) - mu) @ w + ym  # noqa: E731
        f.w, f.mu, f.ym = w, mu, ym
        return f
    return fit


TREES = L.trees(leaves=6, rounds=90, rate=0.04, child=150, cols=0.3)
RECIPES = {"its own past": line(.3), "all core readings": line(3.0), "small trees": TREES, "both together": L.blend(line(3.0), TREES)}


def lessons(t):
    """what a method is taught: how far it moved for its usual size, cut at three times; for a fall, how deep."""
    z = t["x"] / t["sd"]
    if t["id"].startswith("fall_"):
        return np.clip(-z, -1, 4)
    return np.clip(z, -3, 3)


def columns(names, t, recipe, without=None, more=None):
    """more: which of the extra readings may be looked at as well; none unless a way asks for them."""
    names = [n if n.rsplit("|", 1)[0] not in _EXTRA or (more and more(n.rsplit("|", 1)[0])) else None for n in names]
    ok = [i for i, n in enumerate(names) if n and n.rsplit("|", 1)[0] in t["own"]] if recipe == "its own past" else [i for i, n in enumerate(names) if n]
    return [i for i in ok if not without or not without(names[i].rsplit("|", 1)[0])]


def walk(X, y, to, days, fit, first=2000, look=None, every=1):
    """each year scored by a version that knew only outcomes from before it. look: only the last `look` years of lessons."""
    yr, out, ok = L.years(days), np.full(len(y), np.nan), np.isfinite(y)
    for Y in range(first, int(yr.max()) + 1, every):
        cut = Q.dn("%d-01-01" % Y)
        tr = ok & (to < cut)
        if look:
            tr &= days >= cut - 365 * look
        te = (yr >= Y) & (yr < Y + every)
        if tr.sum() < 500 or not te.any() or np.std(y[tr]) == 0:
            continue
        out[te] = fit(X[tr], y[tr], Y)(X[te])
    return out


def odds(raw, t, days, first=2002):
    """raw scores -> odds, learned from earlier years' scores and outcomes; and the usual odds, from everything before that year."""
    yr, n, to = L.years(days), len(days), t["to"]
    p, base = np.full(n, np.nan), np.full(n, np.nan)
    for Y in range(first, int(yr.max()) + 1):
        cal = L.calibrate(raw, t["y"], to < Q.dn("%d-01-01" % Y), WINDOW[t["h"]])
        te = yr == Y
        if cal:
            p[te & np.isfinite(raw)] = L.to_odds(cal, raw[te & np.isfinite(raw)])
            base[te] = cal["base"]
    return p, base


def judge(p, base, t, days, lo, hi, n=2000):
    return L.judge_odds(p, base, t["y"], days, lo, hi, 2 * max(5, WINDOW[t["h"]]), n)


def study(X, names, t, days, recipe, without=None, look=None, more=None):
    ix = columns(names, t, recipe, without, more)
    raw = walk(X[:, ix], lessons(t), t["to"], days, RECIPES[recipe], look=look)
    p, base = odds(raw, t, days)
    return {"raw": raw, "p": p, "base": base, "dev": judge(p, base, t, days, 2003, L.UNSEEN - 1), "unseen": judge(p, base, t, days, L.UNSEEN, 2100, 5000)}


def choose(recs):
    """the recipe, picked on 2003-2010 alone."""
    ok = {k: r for k, r in recs.items() if r["dev"]}
    return max(ok, key=lambda k: ok[k]["dev"]["skill"]) if ok else "both together"


def teach(X, names, t, days, recipe, raw, last, without=None, look=None):
    """today's version: everything known by `last`."""
    ix = columns(names, t, recipe, without)
    y = lessons(t)
    tr = np.isfinite(y) & (t["to"] <= last)
    if look:
        tr &= days >= last - 365 * look
    cal = L.calibrate(raw, t["y"], t["to"] <= last, WINDOW[t["h"]])
    if tr.sum() < 500 or cal is None:
        return None
    return {"cal": cal, "lessons": int(tr.sum()), "model": M.pack(RECIPES[recipe](X[tr][:, ix], y[tr], 0), [names[i] for i in ix])}


def say(doc, x, names):
    """-> (odds, {column: push})."""
    ix = {n: i for i, n in enumerate(names)}
    return float(L.to_odds(doc["cal"], M.run(doc["model"], x[None, :], ix))[0]), M.why(doc["model"], x, ix)
