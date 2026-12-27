"""targets - what the market AI predicts, and how each prediction is checked afterwards."""
from __future__ import annotations

import numpy as np

import features as F
import health
import learn as L
import series as Q
import sources
import store as S
import web

WEB_KEPT = S.PRIV + "web/gdelt.json"


def gather(as_of=None, log=print, with_web=True, newest=False, more=None):
    ser, px, notes = sources.load(log)
    last = as_of or max(p[-1][0] for k, p in px.items() if k == "SPY")
    if with_web:
        w, wn, kept = web.load(last, S.get(WEB_KEPT, S.PRIVATE), log)
        if kept:
            S.put(WEB_KEPT, kept, S.PRIVATE)
        ser.update(w)
        notes += wn
    mended = health.mend(ser, px, notes) if newest and with_web else []     # after everything was asked: a source that didn't answer gets its last good copy, with its age
    if more:
        ser.update(more)
    days = F.with_newest(F.grid(last)) if newest else F.grid(last)
    X, names = F.layout(ser, days)
    return {"ser": ser, "px": px, "days": days, "X": X, "names": names, "notes": notes, "as_of": last, "mended": mended}


def _strain(s, days, h, win=1826, top=90, n=5):
    """does the gauge's n-reading average climb, within h days, into the top tenth of its own past five years?"""
    t, v = s.t, s.v
    c = np.append(0, np.cumsum(v))
    ma = np.full(len(v), np.nan)
    ma[n - 1:] = (c[n:] - c[:-n]) / n
    out, bar = np.full(len(days), np.nan), np.full(len(days), np.nan)
    for i, d in enumerate(days):
        a, b, e = np.searchsorted(t, d - win), np.searchsorted(t, d, "right"), np.searchsorted(t, d + h, "right")
        if b - a < 250 or not np.isfinite(ma[a:b]).any():
            continue
        bar[i] = np.nanpercentile(ma[a:b], top)
        if d + h <= t[-1] and e > b:
            out[i] = float(np.nanmax(ma[b:e]) > bar[i])
    return out, bar


def macro_targets(P):
    days, ser, px = P["days"], P["ser"], P["px"]
    out = []

    def add(tid, area, name, h, y, now, train=None, first=L.FIRST_RAW, words=None):
        out.append({"id": tid, "area": area, "name": name, "h": h, "y": y, "train": y if train is None else train, "now": now, "first": first, "words": words or {}})
    spy = px["SPY"]
    d28, v28 = F.ahead(spy, days, 28)
    d91, _ = F.ahead(spy, days, 91)
    bill = ser["fred:DTB3"].at(days, 20) / 100
    r28, r91 = F.fwd(spy, days, 28), F.fwd(spy, days, 91)
    nn = lambda c, ok: np.where(np.isfinite(ok), c.astype(float), np.nan)  # noqa: E731
    last = spy[-1][1]
    add("spx_fall5_28", "risk", "S&P 500 falls 5% or more within 4 weeks", 28, nn(d28 <= -0.05, d28), last, train=np.maximum(-d28, 0) ** 0.5)
    add("spx_fall10_91", "risk", "S&P 500 falls 10% or more within 3 months", 91, nn(d91 <= -0.10, d91), last, train=np.maximum(-d91, 0) ** 0.5)
    add("spx_up_28", "market", "S&P 500 beats cash over 4 weeks", 28, nn(r28 > bill * 28 / 365, r28), last, train=np.clip(r28, -.12, .12))
    add("spx_up_91", "market", "S&P 500 beats cash over 3 months", 91, nn(r91 > bill * 91 / 365, r91), last, train=np.clip(r91, -.2, .2))
    pv = F.past_vol(spy, days, 20)
    add("spx_swings_28", "risk", "S&P 500 swings grow over the next 4 weeks", 28, nn(v28 > pv, v28 + pv), round(float(pv[-1]) * 100, 1), train=np.log(v28 / pv))

    def change(tid, area, name, sid, h, up=True, first=L.FIRST_RAW, rel=False):
        s = ser.get(sid)
        if s is None:
            return
        a, b = s.at(days, 21), s.at(days + h, 21)
        d = (b / a - 1) if rel else (b - a)
        d[days + h > s.t[-1]] = np.nan
        sd = np.nanstd(d)
        add(tid, area, name, h, nn(d > 0 if up else d < 0, d), None if not np.isfinite(a[-1]) else float(a[-1]), train=np.clip(d if up else -d, -3 * sd, 3 * sd), first=first)
    change("netliq_91", "liquidity", "Fed net liquidity higher in 3 months", "eng:liquidity-history:weekly/net", 91, first=2007)
    change("reserves_91", "liquidity", "Bank reserves at the Fed higher in 3 months", "fred:WRESBAL", 91)
    change("global_91", "liquidity", "Three big central banks' money higher in 3 months", "eng:liquidity-history:weekly/global_usd", 91, first=2007)
    change("hy_wider_91", "risk", "High yield spread wider in 3 months", "ice:BAMLH0A0HYM2", 91, first=2002)
    change("vix_up_28", "risk", "VIX higher in 4 weeks", "fred:VIXCLS", 28)
    for tid, sid, name in (("cp_strain_28", "gap:cp_bill", "Bank short-term borrowing strain within 4 weeks"), ("repo_strain_28", "repo:gap", "Overnight repo strain within 4 weeks"),
                           ("fails_strain_28", "eng:liquidity-history:fails_since_1990/deliver_bn", "Failed Treasury deliveries jump within 4 weeks")):
        s = ser.get(sid)
        if s is not None:
            y, bar = _strain(s, days, 28, n=5 if "fails" not in tid else 2)
            add(tid, "plumbing", name, 28, y, float(s.v[-1]), first=2002, words={"bar": float(bar[-1])})
    return out


INPUTS = {
    "everything": lambda g, sid: g != "brain",                      # every reading but his notes, which stand on their own below
    "markets and rates only": lambda g, sid: g in ("prices", "rates", "credit", "volatility", "funding") and not sid.startswith("eng:"),
    "without engines' scores": lambda g, sid: g not in ("engines", "brain"),
    "without the web": lambda g, sid: g not in ("web", "brain"),
    "with his notes": lambda g, sid: g != "web",
}


def pick(P, inputs):
    f = INPUTS[inputs]
    return [i for i, (s, _) in enumerate(P["names"]) if f(P["ser"][s].group, s)]


def own(P, t):
    """the plain rival: only the thing itself (its level and recent changes)."""
    ids = {"risk": ("fred:VIXCLS", "px:SPY"), "market": ("px:SPY",)}.get(t["area"])
    if t["id"] == "spx_swings_28":
        ids = ("calc:swings", "calc:swings_year", "calc:vix_over_swings", "fred:VIXCLS")
    if t["id"] == "hy_wider_91":
        ids = ("ice:BAMLH0A0HYM2",)
    if t["id"] == "netliq_91":
        ids = ("eng:liquidity-history:weekly/net",)
    if t["id"] == "reserves_91":
        ids = ("fred:WRESBAL",)
    if t["id"] == "global_91":
        ids = ("eng:liquidity-history:weekly/global_usd",)
    if t["area"] == "plumbing":
        ids = ({"cp": "gap:cp_bill", "repo": "repo:gap", "fails": "eng:liquidity-history:fails_since_1990/deliver_bn"}[t["id"].split("_")[0]],)
    return [i for i, (s, _) in enumerate(P["names"]) if s in ids]


OWN = "plain rival: its own past"


def plans():
    """every recipe tried, each day, for each prediction. The list is fixed: adding one raises the bar for all."""
    return ([(OWN, None, L.ridge(1.0))] + [(m, "everything", f) for m, f in L.METHODS.items()] + [("both together", i, L.METHODS["both together"]) for i in INPUTS if i != "everything"]
            + [("small trees", i, L.METHODS["small trees"]) for i in ("without the web", "with his notes")])


def columns(P, t, inputs):
    return own(P, t) if inputs is None else pick(P, inputs)


def compare(P, t, ways=None):
    days, h = P["days"], t["h"]
    ov = max(1, h // 7)
    out = []
    for name, inputs, fit in ways or plans():
        ix = own(P, t) if inputs is None else pick(P, inputs)
        if not ix:
            continue
        raw = L.walk(P["X"][:, ix], t["train"], days, h, fit, first=t["first"], min_rows=200)
        p, base = L.odds(raw, t["y"], days, h, ov, first=t["first"] + 3)
        out.append({"method": name, "inputs": inputs or "itself", "p": p, "base": base, "raw": raw, "dev": L.judge_odds(p, base, t["y"], days, t["first"] + 3, L.UNSEEN - 1, 2 * ov),
                    "unseen": L.judge_odds(p, base, t["y"], days, L.UNSEEN, 2100, 2 * ov)})
    return out


def short(j):
    return "none" if not j else "n%4d rate %.2f skill %+.3f auc %.2f luck %s" % (j["n"], j["rate"], j["skill"], j["auc"] or 0, "%.3f" % j["luck"] if j["luck"] else "-")
