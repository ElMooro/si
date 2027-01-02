"""justhodl-live-scorecard: the ledger of live calls and its grades. Pure Python, no I/O, no clock of its own.

The rules, fixed before the first call was logged (2026-12-21):
  entry     the first US close printed after the call was logged (never the price it was logged at)
  exit      the first US close printed after the log in which its engine dropped or flipped it; open calls run to the latest close
  against   the S&P 500 (SPY) over exactly the same closes, dividends included on both sides; a call on the S&P 500 itself is
            compared with Treasury bills
  right     a buy that beat it, a sell (reduce, avoid) that did worse than it
  windows   7, 30, 91, 182 and 365 calendar days after the log, first close at or after; kept as graded, never recomputed
  following equal parts of every open call in a list, rebalanced daily, bills when the list is empty; a timing signal holds its
            own share of the S&P 500 and bills for the rest; no trading costs
  verdict   none before 126 sessions (about six months); after that the t-stat of 5-session leads: 2 or more works, -2 or less does not
"""
from __future__ import annotations

from bisect import bisect_left, bisect_right
from datetime import date, datetime, timedelta
import math
from zoneinfo import ZoneInfo

ET = ZoneInfo("America/New_York")
WINDOWS = (7, 30, 91, 182, 365)
MIN_SESSIONS = 126
SLIDE = 5
LISTS = ("buy", "sell", "wide_buy", "wide_sell")


def parse(ts):
    return ts if isinstance(ts, datetime) else datetime.fromisoformat(str(ts).replace("Z", "+00:00"))


def new_state(now_iso):
    return {"schema": "live-scorecard-state.v1", "started": now_iso, "next_id": 1, "parts": [], "eps": [], "expo": {}, "weights": {}, "macro": [], "seen": {}}


# ---------------------------------------------------------------------------------------------- the ledger
def apply_part(state, part, kinds):
    """fold one write-once log part into the ledger: open what is new, close what its engine dropped."""
    t = part["logged_at"]
    opened, closed, changed = [], [], []
    live = {}
    for e in state["eps"]:
        if e.get("t1") is None:
            live.setdefault(e["q"], {})[e["k"]] = e
    for sid, src in part["sources"].items():
        if src.get("status") not in ("read", "empty"):
            continue
        kind = kinds.get(sid)
        seen = state["seen"].setdefault(sid, {"first": t, "n": 0})
        seen["last"] = t
        seen["n"] += 1
        if kind in LISTS:
            now = {c["k"]: c for c in src.get("calls") or []}
            open_ = live.get(sid, {})
            for k, e in open_.items():
                if k not in now:
                    e["t1"] = t
                    closed.append(e)
                else:
                    e["last"] = t
                    if now[k].get("r") is not None:
                        e["r"] = now[k]["r"]
            for k, c in now.items():
                if k in open_:
                    continue
                e = {"i": state["next_id"], "q": sid, "k": k, "s": c["s"], "t0": t, "last": t, "t1": None}
                state["next_id"] += 1
                for f in ("o", "n", "px", "pd", "c", "cd", "st", "tg", "h", "v", "g"):
                    if c.get(f) is not None:
                        e[f] = c[f]
                if c.get("r") is not None:
                    e["r0"] = e["r"] = c["r"]
                state["eps"].append(e)
                opened.append(e)
        elif kind == "timing":
            h = state["expo"].setdefault(sid, [])
            if not h or h[-1][1] != src.get("expo"):
                h.append([t, src.get("expo"), src.get("text")])
                changed.append(sid)
        elif kind == "book":
            h = state["weights"].setdefault(sid, [])
            if not h or h[-1][1] != src.get("weights"):
                h.append([t, src.get("weights") or {}])
        elif kind == "macro":
            month = t[:7]
            for a in src.get("axes") or []:
                last = next((m for m in reversed(state["macro"]) if m["a"] == a["id"]), None)
                if a.get("call") in (None, "none"):
                    continue
                if last and last["t0"][:7] == month and last["call"] == a["call"]:
                    continue
                state["macro"].append({"a": a["id"], "n": a.get("name"), "call": a["call"], "label": a.get("label"), "t0": t, "h": a.get("h") or 3,
                                       "p_up": a.get("p_up"), "score": a.get("score"), "hist": a.get("hist"), "outcome": a.get("outcome"),
                                       "base": a.get("base")})
    for c in part.get("corrections") or []:
        state.setdefault("corrections", []).append(dict(c, logged_at=t, in_part=part["id"]))
    state["parts"].append({"id": part["id"], "day": part["day"], "t": t, "sha": part.get("sha"), "n": part.get("n_calls")})
    return opened, closed, changed


def logged_today(state_parts_docs, day):
    """the sources already logged on this day (a source is logged once a day, first reading kept)."""
    out = set()
    for p in state_parts_docs:
        if p["day"] == day:
            out |= {sid for sid, s in p["sources"].items() if s.get("status") in ("read", "empty")}
    return out


# ---------------------------------------------------------------------------------------------- clock and prices
def close_dt(session):
    y, m, d = map(int, session.split("-"))
    return datetime(y, m, d, 16, 0, tzinfo=ET)


def first_after(cal, t):
    """index of the first session whose close is printed after t; len(cal) when it has not printed yet."""
    t = parse(t)
    i = bisect_left(cal, (t.astimezone(ET).date() - timedelta(days=1)).isoformat())
    while i < len(cal) and close_dt(cal[i]) <= t:
        i += 1
    return i


def first_at_or_after(cal, t):
    t = parse(t)
    i = bisect_left(cal, (t.astimezone(ET).date() - timedelta(days=1)).isoformat())
    while i < len(cal) and close_dt(cal[i]) < t:
        i += 1
    return i


def align(cal, days, vals):
    """values on the calendar's sessions (None where the instrument has no close that day)."""
    m = dict(zip(days, vals))
    return [m.get(d) for d in cal]


def slide(v, i, stop=None):
    """first index from i (up to SLIDE sessions on) with a value."""
    end = min(len(v), i + SLIDE + 1) if stop is None else min(len(v), stop + 1, i + SLIDE + 1)
    for j in range(i, end):
        if v[j] is not None:
            return j
    return None


def back(v, i, lo):
    """last index at or before i (not before lo) with a value: a halted or delisted name keeps its last close."""
    for j in range(min(i, len(v) - 1), lo - 1, -1):
        if v[j] is not None:
            return j
    return None


# Treasury bills' own key beside the instruments. It was "BILL", which is also the ticker of Bill.com Holdings: that stock then had
# no price, and the first close that printed stopped the whole run (nothing written on 2026-12-23).
BILLS = "^BILLS"


def bench_of(k):
    return BILLS if k == "SPY" else "SPY"


def grade_episodes(state, cal, px):
    """px: {symbol: {"tr": aligned total-return index, "p": aligned price on today's share basis}}, with "SPY" and BILLS.
    Fills e0/ep (entry), x (exit or latest), ret, ben, days, w (frozen windows), hit (stop or target)."""
    n = len(cal)
    for e in state["eps"]:
        for f in ("x", "ret", "ben", "ok", "wd"):
            e.pop(f, None)
        i0 = first_after(cal, e["t0"])
        i1 = first_after(cal, e["t1"]) if e.get("t1") else None
        if i1 is not None and i1 <= i0:
            e["wd"] = 1                 # dropped before its first close: never a position
            continue
        s = px.get(e["k"])
        if i0 >= n:
            e["wait"] = 1
            continue
        e.pop("wait", None)
        if not s or s.get("problem"):
            e["np"] = (s or {}).get("problem") or "no price"
            continue
        e.pop("np", None)
        tr, p = s["tr"], s["p"]
        a = slide(tr, i0, i1)
        if a is None:
            if n > i0 + SLIDE:
                e["np"] = "no close after the call"
            else:
                e["wait"] = 1
            continue
        b = px[bench_of(e["k"])]["tr"]
        e["e"], e["ep"] = cal[a], round(p[a], 6)      # on today's share basis, so a later split never fakes a gain
        end = min(i1, n - 1) if i1 is not None else n - 1
        z = back(tr, end, a)
        e["x"] = cal[z]
        e["xp"] = round(p[z], 6)
        if i1 is not None and i1 < n:
            e["done"] = 1
        if z > a:
            e["ret"] = round(tr[z] / tr[a] - 1, 6)
            e["ben"] = round(b[z] / b[a] - 1, 6)
            e["ok"] = int((e["ret"] > e["ben"]) if e["s"] == "buy" else (e["ret"] < e["ben"]))
        w = e.setdefault("w", {})
        for d in WINDOWS:
            if str(d) in w:
                continue
            j = first_at_or_after(cal, parse(e["t0"]) + timedelta(days=d))
            if j >= n or j <= a:
                continue
            q = slide(tr, j)
            if q is None:
                if n <= j + SLIDE:
                    continue
                q = back(tr, j, a)
                if q is None or q <= a:
                    continue
            w[str(d)] = [cal[q], round(tr[q] / tr[a] - 1, 6), round(b[q] / b[a] - 1, 6)]
        if (e.get("st") or e.get("tg")) and e.get("px") and not e.get("hit") and e["s"] == "buy":
            up = e["tg"] / e["px"] - 1 if e.get("tg") else 0
            dn = e["st"] / e["px"] - 1 if e.get("st") else 0
            for j in range(a + 1, z + 1):
                if p[j] is None:
                    continue
                m = p[j] / p[a] - 1
                if up > 0 and m >= up:
                    e["hit"] = ["target", cal[j]]
                    break
                if dn < 0 and m <= dn:
                    e["hit"] = ["stop", cal[j]]
                    break
    return state


# ---------------------------------------------------------------------------------------------- following each source
def daily(v):
    out = [None] * len(v)
    last = None
    for i, x in enumerate(v):
        if x is not None:
            if last is not None:
                out[i] = x / last - 1
            last = x
    return out


def follow(sid, kind, state, cal, px, rets, start):
    """index (100 at the first possible close) of following the source from its first log."""
    seen = state["seen"].get(sid)
    if not seen:
        return None
    n = len(cal)
    s0 = max(start, first_after(cal, seen["first"]))
    if s0 >= n:
        return {"from": None, "nav": [], "spx": []}
    bill, spy = rets[BILLS], rets["SPY"]
    nav, spx, held = [100.0], [100.0], []
    if kind in LISTS:
        eps = []
        for e in state["eps"]:
            if e["q"] != sid or e.get("wd") or not e.get("e") or e.get("np"):
                continue
            a = bisect_left(cal, e["e"])
            z = first_after(cal, e["t1"]) if e.get("t1") else n - 1
            eps.append((a, z, rets.get(e["k"])))
        for t in range(s0 + 1, n):
            got = [r[t] if r[t] is not None else 0.0 for a, z, r in eps if a < t <= z and r is not None]
            # an empty buy list waits in bills; an empty sell list warns of nothing, so it neither leads nor lags that day
            x = sum(got) / len(got) if got else ((spy[t] if kind in ("sell", "wide_sell") else bill[t]) or 0.0)
            held.append(len(got))
            nav.append(nav[-1] * (1 + x))
            spx.append(spx[-1] * (1 + (spy[t] or 0.0)))
    elif kind == "timing":
        ch = [(first_after(cal, c[0]), c[1]) for c in state["expo"].get(sid, [])]
        for t in range(s0 + 1, n):
            ex = None
            for i, v in ch:
                if i < t:
                    ex = v
            ex = ex or 0.0
            held.append(ex)
            nav.append(nav[-1] * (1 + ex * (spy[t] or 0.0) + (1 - ex) * (bill[t] or 0.0)))
            spx.append(spx[-1] * (1 + (spy[t] or 0.0)))
    elif kind == "book":
        ch = [(first_after(cal, c[0]), c[1]) for c in state["weights"].get(sid, [])]
        for t in range(s0 + 1, n):
            w = {}
            for i, v in ch:
                if i < t:
                    w = v
            x, tot = 0.0, 0.0
            for k, wt in w.items():
                r = rets.get(k)
                if r is None:
                    continue
                tot += wt
                x += wt * (r[t] or 0.0)
            x += (1 - tot) * (bill[t] or 0.0)
            held.append(round(tot, 3))
            nav.append(nav[-1] * (1 + x))
            spx.append(spx[-1] * (1 + (spy[t] or 0.0)))
    else:
        return None
    return {"from": cal[s0], "nav": [round(v, 4) for v in nav], "spx": [round(v, 4) for v in spx], "held": held}


def mean(x):
    return sum(x) / len(x) if x else None


def max_dd(v):
    top, dd = v[0] if v else 1, 0.0
    for x in v:
        top = max(top, x)
        dd = min(dd, x / top - 1)
    return dd


def verdict(nav, spx, sell=False):
    """(status, detail): nothing is judged before MIN_SESSIONS."""
    n = max(0, len(nav) - 1)
    out = {"sessions": n, "need": MIN_SESSIONS}
    leads = []
    for a in range(0, n - 4, 5):
        x = (nav[a + 5] / nav[a] - 1) - (spx[a + 5] / spx[a] - 1)
        leads.append(-x if sell else x)
    if len(leads) >= 3:
        m = mean(leads)
        sd = math.sqrt(sum((v - m) ** 2 for v in leads) / (len(leads) - 1))
        out["t"] = round(m / (sd / math.sqrt(len(leads))), 2) if sd > 1e-12 else None
        out["weeks"] = len(leads)
    if n < MIN_SESSIONS:
        out["status"] = "early"
    elif out.get("t") is None:
        out["status"] = "same"
    else:
        out["status"] = "works" if out["t"] >= 2 else "fails" if out["t"] <= -2 else "unclear"
    return out


def score_source(sid, meta, state, cal, fl):
    """one scoreboard row."""
    kind = meta["kind"]
    sell = kind in ("sell", "wide_sell")
    out = {"id": sid, "name": meta["name"], "family": meta["family"], "kind": kind, "page": meta["page"]}
    if kind in LISTS:
        eps = [e for e in state["eps"] if e["q"] == sid]
        live = [e for e in eps if not e.get("wd")]
        g = [e for e in live if e.get("ret") is not None]
        sg = -1 if sell else 1
        out.update({"calls": len(live), "open": sum(1 for e in live if e.get("t1") is None), "closed": sum(1 for e in live if e.get("t1")),
                    "withdrawn": len(eps) - len(live), "no_price": sum(1 for e in live if e.get("np")), "graded": len(g),
                    "right": sum(e["ok"] for e in g), "wrong": sum(1 - e["ok"] for e in g),
                    "avg_ret": _r(mean([e["ret"] for e in g])), "avg_ben": _r(mean([e["ben"] for e in g])),
                    "avg_lead": _r(mean([sg * (e["ret"] - e["ben"]) for e in g]))})
        win = {}
        for d in WINDOWS:
            w = [e["w"][str(d)] for e in live if (e.get("w") or {}).get(str(d))]
            if w:
                le = [sg * (x[1] - x[2]) for x in w]
                win[str(d)] = {"n": len(w), "lead": _r(mean(le)), "right": round(sum(1 for v in le if v > 0) / len(le), 4)}
        out["windows"] = win
        hits = [e["hit"][0] for e in live if e.get("hit")]
        if hits or any(e.get("st") for e in live):
            out["stops"] = {"target": hits.count("target"), "stop": hits.count("stop"), "open": sum(1 for e in live if e.get("st") and not e.get("hit"))}
    if fl and fl.get("nav"):
        nav, spx = fl["nav"], fl["spx"]
        out.update({"from": fl["from"], "ret": _r(nav[-1] / nav[0] - 1), "spx": _r(spx[-1] / spx[0] - 1), "mdd": _r(max_dd(nav)), "spx_mdd": _r(max_dd(spx))})
        d = out["ret"] - out["spx"]
        if sell and not any(fl.get("held") or []):
            out["ret"] = d = None          # it has never named anything
        out["lead"] = None if d is None else _r(-d if sell else d)
        if fl.get("held"):
            out["held"] = fl["held"][-1]
    out["verdict"] = verdict((fl or {}).get("nav") or [], (fl or {}).get("spx") or [], sell)
    return out


def _r(v, n=6):
    return None if v is None else round(v, n)


# ---------------------------------------------------------------------------------------------- macro calls
def add_months(d, k):
    d = d if isinstance(d, date) else date.fromisoformat(str(d)[:10])
    m = d.month - 1 + k
    y, m = d.year + m // 12, m % 12 + 1
    for day in (d.day, 30, 29, 28):
        try:
            return date(y, m, day)
        except ValueError:
            continue
    return date(y, m, 28)


def yoy(series, i):
    """12-month % change at row i of a monthly series [(YYYY-MM-DD, v)] (needs the same month a year before)."""
    d, v = series[i]
    want = "%04d%s" % (int(d[:4]) - 1, d[4:7])
    for q in range(max(0, i - 14), i):
        if series[q][0][:7] == want and series[q][1]:
            return (v / series[q][1] - 1) * 100
    return None


# axis -> (series, monthly?, sign of a change that counts as "up", unit)
AXES = {"growth": (("INDPRO", "PAYEMS"), True, 1, "pts of 12-month growth"), "inflation": (("CPIAUCSL",), True, 1, "pts of 12-month inflation"),
        "liquidity": (("NFCI",), False, -1, "index points"), "credit": (("BAMLH0A0HYM2",), False, -1, "pts of spread"),
        "rates": (("DGS10",), False, 1, "pts of yield"), "dollar": (("DTWEXBGS",), False, 1, "%")}


def reading(series, monthly):
    """latest [date, value] of a FRED series: the level, or the 12-month change for a monthly one."""
    if not series:
        return None
    if not monthly:
        return [series[-1][0], round(series[-1][1], 4)]
    v = yoy(series, len(series) - 1)
    return [series[-1][0], round(v, 4)] if v is not None else None


def macro_base(axis, fred):
    a = AXES.get(axis)
    if not a:
        return None
    out = {}
    for sid in a[0]:
        r = reading(fred.get(sid), a[1])
        if r is None:
            return None
        out[sid] = r
    return out


def grade_macro(state, cal, px, fred, today):
    """chg = the change so far (or at the end) in the direction "up" means; ok / so_far = the call's way."""
    n = len(cal)
    for m in state["macro"]:
        if m.get("done"):
            continue
        for f in ("chg", "upto", "ok", "now"):
            m.pop(f, None)
        due = add_months(m["t0"][:10], m["h"])
        m["due"] = due.isoformat()
        chg, done, upto = None, False, None
        if m["a"] == "risk":
            a = first_after(cal, m["t0"])
            if a < n - 1:
                z = n - 1
                j = first_at_or_after(cal, datetime(due.year, due.month, due.day, 9, 0, tzinfo=ET))
                if j < n:
                    z, done = j, True
                s, b = px["SPY"]["tr"], px[BILLS]["tr"]
                chg, upto = ((s[z] / s[a]) - (b[z] / b[a])) * 100, cal[z]
                m["unit"] = "pts over bills"
        elif m["a"] in AXES and m.get("base"):
            ids, monthly, sign, unit = AXES[m["a"]]
            m["unit"] = unit
            got = []
            for sid in ids:
                ser, base = fred.get(sid) or [], m["base"].get(sid)
                if not ser or not base:
                    got = []
                    break
                if monthly:
                    end = add_months(base[0], m["h"]).isoformat()[:7]
                    i = next((q for q in range(len(ser)) if ser[q][0][:7] == end), None)
                    fin = i is not None
                    i = i if fin else len(ser) - 1
                    if ser[i][0] <= base[0]:
                        got = []
                        break
                    v = yoy(ser, i)
                    m["due"] = add_months(base[0], m["h"]).isoformat()
                else:
                    i = next((q for q in range(len(ser)) if ser[q][0] >= due.isoformat()), None)
                    fin = i is not None
                    i = i if fin else len(ser) - 1
                    if ser[i][0] <= base[0]:
                        got = []
                        break
                    v = ser[i][1]
                if v is None:
                    got = []
                    break
                x = (v / base[1] - 1) * 100 if m["a"] == "dollar" else v - base[1]
                got.append((x * sign, fin, ser[i][0], v))
            if got:
                chg, done, upto = mean([g[0] for g in got]), all(g[1] for g in got), max(g[2] for g in got)
                m["now"] = [round(g[3], 4) for g in got]
        if chg is None:
            continue
        m["chg"], m["upto"] = round(chg, 4), upto
        if m["call"] in ("up", "down") and abs(m["chg"]) >= 0.005:          # an unchanged number is neither way yet
            m["ok"] = int(chg > 0) if m["call"] == "up" else int(chg < 0)
        if done:
            m["done"] = 1
    return state
