"""Global Markets: what the data says was behind a market's move.  Pure functions; nothing here is a forecast.

For a market and a window (the last session, a week, a month) the engine sets side by side what moved with it:
  world      the part of the move the world's own move accounts for (the market's weekly beta x the world's change)
  currency   what its currency did against the dollar
  rates      what its 10-year yield did
  credit     what its sovereign CDS did
  companies  how much of the move its three largest contributors made, and which sector
  policy     a central-bank decision dated inside the window
  data       economic releases dated inside the window that came in away from the estimate
  headlines  banked headlines naming the country, dated inside the window
Each is a line of evidence with a strength from 0 to 1; the strongest one is named first.  When none reaches 0.35 the
engine says no single cause stands out in the data it holds.  Things that moved together are not proof of a cause.
"""
import re

import gm_leaders as L

WINDOWS = ("1D", "1W", "1M")
RATE_STEP = {"1D": 8.0, "1W": 15.0, "1M": 30.0}       # basis points on a 10-year yield worth naming
CDS_STEP = {"1D": 5.0, "1W": 10.0, "1M": 20.0}        # basis points on a 5-year CDS worth naming
QUIET = {"1D": 0.5, "1W": 1.0, "1M": 2.0}             # percent: under this the market did not really move
STAND_OUT = 0.35
ORDER = ("policy", "world", "currency", "companies", "sector", "rates", "credit", "data", "headlines")
RATE_WORDS = re.compile(r"interest rate decision|rate decision|repo rate|policy rate|cash rate|selic|bank rate", re.I)
LABEL = {"policy": "Central bank", "world": "The world's move", "currency": "Its currency", "companies": "A few companies", "sector": "One sector",
         "rates": "Its bonds", "credit": "Its sovereign credit", "data": "Economic releases", "headlines": "Headlines"}


def num(v):
    if isinstance(v, bool):
        return None
    if isinstance(v, (int, float)):
        return float(v) if v == v else None
    try:
        return float(str(v).replace(",", ""))
    except (TypeError, ValueError):
        return None


def events_for(rows, cfg, first_iso, last_iso):
    """Calendar rows for a country dated after `first_iso` and on or before `last_iso`, newest first.  Euro-area releases are
    kept for a member country and marked.  High and medium impact only, plus any rate decision."""
    out = []
    codes = {cfg["cal"]: False}
    if cfg.get("euro"):
        codes["EU"] = True
    for x in rows:
        c = x.get("country")
        if c not in codes:
            continue
        day = str(x.get("date") or "")[:10]
        if not (first_iso < day <= last_iso):
            continue
        name = str(x.get("event") or "")
        rate = bool(RATE_WORDS.search(name))
        imp = str(x.get("impact") or "")
        if imp not in ("High", "Medium") and not rate:
            continue
        a, e, p = num(x.get("actual")), num(x.get("estimate")), num(x.get("previous"))
        ev = {"d": day, "t": str(x.get("date") or "")[11:16] or None, "ev": name, "imp": imp or None, "a": a, "e": e, "p": p, "unit": x.get("unit") or None}
        if codes[c]:
            ev["ea"] = True
        if rate:
            ev["rate"] = True
        if a is not None and e is not None and a != e:
            ev["s"] = round(a - e, 4)
        out.append(ev)
    out.sort(key=lambda v: (v["d"], v["t"] or ""), reverse=True)
    return out


def headline_matcher(cfg):
    words = [w for w in cfg.get("words") or ()]
    return re.compile(r"(?<![A-Za-z])(?:%s)(?![A-Za-z])" % "|".join(words)) if words else None


CHART_TALK = re.compile(r"forecast|technical|price analysis|price prediction|outlook|\bEMA\b|\bSMA\b|support|resistance|elliott|pivot|bullish|bearish|signal", re.I)


def headlines_for(news, cfg, first_iso, last_iso, limit=60):
    """Banked headlines naming the country, newest first, one per title.  A headline from the currency feed must name the
    country too, and chart commentary (forecasts, support and resistance) is left out."""
    rx = headline_matcher(cfg)
    seen, out = set(), []
    for kind, x in news:
        day = str(x.get("publishedDate") or "")[:10]
        if not (first_iso < day <= last_iso):
            continue
        title = " ".join(str(x.get("title") or "").split())
        if not title or title in seen:
            continue
        if not (rx and rx.search(title)) or (kind == "currency" and CHART_TALK.search(title)):
            continue
        seen.add(title)
        out.append({"d": day, "t": title[:220], "p": str(x.get("publisher") or x.get("site") or "")[:40] or None, "u": x.get("url") or None, "k": kind})
    out.sort(key=lambda v: v["d"], reverse=True)
    return out[:limit]


def _dir(v, up="rose", down="fell"):
    return up if v > 0 else down


def read(window, m, cfg):
    """One window's evidence for one market.  m = {r, r_loc, basis, fx, beta, world, dy, dcds, leaders, events, headlines}.
    Returns {r, quiet, first, drivers: [{k, label, s, text, ...}]}; None when the market has no move for the window."""
    r = m.get("r")
    if r is None:
        return None
    name, out = cfg["name"], []
    sign = 1 if r > 0 else -1
    floor = max(abs(r), QUIET[window])

    for ev in [e for e in m.get("events") or [] if e.get("rate") and e.get("a") is not None and not e.get("ea")][:1]:
        if ev.get("p") is not None and ev["a"] != ev["p"]:
            verb = "raised" if ev["a"] > ev["p"] else "cut"
            text = "Its central bank %s its rate from %s to %s on %s" % (verb, _n(ev["p"]), _n(ev["a"]), ev["d"])
            text += (" (the estimate was %s)" % _n(ev["e"])) if ev.get("e") is not None and ev["e"] != ev["a"] else (", as estimated" if ev.get("e") is not None else "")
            out.append({"k": "policy", "s": 0.9 if (ev.get("e") is not None and ev["e"] != ev["a"]) else 0.6, "text": text + "."})
        elif ev.get("e") is not None and ev["a"] != ev["e"]:
            out.append({"k": "policy", "s": 0.8, "text": "Its central bank held its rate at %s on %s when %s was estimated." % (_n(ev["a"]), ev["d"], _n(ev["e"]))})

    b, w = m.get("beta"), m.get("world")
    if b is not None and w is not None:
        part = b * w
        same = (part > 0) == (r > 0) and abs(part) >= QUIET[window] / 2
        s = min(1.0, abs(part) / floor) if same else 0.0
        own = r - part
        text = "The world %s %s%% over the same days; with this market's usual sensitivity to it (%.2f) that accounts for %+.1f of its %+.1f%% in dollars, leaving %+.1f of its own." % (
            _dir(w), _p(abs(w)), b, part, r, own)
        out.append({"k": "world", "s": round(s, 3), "text": text, "part": round(part, 2), "own": round(own, 2)})

    fx = m.get("fx")
    if fx is not None and m.get("basis") in ("index", "basket") and cfg["ccy"] != "USD":
        same = (fx > 0) == (r > 0) and abs(fx) >= QUIET[window] / 2
        s = min(1.0, abs(fx) / floor) if same else 0.0
        loc = m.get("r_loc")
        text = "Its currency %s %s%% against the dollar" % (_dir(fx, "gained", "lost"), _p(abs(fx)))
        text += ("; the index itself moved %+.1f%% in its own currency." % loc) if loc is not None else "."
        out.append({"k": "currency", "s": round(s, 3), "text": text, "fx": round(fx, 2)})

    share, top, basket = L.concentration(m.get("leaders"), window)
    if share is not None and top and (basket > 0) == (r > 0):
        s = share if share >= 0.5 else share * 0.6
        names = ", ".join("%s (%+.1f%%)" % (x["n"], x["r"][window]) for x in top)
        out.append({"k": "companies", "s": round(min(1.0, s), 3), "share": round(share, 3), "syms": [x["s"] for x in top],
                    "text": "Its largest companies moved %+.1f%% by value; %d of them made %.0f%% of that: %s." % (basket, len(top), share * 100.0, names)})
    sec, sshare = L.top_sector(m.get("leaders"), window)
    if sec is not None and sshare is not None and (basket is not None and (basket > 0) == (r > 0)):
        s = sshare if sshare >= 0.5 else sshare * 0.5
        out.append({"k": "sector", "s": round(min(1.0, s) * 0.9, 3), "share": round(sshare, 3), "sec": sec["sec"],
                    "text": "%s companies (%.0f%% of the basket) moved %+.1f%% and made %.0f%% of the move." % (sec["sec"], sec["w"], sec["r"].get(window, 0.0), sshare * 100.0)})

    dy = m.get("dy")
    if dy is not None and abs(dy) >= RATE_STEP[window] / 2:
        with_move = (dy > 0) == (r < 0)                 # yields up with stocks down, or yields down with stocks up
        s = min(1.0, abs(dy) / (3.0 * RATE_STEP[window])) + (0.2 if abs(dy) >= RATE_STEP[window] else 0.0)
        s = s if with_move else s * 0.4
        text = "Its 10-year yield %s %.0f basis points" % (_dir(dy), abs(dy))
        text += (": bonds were sold with stocks." if (dy > 0 and r < 0) else ": bonds rallied with stocks." if (dy < 0 and r > 0) else ": bonds moved the other way from stocks.")
        out.append({"k": "rates", "s": round(min(1.0, s), 3), "text": text, "bp": round(dy, 1)})

    dc = m.get("dcds")
    if dc is not None and abs(dc) >= CDS_STEP[window] / 2:
        with_move = (dc > 0) == (r < 0)
        s = min(1.0, abs(dc) / (3.0 * CDS_STEP[window])) + (0.2 if abs(dc) >= CDS_STEP[window] else 0.0)
        s = s if with_move else s * 0.4
        text = "Its sovereign CDS %s %.0f basis points" % (_dir(dc, "widened", "narrowed"), abs(dc))
        text += (": the country's credit was marked down with its stocks." if (dc > 0 and r < 0) else ": its credit improved with its stocks." if (dc < 0 and r > 0) else ".")
        out.append({"k": "credit", "s": round(min(1.0, s), 3), "text": text, "bp": round(dc, 1)})

    surprises = [e for e in m.get("events") or [] if e.get("s") is not None and not e.get("rate")]
    if surprises:
        high = [e for e in surprises if e.get("imp") == "High"]
        pick = (high or surprises)[:3]
        s = min(0.34, 0.15 + 0.04 * len(high) + 0.01 * (len(surprises) - len(high)))     # listed as evidence; a count of surprises never leads on its own
        text = "%d release%s came in away from the estimate (%d of high impact): %s." % (
            len(surprises), "" if len(surprises) == 1 else "s", len(high),
            "; ".join("%s %s against %s estimated (%s)" % (e["ev"], _n(e["a"]), _n(e["e"]), e["d"]) for e in pick))
        out.append({"k": "data", "s": round(s, 3), "text": text, "n": len(surprises)})

    heads = m.get("headlines") or []
    if heads:
        out.append({"k": "headlines", "s": round(min(0.3, 0.03 * len(heads)), 3), "n": len(heads),
                    "text": "%d banked headline%s named %s in the window." % (len(heads), "" if len(heads) == 1 else "s", name)})

    for d in out:
        d["label"] = LABEL[d["k"]]
    out.sort(key=lambda d: (-d["s"], ORDER.index(d["k"])))
    quiet = abs(r) < QUIET[window]
    first = None
    if quiet:
        first = "It hardly moved (%+.1f%% in dollars)." % r
    elif out and out[0]["s"] >= STAND_OUT:
        first = out[0]["text"]
    else:
        first = "No single cause stands out in the data held; what moved with it is listed."
    return {"r": round(r, 2), "quiet": quiet, "lead": (out[0]["k"] if out and out[0]["s"] >= STAND_OUT and not quiet else None), "first": first, "drivers": out,
            "sign": sign}


def _n(v):
    return ("%.4f" % v).rstrip("0").rstrip(".") if v is not None else "?"


def _p(v):
    return "%.1f" % v
