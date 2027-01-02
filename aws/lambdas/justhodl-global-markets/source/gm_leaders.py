"""Global Markets: the companies that lead each market.  Pure functions on rows of the whole-market profile file.

A market's companies are the ones listed on its own exchanges, domiciled at home and quoted in its own currency (so a
foreign company's second listing, a depositary receipt or a fund is not counted).  One line per company: where two
share classes or two boards carry the same name, the more traded one stands for it.  The largest `TOP` by market value
are kept; each one's weight is its share of their combined value.

A company's move over a window is its price now against its price in the profile file banked that many days ago.  When
the price ratio and the market-value ratio disagree by more than a quarter (a split, a change of unit), the
market-value ratio is used and the row is marked.  contribution = weight x move, in points of the basket's move.
"""
import re

TOP = 60
WINDOWS = ("1D", "1W", "1M")
SPLIT_GAP = 0.25
MOVE_LIMIT = 3.0        # a move beyond +300% between two banked days is not believed (left blank)
VALUE_LIMIT_USD = 1.0e13    # a market value above ten trillion dollars is a misprint in the file, not a company: left out and named
NOT_COMMON = re.compile(r"\b(PFD|Preferred|Pref|Depositary Sh\w*|Warrants?|Units?|Notes? due|Debentures?)\b|% Notes", re.I)
NOT_COMMON_SYMBOL = re.compile(r"-P[A-Z]?$|-WS?$|-UN?$|-R$|\.WS$")


def key_of(name):
    return re.sub(r"[^a-z0-9]+", "", str(name or "").lower())


def members(rows, cfg, top=TOP, usd_per_unit=None, refused=None):
    """The market's largest companies from one day's rows: [(row)], and how many home listings there were.  Preferred
    shares, warrants and units are not companies; a market value beyond VALUE_LIMIT_USD is not believed (named in `refused`)."""
    unit = cfg.get("minor") or cfg["ccy"]
    home = []
    for x in rows.values():
        if x["exch"] not in cfg["exch"] or x["dom"] not in cfg["dom"] or x["ccy"] != unit or x["adr"]:
            continue
        if NOT_COMMON.search(x["name"] or "") or NOT_COMMON_SYMBOL.search(x["s"]):
            continue
        if usd_per_unit and x["cap"] * usd_per_unit > VALUE_LIMIT_USD:
            if refused is not None:
                refused.append(x["s"])
            continue
        home.append(x)
    one = {}
    for x in home:
        k = key_of(x["name"]) or x["s"]
        if k not in one or x["px"] * x["vol"] > one[k]["px"] * one[k]["vol"]:
            one[k] = x
    return sorted(one.values(), key=lambda x: (-x["cap"], x["s"]))[:top], len(one)


def move(now, then):
    """(percent move, adjusted?) between two rows of the same symbol; (None, False) when it cannot be believed."""
    if not then or not then.get("px") or not now.get("px"):
        return None, False
    by_price = now["px"] / then["px"] - 1.0
    by_value = (now["cap"] / then["cap"] - 1.0) if then.get("cap") else None
    if by_value is not None and abs(by_price - by_value) > SPLIT_GAP:
        if abs(by_value) <= 0.6:
            return by_value * 100.0, True
        return None, False
    if abs(by_price) > MOVE_LIMIT:
        return None, False
    return by_price * 100.0, False


def in_range(row):
    """Where the price stands in its 52-week range, 0 (the low) to 100 (the high); None when the range is not given."""
    m = re.fullmatch(r"\s*(-?[\d.]+)\s*-\s*(-?[\d.]+)\s*", str(row.get("range") or ""))
    if not m:
        return None
    lo, hi = float(m.group(1)), float(m.group(2))
    if not hi > lo:
        return None
    return max(0.0, min(100.0, (row["px"] - lo) / (hi - lo) * 100.0))


def market(today, earlier, cfg, usd_per_unit=None, top=TOP):
    """One market's leaders.  `today` = {symbol: row} of the newest banked day; `earlier` = {"1W": rows, "1M": rows} of the
    days those windows compare against (a window with no banked day is absent).  usd_per_unit = dollars per one unit of the
    market's currency (None when no currency price is held).  Returns None when the market has no home listing."""
    refused = []
    rows, listed = members(today, cfg, top, usd_per_unit, refused)
    if not rows:
        return None
    total = sum(x["cap"] for x in rows)
    out = []
    for x in rows:
        r, adj = {}, []
        if x.get("chg") is not None and abs(x["chg"]) <= MOVE_LIMIT * 100:
            r["1D"] = x["chg"]
        for w, old in (earlier or {}).items():
            v, a = move(x, old.get(x["s"]))
            if v is not None:
                r[w] = v
                if a:
                    adj.append(w)
        w8 = x["cap"] / total
        row = {"s": x["s"], "n": x["name"], "sec": x["sec"] or "Not classified", "ind": x["ind"] or None, "w": round(w8 * 100.0, 3),
               "cap_usd": None if usd_per_unit is None else round(x["cap"] * usd_per_unit, 0), "px": x["px"],
               "r": {k: round(v, 2) for k, v in r.items()}, "c": {k: round(w8 * v, 4) for k, v in r.items()}, "pos52": in_range(x)}
        if row["pos52"] is not None:
            row["pos52"] = round(row["pos52"], 1)
        if adj:
            row["adj"] = adj
        out.append(row)
    basket, covered = {}, {}
    for w in WINDOWS:
        have = [x for x in out if w in x["r"]]
        wsum = sum(x["w"] for x in have)
        if have and wsum >= 50.0:                       # the basket's move is given only when at least half its value has a move
            basket[w] = round(sum(x["w"] * x["r"][w] for x in have) / wsum, 3)
            covered[w] = round(wsum, 1)
    sectors = {}
    for x in out:
        s = sectors.setdefault(x["sec"], {"sec": x["sec"], "n": 0, "w": 0.0, "c": {}, "_r": {}})
        s["n"] += 1
        s["w"] += x["w"]
        for w, v in x["r"].items():
            s["c"][w] = s["c"].get(w, 0.0) + x["c"][w]
            a = s["_r"].setdefault(w, [0.0, 0.0])
            a[0] += x["w"] * v
            a[1] += x["w"]
    sec_rows = []
    for s in sectors.values():
        s["r"] = {w: round(a[0] / a[1], 2) for w, a in s.pop("_r").items() if a[1] > 0}
        s["c"] = {w: round(v, 4) for w, v in s["c"].items()}
        s["w"] = round(s["w"], 2)
        sec_rows.append(s)
    sec_rows.sort(key=lambda s: -s["w"])
    lead = {}
    for w in WINDOWS:
        have = sorted([x for x in out if w in x["c"]], key=lambda x: -x["c"][w])
        lead[w] = {"up": [x["s"] for x in have[:5] if x["c"][w] > 0], "down": [x["s"] for x in reversed(have[-5:]) if x["c"][w] < 0]}
    return {"n": len(out), "listed": listed, "basket": basket, "covered": covered, "rows": out, "sectors": sec_rows, "lead": lead, "refused": sorted(refused)}


def concentration(leaders, window, n=3):
    """How much of the basket's move its `n` largest same-direction contributors made: (share 0..1 or None, [rows], basket move)."""
    b = (leaders or {}).get("basket", {}).get(window)
    if b is None or abs(b) < 0.3:
        return None, [], b
    rows = [x for x in leaders["rows"] if window in x["c"] and (x["c"][window] > 0) == (b > 0) and x["c"][window] != 0]
    rows.sort(key=lambda x: -abs(x["c"][window]))
    same = sum(abs(x["c"][window]) for x in rows)
    if not same:
        return None, [], b
    top = rows[:n]
    return min(1.0, sum(abs(x["c"][window]) for x in top) / abs(b)), top, b


def top_sector(leaders, window):
    """(sector row, share of the basket's move) for the sector that moved the basket most in its own direction."""
    b = (leaders or {}).get("basket", {}).get(window)
    if b is None or abs(b) < 0.3:
        return None, None
    best = None
    for s in leaders["sectors"]:
        c = s["c"].get(window)
        if c is not None and (c > 0) == (b > 0) and (best is None or abs(c) > abs(best["c"][window])):
            best = s
    return (best, min(1.0, abs(best["c"][window]) / abs(b))) if best else (None, None)
