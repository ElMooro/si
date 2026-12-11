"""Pure scoring for justhodl-smart-money-footprints: one row per stock, one leg per kind of footprint.

A leg is one source's reading of who is buying or selling a stock, put on -1..+1 (+1 heavy buying, -1 heavy selling):

  tape      the leaders engine's tape accumulation read (Chaikin money flow 21 / 63, up / down volume 50, on-balance
            volume 63, accumulation minus distribution sessions 25), daily, from the campaign scan's tape table
  inst13f   every 13F filer, quarter on quarter: net dollars bought as a share of the stake (/5%) and the change in
            the number of managers holding it (/8%), 60 / 40
  funds     every N-PORT fund, the same two reads over the funds' own last two reports
  insiders  Form 4 open-market buyers against sellers over the feed's 45 days (sellers count a quarter: most sales
            are planned or for tax)
  stakes    13D / 13G filings over 45 days: new stakes and raised stakes against cut ones, an activist stake twice
  marks     the chart's own campaign marks: ACCUM, BOTTOM and CLIMAX on the buying side, DIST and D-TOP on the selling
            side, each weighed by where the last close stands against the mark's levels
  etf       ETF creations and redemptions looked through to the stock over 20 sessions, as a share of its market value
            (/1%)
  short     the change in reported short interest between the last two settlement dates (/30%), sign turned: more
            shares sold short is selling; damped when under 2% of the float is short
  buyback   the company's own share count over the year (/4%), sign turned: a shrinking count is the company buying

The footprint is 100 x the weighted mean of the legs a stock has (weights in WEIGHTS), -100..+100. A stock with
fewer than MIN_LEGS legs gets no footprint. Dark-pool share of volume, fails to deliver, the borrow fee, days to
cover and Congress trades are shown beside it and never scored: none of them says who bought or sold.
"""
from __future__ import annotations

import math

WEIGHTS = {"tape": 0.22, "inst13f": 0.18, "insiders": 0.12, "funds": 0.10, "stakes": 0.10, "marks": 0.10, "etf": 0.06, "short": 0.06, "buyback": 0.06}
LEGS = tuple(WEIGHTS)
LEG_LABELS = {"tape": "Tape accumulation", "inst13f": "13F managers", "insiders": "Insiders (Form 4)", "funds": "Mutual funds (N-PORT)",
              "stakes": "5% holders (13D/13G)", "marks": "Campaign marks", "etf": "ETF creations", "short": "Short interest", "buyback": "Company buyback"}
MIN_LEGS = 3
BANDS = ((40.0, "STRONG BUYING"), (15.0, "BUYING"), (-15.0, "MIXED"), (-40.0, "SELLING"))
LOWEST = "STRONG SELLING"
AGREE = 0.25            # a leg at or beyond +-0.25 counts as a leg that buys or sells
MARK_VALUE = {("ACCUM", "ABOVE"): 0.8, ("ACCUM", "BASE"): 0.4, ("ACCUM", "LOST"): 0.0,
              ("BOTTOM", "HELD"): 0.5, ("BOTTOM", "UNDERCUT"): 0.3, ("BOTTOM", "BROKEN"): -0.2,
              ("CLIMAX", "HELD"): 0.3, ("CLIMAX", "UNDERCUT"): 0.15, ("CLIMAX", "BROKEN"): -0.2,
              ("DIST", "BELOW"): -0.8, ("DIST", "RANGE"): -0.4, ("DIST", "RECLAIMED"): 0.0,
              ("D-TOP", "BELOW"): -0.7, ("D-TOP", "RANGE"): -0.35, ("D-TOP", "RECLAIMED"): 0.0}


def num(v):
    try:
        x = float(v)
    except (TypeError, ValueError):
        return None
    return x if math.isfinite(x) else None


def clamp(x, lo=-1.0, hi=1.0):
    return max(lo, min(hi, x))


def r(v, d=3):
    return None if v is None else round(v, d)


def usd(x):
    """$1.2B / $340M / $12K for a reason line."""
    if x is None:
        return "n/a"
    a = abs(x)
    sign = "-" if x < 0 else ""
    for cut, suf in ((1e12, "T"), (1e9, "B"), (1e6, "M"), (1e3, "K")):
        if a >= cut:
            return "%s$%.1f%s" % (sign, a / cut, suf)
    return "%s$%.0f" % (sign, a)


def band(score):
    if score is None:
        return None
    for cut, name in BANDS:
        if score >= cut:
            return name
    return LOWEST


# ---------------------------------------------------------------------------------------------------------------- legs
def leg_tape(t):
    s = num((t or {}).get("score"))
    if s is None:
        return None
    d = num(t.get("delta_21"))
    why = "tape read %+.0f (%s)%s" % (s, (t.get("label") or "").lower() or "n/a", "" if d is None else ", %+.0f in 21 sessions" % d)
    return clamp(s / 100.0), why


def holder_leg(net, val, hold_now, hold_before, who, min_before):
    net, val, h, hb = num(net), num(val), num(hold_now), num(hold_before)
    if val is None or val <= 0 or net is None or hb is None or hb < min_before or h is None:
        return None
    share = net / val
    hold = (h - hb) / hb
    s = clamp(0.6 * clamp(share / 0.05) + 0.4 * clamp(hold / 0.08))
    why = "%s: %d hold it (%+d), net %s %s (%+.1f%% of the stake)" % (who, h, h - hb, "bought" if net >= 0 else "sold", usd(abs(net)), 100 * share)
    return s, why


def leg_inst13f(x):
    if not x:
        return None
    return holder_leg(x.get("net"), x.get("val"), x.get("h"), x.get("hb"), "13F managers", 5)


def leg_funds(x):
    if not x:
        return None
    return holder_leg(x.get("net"), x.get("val_b") or x.get("val"), x.get("funds"), x.get("funds_b"), "Funds", 5)


def leg_insiders(x):
    b, s = int(num((x or {}).get("buyers")) or 0), int(num((x or {}).get("sellers")) or 0)
    if b + s == 0:
        return None
    sc = clamp((b - 0.25 * s) / 2.0)
    why = "insiders: %d bought %s, %d sold %s (45 days)" % (b, usd(num(x.get("bought")) or 0), s, usd(num(x.get("sold")) or 0))
    return sc, why


def leg_stakes(x):
    n = int(num((x or {}).get("stake_filings")) or 0)
    if n == 0:
        return None
    new, up, cut, act = (int(num(x.get(k)) or 0) for k in ("new_stakes", "raised", "cut", "activist"))
    sc = clamp((new + up - cut + 2 * act) / 2.0)
    why = "5%% holders: %d new, %d raised, %d cut%s (45 days)" % (new, up, cut, ", %d activist" % act if act else "")
    return sc, why


def leg_marks(marks):
    if not marks:
        return None
    vals, words = [], []
    for m in marks:
        v = MARK_VALUE.get((m.get("mark"), m.get("status")))
        if v is None:
            continue
        vals.append(v)
        words.append("%s %s %s" % (m.get("mark"), (m.get("status") or "").lower(), m.get("date") or ""))
    if not vals:
        return None
    return clamp(sum(vals)), "marks: " + "; ".join(w.strip() for w in words)


def leg_etf(x, mcap):
    lt20, cap = num((x or {}).get("lt20")), num(mcap) or num((x or {}).get("cap"))
    if lt20 is None or not cap or cap <= 0:
        return None
    share = lt20 / cap
    return clamp(share / 0.01), "ETF creations: %s net over 20 sessions (%+.2f%% of the company)" % (usd(lt20), 100 * share)


def leg_short(x):
    si, prev = num((x or {}).get("si")), num((x or {}).get("si_prev"))
    if si is None or prev is None or prev <= 0:
        return None
    chg = si / prev - 1.0
    spf = num(x.get("spf"))
    damp = 1.0 if spf is None else clamp(spf / 2.0, 0.0, 1.0)
    sc = -clamp(chg / 0.30) * damp
    why = "short interest %+.0f%% to %s shares%s" % (100 * chg, "{:,.0f}".format(si), "" if spf is None else " (%.1f%% of the float)" % spf)
    return sc, why


def leg_buyback(x):
    if not x or x.get("data_suspect") or x.get("old"):
        return None
    yoy = num(x.get("sh_yoy_pct"))
    if yoy is None:
        return None
    return clamp(-yoy / 4.0), "share count %+.1f%% over the year (%s)" % (yoy, (x.get("read") or "").lower().replace("_", " "))


def footprint(row):
    """row: the stock's inputs by source. Returns the scored legs and the footprint."""
    legs = {}
    for name, got in (("tape", leg_tape(row.get("tape"))), ("inst13f", leg_inst13f(row.get("inst13f"))), ("insiders", leg_insiders(row.get("own"))),
                      ("funds", leg_funds(row.get("funds"))), ("stakes", leg_stakes(row.get("own"))), ("marks", leg_marks(row.get("marks"))),
                      ("etf", leg_etf(row.get("etf"), row.get("mcap"))), ("short", leg_short(row.get("short"))), ("buyback", leg_buyback(row.get("flows")))):
        if got is not None:
            legs[name] = {"s": r(got[0]), "why": got[1]}
    out = {"legs": legs, "n_legs": len(legs), "score": None, "verdict": None,
           "buying": sorted(k for k, v in legs.items() if v["s"] >= AGREE), "selling": sorted(k for k, v in legs.items() if v["s"] <= -AGREE)}
    if len(legs) >= MIN_LEGS:
        w = sum(WEIGHTS[k] for k in legs)
        out["score"] = round(100.0 * sum(WEIGHTS[k] * legs[k]["s"] for k in legs) / w, 1)
        out["verdict"] = band(out["score"])
    return out


# ------------------------------------------------------------------------------------------------------------- columns
def columnar(rows, cols):
    """{columns, rows} from dicts; reads a list-of-lists table back with `table`."""
    return {"columns": list(cols), "rows": [[row.get(c) for c in cols] for row in rows]}


def table(doc, cols_key="columns", rows_key="rows"):
    """A columnar document as {first column value: {column: value}}; {} when the shape is not one."""
    cols, rows = (doc or {}).get(cols_key), (doc or {}).get(rows_key)
    if not isinstance(cols, list) or not isinstance(rows, list) or not cols:
        return {}
    out = {}
    for row in rows:
        if isinstance(row, list) and len(row) == len(cols) and row[0]:
            out[str(row[0]).upper()] = dict(zip(cols, row))
    return out
