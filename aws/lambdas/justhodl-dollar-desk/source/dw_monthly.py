"""Currencies no price bank quotes, drawn from the BIS's monthly prints.

The BIS exchange-rate bank (justhodl-bis-xru: data/warm/bis/xru/monthly.json.gz) holds every economy's currency for one
dollar at the end of each month.  For a country whose currency has no daily quote in the warehouse the desk reads that
instead: its moves over one, three, six and twelve months and the year to date, month-end to month-end.  There is no day
and no week, and each such currency stands at its own last month-end, which the BIS may publish months late.  One whose
last month-end is older than FRESH_MONTHS stays blank and says so: an old official rate is not a quote.
"""
from datetime import date
import calendar

import gm_math as M
import dw_universe as U

BANK_KEY = "data/warm/bis/xru/monthly.json.gz"
BANK_SCHEMA = "bis-xru-monthly.v1"
FRESH_MONTHS = 6               # the BIS's last month-end must be no older than this
FIXED_RANGE = 1.0              # the whole range of the last twelve month-ends under this (percent): fixed or managed
BACK = (("1M", 1), ("3M", 3), ("6M", 6), ("1Y", 12))
SPARK = 60


def month_end(period):
    y, m = int(period[:4]), int(period[5:7])
    return date(y, m, calendar.monthrange(y, m)[1]).isoformat()


def shift(period, months):
    y, m = int(period[:4]), int(period[5:7]) - months
    while m <= 0:
        y, m = y - 1, m + 12
    return "%04d-%02d" % (y, m)


def months_between(a, b):
    return (int(b[:4]) - int(a[:4])) * 12 + int(b[5:7]) - int(a[5:7])


def said(period):
    return "%s %s" % (calendar.month_name[int(period[5:7])], period[:4])


def changes(worth):
    """({window: percent}, {window: the anchor's month}) for [(period, worth of one unit)] oldest first.  Pure.

    A window is measured only from the month-end exactly that many months back; a month the BIS did not print is no anchor."""
    if not worth:
        return {}, {}
    at = dict(worth)
    last_p, last = worth[-1]
    want = {w: shift(last_p, n) for w, n in BACK}
    want["YTD"] = "%04d-12" % (int(last_p[:4]) - 1)
    ch, anchors = {}, {}
    for w, p in want.items():
        then = at.get(p)
        if then and p != last_p:
            ch[w], anchors[w] = (last / then - 1.0) * 100.0, p
    return ch, anchors


def state_of(ch, bands):
    """(state, why) from the one-month and three-month moves between month-ends: the desk's rule without its 50-day average."""
    m, q = ch.get("1M"), ch.get("3M")
    if m is None or q is None:
        return None, "under three month-ends in a row: not rated"
    told = "%+.1f%% over a month, %+.1f%% over three, month-end to month-end" % (m, q)
    if abs(m) < bands["calm_m"] and abs(q) < bands["calm_q"]:
        return "STEADY", "%s: inside %.0f%% and %.0f%%" % (told, bands["calm_m"], bands["calm_q"])
    if m > 0 and q > 0 and (m >= bands["big_m"] or q >= bands["big_q"]):
        return "PUMPING", told
    if m < 0 and q < 0 and (m <= -bands["big_m"] or q <= -bands["big_q"]):
        return "DUMPING", told
    if m >= 0 and q >= 0:
        return "RISING", "%s: up, short of %.0f%% in a month or %.0f%% in three" % (told, bands["big_m"], bands["big_q"])
    if m <= 0 and q <= 0:
        return "FALLING", "%s: down, short of %.0f%% in a month or %.0f%% in three" % (told, bands["big_m"], bands["big_q"])
    return "MIXED", "%s: the month and the quarter disagree" % told


def view(worth, bands):
    """One measurement of a monthly series, with the keys a daily one has; what a monthly series cannot say is None.  Pure."""
    if len(worth) < 2:
        return None
    ch, anchors = changes(worth)
    state, why = state_of(ch, bands)
    year = [v for _, v in worth[-13:]]
    lo, hi, last = min(year), max(year), worth[-1][1]
    tail = worth[-SPARK:]
    return {"date": month_end(worth[-1][0]), "chg": M.rdict(ch), "anchors": {w: month_end(p) for w, p in anchors.items()},
            "z1d": None, "z1w": None, "sigma": None,
            "pos52": None if hi == lo else round((last - lo) / (hi - lo) * 100.0, 1),
            "from_high": round((last / hi - 1.0) * 100.0, 2), "from_low": round((last / lo - 1.0) * 100.0, 2), "width52": M.r((hi / lo - 1.0) * 100.0),
            "above50": None, "above200": None, "spark": [float("%.6g" % v) for _, v in tail], "spark_from": month_end(tail[0][0]),
            "state": state, "why": why, "record": None, "big_day": None}


def flat_months(values):
    """How many month-ends before the last carry the very same value."""
    n = 0
    for v in reversed(values[:-1]):
        if v != values[-1]:
            break
        n += 1
    return n


def build(store, now, gold_raw, bands, sig):
    """{rows, docs, blank {ccy: why}, block} for the currencies the universe marks as having no quote.

    `gold_raw` is the desk's own gold series [(day, dollars an ounce)]; `sig` rounds a figure for the document."""
    wanted = {}
    for iso, name, ccy, how, _, _, _ in U.COUNTRIES:
        if how == "none":
            wanted.setdefault(ccy, []).append((iso, name))
    out = {"rows": [], "docs": {}, "blank": {}, "block": None}
    bank = store.optional(BANK_KEY) if wanted else None
    if not bank or bank.get("schema") != BANK_SCHEMA or not isinstance(bank.get("areas"), dict):
        for ccy in wanted:
            out["blank"][ccy] = "the %s has no quote in any price bank, and the BIS exchange-rate bank was not read this run" % U.CURRENCY_NAME.get(ccy, ccy).lower()
        return out
    this_month = now.strftime("%Y-%m")
    drawn, stale = [], []
    for ccy in sorted(wanted):
        name = U.CURRENCY_NAME.get(ccy, ccy)
        area, code = U.BIS.get(ccy, (None, None))
        a = bank["areas"].get(area) if area else None
        e = (a or {}).get("E") or {}
        pairs = [(p, v) for p, v in zip(e.get("d") or [], e.get("v") or []) if isinstance(v, (int, float)) and v > 0]
        if not a or len(pairs) < 2:
            out["blank"][ccy] = "the %s has no quote in any price bank, and the BIS publishes no rate for it" % name.lower()
            stale.append({"ccy": ccy, "name": name, "last": None, "why": out["blank"][ccy]})
            continue
        last_p, last_v = pairs[-1]
        lag, flat = months_between(last_p, this_month), flat_months([v for _, v in pairs])
        if a.get("ccy") != ccy or lag > FRESH_MONTHS:
            why = "the %s has no quote in any price bank; the BIS's last month-end for it is %s (%s to the dollar%s%s): %s" % (
                name.lower(), said(last_p), sig(last_v), ", unchanged for %d months before" % flat if flat >= 6 else "",
                ", in the old %s" % a.get("ccy") if a.get("ccy") != ccy else "",
                "too old to draw" if lag > FRESH_MONTHS else "not the currency in use, so it is not drawn")
            out["blank"][ccy] = why
            stale.append({"ccy": ccy, "name": name, "last": last_p, "why": why})
            continue
        worth = [(p, 1.0 / v) for p, v in pairs]
        usd = view(worth, bands["usd"])
        year = [v for _, v in pairs[-13:]]
        width = (max(year) / min(year) - 1.0) * 100.0
        fixed = None
        if flat >= 12:
            fixed = "an official or fixed rate: unchanged for %d months at the BIS" % flat
        elif width < FIXED_RANGE:
            fixed = "fixed or managed against the dollar: its whole range over the last twelve month-ends is %.2f%%" % width
        if fixed:
            usd["state"], usd["why"] = "STEADY", fixed
        usd["fixed"], usd["flat_days"] = bool(fixed), None
        gold_at = {}
        for p, _ in pairs:
            g = M.at_or_before(gold_raw, month_end(p))
            if g:
                gold_at[p] = g[1]
        in_gold = [(p, w / gold_at[p]) for p, w in worth if p in gold_at]
        gv = view(in_gold, bands["gold"]) if len(in_gold) >= 4 and in_gold[-1][0] == last_p else None
        if gv:
            gv["px"] = sig(last_v * gold_at[last_p], 7)
        isos = [iso for iso, _ in wanted[ccy]]
        row = {"ccy": ccy, "name": name, "pair": "BIS WS_XRU M.%s.%s.E" % (area, code), "turned": False, "quote": sig(last_v), "per_usd": sig(last_v), "usd_per": sig(1.0 / last_v),
               "date": month_end(last_p), "history_from": month_end(pairs[0][0]), "countries": isos, "usd": usd, "gold": gv,
               "monthly": True, "period": last_p, "lag_months": lag, "source": "BIS"}
        out["rows"].append(row)
        out["docs"][ccy] = {
            "schema": "dollar-desk-currency.v1", "ccy": ccy, "name": name, "pair": row["pair"], "turned": False, "as_of": row["date"], "history_from": row["history_from"],
            "countries": [{"iso3": iso, "name": nm} for iso, nm in wanted[ccy]], "monthly_only": True,
            "unit": {"usd_per": "dollars for one unit", "oz_per": "ounces of gold for one unit, times a million"},
            "daily": {"d": [], "usd_per": [], "oz_per": []},
            "monthly": {"d": [month_end(p) for p, _ in worth], "usd_per": [sig(w) for _, w in worth], "oz_per": [None if p not in gold_at else sig(w / gold_at[p] * 1e6) for p, w in worth]}}
        drawn.append({"ccy": ccy, "name": name, "period": last_p, "lag_months": lag, "countries": isos, "fixed": bool(fixed)})
    out["block"] = {"bank": BANK_KEY, "bank_generated_at": bank.get("generated_at"), "bank_newest": bank.get("newest"), "drawn": drawn, "stale": stale,
                    "rule": "A currency with no daily quote in the warehouse is read from the BIS's month-ends (units for one dollar, end of the month): one, three, six and twelve months and the year to date, "
                            "month-end to month-end, each from its own last month, which the BIS may publish months late. No day, no week. The same bands rate it, without the 50-day average. "
                            "A last month-end older than %d months is too old to draw: the country stays blank and says so." % FRESH_MONTHS}
    return out
