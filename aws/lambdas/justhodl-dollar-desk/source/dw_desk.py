"""The Dollar desk's world: every currency against the dollar and against gold.

build(store, now) -> {"desk": the desk's document, "currencies": {code: that currency's own document}}

One row per currency (a country points at its currency: twenty-three countries share the euro's row).  Each row is
measured twice, on the same closes and the same windows:
  against the dollar   what one unit of the currency is worth in dollars
  against gold         what one unit of the currency is worth in gold (so the dollar has a row here too)
and each measurement is given a state by a rule that is printed with the document: pumping, rising, holding steady,
mixed, falling, dumping.

Nothing is estimated.  A currency with no quote in the bank is named and left blank; one whose last close is more than
five days behind the newest is left out and named.
Khalid 2026-11-29: "track how is every country worldwide doing against the dollar and gold which one is pumping, which
are dumping, which are holding steady, same for gold. this is should be under my dollar dxy icon and engine".
"""
from datetime import date
import math

import gm_math as M
import dw_monthly as Y
import dw_universe as U
import dw_warehouse as W

VERSION = "1.2.0"
SCHEMA = "dollar-desk.v1"
CURRENCY_SCHEMA = "dollar-desk-currency.v1"
STALE_DAYS = 5                 # a currency whose last close is further than this behind the newest close is left out
DAILY_DAYS = 1100              # the daily history kept in a currency's own document (three years)
FLAT_FIXED = 230               # unchanged on this many of the last 260 closes: an official or fixed quote
RANGE_FIXED = 1.0              # its whole range of the last year narrower than this (percent): fixed to the dollar
RECORD_YEARS = 5               # a record low or high is called only with at least this much history
RECORD_BAND = 0.5              # within this many percent of the extreme close
RECORD_RANGE = 3.0             # ... and only for a currency that moves: a one-year range at least this wide (a band's edge is not a record)
NOISY = 3                      # this many bad prints in a year make a quote noisy: a jump on its last close is held back until the next
UNUSABLE = 10                  # this many and it is not a market's quote at all: the currency is left out and named
STATES = ("PUMPING", "RISING", "STEADY", "MIXED", "FALLING", "DUMPING")
PLAIN = {"PUMPING": "Pumping", "RISING": "Rising", "STEADY": "Holding steady", "MIXED": "Mixed", "FALLING": "Falling", "DUMPING": "Dumping"}
# percent moves that make a state.  Gold swings about twice as far as a currency does, so its bands are twice as wide.
BANDS = {"usd": {"big_m": 2.0, "big_q": 4.0, "calm_m": 1.0, "calm_q": 2.0},
         "gold": {"big_m": 4.0, "big_q": 8.0, "calm_m": 2.0, "calm_q": 4.0}}


def _sig(v, digits=6):
    return None if v is None else float("%.*g" % (digits, v))


def pick(series_by_symbol, ccy):
    """A currency's worth in dollars as a series, from whichever of <CCY>USD and USD<CCY> carries more digits.

    A small currency quoted as dollars per unit is rounded to nothing (the dong prints 0.000039 for weeks); the same
    market quoted as units per dollar (25,825) moves every day.  The direction that prints at or above 1 is the one read."""
    direct, turned = series_by_symbol.get(ccy + "USD"), series_by_symbol.get("USD" + ccy)
    if direct and (not turned or direct[-1][1] >= 1.0 or turned[-1][1] < 1.0):
        return {"pair": ccy + "USD", "turned": False, "series": direct}
    if turned:
        return {"pair": "USD" + ccy, "turned": True, "series": [(d, 1.0 / v) for d, v in turned]}
    return None


def state_of(ch, last, ma50, bands):
    """(state, why) from the one-month and three-month moves.  Every condition is named in the why."""
    m, q = ch.get("1M"), ch.get("3M")
    if m is None or q is None:
        return None, "under three months of closes: not rated"
    said = "%+.1f%% over a month, %+.1f%% over three" % (m, q)
    if abs(m) < bands["calm_m"] and abs(q) < bands["calm_q"]:
        return "STEADY", "%s: inside %.0f%% and %.0f%%" % (said, bands["calm_m"], bands["calm_q"])
    if m > 0 and q > 0 and (m >= bands["big_m"] or q >= bands["big_q"]):
        if ma50 is None or last > ma50:
            return "PUMPING", "%s, above its 50-day average" % said
        return "RISING", "%s, but under its 50-day average" % said
    if m < 0 and q < 0 and (m <= -bands["big_m"] or q <= -bands["big_q"]):
        if ma50 is None or last < ma50:
            return "DUMPING", "%s, under its 50-day average" % said
        return "FALLING", "%s, but above its 50-day average" % said
    if m >= 0 and q >= 0:
        if m >= bands["big_m"] or q >= bands["big_q"]:
            return "RISING", "%s: the size of a pump, but not up over both" % said
        return "RISING", "%s: up, short of %.0f%% in a month or %.0f%% in three" % (said, bands["big_m"], bands["big_q"])
    if m <= 0 and q <= 0:
        if m <= -bands["big_m"] or q <= -bands["big_q"]:
            return "FALLING", "%s: the size of a dump, but not down over both" % said
        return "FALLING", "%s: down, short of %.0f%% in a month or %.0f%% in three" % (said, bands["big_m"], bands["big_q"])
    return "MIXED", "%s: the month and the quarter disagree" % said


def big_day(series, days=365):
    """[date, percent] of the largest one-day move in the last `days`."""
    if len(series) < 2:
        return None
    floor = date.fromisoformat(series[-1][0]).toordinal() - days
    best = None
    for (d0, v0), (d1, v1) in zip(series, series[1:]):
        if date.fromisoformat(d1).toordinal() < floor or not v0:
            continue
        move = (v1 / v0 - 1.0) * 100.0
        if best is None or abs(move) > abs(best[1]):
            best = [d1, round(move, 2)]
    return best


def record(series, width52=None):
    """'low' / 'high' when the last close stands within RECORD_BAND percent of the lowest / highest close the bank holds,
    with at least RECORD_YEARS of history and a one-year range of RECORD_RANGE percent or more; else None."""
    if len(series) < 2 or (width52 is not None and width52 < RECORD_RANGE):
        return None
    years = (date.fromisoformat(series[-1][0]).toordinal() - date.fromisoformat(series[0][0]).toordinal()) / 365.25
    if years < RECORD_YEARS:
        return None
    vals = [v for _, v in series]
    last, lo, hi = vals[-1], min(vals), max(vals)
    if last <= lo * (1.0 + RECORD_BAND / 100.0):
        return "low"
    if last >= hi * (1.0 - RECORD_BAND / 100.0):
        return "high"
    return None


def view(series, bands):
    """One measurement of one series (a currency in dollars, or in gold): moves, where it stands, its state."""
    m = M.measure(series)
    if not m:
        return None
    lo, hi, last = m["low52"], m["high52"], m["last"]
    sp, sp_from = M.spark(series)
    state, why = state_of(m["ch"], last, m["ma50"], bands)
    width = None if not lo or not hi else (hi / lo - 1.0) * 100.0
    return {"date": m["date"], "chg": M.rdict(m["ch"]), "anchors": {w: a[0] for w, a in m["anchors"].items()},
            "z1d": M.r(m["z1d"]), "z1w": M.r(m["z1w"]), "sigma": M.r(m["sigma"], 3),
            "pos52": None if not lo or not hi or hi == lo else round((last - lo) / (hi - lo) * 100.0, 1),
            "from_high": None if not hi else round((last / hi - 1.0) * 100.0, 2), "from_low": None if not lo else round((last / lo - 1.0) * 100.0, 2),
            "width52": M.r(width),
            "above50": None if m["ma50"] is None else last > m["ma50"], "above200": None if m["ma200"] is None else last > m["ma200"],
            "spark": sp, "spark_from": sp_from, "state": state, "why": why, "record": record(series, width), "big_day": big_day(series)}


def unchanged(series, bars=260):
    tail = [v for _, v in series[-(bars + 1):]]
    return sum(1 for a, b in zip(tail, tail[1:]) if a == b)


def rebuild_dxy(series_by_symbol):
    """The dollar index on the bank's own closes: ICE's formula, one value for every day all six pairs printed."""
    legs = [(sym, w, dict(series_by_symbol.get(sym) or [])) for sym, w in U.DXY["legs"]]
    if any(not s for _, _, s in legs):
        return [], [sym for sym, _, s in legs if not s]
    days = sorted(set.intersection(*[set(s) for _, _, s in legs]))
    out = []
    for d in days:
        v = U.DXY["scale"]
        for _, w, s in legs:
            v *= s[d] ** w
        out.append((d, v))
    return out, []


def month_ends(series):
    out = {}
    for d, v in series:
        out[d[:7]] = (d, v)
    return [out[k] for k in sorted(out)]


def gold_on(days, gold_rows, slack=M.SLACK_DAYS):
    """{day: gold's close on or before it} for the days given (oldest first); a day more than `slack` after gold's last close before it has none."""
    out, i, n = {}, 0, len(gold_rows)
    if not n:
        return out
    for d in days:
        while i + 1 < n and gold_rows[i + 1][0] <= d:
            i += 1
        at = gold_rows[i][0]
        if at <= d and (at == d or (date.fromisoformat(d) - date.fromisoformat(at)).days <= slack):
            out[d] = gold_rows[i][1]
    return out


def _days_behind(day, newest):
    return date.fromisoformat(newest).toordinal() - date.fromisoformat(day).toordinal()


def _median(values):
    v = sorted(values)
    if not v:
        return None
    n = len(v)
    return v[n // 2] if n % 2 else (v[n // 2 - 1] + v[n // 2]) / 2.0


def build(store, now, log=print):
    plain = W.load(store, U.pairs_wanted())
    gold_raw = plain.get(U.GOLD_SPOT) or []
    future = plain.get(U.GOLD_FUTURE) or []
    if len(gold_raw) < 300:
        raise RuntimeError("the gold series %s holds %d closes: the desk is not built" % (U.GOLD_SPOT, len(gold_raw)))
    uses = U.currencies()
    name_of = {iso: name for iso, name, _, _, _, _, _ in U.COUNTRIES}

    picked, left_out, spikes, held = {}, [], {}, {}
    for ccy in sorted(uses):
        if ccy == "USD":
            continue
        p = pick(plain, ccy)
        if not p or len(p["series"]) < 30:
            left_out.append({"ccy": ccy, "name": U.CURRENCY_NAME.get(ccy, ccy), "countries": uses[ccy], "why": "no pair against the dollar in the price bank"})
            continue
        quoted = plain[p["pair"]]
        p["flat_days"] = unchanged(quoted)
        p["series"], dropped = W.despike(p["series"])
        p["quote"] = quoted[-1][1]
        recent = [d for d in dropped if _days_behind(d, p["series"][-1][0]) <= 365]
        if len(recent) >= UNUSABLE:
            left_out.append({"ccy": ccy, "name": U.CURRENCY_NAME.get(ccy, ccy), "countries": uses[ccy],
                             "why": "its quote in the bank flipped between two levels %d times in the last year: not a usable series" % len(recent)})
            continue
        if recent:
            spikes[ccy] = recent
        if len(recent) >= NOISY and len(p["series"]) > 30:
            (d0, v0), (d1, v1) = p["series"][-2], p["series"][-1]
            jump = (v1 / v0 - 1.0) * 100.0
            if abs(jump) >= W.SPIKE:                        # a noisy quote's last jump has no next close to confirm it
                held[ccy] = [d1, round(jump, 2)]
                p["series"] = p["series"][:-1]
        picked[ccy] = p
    if not picked:
        raise RuntimeError("no currency pair could be read from the price bank")
    newest = max(p["series"][-1][0] for p in picked.values())
    for ccy in sorted(picked):
        behind = _days_behind(picked[ccy]["series"][-1][0], newest)
        if behind > STALE_DAYS:
            left_out.append({"ccy": ccy, "name": U.CURRENCY_NAME.get(ccy, ccy), "countries": uses[ccy],
                             "why": "its last close in the bank is %s, %d days behind the newest (%s)" % (picked[ccy]["series"][-1][0], behind, newest)})
            del picked[ccy]

    rows, own_docs = [], {}

    def gold_series(series):
        return W.in_gold(series, gold_raw)

    def currency_doc(ccy, name, pair, turned, series, extra=None, is_dollar=False):
        floor = date.fromordinal(date.fromisoformat(series[-1][0]).toordinal() - DAILY_DAYS).isoformat()
        daily = [(d, v) for d, v in series if d >= floor]
        monthly = month_ends(series)
        # a currency's worth in gold on its own days: its close over gold's close on or before that day (no holes in the line)
        at = gold_on([d for d, _ in series], gold_raw)
        g = {d: (1.0 if is_dollar else v) / at[d] for d, v in series if d in at}
        out = {"schema": CURRENCY_SCHEMA, "version": VERSION, "ccy": ccy, "name": name, "pair": pair, "turned": turned, "as_of": series[-1][0],
               "history_from": series[0][0], "countries": [{"iso3": iso, "name": name_of[iso]} for iso in uses.get(ccy, [])],
               "unit": {"usd_per": "dollars for one unit", "oz_per": "ounces of gold for one unit, times a million"},
               "daily": {"d": [d for d, _ in daily], "usd_per": [_sig(v) for _, v in daily], "oz_per": [None if d not in g else _sig(g[d] * 1e6) for d, _ in daily]},
               "monthly": {"d": [d for d, _ in monthly], "usd_per": [_sig(v) for _, v in monthly], "oz_per": [None if d not in g else _sig(g[d] * 1e6) for d, _ in monthly]}}
        if extra:
            out.update(extra)
        return out

    # ------------------------------------------------------------------------------------------- every currency
    for ccy in sorted(picked):
        p = picked[ccy]
        series = p["series"]
        usd = view(series, BANDS["usd"])
        gseries = gold_series(series)
        gv = view(gseries, BANDS["gold"]) if len(gseries) >= 30 else None
        if not usd:
            left_out.append({"ccy": ccy, "name": U.CURRENCY_NAME.get(ccy, ccy), "countries": uses[ccy], "why": "under two closes"})
            continue
        fixed = None
        if p["flat_days"] >= FLAT_FIXED:
            fixed = "an official or fixed quote: unchanged on %d of the last 260 closes" % p["flat_days"]
        elif usd["width52"] is not None and usd["width52"] < RANGE_FIXED:
            fixed = "held to the dollar: its whole range of the last year is %.2f%%" % usd["width52"]
        if fixed:
            usd["state"], usd["why"] = "STEADY", fixed
        usd["fixed"], usd["flat_days"] = bool(fixed), p["flat_days"]
        last = series[-1][1]
        row = {"ccy": ccy, "name": U.CURRENCY_NAME.get(ccy, ccy), "pair": p["pair"], "turned": p["turned"], "quote": _sig(p["quote"]),
               "per_usd": _sig(1.0 / last), "usd_per": _sig(last), "date": series[-1][0], "history_from": series[0][0],
               "countries": list(uses[ccy]), "usd": usd, "gold": gv}
        if gv:
            gv["px"] = _sig(1.0 / gseries[-1][1], 7)
        if ccy in U.QUOTED_AS:
            row["quoted_as"] = U.QUOTED_AS[ccy]
        if ccy in spikes:
            row["bad_prints_dropped"] = spikes[ccy]
        if ccy in held:
            row["held_back"] = held[ccy]
        rows.append(row)
        own_docs[ccy] = currency_doc(ccy, row["name"], p["pair"], p["turned"], series)

    # ---------------------------------------------------------------------------------------------- the dollar itself
    dxy, lacking = rebuild_dxy(plain)
    usd_gold = [(d, 1.0 / v) for d, v in gold_raw]
    dollar = {"note": "the dollar index rebuilt on the bank's own closes: ICE's formula on EURUSD, USDJPY, GBPUSD, USDCAD, USDSEK, USDCHF"}
    usd_row = {"ccy": "USD", "name": U.CURRENCY_NAME["USD"], "pair": "DXY", "turned": False, "quote": None, "per_usd": 1.0, "usd_per": 1.0,
               "date": newest, "history_from": dxy[0][0] if dxy else None, "countries": list(uses["USD"]), "usd": None, "gold": None, "is_dollar": True}
    if dxy and _days_behind(dxy[-1][0], newest) <= STALE_DAYS:
        dv = view(dxy, BANDS["usd"])
        dv["fixed"], dv["flat_days"], dv["index"] = False, 0, _sig(dxy[-1][1], 6)
        usd_row["usd"], usd_row["quote"], usd_row["date"] = dv, _sig(dxy[-1][1], 6), dxy[-1][0]
        dollar["dxy"] = {"last": _sig(dxy[-1][1], 6), "date": dxy[-1][0], "chg": dv["chg"], "state": dv["state"], "why": dv["why"], "spark": dv["spark"], "spark_from": dv["spark_from"],
                         "pos52": dv["pos52"], "legs": {sym: _sig(plain[sym][-1][1]) for sym, _ in U.DXY["legs"]}}
    else:
        dollar["dxy"] = None
        dollar["dxy_missing"] = "not rebuilt: %s" % (", ".join(lacking) if lacking else "its last day is behind the newest close")
    ug = view(usd_gold, BANDS["gold"])
    ug["px"] = _sig(gold_raw[-1][1], 7)
    usd_row["gold"] = ug
    rows.append(usd_row)
    own_docs["USD"] = currency_doc("USD", U.CURRENCY_NAME["USD"], "DXY", False, dxy or [(d, 1.0) for d, _ in gold_raw],
                                   {"unit": {"usd_per": "the dollar index rebuilt from six pairs", "oz_per": "ounces of gold for one dollar, times a million"}}, is_dollar=True)
    # ------------------------------------------------------- the currencies no price bank quotes: the BIS's month-ends
    try:
        monthly = Y.build(store, now, gold_raw, BANDS, _sig)
    except Exception as exc:                                # noqa: BLE001 - the monthly part can fail whole: those countries stay blank
        monthly = {"rows": [], "docs": {}, "blank": {}, "block": None, "failed": type(exc).__name__}
    for row in monthly["rows"]:
        rows.append(row)
        own_docs[row["ccy"]] = dict(monthly["docs"][row["ccy"]], version=VERSION)
    rows.sort(key=lambda x: x["ccy"])
    by = {x["ccy"]: x for x in rows}

    # ---------------------------------------------------------------------------------------------------- gold itself
    gm = view(gold_raw, BANDS["gold"])
    gold_block = {"spot": {"sym": U.GOLD_SPOT, "last": _sig(gold_raw[-1][1], 7), "date": gold_raw[-1][0], "chg": gm["chg"], "sigma": gm["sigma"], "z1d": gm["z1d"], "pos52": gm["pos52"],
                           "from_high": gm["from_high"], "spark": gm["spark"], "spark_from": gm["spark_from"], "state": gm["state"], "why": gm["why"], "big_day": gm["big_day"]},
                  "future": None,
                  "note": "gold is the spot price in dollars an ounce (XAUUSD), taken on the same clock as the currencies; the COMEX future (GCUSD) closes on "
                          "another clock and is printed beside it"}
    if len(future) > 30:
        fm = M.measure(future)
        gold_block["future"] = {"sym": U.GOLD_FUTURE, "last": _sig(future[-1][1], 7), "date": future[-1][0], "chg": M.rdict(fm["ch"])}

    # ---------------------------------------------------------------------------------- the countries, the lists
    countries, n_quoted = [], 0
    for iso, name, ccy, how, region, note, dot in U.COUNTRIES:
        c = {"iso3": iso, "name": name, "ccy": ccy, "ccy_name": U.CURRENCY_NAME.get(ccy, ccy), "how": how, "region": region}
        if note:
            c["note"] = note
        if dot:
            c["dot"] = [dot[0], dot[1]]
        if how == "none" and ccy in by:
            c["monthly"] = True                             # drawn from the BIS's month-ends, at its own last month
            n_quoted += 1
        elif how == "none":
            c["why_blank"] = monthly["blank"].get(ccy) or "the %s has no quote in any bank the warehouse holds" % U.CURRENCY_NAME.get(ccy, ccy).lower()
        elif ccy not in by:
            c["why_blank"] = next((x["why"] for x in left_out if x["ccy"] == ccy), "its currency is not on the desk this run")
        else:
            n_quoted += 1
        countries.append(c)

    lists, counts_states, breadth = {}, {}, {}
    for layer in ("usd", "gold"):
        have = [x for x in rows if x.get(layer) and not (layer == "usd" and x.get("is_dollar"))]
        groups = {}
        for x in have:
            groups.setdefault(x[layer]["state"] or "NOT_RATED", []).append(x)
        lists[layer] = {st.lower(): [x["ccy"] for x in sorted(groups.get(st, []), key=lambda x: -(x[layer]["chg"].get("1M") or 0.0) if st in ("PUMPING", "RISING", "STEADY", "MIXED") else (x[layer]["chg"].get("1M") or 0.0))]
                        for st in STATES}
        counts_states[layer] = {"currencies": {st.lower(): len(groups.get(st, [])) for st in STATES},
                                "countries": {st.lower(): sum(len(x["countries"]) for x in groups.get(st, [])) for st in STATES}}
        breadth[layer] = {}
        for w in M.WINDOWS:
            moves = [x[layer]["chg"][w] for x in have if w in x[layer]["chg"]]
            breadth[layer][w] = {"up": sum(1 for v in moves if v > 0.05), "down": sum(1 for v in moves if v < -0.05), "flat": sum(1 for v in moves if abs(v) <= 0.05), "n": len(moves), "median": M.r(_median(moves))}
    dollar["against_all"] = {w: (None if breadth["usd"][w]["median"] is None else round(-breadth["usd"][w]["median"], 2)) for w in M.WINDOWS}

    notes = []
    if spikes:
        notes.append("Bad prints left out over the last year (a jump of %.0f%% or more that the next close took back): %s. Each currency's sheet gives the days." % (
            W.SPIKE, ", ".join("%s %d" % (c, len(d)) for c, d in sorted(spikes.items(), key=lambda x: (-len(x[1]), x[0])))))
    if held:
        notes.append("A jump on the last close, held back until the next close confirms it (a quote with %d or more bad prints this year): %s." % (
            NOISY, ", ".join("%s %+.1f%% on %s" % (c, v[1], v[0]) for c, v in sorted(held.items()))))
    fixed_list = sorted(x["ccy"] for x in rows if x.get("usd") and x["usd"].get("fixed"))
    if fixed_list:
        notes.append("Fixed to the dollar or an official quote, read as holding steady: %s." % ", ".join(fixed_list))
    records = sorted((x["ccy"], x["usd"]["record"]) for x in rows if x.get("usd") and x["usd"].get("record") and not x["usd"].get("fixed") and not x.get("is_dollar"))
    if records:
        notes.append("At a record against the dollar in the bank's history: %s." % ", ".join("%s (%s)" % r for r in records))
    if monthly["rows"]:
        notes.append("Drawn from the BIS's month-ends, each at its own last month (no day, no week): %s." % ", ".join("%s (%s)" % (x["ccy"], Y.said(x["period"])) for x in monthly["rows"]))
    if monthly.get("failed"):
        notes.append("The BIS's monthly prints could not be read this run (%s): the countries without a daily quote stay blank." % monthly["failed"])
    blank = [c for c in countries if c.get("why_blank")]

    desk = {
        "schema": SCHEMA, "version": VERSION, "generated_at": now.replace(microsecond=0).isoformat(),
        "as_of": {"currencies": newest, "gold": gold_raw[-1][0]},
        "windows": list(M.WINDOWS), "states": [{"key": s, "name": PLAIN[s]} for s in STATES], "bands": BANDS, "regions": U.REGIONS,
        "dollar": dollar, "gold": gold_block, "currencies": rows, "countries": countries, "lists": lists, "breadth": breadth,
        "monthly": monthly["block"],
        "counts": {"countries": len(countries), "countries_with_a_quote": n_quoted, "countries_blank": len(blank), "currencies": len(rows),
                   "countries_monthly": sum(len(x["countries"]) for x in monthly["rows"]), "currencies_monthly": len(monthly["rows"]),
                   "by_how": {h: sum(1 for c in countries if c["how"] == h) for h in U.HOW}, "states": counts_states},
        "left_out": left_out,
        "blank": [{"iso3": c["iso3"], "name": c["name"], "ccy": c["ccy"], "why": c["why_blank"]} for c in blank],
        "notes": notes,
        "rules": {
            "measure": "Against the dollar = what one unit of the currency is worth in dollars. Against gold = what one unit is worth in gold. A plus is the currency gaining.",
            "windows": "Each window runs from the close on or before the same calendar day a week, a month, three, six or twelve months back (or last year's final close) to the last close; "
                       "an anchor more than ten days before the day asked for is not used.",
            "sessions": "Monday to Friday closes. The bank's Sunday-evening and Saturday stubs are not sessions.",
            "pumping": "Pumping = up over one month and over three, by %(big_m).0f%% in the month or %(big_q).0f%% in the three, and above its 50-day average. Dumping is the mirror." % BANDS["usd"],
            "steady": "Holding steady = inside %(calm_m).0f%% over a month and %(calm_q).0f%% over three; also any currency fixed to the dollar or carried at an official quote." % BANDS["usd"],
            "between": "In between: rising or falling (the right direction, short of the size, or on the wrong side of its 50-day average) and mixed (the month and the quarter disagree).",
            "gold_bands": "Against gold the same rule with bands twice as wide (%(big_m).0f%% / %(big_q).0f%%, steady inside %(calm_m).0f%% / %(calm_q).0f%%): gold swings about twice as far as a currency does." % BANDS["gold"],
            "fixed": "Fixed = unchanged on %d or more of the last 260 closes, or a whole one-year range under %.0f%%." % (FLAT_FIXED, RANGE_FIXED),
            "bad_prints": "A close that jumps %.0f%% or more and is taken back by the next close is a bad print and is left out. The last close has no next one: it is kept, "
                          "unless the quote has had %d or more bad prints this year and jumps again, when it is held back until the next close. A quote with %d or more in a year "
                          "is not used at all." % (W.SPIKE, NOISY, UNUSABLE),
            "gold_days": "A move against gold is measured on gold's own days with the currency's close on or before each, so it equals the move against the dollar carried by the dollar's own move against gold.",
            "dollar": "The United States is drawn by the dollar index rebuilt on the bank's closes (ICE's six-pair formula); against gold it is the dollar itself.",
            "shared": "Euro members, the CFA and CFP franc unions, countries that use another's currency and the two fixed at par are drawn by that currency, and say so.",
            "blank": "A currency with no quote in the warehouse is named and left blank; one more than %d days behind the newest close is left out and named." % STALE_DAYS,
            "monthly": (monthly["block"] or {}).get("rule"),
        },
        "sources": [
            {"what": "Currency pairs against the dollar, daily closes", "key": W.FMP_ROOT + "<CCY>USD.json.gz, USD<CCY>.json.gz", "engine": "justhodl-fmp-bank"},
            {"what": "Gold, spot, dollars an ounce", "key": W.FMP_ROOT + U.GOLD_SPOT + ".json.gz", "engine": "justhodl-fmp-bank"},
            {"what": "Gold, the COMEX future (printed beside the spot)", "key": W.FMP_ROOT + U.GOLD_FUTURE + ".json.gz", "engine": "justhodl-fmp-bank"},
            {"what": "Currencies without a daily quote: the BIS's month-ends against the dollar", "key": Y.BANK_KEY, "engine": "justhodl-bis-xru"},
        ],
        "reads": store.reads,
    }
    log("dollar desk: %d currencies for %d of %d countries, newest close %s, gold %s on %s; left out %d; blank %d" % (
        len(rows), n_quoted, len(countries), newest, gold_block["spot"]["last"], gold_raw[-1][0], len(left_out), len(blank)))
    return {"desk": desk, "currencies": own_docs}
