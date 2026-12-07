"""rents_housing - the rents and housing reading, from series the system already holds and the BLS research workbook.

Everything here is arithmetic on figures as their publishers give them: a change on the year, a three- or six-month
pace at an annual rate, a share, where a figure stands in its own history. No score, no forecast, no advice.

Rent in the price index (rent of primary residence, owners' equivalent rent, shelter) is the Bureau of Labor
Statistics'; the for-sale market (homes listed, new listings, pending, price cuts, days on the market, asking price) is
Realtor.com's; home values are Zillow's index, the Federal Housing Finance Agency's and S&P Cotality Case-Shiller's;
vacancy is the Census Bureau's; the mortgage rate is Freddie Mac's. The reading names each beside its figures.

The bureau published no price index for October 2025 (the lapse in appropriations). A change measured FROM that month
stands on the geometric mean of the months either side of it, and every such figure is marked `bridged`.
"""
from datetime import date
import math

VERSION = "1.0.0"
SCHEMA = "rents-housing.v1"
FIRST_MONTH = "2000-01"
STEADY_PP = 0.2                 # three months' average against the three before, in points of growth
STALE = {"M": 4, "Q": 9, "W": 1}        # months behind today before a series is called stale

SERIES = {
    # key: (id in the system's series store, how often, publisher, fewest observations a real answer has)
    "rent": ("CUSR0000SEHA", "M", "bls", 240),
    "oer": ("CUSR0000SEHC", "M", "bls", 240),
    "shelter": ("CUSR0000SAH1", "M", "bls", 240),
    "all_items": ("CPIAUCSL", "M", "bls", 240),
    "less_shelter": ("CUSR0000SA0L2", "M", "bls", 240),
    "rental_vacancy": ("RRVRUSQ156N", "Q", "census", 100),
    "homeowner_vacancy": ("RHVRUSQ156N", "Q", "census", 100),
    "zillow": ("USAUCSFRCONDOSMSAMID", "M", "zillow", 120),
    "fhfa": ("HPIPONM226S", "M", "fhfa", 120),
    "case_shiller": ("CSUSHPISA", "M", "case_shiller", 120),
    "active": ("ACTLISCOUUS", "M", "realtor", 60),
    "new": ("NEWLISCOUUS", "M", "realtor", 60),
    "pending": ("PENLISCOUUS", "M", "realtor", 60),
    "price_reduced": ("PRIREDCOUUS", "M", "realtor", 60),
    "days": ("MEDDAYONMARUS", "M", "realtor", 60),
    "list_price": ("MEDLISPRIUS", "M", "realtor", 60),
    "mortgage": ("MORTGAGE30US", "W", "freddie", 1000),
    "months_supply": ("MSACSR", "M", "census", 240),
}
REQUIRED = ("rent", "oer", "shelter")
PUBLISHERS = {
    "bls": {"name": "U.S. Bureau of Labor Statistics", "what": "Consumer Price Index: rent of primary residence, owners' equivalent rent, shelter, all items",
            "credit": "U.S. Bureau of Labor Statistics", "link": "https://www.bls.gov/cpi/"},
    "bls_research": {"name": "U.S. Bureau of Labor Statistics, research series", "what": "new-tenant rent (R-CPI-NTR) and all-tenant regressed rent (R-CPI-ATR), quarterly",
                     "credit": "U.S. Bureau of Labor Statistics", "link": "https://www.bls.gov/cpi/research-series/r-cpi-ntr.htm"},
    "census": {"name": "U.S. Census Bureau", "what": "rental and homeowner vacancy rates (Housing Vacancy Survey); months' supply of new homes",
               "credit": "U.S. Census Bureau", "link": "https://www.census.gov/housing/hvs/index.html"},
    "realtor": {"name": "Realtor.com Economic Research", "what": "homes for sale, new listings, pending listings, price cuts, days on the market, asking price",
                "credit": "Realtor.com® Economic Research", "link": "https://www.realtor.com/research/data/"},
    "zillow": {"name": "Zillow", "what": "Zillow Home Value Index, all homes, United States", "credit": "Zillow", "link": "https://www.zillow.com/research/data/"},
    "fhfa": {"name": "Federal Housing Finance Agency", "what": "House Price Index, purchase only, seasonally adjusted", "credit": "Federal Housing Finance Agency",
             "link": "https://www.fhfa.gov/data/hpi"},
    "case_shiller": {"name": "S&P Cotality Case-Shiller", "what": "U.S. National Home Price Index, seasonally adjusted", "credit": "S&P Dow Jones Indices LLC",
                     "link": "https://www.spglobal.com/spdji/en/index-family/indicators/sp-cotality-case-shiller/"},
    "freddie": {"name": "Freddie Mac", "what": "30-year fixed mortgage rate, weekly (Primary Mortgage Market Survey)", "credit": "Freddie Mac", "link": "https://www.freddiemac.com/pmms"},
}
VIA = "read from the system's own series store, which holds them as FRED (Federal Reserve Bank of St. Louis) serves them"


def plain(v):
    return v if isinstance(v, (int, float)) and not isinstance(v, bool) and v == v and abs(v) != float("inf") else None


def month_add(month, n):
    y, m = int(month[:4]), int(month[5:7])
    k = y * 12 + m - 1 + n
    return "%04d-%02d" % (k // 12, k % 12 + 1)


def months_between(a, b):
    """Whole months from month a to month b (b later is positive)."""
    return (int(b[:4]) - int(a[:4])) * 12 + int(b[5:7]) - int(a[5:7])


def quarter_of(month):
    return "%sQ%d" % (month[:4], (int(month[5:7]) - 1) // 3 + 1)


def quarter_add(quarter, n):
    k = int(quarter[:4]) * 4 + int(quarter[5]) - 1 + n
    return "%04dQ%d" % (k // 4, k % 4 + 1)


def quarter_end_month(quarter):
    return "%s-%02d" % (quarter[:4], int(quarter[5]) * 3)


def monthly(rows, average=False):
    """{"YYYY-MM": value} from [[date, value], ...]; the month's last observation, or its average (weekly series)."""
    held = {}
    for d, v in rows or []:
        v = plain(v)
        if v is None or len(str(d)) < 7:
            continue
        held.setdefault(str(d)[:7], []).append(v)
    return {m: (sum(vs) / len(vs) if average else vs[-1]) for m, vs in held.items()}


def bridge(series):
    """A one-month hole between two published months, filled with their geometric mean. Returns (series, [bridged])."""
    out, bridged = dict(series), []
    if not out:
        return out, bridged
    m, last = min(out), max(out)
    while m < last:
        nxt = month_add(m, 1)
        if m in out and nxt not in out and month_add(m, 2) in out and out[m] > 0 and out[month_add(m, 2)] > 0:
            out[nxt] = math.sqrt(out[m] * out[month_add(m, 2)])
            bridged.append(nxt)
        m = nxt
    return out, bridged


def pct(now, then, digits=2):
    if plain(now) is None or plain(then) is None or then <= 0:
        return None
    return round((now / then - 1) * 100, digits)


def yoy(series, month, back=12):
    return pct(series.get(month), series.get(month_add(month, -back)))


def pace(series, month, n):
    """The change over n months at an annual rate, percent."""
    now, then = series.get(month), series.get(month_add(month, -n))
    if plain(now) is None or plain(then) is None or then <= 0 or now <= 0:
        return None
    return round(((now / then) ** (12.0 / n) - 1) * 100, 2)


def word(growth, month):
    """quickening / steady / slowing: the last three months' average growth against the three before."""
    late = [growth.get(month_add(month, -i)) for i in range(3)]
    early = [growth.get(month_add(month, -i)) for i in range(3, 6)]
    if any(v is None for v in late + early):
        return None
    gap = sum(late) / 3 - sum(early) / 3
    return "quickening" if gap > STEADY_PP else "slowing" if gap < -STEADY_PP else "steady"


def standing(values, value):
    """Where a value stands among its own history, 0-100: the share of that history at or below it."""
    held = [v for v in values if v is not None]
    if value is None or len(held) < 24:
        return None
    return round(100.0 * sum(1 for v in held if v <= value) / len(held), 1)


def same_month_rank(series, month):
    """Among the same calendar month of every year held: (rank with 1 the highest, how many years)."""
    peers = sorted((v for m, v in series.items() if m[5:7] == month[5:7] and v is not None), reverse=True)
    if series.get(month) is None or len(peers) < 3:
        return None, len(peers)
    return peers.index(series[month]) + 1, len(peers)


def index_block(series, bridged, today_month, since=FIRST_MONTH):
    """One price or value index: its newest month, growth on the year now and before, the short paces, the trend."""
    if not series:
        return None
    month = max(series)
    growth = {m: yoy(series, m) for m in series if m >= month_add(since, -6)}
    growth = {m: v for m, v in growth.items() if v is not None}
    year, three = yoy(series, month), pace(series, month, 3)
    stands_on = [m for m in (month_add(month, -12), month_add(month, -3), month_add(month, -6)) if m in bridged]
    return {"month": month, "months_behind": months_between(month, today_month), "level": round(series[month], 3),
            "yoy_pct": year, "yoy_pct_3m_ago": growth.get(month_add(month, -3)), "yoy_pct_12m_ago": growth.get(month_add(month, -12)),
            "pace_3m_pct": three, "pace_6m_pct": pace(series, month, 6),
            "pace_less_year_pp": None if year is None or three is None else round(three - year, 2),
            "trend": word(growth, month), "standing_pct": standing([v for m, v in growth.items() if m >= since], year),
            "standing_since": max(since, min(growth)) if growth else None, "bridged": bool(stands_on), "bridged_months": stands_on}


def count_block(series, today_month):
    if not series:
        return None
    month = max(series)
    rank, years = same_month_rank(series, month)
    return {"month": month, "months_behind": months_between(month, today_month), "count": int(round(series[month])),
            "yoy_pct": yoy(series, month), "yoy_pct_3m_ago": yoy(series, month_add(month, -3)),
            "yoy_pct_12m_ago": yoy(series, month_add(month, -12)), "rank_among_same_months": rank, "same_months": years}


def research_block(rows, today_month):
    if not rows:
        return None
    last = rows[-1]
    behind = months_between(quarter_end_month(last["quarter"]), today_month)
    out = {k: last.get(k) for k in ("quarter", "index", "yoy_pct", "change_published", "low", "high")}
    by = {r["quarter"]: r for r in rows}
    ago = by.get(quarter_add(last["quarter"], -4)) or {}
    out.update(yoy_pct_4q_ago=ago.get("yoy_pct"), months_behind=behind, quarters_held=len(rows), first_quarter=rows[0]["quarter"])
    return out


def build(series, research, today, stamp, problems=None, research_note=None):
    """The reading. `series` = {key: [[date, value], ...]} for the keys of SERIES that could be read; `research` =
    {"new_tenant": [...], "all_tenant": [...]} from rent_workbook.parse, or None."""
    problems = list(problems or [])
    today_month = today.strftime("%Y-%m") if isinstance(today, date) else str(today)[:7]
    doc = {"schema": SCHEMA, "engine": "justhodl-rents-housing", "version": VERSION, "generated_at": stamp, "ok": False}
    missing = [k for k in REQUIRED if not series.get(k)]
    if missing:
        doc.update(why="the price index's rent series could not be read: %s" % ", ".join(missing), problems=problems)
        return doc
    held, bridged = {}, {}
    for key, (sid, freq, _publisher, _fewest) in SERIES.items():
        rows = series.get(key)
        if not rows:
            continue
        m = monthly(rows, average=(freq == "W"))
        if key in ("rent", "oer", "shelter", "all_items", "less_shelter"):
            m, bridged[key] = bridge(m)
        held[key] = m

    cpi = {key: index_block(held[key], bridged.get(key, []), today_month, since="1984-01") for key in ("rent", "oer", "shelter") if key in held}
    month = cpi["rent"]["month"]
    for key in ("all_items", "less_shelter"):
        if key in held:
            at = max(held[key])
            cpi[key] = {"month": at, "yoy_pct": yoy(held[key], at), "pace_3m_pct": pace(held[key], at, 3), "bridged": month_add(at, -12) in bridged.get(key, [])}
    gap = None
    if cpi.get("all_items") and cpi["all_items"]["month"] == cpi["shelter"]["month"] and cpi["all_items"]["yoy_pct"] is not None and cpi["shelter"]["yoy_pct"] is not None:
        gap = round(cpi["shelter"]["yoy_pct"] - cpi["all_items"]["yoy_pct"], 2)

    new_tenant = research_block((research or {}).get("new_tenant"), today_month)
    all_tenant = research_block((research or {}).get("all_tenant"), today_month)
    studies = None
    if new_tenant and all_tenant:
        same = new_tenant["quarter"] == all_tenant["quarter"] and new_tenant["yoy_pct"] is not None and all_tenant["yoy_pct"] is not None
        studies = {"new_tenant": new_tenant, "all_tenant": all_tenant, "quarter": new_tenant["quarter"],
                   "new_less_all_pp": round(new_tenant["yoy_pct"] - all_tenant["yoy_pct"], 2) if same else None,
                   "months_behind": new_tenant["months_behind"], "stale": new_tenant["months_behind"] > STALE["Q"],
                   "note": research_note or "Research series of the bureau, quarterly. Its 4-quarter change is printed as a log change with a 95% interval (low, high); yoy_pct is the plain percent change of the same index."}

    vacancy = None
    if "rental_vacancy" in held:
        rv = {quarter_of(m): v for m, v in held["rental_vacancy"].items()}
        hv = {quarter_of(m): v for m, v in (held.get("homeowner_vacancy") or {}).items()}
        q = max(rv)
        vacancy = {"quarter": q, "months_behind": months_between(quarter_end_month(q), today_month), "rental_pct": rv[q], "rental_pct_year_ago": rv.get(quarter_add(q, -4)),
                   "change_pp": None if rv.get(quarter_add(q, -4)) is None else round(rv[q] - rv[quarter_add(q, -4)], 2),
                   "standing_pct": standing([v for k, v in rv.items() if k >= "2000Q1"], rv[q]), "standing_since": "2000Q1", "homeowner_pct": hv.get(q)}

    values = {key: index_block(held[key], [], today_month) for key in ("zillow", "fhfa", "case_shiller") if key in held}
    listings = {key: count_block(held[key], today_month) for key in ("active", "new", "pending") if key in held}
    if "price_reduced" in held and "active" in held:
        share = {m: round(100.0 * v / held["active"][m], 2) for m, v in held["price_reduced"].items() if held["active"].get(m)}
        if share:
            at = max(share)
            rank, years = same_month_rank(share, at)
            listings["price_cuts"] = {"month": at, "months_behind": months_between(at, today_month), "count": int(round(held["price_reduced"][at])), "share_pct": share[at],
                                      "share_pct_year_ago": share.get(month_add(at, -12)), "change_pp": None if share.get(month_add(at, -12)) is None else round(share[at] - share[month_add(at, -12)], 2),
                                      "rank_among_same_months": rank, "same_months": years}
    else:
        share = {}
    if "days" in held:
        at = max(held["days"])
        rank, years = same_month_rank(held["days"], at)
        before = held["days"].get(month_add(at, -12))
        listings["days_on_market"] = {"month": at, "months_behind": months_between(at, today_month), "days": held["days"][at], "days_year_ago": before,
                                      "change_days": None if before is None else round(held["days"][at] - before, 1), "rank_among_same_months": rank, "same_months": years}
    if "list_price" in held:
        at = max(held["list_price"])
        listings["asking_price"] = {"month": at, "months_behind": months_between(at, today_month), "usd": int(round(held["list_price"][at])), "yoy_pct": yoy(held["list_price"], at),
                                    "yoy_pct_12m_ago": yoy(held["list_price"], month_add(at, -12))}

    mortgage = None
    rows = [(str(d)[:10], plain(v)) for d, v in (series.get("mortgage") or []) if plain(v) is not None]
    if rows:
        day, rate = rows[-1]

        def back(n):
            return rows[-1 - n][1] if len(rows) > n else None
        try:
            age = (today - date.fromisoformat(day)).days if isinstance(today, date) else None
        except ValueError:
            age = None
        mortgage = {"week": day, "days_old": age, "pct": rate, "pct_13w_ago": back(13), "pct_52w_ago": back(52), "change_52w_pp": None if back(52) is None else round(rate - back(52), 2),
                    "standing_pct": standing([v for d, v in rows if d >= FIRST_MONTH], rate), "standing_since": FIRST_MONTH}
    supply = None
    if "months_supply" in held:
        at = max(held["months_supply"])
        supply = {"month": at, "months": held["months_supply"][at], "months_year_ago": held["months_supply"].get(month_add(at, -12)),
                  "standing_pct": standing([v for m, v in held["months_supply"].items() if m >= FIRST_MONTH], held["months_supply"][at]), "standing_since": FIRST_MONTH}

    # month by month, from 2000: the figures the page draws
    newest = max(max(m) for m in held.values())          # the weekly mortgage rate carries the rows on to the current month
    history, m = [], FIRST_MONTH
    growth = {key: {k: yoy(held[key], k) for k in held[key] if k >= month_add(FIRST_MONTH, -1)} for key in ("rent", "oer", "shelter", "all_items", "zillow", "fhfa", "case_shiller", "active", "new", "pending", "list_price") if key in held}
    while m <= newest:
        row = {"m": m}
        for name, key in (("rent", "rent"), ("oer", "oer"), ("shelter", "shelter"), ("cpi", "all_items"), ("zillow", "zillow"), ("fhfa", "fhfa"), ("cs", "case_shiller"),
                          ("active", "active"), ("new", "new"), ("pending", "pending"), ("ask", "list_price")):
            v = (growth.get(key) or {}).get(m)
            if v is not None:
                row[name] = v
        if "rent" in held and pace(held["rent"], m, 3) is not None:
            row["rent3"] = pace(held["rent"], m, 3)
        if "oer" in held and pace(held["oer"], m, 3) is not None:
            row["oer3"] = pace(held["oer"], m, 3)
        if share.get(m) is not None:
            row["cuts"] = share[m]
        for name, key, digits in (("dom", "days", 0), ("mort", "mortgage", 2), ("supply", "months_supply", 1)):
            v = (held.get(key) or {}).get(m)
            if v is not None:
                row[name] = round(v, digits) if digits else int(round(v))
        if any(mm in bridged.get("rent", []) for mm in (m, month_add(m, -12), month_add(m, -3))):
            row["b"] = 1
        if len(row) > 1:
            history.append(row)
        m = month_add(m, 1)
    quarters = []
    by_new = {r["quarter"]: r for r in (research or {}).get("new_tenant") or []}
    by_all = {r["quarter"]: r for r in (research or {}).get("all_tenant") or []}
    rv = {quarter_of(k): v for k, v in (held.get("rental_vacancy") or {}).items()}
    for q in sorted(set(by_new) | set(by_all) | {k for k in rv if k >= "2000Q1"}):
        if q < "2000Q1":
            continue
        row = {"q": q}
        if by_new.get(q) and by_new[q].get("yoy_pct") is not None:
            row.update(ntr=by_new[q]["yoy_pct"], ntr_lo=by_new[q].get("low"), ntr_hi=by_new[q].get("high"))
        if by_all.get(q) and by_all[q].get("yoy_pct") is not None:
            row["atr"] = by_all[q]["yoy_pct"]
        if rv.get(q) is not None:
            row["vac"] = rv[q]
        if "rent" in held and yoy(held["rent"], quarter_end_month(q)) is not None:
            row["rent"] = yoy(held["rent"], quarter_end_month(q))
        if len(row) > 1:
            quarters.append(row)

    used = {}
    for key, (sid, freq, publisher, _fewest) in SERIES.items():
        if key in held:
            used.setdefault(publisher, []).append(sid)
    sources = [dict(PUBLISHERS[p], key=p, series=used[p], via=VIA) for p in PUBLISHERS if p in used]
    if studies:
        sources.insert(1, dict(PUBLISHERS["bls_research"], key="bls_research", series=["R-CPI-NTR", "R-CPI-ATR"], via="the bureau's own workbook, asked once a day"))
    stale = [key for key, (sid, freq, _p, _f) in SERIES.items() if key in held and months_between(max(held[key]), today_month) > STALE[freq]]
    notes = [
        "Rent, owners' equivalent rent and shelter are the price index's own, seasonally adjusted. A pace is the change over three or six months at an annual rate; on the year is twelve months.",
        "Where a figure stands is the share of its own history, since the date given, at or below today's value.",
        "Homes for sale, new listings and pending listings are counts, not seasonally adjusted: read them on the year. Price cuts are the listings whose price was cut in the month as a share of homes for sale; days on the market is the median. Both are ranked among the same month of other years.",
        "Home values: Zillow's index is a smoothed, seasonally adjusted typical value; the housing agency's index covers purchases with conforming mortgages; Case-Shiller is a three-month average published about two months later.",
    ]
    if "mortgage" in held:
        notes.append("The mortgage rate is weekly: a month's figure is the average of its weeks, and the current month is its weeks so far, so the last rows may hold nothing else yet.")
    all_bridged = sorted({m for ms in bridged.values() for m in ms})
    if all_bridged:
        notes.append("The bureau published no price index for %s. A change measured from that month stands on the geometric mean of the months either side of it and is marked bridged." % ", ".join(all_bridged))
    if studies and studies["stale"]:
        notes.append("The bureau's research rent indexes end at %s: it paused them in April 2026. They are shown as history, not as today's rents." % studies["quarter"])
    missing_keys = [key for key in SERIES if key not in held]
    if missing_keys:
        notes.append("Not read this time: %s." % ", ".join(SERIES[k][0] for k in missing_keys))
    doc.update({
        "ok": True, "why": None, "month": month, "months_behind": cpi["rent"]["months_behind"], "stale": cpi["rent"]["months_behind"] > STALE["M"],
        "headline": headline(cpi, listings, values, mortgage),
        "rents": {"price_index": cpi, "shelter_less_all_items_pp": gap, "research": studies, "vacancy": vacancy},
        "housing": {"values": values, "listings": listings, "mortgage_rate": mortgage, "months_supply_new_homes": supply},
        "history": history, "quarters": quarters, "sources": sources, "stale_series": [SERIES[k][0] for k in stale], "bridged_months": all_bridged,
        "held": {"months": len(history), "first_month": history[0]["m"] if history else None, "quarters": len(quarters), "series": len(held)},
        "problems": problems, "notes": notes,
    })
    return doc


def signed(v, digits=1):
    return "n/a" if v is None else ("%+." + str(digits) + "f%%") % v


def headline(cpi, listings, values, mortgage):
    rent, oer = cpi["rent"], cpi.get("oer") or {}
    parts = ["US rents, %s: rent %s on the year%s (three-month pace %s), owners' equivalent rent %s" % (
        rent["month"], signed(rent["yoy_pct"]), ", on a bridged base" if rent.get("bridged") else "", signed(rent["pace_3m_pct"]), signed(oer.get("yoy_pct")))]
    active, cuts = (listings or {}).get("active"), (listings or {}).get("price_cuts")
    if active:
        parts.append("homes for sale %s on the year%s" % (signed(active["yoy_pct"]), "" if not cuts else ", %.1f%% with a price cut" % cuts["share_pct"]))
    for key, name in (("zillow", "Zillow"), ("fhfa", "housing agency index"), ("case_shiller", "Case-Shiller")):
        if (values or {}).get(key) and values[key]["yoy_pct"] is not None:
            parts.append("home values %s (%s)" % (signed(values[key]["yoy_pct"]), name))
            break
    if mortgage:
        parts.append("30-year mortgage %.2f%%" % mortgage["pct"])
    return "; ".join(parts) + "."
