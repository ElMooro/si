"""The COT desk's documents, built from the warehouse's CFTC panel and banked prices.

    build(panel, prices, today) -> (desk document, {market id: that market's own document})

The desk document (data/cot-desk.json) holds this week's readings for every market in the newest report: each trader
group's position, how it changed, where it stands in its own history over five windows, who is crowded, who flipped,
open interest, concentration, the price beside it, a dollar figure where a contract size is known, and what the price
did after past extremes. A market's own document (data/cot-desk/<id>.json) holds its whole weekly history, for charts.

Everything is descriptive. A rank says where a position stands in its own past; it is not a forecast, and "what
followed" counts what happened, with the number of cases beside it.
"""
from datetime import date

import cot_calendar as C
import cot_markets as K
import cot_math as M
import cot_warehouse as W

DESK_SCHEMA = "cot-desk.v1"
MARKET_SCHEMA = "cot-market.v1"
SPARK_WEEKS = 52
EXTREME_HIGH, EXTREME_LOW = 95.0, 5.0
FLOW_WEEKS = 156
RELEASE_DAYS = 3                      # a Tuesday's positions are normally published that Friday, 3:30 pm New York


def pct(x, n=2):
    """A fraction as percent."""
    return round(100.0 * x, n) if M.finite(x) else None


def iso(ordinal):
    return date.fromordinal(ordinal).isoformat()


def group_series(market, report, key):
    label, long_c, short_c, spread_c, tl, ts = K.GROUPS[report][key]
    cols = market["cols"]
    return {"label": label, "long": cols[long_c], "short": cols[short_c], "spread": cols[spread_c] if spread_c else None,
            "tl": cols[tl] if tl else None, "ts": cols[ts] if ts else None, "net": M.net(cols[long_c], cols[short_c])}


def group_reading(ords, oi, gs, usd_each):
    """One trader group's reading in the latest week, or None when the report gives no position for it."""
    i = len(ords) - 1
    net = gs["net"]
    if net[i] is None:
        return None
    ratio, l_share, s_share = M.share(net, oi), M.share(gs["long"], oi), M.share(gs["short"], oi)
    out = {"l": gs["long"][i], "s": gs["short"][i], "net": net[i], "pct": pct(ratio[i]), "l_pct": pct(l_share[i]), "s_pct": pct(s_share[i])}
    if gs["spread"] is not None:
        out["sp"] = gs["spread"][i]
    for name, days in (("d1", 7), ("d4", 28), ("d13", 91)):
        out[name] = M.change(ords, net, i, days)
        out[name + "_pct"] = pct(M.change(ords, ratio, i, days))
    out["p"] = M.ranks(ords, ratio, i)
    prior = M.prior_window(ords, ratio, i, 156) if ratio[i] is not None else None
    if prior:
        span = prior + [ratio[i]]
        out.update(z3y=M.zscore(prior, ratio[i]), lo3y=pct(min(span)), hi3y=pct(max(span)), med3y=pct(M.median(prior)))
        for name, days in (("was4", 28), ("was13", 91)):
            j = M.back(ords, i, days)
            out[name] = pct(ratio[j]) if j is not None else None
    else:
        out.update(z3y=None, lo3y=None, hi3y=None, med3y=None, was4=None, was13=None)
    flow_now = M.change(ords, ratio, i, 7)
    floor = ords[i] - 7 * FLOW_WEEKS
    start = max(0, i - FLOW_WEEKS - 12)
    sub_o, sub_v = ords[start:i], ratio[start:i]
    flows = [d for j, d in M.weekly_changes(sub_o, sub_v) if sub_o[j] >= floor]      # the earlier weeks' moves; this week's is judged against them
    out["flow_z"] = M.zscore(flows, flow_now) if flow_now is not None else None
    out["streak"] = M.streak(ords, net, i)
    flip = M.last_flip(ords, net, i)
    out["flip"] = {"weeks": flip["weeks"], "now": flip["now"], "to": flip["to"], "date": iso(ords[flip["date_index"]])} if flip else None
    for name, series in (("lp3y", l_share), ("sp3y", s_share)):
        window = M.prior_window(ords, series, i, 156) if series[i] is not None else None
        out[name] = M.midrank(window, series[i]) if window else None
    if gs["tl"] is not None:
        out["tl"], out["ts"] = gs["tl"][i], gs["ts"][i]
    out["usd"] = round(net[i] * usd_each) if usd_each else None
    return out


def price_block(px, ords, i, oi):
    """The banked price beside a market: at the report date, now, and over the calendar."""
    p_ords, p_closes = px["ords"], px["closes"]
    at = W.close_on(p_ords, p_closes, ords[i])
    last, last_day = p_closes[-1], p_ords[-1]

    def moved(days, frm=last, day=last_day):
        base = W.close_on(p_ords, p_closes, day - days)
        return pct(frm / base - 1.0) if base else None
    digits = 6 if last < 0.1 else 4 if last < 10 else 2
    block = {"sym": px["sym"], "label": px["label"], "inv": px["inv"] or None, "what": px.get("what"), "stand": px.get("stand"),
             "last": round(last, digits), "last_date": iso(last_day),
             "at_report": round(at, digits) if at else None, "since_report_pct": pct(last / at - 1.0) if at else None,
             "chg1w": moved(7), "chg4w": moved(28), "chg13w": moved(91), "chg52w": moved(364)}
    wk = (at / W.close_on(p_ords, p_closes, ords[i] - 7) - 1.0) if at and W.close_on(p_ords, p_closes, ords[i] - 7) else None
    m4 = (at / W.close_on(p_ords, p_closes, ords[i] - 28) - 1.0) if at and W.close_on(p_ords, p_closes, ords[i] - 28) else None
    block["report_week_pct"], block["report_4w_pct"] = pct(wk), pct(m4)
    block["regime_1w"] = M.oi_price_regime(wk, M.change(ords, oi, i, 7))
    block["regime_4w"] = M.oi_price_regime(m4, M.change(ords, oi, i, 28))
    return block, at


def compact_study(study, dates):
    """What followed, for the desk document: counts and medians, no list of episodes."""
    if not study:
        return None
    out = {"from": dates[study["first_week_index"]], "weeks": study["weeks_ranked"], "base": study["base"]}
    for side in ("high", "low"):
        out[side] = {"weeks": study[side]["weeks"], "episodes": study[side]["episodes"], "after": study[side]["after"]}
    return out


def full_study(study, dates):
    if not study:
        return None
    out = compact_study(study, dates)
    for side in ("high", "low"):
        out[side]["list"] = [dict({"date": dates[e["i"]], "rank": e["rank"], "fwd": e["fwd"]}, **({"jump": e["jump"]} if e.get("jump") else {})) for e in study[side]["list"]]
    return out


def history_block(market, report):
    cols = market["cols"]
    block = {"dates": market["dates"], "oi": cols["open_interest_all"], "tr": cols["traders_tot_all"],
             "conc": {"l4": cols["conc_net_le_4_tdr_long_all"], "s4": cols["conc_net_le_4_tdr_short_all"],
                      "l8": cols["conc_net_le_8_tdr_long_all"], "s8": cols["conc_net_le_8_tdr_short_all"]}, "g": {}}
    for key, (label, long_c, short_c, spread_c, tl, ts) in K.GROUPS[report].items():
        g = {"label": label, "l": cols[long_c], "s": cols[short_c]}
        if spread_c:
            g["sp"] = cols[spread_c]
        if tl:
            g["tl"], g["ts"] = cols[tl], cols[ts]
        block["g"][key] = g
    return block


def one_market(code, legacy, detail_report, detail, px):
    """(this week's row for the desk document, the market's own document)."""
    ords, i = legacy["ords"], len(legacy["ords"]) - 1
    cols, meta, core = legacy["cols"], legacy["meta"], K.CORE.get(code)
    oi = cols["open_interest_all"]
    row = {"code": code, "id": K.safe_code(code), "t": core["t"] if core else None,
           "name": core["name"] if core else (meta.get("contract_market_name") or code),
           "full": meta.get("market_and_exchange_names"), "exch": (meta.get("cftc_market_code") or "").strip() or None,
           "cls": K.class_of(code, meta.get("commodity_subgroup_name"), meta.get("contract_market_name"), meta.get("cftc_market_code")),
           "core": bool(core), "units": meta.get("contract_units") or None, "detail": detail_report,
           "date": legacy["dates"][i], "first": legacy["dates"][0], "weeks": len(ords), "repeats": legacy["repeats"] or None}
    d1, d4 = M.change(ords, oi, i, 7), M.change(ords, oi, i, 28)
    oi_prior = M.prior_window(ords, oi, i, 156) if oi[i] is not None else None
    row.update(oi=oi[i], oi_d1=d1, oi_d1_pct=pct(d1 / (oi[i] - d1)) if d1 is not None and oi[i] - d1 > 0 else None,
               oi_d4_pct=pct(d4 / (oi[i] - d4)) if d4 is not None and oi[i] - d4 > 0 else None,
               oi_p3y=M.midrank(oi_prior, oi[i]) if oi_prior else None, traders=cols["traders_tot_all"][i])
    conc = {}
    for name, col in (("l4", "conc_net_le_4_tdr_long_all"), ("s4", "conc_net_le_4_tdr_short_all"), ("l8", "conc_net_le_8_tdr_long_all"),
                      ("s8", "conc_net_le_8_tdr_short_all"), ("gl4", "conc_gross_le_4_tdr_long"), ("gs4", "conc_gross_le_4_tdr_short")):
        conc[name] = cols[col][i]
    for name, col in (("l4_p3y", "conc_net_le_4_tdr_long_all"), ("s4_p3y", "conc_net_le_4_tdr_short_all")):
        window = M.prior_window(ords, cols[col], i, 156) if cols[col][i] is not None else None
        conc[name] = M.midrank(window, cols[col][i]) if window else None
    row["conc"] = conc

    block, at = (price_block(px, ords, i, oi) if px else (None, None))
    row["px"] = block
    usd_each = basis = None
    if core and core["face"]:
        usd_each, basis = float(core["face"]), "face value"
    elif core and core["size"] and at:
        usd_each, basis = core["size"] * at, "price on the report date"
    row["usd"] = {"each": round(usd_each), "basis": basis, "oi": round(oi[i] * usd_each) if oi[i] is not None else None} if usd_each else None

    series = {key: group_series(legacy, "legacy", key) for key in K.GROUPS["legacy"]}
    row["g"] = {key: group_reading(ords, oi, gs, usd_each) for key, gs in series.items()}
    d_series, d_ords = {}, None
    detail_live = bool(detail and detail["dates"] and detail["dates"][-1] == legacy["dates"][i])
    if detail and not detail_live:
        row["detail_as_of"] = detail["dates"][-1] if detail["dates"] else None
    if detail_live:
        d_ords, d_oi = detail["ords"], detail["cols"]["open_interest_all"]
        d_series = {key: group_series(detail, detail_report, key) for key in K.GROUPS[detail_report]}
        for key, gs in d_series.items():
            row["g"][key] = group_reading(d_ords, d_oi, gs, usd_each)
    row["g"] = {k: v for k, v in row["g"].items() if v}

    spark, studies, full = {}, {}, {}
    for role in ("spec", "fast"):
        where = K.role_group(role, detail_report if detail_live else None)
        if not where:
            continue
        report, key = where
        gs = series[key] if report == "legacy" else d_series[key]
        r_ords, r_oi = (ords, oi) if report == "legacy" else (d_ords, detail["cols"]["open_interest_all"])
        ratio = M.share(gs["net"], r_oi)
        spark[role] = [pct(v, 1) for v in ratio[-SPARK_WEEKS:]]
        if px and core:
            study = M.what_followed(r_ords, ratio, px["ords"], px["closes"], EXTREME_HIGH, EXTREME_LOW, release_days=RELEASE_DAYS,
                                    mark_jumps=px.get("what") == "future")
            r_dates = legacy["dates"] if report == "legacy" else detail["dates"]
            studies[role], full[role] = compact_study(study, r_dates), full_study(study, r_dates)
    row["spark"] = spark
    row["study"] = {k: v for k, v in studies.items() if v} or None

    doc = {"schema": MARKET_SCHEMA, "code": code, "id": row["id"], "t": row["t"], "name": row["name"], "full": row["full"], "cls": row["cls"],
           "units": row["units"], "report_date": row["date"], "legacy": history_block(legacy, "legacy"),
           "detail": dict(history_block(detail, detail_report), report=detail_report) if detail_live else None,
           "px": None, "usd": {"size": core["size"], "face": core["face"]} if core and (core["size"] or core["face"]) else None,
           "study": {k: v for k, v in full.items() if v} or None}
    if px:
        digits = 6 if px["closes"][-1] < 0.1 else 4 if px["closes"][-1] < 10 else 2
        doc["px"] = {"sym": px["sym"], "label": px["label"], "inv": px["inv"] or None, "what": px.get("what"), "stand": px.get("stand"),
                     "weekly": [(round(c, digits) if c else None) for c in (W.close_on(px["ords"], px["closes"], o) for o in ords)]}
    return row, doc


def dollar_bet(panel, prices):
    """The speculators' bet on the dollar: their net position in each major currency's futures, in US dollars, added
    up and turned over (long a currency is short the dollar), plus the dollar index's own futures. Weekly, for every
    week all legs have a position and a price."""
    legs, left_out = [], []
    for t in K.DOLLAR_BET + ("DX",):
        code = K.TICKER_CODE[t]
        legacy = panel["reports"]["legacy"]["markets"].get(code)
        detail = panel["reports"]["tff"]["markets"].get(code)
        px = prices.get(code)
        if not legacy or not px:
            left_out.append(t)
            continue
        legs.append({"t": t, "code": code, "size": K.CORE[code]["size"], "px": px, "legacy": legacy, "detail": detail})
    if not any(leg["t"] == "6E" for leg in legs) or len(legs) < 5:
        return {"available": False, "left_out": left_out}
    spine = next(leg for leg in legs if leg["t"] == "6E")["legacy"]
    out = {"available": True, "legs": [leg["t"] for leg in legs], "left_out": left_out, "dates": [], "spec": [], "fast": []}
    lookup = {}
    for leg in legs:
        for role, report, market, key in (("spec", "legacy", leg["legacy"], "nc"), ("fast", "tff", leg["detail"], "lf")):
            if not market:
                continue
            net = group_series(market, report, key)["net"]
            lookup[(leg["t"], role)] = dict(zip(market["dates"], net))
    last_by = {"spec": None, "fast": None}
    for stamp, day in zip(spine["dates"], spine["ords"]):
        totals, parts = {}, {}
        for role in ("spec", "fast"):
            total, rows = 0.0, []
            for leg in legs:
                position = (lookup.get((leg["t"], role)) or {}).get(stamp)
                close = W.close_on(leg["px"]["ords"], leg["px"]["closes"], day)
                if position is None or close is None:
                    total = None
                    break
                usd = position * leg["size"] * close
                rows.append({"t": leg["t"], "net": position, "usd": round(usd)})
                total += usd if leg["t"] == "DX" else -usd
            totals[role], parts[role] = total, rows
        if totals["spec"] is None and totals["fast"] is None:
            continue
        out["dates"].append(stamp)
        for role in ("spec", "fast"):
            out[role].append(round(totals[role] / 1e9, 3) if totals[role] is not None else None)
            if totals[role] is not None:
                last_by[role] = {"date": stamp, "usd": round(totals[role]), "by": parts[role]}
    ords = [date.fromisoformat(d).toordinal() for d in out["dates"]]
    for role in ("spec", "fast"):
        now = last_by[role]
        if not now or not out["dates"] or now["date"] != out["dates"][-1]:
            out[role + "_now"] = None
            continue
        series = out[role]
        now.update(p=M.ranks(ords, series), d1=M.r(M.change(ords, series, -1, 7), 3), d4=M.r(M.change(ords, series, -1, 28), 3))
        out[role + "_now"] = now
    return out


def default_summary(rows):
    """The desk's headline counts for the view the page opens on: large speculators, three years, the leaders.

    `high` / `low` are the leaders at or beyond the 95th / 5th percentile of their own three years. High means the
    most net long (or least net short) the group has been in the window - a position can be high and still short."""
    core = [m for m in rows if m["core"]]

    def p3(m):
        return ((m["g"].get("nc") or {}).get("p") or {}).get("3y")
    ranked = [m for m in core if p3(m) is not None]
    high = sorted((m for m in ranked if p3(m) >= EXTREME_HIGH), key=lambda m: -p3(m))
    low = sorted((m for m in ranked if p3(m) <= EXTREME_LOW), key=p3)
    flips = [m for m in core if ((m["g"].get("nc") or {}).get("flip") or {}).get("now")]
    return {"role": "spec", "window": "3y", "leaders": len(core), "leaders_ranked": len(ranked),
            "high": [m["t"] for m in high], "low": [m["t"] for m in low], "flipped": [m["t"] for m in flips],
            "markets": len(rows), "markets_ranked": sum(1 for m in rows if p3(m) is not None)}


def build(panel, prices, today, log=print):
    """(desk document, {market id: market document}) for the newest report in the panel."""
    legacy = panel["reports"]["legacy"]
    report_date = legacy["newest"]
    detail_of = {}
    for report in ("tff", "disagg"):
        for code in panel["reports"][report]["markets"]:
            detail_of[code] = report
    rows, docs = [], {}
    for code, market in legacy["markets"].items():
        if not market["dates"] or market["dates"][-1] != report_date:
            continue                                  # kept in the panel for the v2 universe only; not in this week's report
        report = detail_of.get(code)
        detail = panel["reports"][report]["markets"][code] if report else None
        row, doc = one_market(code, market, report, detail, prices.get(code))
        rows.append(row)
        docs[row["id"]] = doc
    order = {key: n for n, (key, _) in enumerate(K.CLASSES)}
    rows.sort(key=lambda m: (order.get(m["cls"], 99), not m["core"], -(m["oi"] or 0), m["code"]))
    report_day = date.fromisoformat(report_date)
    report_ord = report_day.toordinal()
    published, published_moved = C.release(report_day)
    nxt = C.next_report(report_day)
    price_days = [m["px"]["last_date"] for m in rows if m["px"]]
    classes = [{"key": key, "label": label, "n": sum(1 for m in rows if m["cls"] == key), "leaders": sum(1 for m in rows if m["cls"] == key and m["core"])}
               for key, label in K.CLASSES]
    desk = {
        "schema": DESK_SCHEMA, "report_date": report_date, "report_age_days": today.toordinal() - report_ord,
        "normally_published": published.isoformat(), "published_moved_by": published_moved or None,
        "next_report": {"positions_of": nxt["positions_of"].isoformat(), "due": nxt["due"].isoformat(), "moved_by": nxt["moved_by"] or None,
                        "current_for_days": C.current_limit_days(report_day)},
        "prices_as_of": max(price_days) if price_days else None,
        "bank": {"generated_at": panel["manifest"].get("generated_at"), "phase": panel["manifest"].get("phase"),
                 "reports": {r: {"newest": panel["reports"][r]["newest"], "first": panel["reports"][r]["first_report"],
                                 "years": len(panel["reports"][r]["years"]), "rows": panel["reports"][r]["rows_read"],
                                 "years_missing": panel["reports"][r]["years_missing"]} for r in W.REPORTS}},
        "windows": [{"key": name, "weeks": weeks} for name, weeks in M.WINDOWS],
        "roles": K.ROLES,
        "groups": {report: {key: spec[0] for key, spec in groups.items()} for report, groups in K.GROUPS.items()},
        "classes": [c for c in classes if c["n"]],
        "thresholds": {"high": EXTREME_HIGH, "low": EXTREME_LOW, "fewest_earlier_weeks": M.MIN_OBS, "window_cover": M.COVER},
        "summary": default_summary(rows),
        "dollar": dollar_bet(panel, prices),
        "markets": rows,
        "notes": [
            "Positions are the CFTC's futures-only Commitments of Traders reports, read from the warehouse. A report shows positions at the close of a Tuesday and is normally published that Friday at 3:30 pm New York time; a federal holiday in the week moves it later.",
            "A rank is where this week's net position (as a share of open interest) stands among the earlier weeks of the window, this week left out. It needs %d earlier weeks, and a history that reaches back %d%% of the window." % (M.MIN_OBS, round(100 * M.COVER)),
            "Prices are the warehouse's banked daily closes. Futures prices are the nearest contract as banked, not adjusted for the roll from one contract month to the next: they show what the front price did, not what a position held through the rolls earned. Stock indexes are the cash index; a currency is its value in US dollars. Where the warehouse does not hold a market's own price, a named instrument stands in and the sheet says so; a stand-in is never used for a dollar figure.",
            "A dollar figure is contracts times the contract size times the price on the report date; for Treasuries and short rates it is the face value held.",
            "What followed counts the price change after past extremes, from the first close after the report's normal publication day. It is a count of what happened, not a forecast. For a futures price, a window that holds a one-day move of more than 25% - a contract roll, or a dislocation such as crude oil in April 2020 - is counted and marked.",
        ],
    }
    log("[cot] desk: report %s, %d markets (%d leaders, %d with a price), %d market documents" % (
        report_date, len(rows), sum(1 for m in rows if m["core"]), sum(1 for m in rows if m["px"]), len(docs)))
    return desk, docs
