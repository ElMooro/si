"""Global Markets: the desk document and one document per country, assembled from the warehouse.

build(store) -> {"desk": {...}, "countries": {ISO3: {...}}, "funds": {ticker: series}} - nothing is written here.
"""
from datetime import date, datetime, timedelta, timezone

import gm_catalysts as C
import gm_leaders as L
import gm_math as M
import gm_universe as U
import gm_warehouse as W

VERSION = "2.0.1"
SCHEMA, COUNTRY_SCHEMA = "global-markets-desk.v1", "global-markets-country.v1"
STALE_DAYS = 10            # a price series whose last close is this far behind the newest one in the run is not used
LATE_DAYS = 10             # a yield, a CDS or a CISS reading older than this is shown and marked late
SERIES_DAYS = 760          # daily points kept in a country document
CDS_REGION = {"Africa": "mea", "Middle East": "mea", "DM Asia-Pacific": "apac", "EM Asia": "apac", "DM Europe": "eur", "EM Europe & CIS": "eur", "LatAm": "latam",
              "North America": "na"}
JUMP_Z, JUMP_PCT = 2.0, 1.5
MIN_BASKET = 10            # under this many companies a basket is shown on the sheet but is not read as what moved the market


def _days(a, b):
    return (date.fromisoformat(a) - date.fromisoformat(b)).days


def _tail(series, days=SERIES_DAYS):
    if not series:
        return series
    floor = (date.fromisoformat(series[-1][0]) - timedelta(days=days)).isoformat()
    return [p for p in series if p[0] >= floor]


def _sig(v, n=6):
    return None if v is None else float("%.*g" % (n, v))


def pick_fx(prices, ccy):
    """A currency's dollar price as a series: the quote with the more significant digits of <CCY>USD and USD<CCY> (turned over)."""
    direct, turned = prices.get(ccy + "USD"), prices.get("USD" + ccy)
    if direct and (not turned or direct[-1][1] >= 1.0 or turned[-1][1] < 1.0):
        return {"pair": ccy + "USD", "series": direct, "turned": False}
    if turned:
        return {"pair": "USD" + ccy, "series": [(d, 1.0 / v) for d, v in turned], "turned": True}
    return None


def stock_view(m, series):
    sp, sp_from = M.spark(series)
    return {"date": m["date"], "last": _sig(m["last"]), "usd": M.rdict(m["ch"]), "anchors": {w: a[0] for w, a in m["anchors"].items()},
            "z1d": M.r(m["z1d"]), "z1w": M.r(m["z1w"]), "sigma": M.r(m["sigma"], 3), "under_high": M.r(m["under_high"], 1),
            "above50": None if m["ma50"] is None else m["last"] > m["ma50"], "above200": None if m["ma200"] is None else m["last"] > m["ma200"],
            "spark": sp, "spark_from": sp_from}


def rate(m):
    if m["breaks"]:
        return None, "a one-day move of more than %.0f%% on %s in its history: not rated" % (M.JUMP * 100, ", ".join(m["breaks"][-3:]))
    return M.state_of(m["ch"], m["last"], m["ma50"], m["ma200"], m["under_high"])


def build(store, now=None, log=print):
    now = now or datetime.now(timezone.utc)
    today = now.date().isoformat()
    left_out, notes = [], []

    # ---------------------------------------------------------------------------------------------------------- prices
    ccys = sorted({c["ccy"] for c in U.COUNTRIES if c["ccy"] != "USD"} | {c["index"]["ccy"] for c in U.COUNTRIES if c["index"] and c["index"]["ccy"] != "USD"})
    index_syms = [c["index"]["sym"] for c in U.COUNTRIES if c["index"]]
    prices = W.load_prices(store, index_syms + [U.US_YIELD_INDEX] + [x + "USD" for x in ccys] + ["USD" + x for x in ccys])
    fx = {ccy: pick_fx(prices, ccy) for ccy in ccys}
    fund_names = [c["fund"] for c in U.COUNTRIES if c["fund"]] + [b[0] for b in U.BENCHMARKS] + [x["sym"] for x in U.LEGACY]
    funds, fund_notes = W.load_funds(store, fund_names)
    lasts = [prices[s][-1][0] for s in index_syms if s in prices] + [v[-1][0] for v in funds.values()]
    if not lasts:
        raise RuntimeError("no price series could be read from the warehouse")
    newest = max(lasts)

    def fresh(series, what, name):
        if not series:
            left_out.append({"what": what, "name": name, "why": "not held in the warehouse"})
            return None
        if _days(newest, series[-1][0]) > STALE_DAYS:
            left_out.append({"what": what, "name": name, "why": "its last close in the warehouse is %s, %d days behind the newest" % (series[-1][0], _days(newest, series[-1][0]))})
            return None
        return series

    world_series = fresh(funds.get(U.WORLD), U.WORLD, "World")
    world_m = M.measure(world_series) if world_series else None

    # ------------------------------------------------------------------------------------------------- sovereign papers
    world_doc = store.optional(W.WORLD_KEY) or {}
    sov_doc = store.optional(W.SOVEREIGN_KEY) or {}
    ciss_doc = store.optional(W.CISS_KEY) or {}
    cds_doc = store.optional(W.CDS_KEY) or {}
    cds_sov = ((cds_doc.get("groups") or {}).get("sovereign") or {})
    cds_universe = {x.get("iso3"): x for x in cds_sov.get("universe") or [] if x.get("iso3")}
    cds_rows = {x.get("iso3"): x for x in cds_sov.get("rows") or [] if x.get("iso3")}
    name_iso3 = {" ".join(str(x.get("name") or "").lower().split()): k for k, x in cds_universe.items()}
    world_by = {U.iso3_of(x.get("country"), name_iso3): x for x in world_doc.get("countries") or []}
    sov_by = {U.iso3_of(x.get("country"), name_iso3): x for x in sov_doc.get("countries") or []}
    wm, ws = world_doc.get("measures") or {}, world_doc.get("series") or {}
    cm = ciss_doc.get("measures") or {}

    def bond_block(c):
        iso3, iso2 = c["iso3"], c.get("iso2")
        series, src, freq = None, None, "D"
        if iso2 == "US":
            series, src = [(d, v) for d, v in prices.get(U.US_YIELD_INDEX) or []], "10-year Treasury yield index (CBOE), from the price bank"
        elif iso2 in U.OFFICIAL_YIELD:
            doc = store.optional(W.YIELD_ROOT + U.OFFICIAL_YIELD[iso2] + ".json") or {}
            series, src = W.yield_series(doc), "%s, banked daily by the bond war room" % (doc.get("source") or "official source")
        ids = (world_by.get(iso3) or {}).get("ids") or {}
        if (not series or _days(today, series[-1][0]) > LATE_DAYS) and ids.get("yield_reported"):
            rep = W.dv_series(ws.get(ids["yield_reported"]))
            if rep and (not series or rep[-1][0] > series[-1][0]):
                series, src = rep, "as reported day by day by World Government Bonds, kept since %s" % rep[0][0]
        row = sov_by.get(iso3) or {}
        if not series and row.get("yield_10y_pct") is None:
            return None, None
        out = {"cb_rate": row.get("cb_rate_pct"), "rating": row.get("rating")}
        if series:
            ch, an = M.changes(series, "diff")
            out.update({"y10": round(series[-1][1], 3), "date": series[-1][0], "src": src, "freq": freq, "n": len(series), "from": series[0][0],
                        "chg": {w: round(v * 100.0, 1) for w, v in ch.items()}, "late": _days(today, series[-1][0]) > LATE_DAYS})
        else:
            out.update({"y10": row.get("yield_10y_pct"), "date": None, "src": "World Government Bonds, as reported", "chg": {}, "late": False})
        long = wm.get(ids.get("yield") or "")
        if long and (long.get("change") or {}).get("12m") is not None:
            out["long"] = {"date": long.get("date"), "value": long.get("value"), "chg_12m_bp": round(long["change"]["12m"] * 100.0, 1), "src": long.get("source_label"),
                           "pctile": long.get("pctile"), "start": long.get("start")}
        return out, series

    def cds_block(iso3):
        ids = (world_by.get(iso3) or {}).get("ids") or {}
        rep_m = wm.get(ids.get("cds_reported") or "")
        rep_s = W.dv_series(ws.get(ids.get("cds_reported") or "")) if rep_m else []
        uni, row = cds_universe.get(iso3) or {}, cds_rows.get(iso3)
        rep = None
        if rep_s:
            ch, _ = M.changes(rep_s, "diff")
            rep = {"bp": round(rep_s[-1][1], 1), "date": rep_s[-1][0], "chg": {w: round(v, 1) for w, v in ch.items()}, "pctile": rep_m.get("pctile"), "from": rep_s[0][0]}
        elif uni.get("ref_bp") is not None:
            rep = {"bp": round(uni["ref_bp"], 1), "date": None, "chg": {}, "as_of_text": uni.get("ref_date")}
        meas = None
        if row and row.get("spread_bp") is not None:
            meas = {"bp": round(row["spread_bp"], 1), "date": row.get("last_date"), "status": row.get("status"), "pct_rank_1y": row.get("pct_rank_1y"),
                    "chg": {w: round(row[k], 1) for w, k in (("1D", "chg_1d_bp"), ("1W", "chg_1w_bp"), ("1M", "chg_1m_bp"), ("3M", "chg_3m_bp")) if row.get(k) is not None}}
        elif uni.get("spread_bp") is not None and uni.get("last_date"):
            meas = {"bp": round(uni["spread_bp"], 1), "date": uni.get("last_date"), "status": uni.get("status"), "chg": {}}
        if not rep and not meas:
            return None, []
        use_meas = bool(meas and meas.get("date") and _days(today, meas["date"]) <= LATE_DAYS and (not rep or not rep.get("date")))
        head = meas if use_meas else (rep or meas)
        out = {"bp": head["bp"], "date": head.get("date"), "chg": head.get("chg") or {}, "src": "measured" if head is meas else "reported",
               "late": bool(head.get("date")) and _days(today, head["date"]) > LATE_DAYS}
        if rep:
            out["reported"] = rep
        if meas:
            out["measured"] = meas
        return out, rep_s

    def ciss_block(iso2):
        def view(m, ended=False):
            if not m or m.get("value") is None:
                return None
            v = {"v": m.get("value"), "date": m.get("date"), "pctile": m.get("pctile"), "pctile_5y": m.get("pctile_5y"), "chg": m.get("change") or {},
                 "high": m.get("high"), "label": m.get("label"), "late": bool(m.get("date")) and _days(today, m["date"]) > LATE_DAYS}
            if ended:
                v["ended"] = True
            return v
        sov = view(cm.get("SOV_" + iso2)) or view(cm.get("SOVM_" + iso2), ended=True)
        sys_ = view(cm.get("CISS_" + iso2))
        return ({"sov": sov, "sys": sys_} if (sov or sys_) else None)

    # ------------------------------------------------------------------------------------------------------- companies
    days = W.profile_days(store)
    exchanges = {e for c in U.COUNTRIES for e in c["exch"]}
    prof_day = days[-1] if days else None
    profiles, earlier, prof_days = {}, {}, {}
    if prof_day:
        profiles = W.load_profiles(store, prof_day, exchanges)
        d0 = date.fromisoformat(prof_day)
        for w, target in (("1W", (d0 - timedelta(days=7)).isoformat()), ("1M", M.months_back(d0, 1).isoformat())):
            day = W.day_at_or_before(days[:-1], target)
            if day:
                earlier[w], prof_days[w] = W.load_profiles(store, day, exchanges), day
            else:
                notes.append("companies: no profile file is banked within four days of %s, so their %s move is not given" % (target, M.WINDOW_NAME[w]))
    log("[gm] profiles: day %s, %d home rows; earlier %s" % (prof_day, len(profiles), prof_days))

    calendar = W.load_calendar(store, today)
    news = W.load_news(store, today)
    log("[gm] calendar rows %d, headlines %d" % (len(calendar), len(news)))

    # ------------------------------------------------------------------------------------------------------- countries
    rows, docs = [], {}
    for c in U.COUNTRIES:
        iso3 = c["iso3"]
        idx = c["index"]
        loc = usd = fund = None
        row = {"iso3": iso3, "iso2": c["iso2"], "name": c["name"], "region": c["region"], "tier": c["tier"], "ccy": c["ccy"]}
        if idx:
            loc = fresh(prices.get(idx["sym"]), idx["sym"], "%s (%s)" % (idx["name"], c["name"]))
            if loc:
                if idx["ccy"] == "USD":
                    usd = loc
                elif fx.get(idx["ccy"]):
                    usd = M.to_dollars(loc, fx[idx["ccy"]]["series"])
                    if len(usd) < 2:
                        usd = None
        if c["fund"]:
            fund = fresh(funds.get(c["fund"]), c["fund"], "%s (fund for %s)" % (c["fund"], c["name"]))
        usd_per_unit = 1.0 if c["ccy"] == "USD" else (fx[c["ccy"]]["series"][-1][1] if fx.get(c["ccy"]) else None)
        leaders = L.market(profiles, earlier, c, usd_per_unit) if (profiles and c["exch"]) else None
        main, basis = (usd, "index") if usd else (fund, "fund") if fund else (None, None)
        stock = None
        if main:
            m = M.measure(main)
            stock = stock_view(m, main)
            stock["basis"] = basis
            stock["sym"], stock["name"] = (idx["sym"], idx["name"]) if basis == "index" else (c["fund"], "%s (US-listed fund, in dollars)" % c["fund"])
            stock["state"], stock["state_why"] = rate(m)
            if basis == "index":
                lm = M.measure(loc)
                stock["loc"], stock["last_loc"], stock["index_ccy"] = (M.rdict(lm["ch"]) if idx["ccy"] != "USD" else None), _sig(lm["last"], 7), idx["ccy"]
                if fund:
                    fm = M.measure(fund)
                    stock["fund"] = {"sym": c["fund"], "date": fm["date"], "usd": M.rdict(fm["ch"])}
                    if fund_notes.get(c["fund"]):
                        stock["fund"]["note"] = fund_notes[c["fund"]]
            elif fund_notes.get(c["fund"]):
                stock["note"] = fund_notes[c["fund"]]
            b = M.beta(main, world_series) if (world_series and iso3 != "USA") else None
            stock["beta"] = M.r(b)
        elif leaders and leaders["basket"]:
            stock = {"basis": "basket", "sym": None, "name": "its %d largest listed companies, by market value" % leaders["n"], "date": prof_day, "last": None,
                     "usd": {}, "loc": dict(leaders["basket"]), "state": None, "state_why": "priced from its companies' profile files, banked since %s: not enough history to rate" % (days[0] if days else "?"),
                     "anchors": dict(prof_days), "index_ccy": c["ccy"]}
            f = fx.get(c["ccy"])
            if f:
                fch, _ = M.changes(f["series"])
                stock["usd"] = {w: round((1 + v / 100.0) * (1 + fch[w] / 100.0) * 100.0 - 100.0, 2) for w, v in leaders["basket"].items() if w in fch}
            elif c["ccy"] == "USD":
                stock["usd"] = dict(leaders["basket"])
        if stock:
            row["stock"] = stock
        if c["ccy"] != "USD" and fx.get(c["ccy"]):
            fser = fx[c["ccy"]]["series"]
            if _days(newest, fser[-1][0]) <= STALE_DAYS:
                fch, _ = M.changes(fser)
                row["fx"] = {"pair": fx[c["ccy"]]["pair"], "turned": fx[c["ccy"]]["turned"], "usd_per": _sig(fser[-1][1]), "date": fser[-1][0], "chg": M.rdict(fch)}
        bond, bond_series = bond_block(c)
        if bond:
            row["bond"] = bond
        cds, cds_series = cds_block(iso3)
        if cds:
            row["cds"] = cds
        ciss = ciss_block(c["iso2"])
        if ciss:
            row["ciss"] = ciss
        if leaders:
            by = {x["s"]: x for x in leaders["rows"]}
            row["leaders"] = {"n": leaders["n"], "listed": leaders["listed"], "basket": leaders["basket"], "covered": leaders["covered"],
                              "lead": {w: {side: [{"s": s, "n": by[s]["n"], "sec": by[s]["sec"], "r": by[s]["r"][w], "c": by[s]["c"][w]} for s in lst]
                                           for side, lst in sides.items()} for w, sides in leaders["lead"].items()}}

        # ---- what was behind the move
        why, ev_all, heads_all = {}, [], []
        if stock and stock.get("usd"):
            month_ago = M.months_back(date.fromisoformat(today), 1).isoformat()
            ev_all = C.events_for(calendar, c, (date.fromisoformat(today) - timedelta(days=45)).isoformat(), (date.fromisoformat(today) + timedelta(days=10)).isoformat())
            heads_all = C.headlines_for(news, c, (date.fromisoformat(today) - timedelta(days=32)).isoformat(), today)
            for w in C.WINDOWS:
                r_usd = stock["usd"].get(w)
                if r_usd is None:
                    continue
                first = (stock.get("anchors") or {}).get(w) or (month_ago if w == "1M" else (date.fromisoformat(today) - timedelta(days=7 if w == "1W" else 3)).isoformat())
                evs = [e for e in ev_all if first < e["d"] <= today and e.get("a") is not None]
                heads = [h for h in heads_all if first < h["d"] <= today]
                got = C.read(w, {"r": r_usd, "r_loc": (stock.get("loc") or {}).get(w), "basis": stock["basis"], "fx": (row.get("fx") or {}).get("chg", {}).get(w),
                                 "beta": stock.get("beta"), "world": world_m["ch"].get(w) if world_m else None, "dy": (bond or {}).get("chg", {}).get(w),
                                 "dcds": (cds or {}).get("chg", {}).get(w), "leaders": leaders if (leaders and (leaders["n"] >= MIN_BASKET or stock["basis"] == "basket")) else None,
                                 "events": evs, "headlines": heads}, c)
                if got:
                    got["from"] = first
                    got["events"] = [e for e in evs if e.get("s") is not None or e.get("rate")][:6]
                    got["headlines"] = heads[:4]
                    got["n_headlines"] = len(heads)
                    why[w] = got
        if why:
            row["why"] = why
        rows.append(row)

        doc = {"schema": COUNTRY_SCHEMA, "version": VERSION, "iso3": iso3, "iso2": c["iso2"], "name": c["name"], "as_of": newest, "why": why}
        if stock and main:
            t = _tail(main)
            doc["stock"] = {"basis": stock["basis"], "sym": stock["sym"], "name": stock["name"], "d": [d for d, _ in t], "usd": [_sig(v) for _, v in t]}
            if basis == "index" and idx["ccy"] != "USD":
                lt = dict(_tail(loc))
                doc["stock"]["loc"] = [_sig(lt.get(d), 7) for d, _ in t]
                doc["stock"]["index_ccy"] = idx["ccy"]
            if basis == "index" and fund:
                ft = _tail(fund)
                doc["fund"] = {"sym": c["fund"], "d": [d for d, _ in ft], "v": [_sig(v) for _, v in ft]}
        if row.get("fx"):
            ft = _tail(fx[c["ccy"]]["series"])
            doc["fx"] = {"pair": row["fx"]["pair"], "d": [d for d, _ in ft], "v": [_sig(v) for _, v in ft]}
        if bond_series:
            bt = _tail(bond_series)
            doc["bond"] = {"src": bond.get("src"), "d": [d for d, _ in bt], "v": [round(v, 3) for _, v in bt]}
        if cds_series:
            doc["cds"] = {"src": "as reported day by day by World Government Bonds", "d": [d for d, _ in cds_series], "v": [round(v, 1) for _, v in cds_series]}
        if ciss:
            doc["ciss"] = {}
            for k, mid in (("sov", "SOV_" + c["iso2"]), ("sov", "SOVM_" + c["iso2"]), ("sys", "CISS_" + c["iso2"])):
                m2 = cm.get(mid)
                if m2 and k not in doc["ciss"]:
                    doc["ciss"][k] = {"id": mid, "label": m2.get("label"), "spark": m2.get("spark"), "spark_from": m2.get("spark_from"), "date": m2.get("date"), "tops": m2.get("tops")}
        if leaders:
            doc["leaders"] = {"day": prof_day, "earlier": prof_days, "n": leaders["n"], "listed": leaders["listed"], "basket": leaders["basket"], "covered": leaders["covered"],
                              "rows": leaders["rows"], "sectors": leaders["sectors"]}
            if leaders["refused"]:
                doc["leaders"]["refused"] = leaders["refused"]
                notes.append("%s: market value not believed (above $%.0f trillion as filed), left out of the basket: %s" % (c["name"], L.VALUE_LIMIT_USD / 1e12, ", ".join(leaders["refused"])))
        if ev_all:
            doc["events"] = {"released": [e for e in ev_all if e.get("a") is not None and e["d"] <= today][:40],
                             "ahead": sorted([e for e in ev_all if e.get("a") is None and e["d"] >= today], key=lambda e: (e["d"], e["t"] or ""))[:20]}
        if heads_all:
            doc["headlines"] = heads_all
        if len(doc) > 7:
            docs[iso3] = doc

    # ---- sovereigns the stock list does not cover: their CDS, and a yield where one is reported
    known = {c["iso3"] for c in U.COUNTRIES}
    for iso3 in sorted((set(cds_universe) | {k for k in world_by if k}) - known):
        uni = cds_universe.get(iso3) or {}
        cds, _ = cds_block(iso3)
        bond, _ = bond_block({"iso3": iso3})
        if not cds and not bond:
            continue
        row = {"iso3": iso3, "iso2": None, "name": uni.get("name") or (world_by.get(iso3) or {}).get("country") or iso3, "region": CDS_REGION.get(uni.get("region")),
               "tier": {"Frontier": "FM"}.get(uni.get("tier"), uni.get("tier")), "ccy": None, "sovereign_only": True}
        if cds:
            row["cds"] = cds
        if bond:
            row["bond"] = bond
        rows.append(row)

    # The spread to the Bund is the desk's own: this country's 10-year yield less Germany's, each at its own last date.
    # The sovereign table's field of that name is not that spread (Germany's own reads 19 bp, Turkey's -351 under a
    # 35% yield: it moves like each country's own curve), so it is not read here.
    bund = next((x["bond"] for x in rows if x["iso3"] == "DEU" and isinstance((x.get("bond") or {}).get("y10"), (int, float))), None)
    for x in rows:
        b = x.get("bond")
        if b and bund and x["iso3"] != "DEU" and isinstance(b.get("y10"), (int, float)):
            b["vs_bund_bp"] = round((b["y10"] - bund["y10"]) * 100.0, 1)

    # ------------------------------------------------------------------------------------------------------ the rest
    bench = []
    for sym, name, what in U.BENCHMARKS:
        s = fresh(funds.get(sym), sym, name)
        if s:
            m = M.measure(s)
            v = stock_view(m, s)
            v.update({"sym": sym, "name": name, "what": what})
            v["state"], v["state_why"] = rate(m)
            bench.append(v)
    regions = []
    for rid, rname in U.REGIONS:
        mem = [x for x in rows if x.get("region") == rid and x.get("stock") and x["stock"].get("usd")]
        avg = {}
        for w in M.WINDOWS:
            vals = [x["stock"]["usd"][w] for x in mem if w in x["stock"]["usd"]]
            if vals:
                avg[w] = round(sum(vals) / len(vals), 2)
        regions.append({"id": rid, "name": rname, "n": len(mem), "avg": avg,
                        "booming": [x["iso3"] for x in mem if x["stock"].get("state") == "BOOMING"], "dumping": [x["iso3"] for x in mem if x["stock"].get("state") == "DUMPING"]})
    rated = [x for x in rows if x.get("stock")]

    def today_move(x, up):
        s = x["stock"]
        d, z = s.get("usd", {}).get("1D"), s.get("z1d")
        return d is not None and z is not None and (z >= JUMP_Z and d >= JUMP_PCT if up else z <= -JUMP_Z and d <= -JUMP_PCT)
    lists = {"booming": [x["iso3"] for x in rated if x["stock"].get("state") == "BOOMING"], "dumping": [x["iso3"] for x in rated if x["stock"].get("state") == "DUMPING"],
             "jumped": [x["iso3"] for x in rated if today_move(x, True)], "dumped": [x["iso3"] for x in rated if today_move(x, False)]}
    counts = {}
    for x in rated:
        counts[x["stock"].get("state") or "NOT_RATED"] = counts.get(x["stock"].get("state") or "NOT_RATED", 0) + 1
    desk = {
        "schema": SCHEMA, "version": VERSION, "generated_at": now.isoformat(timespec="seconds"),
        "as_of": {"stocks": newest, "companies": prof_day, "companies_earlier": prof_days, "companies_since": days[0] if days else None,
                  "sovereign": sov_doc.get("generated_at", "")[:10] or None, "ciss": ciss_doc.get("generated_at", "")[:10] or None, "cds": cds_doc.get("as_of")},
        "windows": list(M.WINDOWS), "world": bench[0] if bench and bench[0]["sym"] == U.WORLD else None, "benchmarks": bench, "regions": regions,
        "countries": rows, "lists": lists, "counts": counts,
        "coverage": {"countries": len(rows), "with_stocks": len(rated), "by_index": sum(1 for x in rated if x["stock"]["basis"] == "index"),
                     "by_fund": sum(1 for x in rated if x["stock"]["basis"] == "fund"), "by_companies": sum(1 for x in rated if x["stock"]["basis"] == "basket"),
                     "with_bond": sum(1 for x in rows if x.get("bond")), "with_cds": sum(1 for x in rows if x.get("cds")),
                     "with_sovciss": sum(1 for x in rows if (x.get("ciss") or {}).get("sov")), "with_ciss": sum(1 for x in rows if (x.get("ciss") or {}).get("sys")),
                     "with_leaders": sum(1 for x in rows if x.get("leaders")), "with_why": sum(1 for x in rows if x.get("why"))},
        "left_out": left_out, "notes": notes,
        "rules": {
            "windows": "by the calendar: the last close on or before the same day a week, one, three, six or twelve months earlier (at most ten days before it); this year = since the last close of last year; the last session = against the session before",
            "dollars": "an index is turned into dollars with its currency's dollar price on each day; a fund is already in dollars",
            "state": "Booming = up over a month and over three, up %.0f%% in a month or %.0f%% in three, above its 50- and 200-day averages, within %.0f%% of its 52-week high. Dumping = the mirror, %.0f%% or more under the high. Rising / Falling = three months and the 200-day average agree. Everything in dollars." % (M.BIG_MONTH, M.BIG_QUARTER, M.NEAR_HIGH, M.FAR_FROM_HIGH),
            "today": "jumped / dumped today = the last session beyond %.1f%% and beyond %.0f of its own daily standard deviations (60 sessions)" % (JUMP_PCT, JUMP_Z),
            "bonds": "the change in the 10-year yield, in basis points: a fall is a bond rally, a rise a sell-off",
            "bund": "against the Bund = this country's 10-year yield less Germany's, each at its own last date, in basis points",
            "cds": "5-year sovereign CDS: the quote reported each day (World Government Bonds) where one is kept, otherwise the CDS desk's own measure from public trade prints; both are given on the sheet",
            "ciss": "SovCISS is the ECB's sovereign stress index, published daily for eleven euro-area governments; CISS is its systemic index (euro members, United States, United Kingdom, China)",
            "leaders": "the %d largest home-listed companies by market value; contribution = weight x move; moves from the profile file banked each day since %s" % (L.TOP, days[0] if days else "?"),
            "why": C.__doc__.strip().split("\n\n")[0].replace("\n", " "),
            "stale": "a price series more than %d days behind the newest close in the run is left out and named" % STALE_DAYS},
        "sources": [{"what": "national indexes, currencies", "key": W.FMP_ROOT + "<SYMBOL>.json.gz", "engine": "justhodl-fmp-walker"},
                    {"what": "country funds", "key": W.EOD_ROOT + "<TICKER>.json.gz", "engine": "justhodl-polygon-eod"},
                    {"what": "companies", "key": W.PROFILE_ROOT + "part-N/daily/<day>.csv.gz", "engine": "justhodl-fmp-bank"},
                    {"what": "10-year yields, daily", "key": W.YIELD_ROOT + "<slug>.json", "engine": "justhodl-bond-warroom"},
                    {"what": "yields and CDS as reported, by country", "key": W.WORLD_KEY, "engine": "justhodl-ciss-stress"},
                    {"what": "ratings, policy rates", "key": W.SOVEREIGN_KEY, "engine": "justhodl-global-sovereign"},
                    {"what": "sovereign CDS, measured", "key": W.CDS_KEY, "engine": "justhodl-cds-desk"},
                    {"what": "SovCISS, CISS", "key": W.CISS_KEY, "engine": "justhodl-ciss-stress"},
                    {"what": "economic releases", "key": W.CALENDAR_ROOT + "<YYYY-MM>.json.gz", "engine": "justhodl-fmp-walker"},
                    {"what": "headlines", "key": W.NEWS_ROOTS[0][1] + "<day>.json.gz", "engine": "justhodl-fmp-walker"}],
        "reads": store.reads, "not_read": store.missing[:40],
    }
    return {"desk": desk, "countries": docs, "funds": funds}
