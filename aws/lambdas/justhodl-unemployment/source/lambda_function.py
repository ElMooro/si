"""justhodl-unemployment - unemployment worldwide, every US state and every US measure, on one map.

Khalid, 2026-12-12: "I want you to create an unemployment engine that tracks unemployment worldwide and put them on a
map and also track unemployment by state and display it and all sort of unemployment data feom fred and european
database in my system and also hong kong, chile, peru, korea"

Free official sources only:
  - FRED: the US unemployment rate and U-1 to U-6, participation and employment ratios, how long people stay
    unemployed and why, rates by age, sex, race, education, nativity and disability, JOLTS openings, quits and
    layoffs, weekly jobless claims, the Sahm rule, every state's rate and weekly claims, NBER recessions;
  - Eurostat une_rt_m (the European database): every EU and EEA country, the euro area and the EU, total and youth;
  - OECD harmonised monthly rates (Korea, Chile, Japan, Canada, Mexico, Colombia, Australia, Israel ...);
  - ILOSTAT monthly and quarterly rates for every other country that publishes them;
  - Hong Kong: Census and Statistics Department (rate, seasonally adjusted rate, underemployment, by age);
  - Peru: central bank (BCRP) Lima Metropolitana survey (rate, by sex and age, underemployment);
  - World Bank modelled ILO estimates and the IMF WEO (already in the world-data warehouse) for the rest of the
    world, yearly, labelled with their year.

Writes data/unemployment.json (US first, then the countries the person named, then every country, leaders first),
data/unemployment/history.json (US and state history for the charts and the state map), data/unemployment/
world-history.json (every country's rate history), and logs graded signals (unemployment_turn) for country funds
when a country's own unemployment turns, once per new data month.
"""
try:  # FRED first, the publisher's own number when FRED is missing or late (aws/shared/direct_stand_in)
    import direct_stand_in  # noqa: F401
except Exception:  # noqa: BLE001 - it never blocks the engine
    pass
from datetime import datetime, timezone
import json
import os
import time

import ue_build as B
import ue_catalog as C
import ue_fetch as F

ENGINE = "justhodl-unemployment"
VERSION = "1.0.0"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
DOCUMENT = "data/unemployment.json"
HISTORY = "data/unemployment/history.json"
WORLD_HISTORY = "data/unemployment/world-history.json"
STATE = "data/unemployment/_state.json"
SIGNAL_TYPE = "unemployment_turn"
HISTORY_FROM = "2000-01"
US_HISTORY_FROM = "1990-01"
NAMES = {"HKG": "Hong Kong", "KOR": "South Korea", "TWN": "Taiwan", "EA": "Euro area", "EU": "European Union",
         "OECD": "OECD", "G7": "G7", "USA": "United States", "GBR": "United Kingdom", "RUS": "Russia", "TUR": "Turkey",
         "PRI": "Puerto Rico", "MAC": "Macao", "IRN": "Iran", "VNM": "Vietnam", "EGY": "Egypt", "SVK": "Slovakia",
         "CZE": "Czechia", "KGZ": "Kyrgyzstan", "LAO": "Laos", "SYR": "Syria", "YEM": "Yemen", "VEN": "Venezuela",
         "CHN": "China", "PER": "Peru", "CHL": "Chile", "BHS": "Bahamas", "GMB": "Gambia", "COD": "DR Congo",
         "COG": "Congo", "KOS": "Kosovo", "XKX": "Kosovo", "PSE": "Palestine",
         "CHI": "Channel Islands"}
SRC_LABEL = {"fred": "BLS through FRED", "eurostat": "Eurostat", "oecd": "OECD", "ilo_m": "ILO (monthly)",
             "ilo_q": "ILO (quarterly)", "hk": "Hong Kong C&SD", "bcrp": "BCRP (Lima Metropolitana)",
             "imf": "IMF WEO (yearly)", "wb": "World Bank, modelled ILO (yearly)"}


def fetch_all(s3=None, log=print):
    from managed_secret import managed_secret
    key = managed_secret(("FRED_API_KEY", "FRED_KEY"), ("/justhodl/fred/api-key",))
    fm, fm_miss = F.fred(C.fred_monthly(), key, start=US_HISTORY_FROM + "-01", log=log)
    fw, fw_miss = F.fred(C.fred_weekly(), key, start="2019-01-01", weekly=True, log=log)
    # the CBO's natural rate runs ten years ahead: its 2036 projection was shown as the latest reading
    this_month = time.strftime("%Y-%m", time.gmtime())
    fm = {k: [p for p in v if p[0] <= this_month] for k, v in fm.items()}
    nrou = fm.get("NROU")          # quarterly series comes back keyed by its first month; fine for display
    es, es_miss, es_updated = F.eurostat(since=HISTORY_FROM, log=log)
    oe, oe_miss = F.oecd(since=HISTORY_FROM, log=log)
    ilo_m, im1 = F.ilo("UNE_DEAP_SEX_AGE_RT_M", since="2000", log=log)
    ilo_q, iq1 = F.ilo("UNE_DEAP_SEX_AGE_RT_Q", since="2000", log=log)
    ilo_my, im2 = F.ilo("UNE_DEAP_SEX_AGE_RT_M", classif="AGE_YTHADULT_Y15-24", since="2000", log=log)
    ilo_qy, iq2 = F.ilo("UNE_DEAP_SEX_AGE_RT_Q", classif="AGE_YTHADULT_Y15-24", since="2000", log=log)
    hk, hk_miss = F.hong_kong(log=log)
    pe, pe_miss = F.bcrp([c for c, _, _ in C.PERU], log=log)
    wb = wby = imf = {}
    meta = {}
    if s3 is not None:
        wb, meta["wb"] = F.warehouse(s3, BUCKET, "data/world-data/wb/SL.UEM.TOTL.ZS.json", log=log)
        wby, meta["wb_youth"] = F.warehouse(s3, BUCKET, "data/world-data/wb/SL.UEM.1524.ZS.json", log=log)
        imf, meta["imf"] = F.warehouse(s3, BUCKET, "data/world-data/imf/LUR.json", log=log)
    return {"fred_m": fm, "fred_w": fw, "nrou": nrou, "eurostat": es, "eurostat_updated": es_updated, "oecd": oe,
            "ilo_m": ilo_m, "ilo_q": ilo_q, "ilo_my": ilo_my, "ilo_qy": ilo_qy, "hk": hk, "peru": pe,
            "wb": wb, "wb_youth": wby, "imf": imf, "meta": meta,
            "missing": {"fred": fm_miss + fw_miss, "eurostat": es_miss, "oecd": oe_miss, "ilo": im1 + iq1 + im2 + iq2,
                        "hong_kong": hk_miss, "peru": pe_miss}}


_ISO_NAMES = None


def _names(src):
    global _ISO_NAMES
    if _ISO_NAMES is None:
        with open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "iso3_names.json"), encoding="utf-8") as f:
            _ISO_NAMES = json.load(f)
    out = dict(_ISO_NAMES)
    for k in ("wb", "imf", "wb_youth"):
        out.update((src.get("meta") or {}).get(k, {}).get("names") or {})
    out.update(NAMES)
    return out


def _since(pts, start):
    return [[p, v] for p, v in pts if str(p) >= start]


def _r2(pts):
    return [[p, None if v is None else round(v, 2)] for p, v in pts]


def build_us(src, now):
    fm, fw = src["fred_m"], src["fred_w"]
    rows = []
    for sid, name, group, unit, good in C.US:
        st = B.stats(fm.get(sid) or [])
        if not st:
            continue
        chg = st.get("chg_12m")
        tone = None
        if chg is not None and abs(chg) > 1e-9:
            tone = "good" if (chg < 0) == (good == "down") else "bad"
        rows.append({"key": sid, "name": name, "group": group, "unit": unit, "good": good, "tone": tone, **st})
    weekly = []
    for sid, name, unit, good in C.US_WEEKLY:
        ws = B.weekly_stats(fw.get(sid) or [])
        if ws:
            weekly.append({"key": sid, "name": name, "unit": unit, "good": good, **ws})
    ur = B.stats(fm.get("UNRATE") or [])
    une, jol = fm.get("UNEMPLOY") or [], fm.get("JTSJOL") or []
    ratio = None
    if une and jol:
        d = dict(une)
        if jol[-1][0] in d and d[jol[-1][0]]:
            ratio = {"month": jol[-1][0], "value": B.rnd(jol[-1][1] / d[jol[-1][0]], 2)}
    sahm = (fm.get("SAHMREALTIME") or [[None, None]])[-1]
    head = {"rate": ur, "trend": B.trend_word(ur), "sahm_realtime": {"month": sahm[0], "value": sahm[1]},
            "openings_per_unemployed": ratio}
    for sid in ("U6RATE", "LNS12300060", "CIVPART"):
        head[sid] = B.stats(fm.get(sid) or [])
    for w in weekly:
        if w["key"] in ("ICSA", "CCSA"):
            head[w["key"]] = w
    return head, rows, weekly


def build_states(src):
    fm, fw = src["fred_m"], src["fred_w"]
    us = B.stats(fm.get("UNRATE") or [])
    rows = []
    for st_code, name in C.STATES:
        st = B.stats(fm.get("%sUR" % st_code) or [])
        if not st:
            continue
        cl = B.weekly_stats(fw.get("%sICLAIMS" % st_code) or [])
        row = {"st": st_code, "name": name, **st, "trend": B.trend_word(st),
               "vs_us": B.rnd(st["value"] - us["value"], 2) if us and us.get("period") == st["period"] else None,
               "claims": cl}
        rows.append(row)
    # leaders first: the lowest unemployment at the top; ties broken by the year's change
    rows.sort(key=lambda r: (r["value"], r.get("chg_12m") or 0))
    for i, r in enumerate(rows, 1):
        r["rank"] = i
    # vs_us uses the US rate of the same month (states publish about two weeks after the national number)
    if us:
        d = dict(fm.get("UNRATE") or [])
        for r in rows:
            if r.get("vs_us") is None and r["period"] in d:
                r["vs_us"] = B.rnd(r["value"] - d[r["period"]], 2)
    return rows


def country_candidates(src, iso):
    c = []
    if iso == "USA":
        c.append(("fred", "BLS through FRED", src["fred_m"].get("UNRATE") or []))
    if iso == "HKG":
        c.append(("hk", "Hong Kong C&SD (seasonally adjusted, 3 months)", src["hk"].get("SAUR") or []))
    geo = {v: k for k, v in C.EUROSTAT_GEO.items() if v}
    if iso in geo:
        c.append(("eurostat", "Eurostat", src["eurostat"].get((geo[iso], "TOTAL")) or []))
    c.append(("oecd", "OECD harmonised", src["oecd"].get((iso, "total")) or []))
    if iso == "PER":
        c.append(("bcrp", "BCRP, Lima Metropolitana (3 months)", src["peru"].get("PN38063GM") or []))
    c.append(("ilo_m", "ILO monthly", src["ilo_m"].get(iso) or []))
    c.append(("ilo_q", "ILO quarterly", src["ilo_q"].get(iso) or []))
    c.append(("imf", "IMF WEO (yearly)", src["imf"].get(iso) or []))
    c.append(("wb", "World Bank modelled ILO (yearly)", src["wb"].get(iso) or []))
    return c


def youth_for(src, iso, freq):
    geo = {v: k for k, v in C.EUROSTAT_GEO.items() if v}
    order = []
    if iso in geo:
        order.append(("eurostat", src["eurostat"].get((geo[iso], "Y_LT25")) or [], "under 25"))
    order.append(("oecd", src["oecd"].get((iso, "youth")) or [], "15 to 24"))
    if iso == "USA":
        order.insert(0, ("fred", src["fred_m"].get("LNS14000036") or [], "20 to 24"))
    if iso == "HKG":
        order.insert(0, ("hk", src["hk"].get("UR_15-19") or [], "15 to 19"))
    if iso == "PER":
        order.insert(0, ("bcrp", src["peru"].get("PN38066GM") or [], "14 to 24, Lima"))
    order += [("ilo_m", src["ilo_my"].get(iso) or [], "15 to 24"), ("ilo_q", src["ilo_qy"].get(iso) or [], "15 to 24"),
              ("wb", src["wb_youth"].get(iso) or [], "15 to 24, yearly")]
    for s, pts, ages in order:
        if pts:
            st = B.stats(pts)
            return {"src": s, "ages": ages, **st}
    return None


# the ILO writes Kosovo as KOS; the map, the IMF and the World Bank write XKX. One country, one row.
ALIASES = {"KOS": "XKX"}


def _alias(src):
    out = dict(src)
    for k, v in src.items():
        if isinstance(v, dict) and any(a in v for a in ALIASES):
            v = dict(v)
            for a, b in ALIASES.items():
                if a in v:
                    old = v.pop(a)
                    if b not in v or (old and v[b] and str(old[-1][0]) > str(v[b][-1][0])):
                        v[b] = old
            out[k] = v
    return out


def build_world(src, now):
    src = _alias(src)
    names = _names(src)
    now_m = now.year * 12 + now.month - 1
    isos = set(src["wb"]) | set(src["imf"]) | set(src["ilo_m"]) | set(src["ilo_q"]) | {"USA", "HKG", "PER"}
    isos |= {a for a, _ in src["oecd"]} | {C.EUROSTAT_GEO.get(g) for g, _ in src["eurostat"] if C.EUROSTAT_GEO.get(g)}
    rows, hist = [], {}
    for iso in sorted(i for i in isos if i):
        pick = B.pick_country(iso, country_candidates(src, iso), now_m)
        if not pick:
            continue
        st = B.stats(pick["pts"])
        annual = None
        for s in ("imf", "wb"):
            if src[s].get(iso):
                annual = {"src": s, "year": src[s][iso][-1][0], "value": B.rnd(src[s][iso][-1][1], 2)}
                break
        row = {"iso": iso, "name": names.get(iso, iso), "src": pick["src"], "source": pick["label"],
               "age_months": pick["age_months"], "stale": pick["stale"], **st, "trend": B.trend_word(st) if st["freq"] == "M" else
               ("Rising" if (st.get("chg_12m") or 0) >= 0.3 else "Falling" if (st.get("chg_12m") or 0) <= -0.3 else "Steady"),
               "youth": youth_for(src, iso, st["freq"]), "annual": annual,
               "aggregate": iso in C.AGGREGATES, "focus": iso in C.FOCUS, "fund": C.FUNDS.get(iso)}
        rows.append(row)
        start = HISTORY_FROM if st["freq"] in ("M", "Q") else "1991"
        h = {"freq": st["freq"], "src": pick["src"], "rate": _r2(_since(pick["pts"], start))}
        hist[iso] = h
    # leaders first: United States on top, then the aggregates, then every country with the lowest rate first;
    # readings older than two years go last, unranked
    def key(r):
        return (0 if r["iso"] == "USA" else 1 if r["aggregate"] else 3 if r["stale"] else 2,
                r["value"] if r["value"] is not None else 99)
    rows.sort(key=key)
    rank = 0
    for r in rows:
        if not r["aggregate"] and r["iso"] != "USA" and not r["stale"]:
            rank += 1
            r["rank"] = rank
    return rows, hist


def build_focus(src, world):
    by = {r["iso"]: r for r in world}
    out = []
    hk = src["hk"]
    if hk:
        out.append({"iso": "HKG", "name": "Hong Kong", "source": C.SOURCES["hk"][0], "link": C.SOURCES["hk"][1],
                    "note": "Three month periods (the month shown is the last of the three).",
                    "measures": [m for m in [
                        dict(key="SAUR", name="Unemployment rate, seasonally adjusted", **(B.stats(hk.get("SAUR") or []) or {})),
                        dict(key="UR", name="Unemployment rate, not adjusted", **(B.stats(hk.get("UR") or []) or {})),
                        dict(key="UDR", name="Underemployment rate", **(B.stats(hk.get("UDR") or []) or {})),
                        dict(key="LFPR", name="Labour force participation rate", **(B.stats(hk.get("LFPR") or []) or {})),
                        dict(key="UR_15-19", name="Ages 15 to 19", **(B.stats(hk.get("UR_15-19") or []) or {})),
                        dict(key="UR_20-29", name="Ages 20 to 29", **(B.stats(hk.get("UR_20-29") or []) or {})),
                        dict(key="UR_50-59", name="Ages 50 to 59", **(B.stats(hk.get("UR_50-59") or []) or {})),
                    ] if m.get("period")],
                    "row": by.get("HKG")})
    pe = src["peru"]
    if pe:
        out.append({"iso": "PER", "name": "Peru", "source": C.SOURCES["bcrp"][0], "link": C.SOURCES["bcrp"][1],
                    "note": "Lima Metropolitana, three month moving average (Peru's monthly survey covers Lima; the "
                            "national rate is quarterly, from the ILO).",
                    "measures": [dict(key=c, name=n, **B.stats(pe[c])) for c, _, n in C.PERU if pe.get(c)],
                    "row": by.get("PER"), "national": by.get("PER", {}).get("annual")})
    for iso, name in (("CHL", "Chile"), ("KOR", "South Korea")):
        oe = src["oecd"]
        ms = []
        for k, label in (("total", "Unemployment rate (OECD harmonised, seasonally adjusted)"),
                         ("youth", "Youth, ages 15 to 24")):
            st = B.stats(oe.get((iso, k)) or [])
            if st:
                ms.append({"key": k, "name": label, **st})
        im = B.stats(src["ilo_m"].get(iso) or [])
        if im:
            ms.append({"key": "ilo_m", "name": "ILO monthly (national survey%s)" % (", 3 month average" if iso == "CHL" else ""), **im})
        if ms:
            out.append({"iso": iso, "name": name, "source": C.SOURCES["oecd"][0], "link": C.SOURCES["oecd"][1],
                        "note": "Chile's INE survey of moving three month periods (the month shown is the last of "
                                "the three), through the OECD and the ILO." if iso == "CHL" else
                                "Statistics Korea's monthly survey, through the OECD and the ILO.",
                        "measures": ms, "row": by.get(iso)})
    order = {k: i for i, k in enumerate(C.FOCUS)}
    out.sort(key=lambda f: order.get(f["iso"], 9))
    return out


def europe_table(src):
    rows = []
    for geo, iso in C.EUROSTAT_GEO.items():
        if not iso:
            continue
        st = B.stats(src["eurostat"].get((geo, "TOTAL")) or [])
        if not st:
            continue
        y = B.stats(src["eurostat"].get((geo, "Y_LT25")) or [])
        a = B.stats(src["eurostat"].get((geo, "Y25-74")) or [])
        rows.append({"geo": geo, "iso": iso, "name": C.AGGREGATES.get(iso) or _names(src).get(iso, geo), **st,
                     "trend": B.trend_word(st), "youth": y, "adults": a, "aggregate": iso in C.AGGREGATES})
    rows.sort(key=lambda r: (0 if r["aggregate"] else 1, r["value"]))
    return rows


def build(src, now, log=print, market=None):
    head, us_rows, weekly = build_us(src, now)
    states = build_states(src)
    world, world_hist = build_world(src, now)
    focus = build_focus(src, world)
    europe = europe_table(src)
    rising = [r["name"] for r in world if r.get("trend") in ("Rising", "Rising fast") and not r["aggregate"]
              and r["freq"] == "M"]
    falling = [r["name"] for r in world if r.get("trend") == "Falling" and not r["aggregate"] and r["freq"] == "M"]
    st_rising = [r["name"] for r in states if (r.get("sahm_gap") or 0) >= B.SAHM_ALERT]
    market = market or {}
    for r in world:
        if r.get("fund") and r["fund"] in market:
            r["market"] = market[r["fund"]]
    counts = {"countries": len([r for r in world if not r["aggregate"]]),
              "monthly": len([r for r in world if r["freq"] == "M" and not r["aggregate"]]),
              "quarterly": len([r for r in world if r["freq"] == "Q" and not r["aggregate"]]),
              "yearly": len([r for r in world if r["freq"] == "A" and not r["aggregate"]]),
              "states": len(states), "us_measures": len(us_rows) + len(weekly)}
    doc = {"engine": ENGINE, "version": VERSION, "build_version": B.VERSION, "catalog_version": C.VERSION,
           "generated_at": now.isoformat(), "data_month": (head.get("rate") or {}).get("period"),
           "headline": {"us": head, "countries_rising": rising, "countries_falling": falling,
                        "states_sahm_alert": st_rising},
           "counts": counts, "us": {"groups": C.GROUP_ORDER, "measures": us_rows, "weekly": weekly},
           "states": states, "focus": focus, "world": world, "europe": europe,
           "europe_updated": src.get("eurostat_updated"),
           "thresholds": {"sahm_alert": B.SAHM_ALERT, "sahm_watch": B.SAHM_WATCH},
           "method": {
               "change": "Changes are within one series: this month against the same month a year earlier "
                         "(quarter against quarter, year against year for yearly sources).",
               "sahm_gap": "Latest 3 month average minus the lowest 3 month average of the prior 12 months. In the "
                           "US, 0.50 or more has marked every recession since 1970 (Claudia Sahm's rule); the same "
                           "measure is shown for every monthly country and state as a gauge, not a forecast.",
               "trend": "Rising fast: Sahm-style gap 0.50 or more. Rising: up 0.3 points or more on the year, or "
                        "gap 0.30 or more. Falling: down 0.3 points or more on the year. Otherwise steady.",
               "map_source": "Each country uses a fresh source, monthly before quarterly before yearly (its own "
                             "statistics office for Hong Kong and Peru, Eurostat for Europe, the OECD, the ILO, then "
                             "the IMF and World Bank yearly figures). Fresh means monthly within 6 months, quarterly "
                             "within 9, yearly within 24. A country with nothing that fresh shows its newest reading "
                             "with its date, and is left out of the rankings.",
               "signal": "unemployment_turn: a country fund is graded UNDERPERFORM (against SPY) when its "
                         "monthly unemployment's Sahm-style gap reaches 0.50, OUTPERFORM when unemployment is down "
                         "0.5 points or more on the year with no rise building (gap under 0.20). The S&P 500 itself "
                         "is graded against cash (BIL) on the US reading. Logged once per new data month.",
               "order": "United States first, then the euro area, EU, OECD and G7, then every country with the "
                        "lowest unemployment first; states with the lowest unemployment first."},
           "sources": [{"key": k, "name": v[0], "link": v[1]} for k, v in C.SOURCES.items()],
           "not_covered": [
               "County and city unemployment: FRED's county series (LAUS) were not reachable by their usual codes on "
               "2026-12-12, so the state map is the finest level for now.",
               "Puerto Rico has no weekly claims series on FRED; its rate is shown.",
               "China, India and most of Africa publish no free monthly series the engine can read: they show the "
               "IMF or World Bank yearly figure with its year, or the ILO quarterly where it exists.",
               "Korea's own Bank of Korea service (ECOS) needs a registered key, so Korea comes through the OECD and "
               "the ILO (the same Statistics Korea survey).",
               "Peru's monthly survey covers Lima Metropolitana only; the national rate is quarterly or yearly."],
           "missing": src.get("missing", {})}
    long_groups = ("Headline", "Recession gauges")
    us_hist = {"us": {sid: _r2(_since(src["fred_m"].get(sid) or [], US_HISTORY_FROM if group in long_groups
                                      else HISTORY_FROM)) for sid, _n, group, *_ in C.US if src["fred_m"].get(sid)},
               "us_weekly": {sid: [[d, v] for d, v in (src["fred_w"].get(sid) or []) if d >= "2019-01-01"]
                             for sid, *_ in C.US_WEEKLY if src["fred_w"].get(sid)},
               "recessions": [p for p, v in (src["fred_m"].get(C.RECESSIONS) or []) if v >= 1],
               "states": {s: _since(src["fred_m"].get("%sUR" % s) or [], HISTORY_FROM) for s, _ in C.STATES
                          if src["fred_m"].get("%sUR" % s)},
               "state_claims": {s: [[d, v] for d, v in (src["fred_w"].get("%sICLAIMS" % s) or []) if d >= "2022-01-01"]
                                for s, _ in C.STATES if src["fred_w"].get("%sICLAIMS" % s)},
               "names": {sid: name for sid, name, *_ in C.US}}
    for sid, name, *_ in C.US_WEEKLY:
        us_hist["names"][sid] = name
    wh = {"engine": ENGINE, "generated_at": now.isoformat(), "countries": world_hist,
          "youth": {}, "focus": {}}
    for r in world:
        y = r.get("youth")
        if y:
            pts = _youth_pts(src, r["iso"], y["src"])
            if pts:
                wh["youth"][r["iso"]] = {"src": y["src"], "ages": y["ages"], "rate": _r2(_since(pts, HISTORY_FROM))}
    wh["focus"]["HKG"] = {k: _since(v, HISTORY_FROM) for k, v in src["hk"].items()}
    wh["focus"]["PER"] = {c: _since(src["peru"][c], HISTORY_FROM) for c, _, _ in C.PERU if src["peru"].get(c)}
    wh["names"] = {r["iso"]: r["name"] for r in world}
    return doc, us_hist, wh


def _youth_pts(src, iso, s):
    geo = {v: k for k, v in C.EUROSTAT_GEO.items() if v}
    return {"eurostat": src["eurostat"].get((geo.get(iso), "Y_LT25")), "oecd": src["oecd"].get((iso, "youth")),
            "fred": src["fred_m"].get("LNS14000036") if iso == "USA" else None,
            "hk": src["hk"].get("UR_15-19") if iso == "HKG" else None,
            "bcrp": src["peru"].get("PN38066GM") if iso == "PER" else None,
            "ilo_m": src["ilo_my"].get(iso), "ilo_q": src["ilo_qy"].get(iso), "wb": src["wb_youth"].get(iso)}.get(s)


def market_check(funds, log=print):
    try:
        import polygon_bankfirst as pb
    except Exception as e:  # noqa: BLE001
        log("[market] bank reader unavailable: %s" % e)
        return {}
    out = {}
    for t in sorted(set(f for f in funds if f) | {"SPY", "BIL"}):
        try:
            px = pb.closes(t, sessions=260, complete_only=False)
        except Exception as e:  # noqa: BLE001
            log("[market] %s: %s" % (t, e))
            px = []
        if len(px) < 30:
            continue
        last = px[-1][1]

        def ret(n):
            return B.rnd((last / px[-1 - n][1] - 1) * 100, 1) if len(px) > n and px[-1 - n][1] else None
        out[t] = {"date": px[-1][0], "close": B.rnd(last, 2), "r3m": ret(63), "r12m": ret(252)}
    return out


def signal_calls(doc):
    """(fund, direction, benchmark, country row) for each country whose monthly unemployment says something."""
    calls = []
    for r in doc["world"]:
        mk, fund = r.get("market") or {}, r.get("fund")
        if not fund or not mk.get("close") or r["freq"] != "M" or (r.get("age_months") or 99) > 4:
            continue
        g, c = r.get("sahm_gap"), r.get("chg_12m")
        if g is not None and g >= B.SAHM_ALERT:
            direction = "UNDERPERFORM"
        elif c is not None and c <= -0.5 and (g is None or g < 0.2):
            direction = "OUTPERFORM"
        else:
            continue
        calls.append((fund, direction, "BIL" if fund == "SPY" else "SPY", r))
    return calls


def log_signals(doc, state, table=None, log=print):
    from signals_emit import log_signal
    if table is None:
        import boto3
        table = boto3.resource("dynamodb", region_name="us-east-1").Table("justhodl-signals")
    seen = state.setdefault("signal_periods", {})
    n = 0
    for fund, direction, bench, r in signal_calls(doc):
        if seen.get(r["iso"]) == r["period"]:
            continue
        if log_signal(table, SIGNAL_TYPE, fund, direction, [30, 91, 182], float(r["market"]["close"]), confidence=0.55,
                      rationale="%s unemployment %.1f%% (%s), %+.1f pts on the year, Sahm-style gap %s, %s" % (
                          r["name"], r["value"], r["period"], r.get("chg_12m") or 0, r.get("sahm_gap"), r["source"]),
                      benchmark=bench, signal_value=str(r.get("sahm_gap")),
                      metadata={"engine": ENGINE, "country": r["iso"], "period": r["period"], "source": r["src"]}):
            n += 1
        seen[r["iso"]] = r["period"]
    log("[signals] %d logged" % n)
    return n


def run(s3, now=None, dry=False, log=print, src=None, signals=True):
    now = now or datetime.now(timezone.utc)
    t0 = time.time()
    src = src or fetch_all(s3=s3, log=log)
    market = market_check(C.FUNDS.values(), log=log)
    doc, hist, wh = build(src, now, log=log, market=market)
    doc["took_seconds"] = round(time.time() - t0, 1)
    if dry:
        return doc, hist, wh, 0
    body = json.dumps(doc, separators=(",", ":"), allow_nan=False).encode("utf-8")
    s3.put_object(Bucket=BUCKET, Key=DOCUMENT, Body=body, ContentType="application/json", CacheControl="public, max-age=300")
    for key, obj in ((HISTORY, hist), (WORLD_HISTORY, wh)):
        s3.put_object(Bucket=BUCKET, Key=key, Body=json.dumps(obj, separators=(",", ":"), allow_nan=False).encode("utf-8"),
                      ContentType="application/json", CacheControl="public, max-age=900")
    state = {}
    try:
        state = json.loads(s3.get_object(Bucket=BUCKET, Key=STATE)["Body"].read())
    except Exception:  # noqa: BLE001
        pass
    logged = log_signals(doc, state, log=log) if signals else 0
    state.update({"at": now.isoformat(), "data_month": doc["data_month"], "bytes": len(body), "signals_logged": logged})
    s3.put_object(Bucket=BUCKET, Key=STATE, Body=json.dumps(state).encode("utf-8"), ContentType="application/json")
    log("[unemployment] wrote %s (%d bytes), US data month %s, %d countries, %d states" % (
        DOCUMENT, len(body), doc["data_month"], doc["counts"]["countries"], doc["counts"]["states"]))
    return doc, hist, wh, logged


def lambda_handler(event=None, context=None):
    import boto3
    event = event or {}
    s3 = boto3.client("s3", region_name="us-east-1")
    doc, _, _, logged = run(s3, dry=bool(event.get("dry")), signals=not event.get("no_signals"))
    return {"ok": True, "data_month": doc["data_month"], "counts": doc["counts"], "signals": logged,
            "rising": doc["headline"]["countries_rising"][:12]}
