"""justhodl-industry-cycle - strong vs weak industries: which US industries are about to boom and which about to bust.

Khalid, 2026-12-12: "build an engine for Strong ve weak industries based on pending orders, manufacturing employment
in that sector, trade statistic for that industry, firing, and what capacity is each industry runnjng at, pending
orders. And you can add whatever metrics and data to predict which industries are about to boom and which are about
to bust"

Free official sources only: Census M3 orders, backlog, shipments, inventories (read from the census-us warehouse
bank), Federal Reserve G.17 output and capacity use and BLS producer prices (FRED), BLS payrolls and weekly hours
(CES) and job openings and layoffs (JOLTS), Census trade by NAICS (exports, imports), two regional Fed new orders
surveys. Market check from the Polygon EOD bank (SPY and industry funds).

Two readings per industry:
  - strength now: every group (orders, inventories, capacity, output, jobs, prices, trade) against the industry's
    own history;
  - boom or bust ahead: the combination that ranked industries best over the following year in 1996-2009 and was
    then checked, unchanged, on 2010-2025 (orders momentum, book-to-bill, backlog growth, minus how stretched
    capacity use is; outside manufacturing, payroll momentum minus rising layoffs).
The test is rerun on every build and published with the reading. Nothing is filled in; a series a source stops
answering is listed as missing.

Writes data/industry-cycle.json (tables, leaders first, S&P 500 and all manufacturing on top),
data/industry-cycle/history.json (monthly readings since 2000 for the charts) and logs graded signals
(industry_cycle) for industries with a fund when a new data month arrives.
"""
try:  # FRED first, the publisher's own number when FRED is missing or late (aws/shared/direct_stand_in)
    import direct_stand_in  # noqa: F401
except Exception:  # noqa: BLE001 - it never blocks the engine
    pass
from datetime import datetime, timezone
import gzip
import json
import os
import time

import ic_catalog as C
import ic_fetch as F
import ic_model as M

ENGINE = "justhodl-industry-cycle"
VERSION = "1.0.0"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
DOCUMENT = "data/industry-cycle.json"
HISTORY = "data/industry-cycle/history.json"
STATE = "data/industry-cycle/_state.json"
SIGNAL_TYPE = "industry_cycle"
BOOM, BUST = 65.0, 35.0          # boom or bust ahead score thresholds (about +/-0.5 standard deviations)
HISTORY_FROM = "2000-01"

FORWARD_SPEC_MFG = {"book_to_bill": 1.0, "backlog_6m": 1.0, "orders_3m": 1.0, "cu_gap": -1.0}
FORWARD_SPEC_OTHER = {"jobs_3m": 1.0, "layoffs": -0.5}
VARIANTS_TESTED = {
    "orders only (book-to-bill, backlog, orders)": {"book_to_bill": 1, "backlog_6m": 1, "orders_3m": 1},
    "orders minus stretched capacity (chosen)": FORWARD_SPEC_MFG,
    "orders minus stretched capacity and output": {"book_to_bill": 1, "backlog_6m": 1, "orders_3m": 0.5, "cu_gap": -1,
                                                   "ip_yoy": -0.5},
    "orders, inventories, layoffs minus stretch": {"book_to_bill": 1, "backlog_6m": 1, "orders_3m": 0.5,
                                                   "inv_to_ship": -0.5, "layoffs": -0.5, "cu_gap": -1, "ip_yoy": -0.5},
}
IN_SAMPLE = ("1996-01", "2009-12")
OUT_OF_SAMPLE = ("2010-01", None)
EPISODES = [("2000-09", "Before the 2001 technology bust"), ("2007-09", "Before the 2008-09 recession"),
            ("2014-09", "Before the 2015-16 oil and dollar bust"), ("2019-06", "Before the 2019-20 slowdown"),
            ("2021-01", "Early in the 2021 reopening boom"), ("2023-06", "The 2023 goods slowdown")]


def composite(meas, spec):
    zs = {m: M.zscores(meas[m]) for m in spec if meas.get(m)}
    months = set()
    for z in zs.values():
        months |= set(z)
    need = 0.5 * sum(abs(w) for w in spec.values())
    out = {}
    for i in months:
        num = den = 0.0
        for m, w in spec.items():
            if m in zs and i in zs[m]:
                num += w * zs[m][i]
                den += abs(w)
        if den >= need:
            out[i] = num / den
    return out


def best_month(comp, parts):
    """Latest month of a composite at which every current part (latest reading within 4 months of the newest
    part) is present, so a reading never rests on the one series that happens to publish first."""
    if not comp:
        return None
    ends = [max(p) for p in parts if p]
    if not ends:
        return max(comp)
    newest = max(ends)
    current = [e for e in ends if e >= newest - 4]
    i = min(current)
    while i >= min(comp) and i not in comp:
        i -= 1
    return i if i in comp else max(comp)


def rnd(v, n=2):
    return None if v is None else round(v, n)


def last_month(*maps):
    ends = [max(m) for m in maps if m]
    return max(ends) if ends else None


def raw_now(s):
    """Readable latest levels for the table (not z-scores)."""
    out = {}
    cu = s.get("cu") or {}
    if cu:
        i = max(cu)
        hist = [cu[j] for j in range(i - 119, i + 1) if j in cu]
        out["capacity_use_pct"] = rnd(cu[i], 1)
        out["capacity_use_10y_avg"] = rnd(sum(hist) / len(hist), 1) if hist else None
        out["capacity_month"] = M.ms(i)
    emp = s.get("emp") or {}
    if emp:
        i = max(emp)
        out["payrolls_thousands"] = rnd(emp[i], 1)
        out["payrolls_yoy_pct"] = rnd((emp[i] / emp[i - 12] - 1) * 100, 2) if emp.get(i - 12) else None
        out["payrolls_6m_change_thousands"] = rnd(emp[i] - emp[i - 6], 1) if emp.get(i - 6) is not None else None
        out["payrolls_month"] = M.ms(i)
    hrs = s.get("hrs") or {}
    if hrs:
        i = max(hrs)
        out["weekly_hours"] = rnd(hrs[i], 1)
    ld = s.get("ld") or {}
    if ld:
        i = max(ld)
        out["layoff_rate_pct"] = rnd(ld[i], 1)
        out["layoff_rate_year_ago"] = rnd(ld.get(i - 12), 1)
    jo = s.get("jo") or {}
    if jo:
        out["openings_rate_pct"] = rnd(jo[max(jo)], 1)
    for key, src in (("orders", "no"), ("backlog", "uo")):
        m = s.get(src) or {}
        if m:
            i = max(m)
            out[key + "_bn"] = rnd(m[i] / 1000.0, 1)
            out[key + "_yoy_pct"] = rnd((M.avg(m, i, 3) / M.avg(m, i - 12, 3) - 1) * 100, 1) if M.avg(m, i - 12, 3) else None
            out[key + "_month"] = M.ms(i)
    for key, src in (("exports", "exp"), ("imports", "imp")):
        m = s.get(src) or {}
        if m:
            i = max(m)
            a, b = M.summ(m, i, 3), M.summ(m, i - 12, 3)
            out[key + "_3m_bn"] = rnd(a / 1e9, 2) if a else None
            out[key + "_yoy_pct"] = rnd((a / b - 1) * 100, 1) if a and b else None
            out[key + "_month"] = M.ms(i)
    ppi = s.get("ppi") or {}
    if ppi:
        i = max(ppi)
        out["ppi_yoy_pct"] = rnd((ppi[i] / ppi[i - 12] - 1) * 100, 1) if ppi.get(i - 12) else None
    ip = s.get("ip") or {}
    if ip:
        i = max(ip)
        out["output_yoy_pct"] = rnd((M.avg(ip, i, 3) / M.avg(ip, i - 12, 3) - 1) * 100, 1) if M.avg(ip, i - 12, 3) else None
    act = s.get("act") or {}
    if act:
        i = max(act)
        out["activity_yoy_pct"] = rnd((M.avg(act, i, 3) / M.avg(act, i - 12, 3) - 1) * 100, 1) if M.avg(act, i - 12, 3) else None
    return out


def stage_of(fwd, strength):
    if fwd is None:
        return None
    if fwd >= BOOM:
        return "Booming" if (strength or 0) >= 50 else "About to boom"
    if fwd <= BUST:
        return "About to bust" if (strength or 100) >= 50 else "Busting"
    return "Leaning up" if fwd >= 55 else ("Leaning down" if fwd <= 45 else "Neutral")


def why(meas_z, spec, top=3):
    """The measures pushing the boom or bust reading most, in words."""
    parts = []
    for m, w in spec.items():
        z = meas_z.get(m)
        if z is None:
            continue
        parts.append((w * z, m, z))
    parts.sort(key=lambda t: -abs(t[0]))
    return [{"measure": m, "label": M.MEASURES[m][2], "z": rnd(z), "push": rnd(p)} for p, m, z in parts[:top]]


def industry_row(key, name, s, notes, spec, kind, etf):
    meas = M.measures(s)
    strength_c, gz, mz = M.score_industry(meas, min_weight=0.35 if kind != "other" else 0.15)
    fwd_c = composite(meas, spec)
    i_f = best_month(fwd_c, [M.zscores(meas[m]) for m in spec if meas.get(m)])
    i_s = best_month(strength_c, list(gz.values()))
    fwd = M.to_score(fwd_c[i_f]) if i_f is not None else None
    fwd_3m = M.to_score(fwd_c[i_f - 3]) if i_f is not None and (i_f - 3) in fwd_c else None
    strength = M.to_score(strength_c[i_s]) if i_s is not None else None
    strength_3m = M.to_score(strength_c[i_s - 3]) if i_s is not None and (i_s - 3) in strength_c else None
    latest_z = {m: z[max(z)] for m, z in mz.items() if z}
    measures_out = []
    for m, z in mz.items():
        if not z:
            continue
        i = max(z)
        measures_out.append({"measure": m, "group": M.MEASURES[m][0], "label": M.MEASURES[m][2],
                             "value": rnd(meas[m].get(i)), "z": rnd(z[i]), "month": M.ms(i),
                             "in_forward": m in spec})
    groups_out = {g: {"label": M.GROUP_LABELS[g], "z": rnd(d[max(d)]), "month": M.ms(max(d))}
                  for g, d in gz.items() if d}
    row = {"key": key, "name": name, "kind": kind, "etf": etf,
           "forward_score": rnd(fwd, 1), "forward_score_3m_ago": rnd(fwd_3m, 1),
           "forward_month": M.ms(i_f) if i_f is not None else None,
           "strength_score": rnd(strength, 1), "strength_score_3m_ago": rnd(strength_3m, 1),
           "strength_month": M.ms(i_s) if i_s is not None else None,
           "stage": stage_of(fwd, strength), "why": why(latest_z, spec), "groups": groups_out,
           "measures": sorted(measures_out, key=lambda r: list(M.MEASURES).index(r["measure"])),
           "now": raw_now(s), "notes": notes}
    hist = []
    lo = M.mi(HISTORY_FROM)
    for i in sorted(set(fwd_c) | set(strength_c)):
        if i >= lo:
            hist.append([M.ms(i), rnd(M.to_score(fwd_c[i]), 1) if i in fwd_c else None,
                         rnd(M.to_score(strength_c[i]), 1) if i in strength_c else None])
    return row, hist, meas, fwd_c


def market_check(etfs, log=print):
    """SPY and industry funds from the Polygon EOD bank: 1, 3 and 12 month returns, funds vs SPY."""
    try:
        import polygon_bankfirst as pb
    except Exception as e:  # noqa: BLE001
        log("[market] bank reader unavailable: %s" % e)
        return {}
    out = {}
    for t in ["SPY"] + sorted(set(e for e in etfs if e)):
        try:
            px = pb.closes(t, sessions=260, complete_only=False)
        except Exception as e:  # noqa: BLE001
            log("[market] %s: %s" % (t, e))
            px = []
        if len(px) < 30:
            continue
        last = px[-1][1]

        def ret(n):
            return rnd((last / px[-1 - n][1] - 1) * 100, 1) if len(px) > n and px[-1 - n][1] else None
        out[t] = {"date": px[-1][0], "close": rnd(last, 2), "r1m": ret(21), "r3m": ret(63), "r12m": ret(252)}
    spy = out.get("SPY") or {}
    for t, d in out.items():
        if t != "SPY":
            for k in ("r1m", "r3m", "r12m"):
                if d.get(k) is not None and spy.get(k) is not None:
                    d[k + "_vs_spy"] = rnd(d[k] - spy[k], 1)
    return out


def run_test(all_meas, ips, bench_ip, other_meas, other_emps, names):
    a0, a1 = M.mi(IN_SAMPLE[0]), M.mi(IN_SAMPLE[1])
    b0 = M.mi(OUT_OF_SAMPLE[0])
    variants = []
    for label, spec in VARIANTS_TESTED.items():
        comps = {k: composite(m, spec) for k, m in all_meas.items()}
        variants.append({"variant": label, "chosen": spec is FORWARD_SPEC_MFG,
                         "in_sample": M.backtest(comps, ips, bench_ip, a0, a1),
                         "out_of_sample": M.backtest(comps, ips, bench_ip, b0, None)})
    comps = {k: composite(m, FORWARD_SPEC_MFG) for k, m in all_meas.items()}
    single = {"in_sample": M.measure_ics(all_meas, ips, bench_ip, a0, a1),
              "out_of_sample": M.measure_ics(all_meas, ips, bench_ip, b0, None)}
    # hit rates: what happened to an industry's output in the year after a boom or bust reading
    hits = {}
    for per, lo, hi in (("in_sample", a0, a1), ("out_of_sample", b0, 10 ** 9)):
        rows = []
        for k, c in comps.items():
            if k not in ips:
                continue
            for i, z in c.items():
                if lo <= i <= hi:
                    ab, rel = M.forward(ips[k], bench_ip, i)
                    if rel is not None:
                        rows.append((M.to_score(z), ab, rel))

        def st(rr):
            n = len(rr)
            if not n:
                return {"n": 0}
            return {"n": n, "output_fell_share": rnd(sum(1 for r in rr if r[1] < 0) / n, 3),
                    "lagged_mfg_share": rnd(sum(1 for r in rr if r[2] < 0) / n, 3),
                    "avg_vs_mfg_pts": rnd(sum(r[2] for r in rr) / n, 2)}
        hits[per] = {"all": st(rows), "boom_reading": st([r for r in rows if r[0] >= BOOM]),
                     "bust_reading": st([r for r in rows if r[0] <= BUST])}
    episodes = []
    for d, label in EPISODES:
        i = M.mi(d)
        xs = sorted([(c[i], k) for k, c in comps.items() if i in c and k in ips])
        if len(xs) < 6:
            continue

        def item(z, k):
            ab, rel = M.forward(ips[k], bench_ip, i)
            return {"key": k, "name": names.get(k, k), "score": rnd(M.to_score(z), 1),
                    "next_year_output_pct": rnd(ab, 1), "next_year_vs_mfg_pts": rnd(rel, 1)}
        episodes.append({"month": d, "label": label, "weakest": [item(z, k) for z, k in xs[:3]],
                         "strongest": [item(z, k) for z, k in reversed(xs[-3:])]})
    # outside manufacturing: payroll momentum and layoffs vs payrolls over the following year
    oc = {k: composite(m, FORWARD_SPEC_OTHER) for k, m in other_meas.items()}
    keys = [k for k in other_emps if other_emps[k]]
    common = set.intersection(*[set(other_emps[k]) for k in keys]) if keys else set()
    import math
    eq = {i: math.exp(sum(math.log(other_emps[k][i]) for k in keys) / len(keys)) for i in common}
    other = {"in_sample": M.backtest(oc, other_emps, eq, a0, a1), "out_of_sample": M.backtest(oc, other_emps, eq, b0, None),
             "target": "payroll growth over the next 12 months vs the average of these industries"}
    return {"target": "industry output (G.17) growth over the 12 months after the next, vs all manufacturing",
            "in_sample_years": "%s to %s" % IN_SAMPLE, "out_of_sample_years": "%s onward" % OUT_OF_SAMPLE[0],
            "chosen_rule": "The combination with the best in-sample rank correlation among the four tested; it was then "
                           "checked unchanged on the out-of-sample years.",
            "variants": variants, "single_measures": single, "hit_rates": hits, "episodes": episodes,
            "outside_manufacturing": other,
            "caveats": ["Scores use today's revised data, not what was known at the time; real-time results would be "
                        "somewhat weaker.",
                        "Rank correlations around 0.15 are a real but modest edge: many single calls miss.",
                        "Months overlap (each forecast covers a year), so the t-statistic is divided by the square "
                        "root of 12 as a rough correction."]}


def fetch_all(log=print, now=None, s3=None):
    from managed_secret import managed_secret
    now = now or datetime.now(timezone.utc)
    fred_key = managed_secret(("FRED_API_KEY", "FRED_KEY"), ("/justhodl/fred/api-key",))
    bls_key = managed_secret(("BLS_API_KEY",), ("/justhodl/bls-api-key", "/justhodl/bls/api-key"))
    census_key = managed_secret(("CENSUS_API_KEY", "CENSUS_KEY"), ("/justhodl/census/api-key",))
    fred, fred_miss = F.fred(C.fred_series(), fred_key, log=log)
    ces, ces_miss = F.bls(C.ces_series(), bls_key, 1990, now.year, log=log)
    jolts, jolts_miss = F.bls(C.jolts_series(), bls_key, 2000, now.year, log=log)
    rows = []
    if s3 is not None:
        try:
            body = s3.get_object(Bucket=BUCKET, Key=F.M3_BANK_KEY)["Body"].read()
            rows = json.loads(gzip.decompress(body))
        except Exception as e:  # noqa: BLE001
            log("[census m3] bank unreadable: %s" % e)
    m3, m3_miss = F.m3_from_bank(rows, C.m3_categories(), log=log)
    trade, trade_miss = F.census_trade(C.trade_codes(), census_key, log=log)
    return {"fred": fred, "ces": ces, "jolts": jolts, "m3": m3, "trade": trade,
            "missing": {"fred": fred_miss, "ces": ces_miss, "jolts": jolts_miss, "m3": m3_miss, "trade": trade_miss}}


def build(src, now, log=print, market=None):
    panel, notes = M.build_panel(C, src["fred"], src["ces"], src["jolts"], src["m3"], src["trade"])
    names = {r[0]: r[1] for r in C.MANUFACTURING}
    names.update({r[0]: r[1] for r in C.OTHER})
    names[C.BENCH[0]] = C.BENCH[1]
    mfg_rows, other_rows, history = [], [], {}
    all_meas, ips, other_meas, other_emps = {}, {}, {}, {}
    for r in C.MANUFACTURING:
        key = r[0]
        row, hist, meas, _ = industry_row(key, r[1], panel[key], notes.get(key, []), FORWARD_SPEC_MFG,
                                          "manufacturing", r[10])
        row["durable"] = r[11]
        mfg_rows.append(row)
        history[key] = hist
        all_meas[key] = meas
        if panel[key]["ip"]:
            ips[key] = panel[key]["ip"]
    b = C.BENCH
    bench_row, bench_hist, _, _ = industry_row(b[0], b[1], panel[b[0]], [], FORWARD_SPEC_MFG, "bench", None)
    history[b[0]] = bench_hist
    for r in C.OTHER:
        key = r[0]
        row, hist, meas, _ = industry_row(key, r[1], panel[key], notes.get(key, []), FORWARD_SPEC_OTHER, "other", r[9])
        other_rows.append(row)
        history[key] = hist
        other_meas[key] = meas
        if panel[key]["emp"]:
            other_emps[key] = panel[key]["emp"]
    test = run_test(all_meas, ips, panel[b[0]]["ip"], other_meas, other_emps, names)

    def order(rows):
        return sorted(rows, key=lambda x: (x["forward_score"] is None, -(x["forward_score"] or 0),
                                           -(x["strength_score"] or 0)))
    mfg_rows, other_rows = order(mfg_rows), order(other_rows)
    for rank, row in enumerate(mfg_rows, 1):
        row["rank"] = rank
    for rank, row in enumerate(other_rows, 1):
        row["rank"] = rank
    market = market or {}
    for row in mfg_rows + other_rows:
        if row.get("etf") and row["etf"] in market:
            row["market"] = market[row["etf"]]
    tide = []
    for key, label, sid in C.TIDE:
        pts = src["fred"].get(sid) or []
        if pts:
            tide.append({"key": key, "name": label, "series": sid, "month": pts[-1][0], "value": pts[-1][1],
                         "three_month_avg": rnd(sum(p[1] for p in pts[-3:]) / min(3, len(pts)), 1),
                         "history": [p for p in pts if p[0] >= HISTORY_FROM]})
    spy = market.get("SPY")
    bench = [{"key": "sp500", "name": "S&P 500 (SPY)", "kind": "market", "market": spy,
              "note": "The market: industry funds are compared with it"} if spy else
             {"key": "sp500", "name": "S&P 500 (SPY)", "kind": "market", "market": None,
              "note": "SPY closes were not in the price bank on this run"},
             bench_row]
    boom = [r["name"] for r in mfg_rows + other_rows if r["stage"] in ("About to boom", "Booming")]
    bust = [r["name"] for r in mfg_rows + other_rows if r["stage"] in ("About to bust", "Busting")]
    months = [r["forward_month"] for r in mfg_rows if r["forward_month"]]
    doc = {"engine": ENGINE, "version": VERSION, "model_version": M.VERSION, "catalog_version": C.VERSION,
           "generated_at": now.isoformat(), "data_month": max(months) if months else None,
           "headline": {"about_to_boom_or_booming": boom, "about_to_bust_or_busting": bust,
                        "strongest": mfg_rows[0]["name"] if mfg_rows else None,
                        "weakest": mfg_rows[-1]["name"] if mfg_rows else None},
           "bench": bench, "manufacturing": mfg_rows, "other": other_rows, "tide": tide, "test": test,
           "thresholds": {"boom": BOOM, "bust": BUST},
           "method": {"forward_manufacturing": FORWARD_SPEC_MFG, "forward_other": FORWARD_SPEC_OTHER,
                      "strength_group_weights": M.GROUP_WEIGHTS, "measures": {k: {"group": v[0], "sign": v[1], "label": v[2]}
                                                                              for k, v in M.MEASURES.items()},
                      "scores": "0 to 100; 50 is normal for that industry, 65 or more reads boom ahead, 35 or less "
                                "reads bust ahead. Each measure is a z-score against the industry's own past only.",
                      "stages": {"Booming": "boom ahead and already strong", "About to boom": "boom ahead, still weak now",
                                 "About to bust": "bust ahead, still strong now", "Busting": "bust ahead and already weak"}},
           "sources": [
               {"name": "U.S. Census Bureau, Manufacturers' Shipments, Inventories and Orders (M3)",
                "link": "https://www.census.gov/manufacturing/m3/index.html"},
               {"name": "Federal Reserve Board, G.17 Industrial Production and Capacity Utilization",
                "link": "https://www.federalreserve.gov/releases/g17/"},
               {"name": "U.S. Bureau of Labor Statistics, Current Employment Statistics (payrolls, hours)",
                "link": "https://www.bls.gov/ces/"},
               {"name": "U.S. Bureau of Labor Statistics, JOLTS (openings, layoffs)", "link": "https://www.bls.gov/jlt/"},
               {"name": "U.S. Bureau of Labor Statistics, Producer Price Index", "link": "https://www.bls.gov/ppi/"},
               {"name": "U.S. Census Bureau, International Trade by NAICS", "link": "https://www.census.gov/foreign-trade/"},
               {"name": "Federal Reserve Banks of Philadelphia and New York, manufacturing surveys",
                "link": "https://fred.stlouisfed.org/"}],
           "not_covered": ["WARN layoff notices: no free national source, so layoffs come from BLS JOLTS by sector "
                           "(manufacturing splits only into durable and nondurable goods).",
                           "Census publishes no separate new orders for nondurable industries; shipments stand in."],
           "missing": src.get("missing", {})}
    return doc, {"engine": ENGINE, "generated_at": now.isoformat(), "series": history,
                 "names": names}


def log_signals(doc, table=None, log=print):
    from signals_emit import log_signal
    if table is None:
        import boto3
        table = boto3.resource("dynamodb", region_name="us-east-1").Table("justhodl-signals")
    n = 0
    for row in doc["manufacturing"] + doc["other"]:
        mk = row.get("market") or {}
        fs = row.get("forward_score")
        if not mk.get("close") or fs is None or row["etf"] == "SPY":
            continue
        if fs >= BOOM:
            direction = "OUTPERFORM"
        elif fs <= BUST:
            direction = "UNDERPERFORM"
        else:
            continue
        if log_signal(table, SIGNAL_TYPE, row["etf"], direction, [30, 91, 182], float(mk["close"]), confidence=0.55,
                      rationale="%s: boom or bust ahead score %.0f (%s), strength now %s, data month %s" % (
                          row["name"], fs, row["stage"], row.get("strength_score"), row.get("forward_month")),
                      benchmark="SPY", signal_value=str(fs),
                      metadata={"engine": ENGINE, "industry": row["key"], "stage": row["stage"],
                                "data_month": row.get("forward_month")}):
            n += 1
    log("[signals] %d logged" % n)
    return n


def run(s3, now=None, dry=False, log=print, src=None, signals=True):
    now = now or datetime.now(timezone.utc)
    t0 = time.time()
    src = src or fetch_all(log=log, now=now, s3=s3)
    etfs = [r[10] for r in C.MANUFACTURING] + [r[9] for r in C.OTHER]
    market = market_check(etfs, log=log)
    doc, hist = build(src, now, log=log, market=market)
    doc["took_seconds"] = round(time.time() - t0, 1)
    if dry:
        return doc, hist, 0
    body = json.dumps(doc, separators=(",", ":"), allow_nan=False).encode("utf-8")
    s3.put_object(Bucket=BUCKET, Key=DOCUMENT, Body=body, ContentType="application/json", CacheControl="public, max-age=300")
    s3.put_object(Bucket=BUCKET, Key=HISTORY, Body=json.dumps(hist, separators=(",", ":")).encode("utf-8"),
                  ContentType="application/json", CacheControl="public, max-age=900")
    state = {}
    try:
        state = json.loads(s3.get_object(Bucket=BUCKET, Key=STATE)["Body"].read())
    except Exception:  # noqa: BLE001
        pass
    logged = 0
    if signals and doc["data_month"] and doc["data_month"] != state.get("signal_month"):
        logged = log_signals(doc, log=log)
        state["signal_month"] = doc["data_month"]
    state.update({"at": now.isoformat(), "data_month": doc["data_month"], "bytes": len(body), "signals_logged": logged})
    s3.put_object(Bucket=BUCKET, Key=STATE, Body=json.dumps(state).encode("utf-8"), ContentType="application/json")
    log("[industry-cycle] wrote %s (%d bytes), data month %s" % (DOCUMENT, len(body), doc["data_month"]))
    return doc, hist, logged


def lambda_handler(event=None, context=None):
    import boto3
    event = event or {}
    s3 = boto3.client("s3", region_name="us-east-1")
    doc, _, logged = run(s3, dry=bool(event.get("dry")), signals=not event.get("no_signals"))
    return {"ok": True, "data_month": doc["data_month"], "manufacturing": len(doc["manufacturing"]),
            "other": len(doc["other"]), "signals": logged,
            "boom": doc["headline"]["about_to_boom_or_booming"], "bust": doc["headline"]["about_to_bust_or_busting"]}
