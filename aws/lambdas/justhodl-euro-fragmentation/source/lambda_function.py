"""
justhodl-euro-fragmentation — Euro-Area Sovereign Fragmentation Engine.

systemic-stress carries SovCISS as one sub-block. This engine is the
dedicated deep dive on the single question a euro rates desk lives by:
is the monetary union's bond market pricing every member as one currency,
or is it splintering — pricing redenomination / default risk into the
spreads of France, Belgium and the periphery?

Fragmentation is the euro's structural fault line. The 2011-12 crisis took
the BTP-Bund spread to ~550bp before Draghi's "whatever it takes"; the 2024
French snap election drove the OAT-Bund spread to records and, briefly,
near peripheral levels. France is now the locus — and France fragmenting
is more dangerous than Italy fragmenting, because France is a CORE economy,
too large for a small-scale backstop, and its access to the ECB's TPI is
ambiguous while it sits under an excessive-deficit procedure.

The engine fuses two real sources:
  SovCISS  (ECB Data Portal, DAILY) — the ECB's official per-country
      sovereign-stress index; its level, percentile, momentum and the
      cross-country dispersion are the fast fragmentation signal.
  10Y YIELDS  (FRED OECD, monthly) — the concrete tradeable spreads over
      the Bund benchmark in basis points: OAT-Bund, BTP-Bund, Bonos-Bund.

-> a 0-100 fragmentation score, a regime, a core-vs-periphery split, a
dedicated France deep-dive and the ECB-backstop (TPI) context.

OUTPUT: data/euro-fragmentation.json   SCHEDULE: daily 12:20 UTC
Real data only — ECB Data Portal + FRED. Not investment advice.
"""
try:  # FRED first, the publisher's own number when FRED is missing or late (aws/shared/direct_stand_in)
    import direct_stand_in  # noqa: F401
except Exception:  # noqa: BLE001 - it never blocks the engine
    pass
import csv
import io
import json
import os
import time
import urllib.request
from datetime import datetime, timedelta, timezone

import boto3
from ciss_vintage import select_series, observation_quality, calendar_comparison
from managed_secret import managed_secret  # audit 2026-09-08 INST-06: no literal credentials
try:
    import _fred_shim  # noqa: F401
except Exception:
    pass

s3 = boto3.client("s3")
S3_BUCKET = "justhodl-dashboard-live"
OUT_KEY = "data/euro-fragmentation.json"
FRED_KEY = managed_secret(('FRED_API_KEY', 'FRED_KEY'), ("/justhodl/fred/api-key",))

ECB_API = "https://data-api.ecb.europa.eu/service/data"

# euro-area sovereigns — Germany is the risk-free benchmark.
BENCH = "DE"
COUNTRIES = ["DE", "FR", "IT", "ES", "NL", "BE", "AT", "PT", "IE", "GR"]
CORE = {"FR", "NL", "BE", "AT"}          # core / semi-core (ex-Germany)
PERIPHERY = {"IT", "ES", "PT", "GR", "IE"}
NAME = {"DE": "Germany", "FR": "France", "IT": "Italy", "ES": "Spain",
        "NL": "Netherlands", "BE": "Belgium", "AT": "Austria",
        "PT": "Portugal", "IE": "Ireland", "GR": "Greece"}
# FRED OECD 10Y government bond yields, per country.
FRED_10Y = {cc: f"IRLTLT01{cc}M156N" for cc in COUNTRIES}


ECB_STORED = {"DE", "FR", "IT", "ES", "PT", "GR"}    # kept in data/ecb-hist/lt10y_<cc>.json
# ───────────────────────── data fetch ─────────────────────────
def build_audit_donor_context(countries, now=None):
    from macro_donor_inputs import fragmentation_context
    return fragmentation_context(read_existing("data/ciss-stress.json"), countries, now)


def matched_spread_history(country, benchmark):
    """Only matched 10-year observations; no subtraction of different month ends."""
    from donor_contract import numeric
    c={d:numeric(v) for d,v in (country or [])}
    b={d:numeric(v) for d,v in (benchmark or [])}
    return sorted([(d, (c[d]-b[d])*100) for d in c.keys() & b.keys()
                   if c[d] is not None and b[d] is not None], reverse=True)


def _get(url, timeout=25):
    last = None
    for attempt in range(3):
        try:
            req = urllib.request.Request(
                url, headers={"User-Agent": "justhodl-euro-fragmentation/1.0"})
            with urllib.request.urlopen(req, timeout=timeout) as r:
                return r.read()
        except Exception as e:
            last = e
            if attempt < 2:
                time.sleep(1.0 * (attempt + 1))
    raise last or RuntimeError(f"fetch failed: {url}")


def ciss_series(key, last_n=2900):
    """ECB CISS dataflow series -> newest-first [(date, float)]."""
    url = f"{ECB_API}/CISS/{key}?format=csvdata&lastNObservations={last_n}"
    raw = _get(url).decode("utf-8", "ignore")
    rdr = csv.reader(io.StringIO(raw))
    rows = list(rdr)
    if len(rows) < 2:
        return []
    header = rows[0]
    try:
        ti = header.index("TIME_PERIOD")
        vi = header.index("OBS_VALUE")
    except ValueError:
        return []
    out = []
    for row in rows[1:]:
        if len(row) <= max(ti, vi):
            continue
        d, v = row[ti].strip(), row[vi].strip()
        if not d or v in ("", "NaN", "."):
            continue
        try:
            out.append((d, float(v)))
        except ValueError:
            continue
    out.sort(key=lambda x: x[0], reverse=True)
    return out


def fred(series_id, limit=400, cached=None):
    """FRED observations -> newest-first [(date, float)]."""
    from donor_contract import numeric
    from ciss_source_model import period_end
    now = datetime.now(timezone.utc)
    def completed(day):
        try:return period_end(day[:7],'M')<=now.date()
        except (ValueError,TypeError):return False
    rows = sorted([(o['date'],numeric(o.get('value'))) for o in (cached or [])
                   if isinstance(o,dict) and o.get('date') and completed(o['date']) and numeric(o.get('value')) is not None], reverse=True)
    # Shared FRED cache stores original percent values. Observation dates,
    # not cache publication time, decide whether a monthly yield is usable.
    if rows and observation_quality(rows[0][0], 'M', now.isoformat(), now)['status'] == 'fresh':
        return rows[:limit]
    url = ("https://api.stlouisfed.org/fred/series/observations"
           f"?series_id={series_id}&api_key={FRED_KEY}&file_type=json"
           f"&sort_order=desc&limit={limit}")
    d = json.loads(_get(url))
    out = []
    for o in d.get("observations", []):
        v = o.get("value")
        if v in (None, ".", ""):
            continue
        try:
            if completed(o['date']):out.append((o["date"], float(v)))
        except (TypeError, ValueError):
            continue
    return out


def add_newer_months(rows, stored, now):
    """FRED repeats the ECB's monthly 10-year yields and can be a month late for one country. Add
    the finished months the platform already holds from the ECB itself; newest first."""
    from donor_contract import numeric
    if not rows:
        return rows
    last, this = rows[0][0][:7], now.strftime("%Y-%m")
    extra = []
    for p in (stored or {}).get("points") or []:
        month = str(p[0])[:7] if p else ""
        if len(month) == 7 and last < month < this and numeric(p[1]) is not None:
            extra.append((month + "-01", numeric(p[1])))
    return sorted(extra, reverse=True) + rows


# ───────────────────────── helpers ─────────────────────────
def val_days_ago(obs, days):
    if not obs:
        return None
    latest_d = datetime.fromisoformat(obs[0][0])
    target = latest_d - timedelta(days=days)
    return min(obs, key=lambda o: abs(datetime.fromisoformat(o[0])
                                      - target))[1]


def level_change(obs, days):
    base = val_days_ago(obs, days)
    if base is None or not obs:
        return None
    return obs[0][1] - base


def percentile(obs):
    if not obs or len(obs) < 30:
        return None
    latest_v = obs[0][1]
    vals = [v for _, v in obs]
    return round(sum(1 for v in vals if v <= latest_v) / len(vals) * 100, 1)


def latest(obs):
    return obs[0][1] if obs else None


def clamp(v, lo, hi):
    return max(lo, min(hi, v))


def mean(xs):
    xs = [x for x in xs if x is not None]
    return sum(xs) / len(xs) if xs else None


def stdev(xs):
    xs = [x for x in xs if x is not None]
    if len(xs) < 2:
        return None
    m = sum(xs) / len(xs)
    return (sum((x - m) ** 2 for x in xs) / (len(xs) - 1)) ** 0.5


def sovciss_regime(pct, level):
    if pct is None:
        return "UNKNOWN"
    if pct >= 95 and (level or 0) >= 0.20:
        return "STRESSED"
    if pct >= 85:
        return "ELEVATED"
    if pct >= 60:
        return "FIRM"
    return "CALM"


def read_existing(key):
    try:
        return json.loads(s3.get_object(Bucket=S3_BUCKET,
                                        Key=key)["Body"].read())
    except Exception:
        return None


# ───────────────────────── handler ─────────────────────────
def lambda_handler(event, context):
    t0 = time.time()
    now = datetime.now(timezone.utc)
    errors = []

    # ── 1. SovCISS (daily) + 10Y yields (monthly) per country ──
    sov, y10, sov_quality, sov_sources = {}, {}, {}, {}
    warehouse = read_existing("data/ciss-stress.json") or {}
    yield_cache = read_existing('data/fred-cache.json') or {}
    for cc in COUNTRIES:
        sov[cc], sov_quality[cc], sov_sources[cc] = select_series(warehouse, cc, True, now)
        if not sov[cc]: errors.append("SovCISS/"+cc+": current warehouse observation unavailable")
        try:
            y10[cc] = fred(FRED_10Y[cc], cached=yield_cache.get(FRED_10Y[cc]))
            if cc in ECB_STORED:
                y10[cc] = add_newer_months(y10[cc], read_existing(f"data/ecb-hist/lt10y_{cc.lower()}.json"), now)
            if not y10[cc]:
                errors.append(f"10Y/{cc}: empty")
        except Exception as e:
            errors.append(f"10Y/{cc}: {str(e)[:55]}")
            y10[cc] = []

    yield_quality = {cc:observation_quality(rows[0][0] if rows else None, "M", now.isoformat(), now)
                     for cc,rows in y10.items()}
    for cc,q in yield_quality.items():
        if q["status"] != "fresh":
            y10[cc] = []
            errors.append("10Y/"+cc+": current monthly observation unavailable")
    bund = latest(y10.get(BENCH))

    # ── 2. per-country fragmentation block ──
    countries = {}
    for cc in COUNTRIES:
        s = sov[cc]
        sc = latest(s)
        source=sov_sources[cc]
        pct = source.get("percentile_5y") if s else None
        c1w=calendar_comparison(source,days=7) if s else {}
        c1m=calendar_comparison(source,months=1) if s else {}
        y = latest(y10.get(cc))
        matched = matched_spread_history(y10.get(cc), y10.get(BENCH))
        spread_bp = round(matched[0][1],1) if matched else None
        def sp_chg(days):
            change=level_change(matched, days)
            return round(change,1) if change is not None else None

        countries[cc] = {
            "name": NAME[cc], "sovciss_quality": sov_quality[cc],
            "group": "benchmark" if cc == BENCH else (
                "core" if cc in CORE else "periphery"),
            "sovciss": sc, "sovciss_decimal":source.get("latest_decimal") if s else None,
            "sovciss_source_key":source.get("key"), "sovciss_evidence":source.get("evidence"),
            "sovciss_source_row":source.get("source_row"), "sovciss_definition":source.get("source_metadata"),
            "sovciss_source_acquired_at":source.get("acquired_at"),
            "sovciss_comparisons":{"1w":c1w,"1m":c1m}, "sovciss_percentile_window":"five calendar years of full source observations",
            "sovciss_calls_eligible":False, "sovciss_sizing_eligible":False,
            "sovciss_percentile": pct,
            "sovciss_change_1w": c1w.get("value"),
            "sovciss_change_1m": c1m.get("value"),
            "sovciss_regime": sovciss_regime(pct, sc),
            "yield_10y_pct": round(y, 3) if y is not None else None,
            "spread_vs_bund_bp": spread_bp,
            "spread_as_of": matched[0][0] if matched else None,
            "spread_maturity_years": 10,
            "yield_as_of": y10[cc][0][0] if y10.get(cc) else None,
            "sovciss_as_of": s[0][0] if s else None,
            "spread_pair_status": "MATCHED_DATES" if matched else "BLOCKED_NO_COMMON_OBSERVATION",
            "spread_change_1m_bp": sp_chg(30),
            "spread_change_3m_bp": sp_chg(91),
            "spread_change_6m_bp": sp_chg(182),
        }

    # ── 3. core vs periphery decomposition ──
    core_sp = {c: countries[c]["spread_vs_bund_bp"] for c in CORE
               if countries[c]["spread_vs_bund_bp"] is not None}
    peri_sp = {c: countries[c]["spread_vs_bund_bp"] for c in PERIPHERY
               if countries[c]["spread_vs_bund_bp"] is not None}
    widest_core = max(core_sp, key=core_sp.get) if core_sp else None
    widest_peri = max(peri_sp, key=peri_sp.get) if peri_sp else None
    # which countries are the 3 most-stressed by SovCISS
    sov_pct = {c: countries[c]["sovciss_percentile"] for c in COUNTRIES
               if c != BENCH and countries[c]["sovciss_percentile"]
               is not None}
    top3 = sorted(sov_pct, key=sov_pct.get, reverse=True)[:3]
    core_stress_flag = any(c in CORE for c in top3)
    cvp_read = (
        f"Core spreads average {mean(list(core_sp.values())):.0f}bp over the "
        f"Bund (widest: {NAME.get(widest_core, '?')} "
        f"{core_sp.get(widest_core, 0):.0f}bp); periphery averages "
        f"{mean(list(peri_sp.values())):.0f}bp (widest: "
        f"{NAME.get(widest_peri, '?')} {peri_sp.get(widest_peri, 0):.0f}bp). "
        + ("A core economy sits among the most-stressed sovereigns — core "
           "fragmentation is structurally more dangerous than peripheral "
           "stress." if core_stress_flag else
           "Stress is concentrated in the periphery, the historically "
           "normal pattern.")
        if core_sp and peri_sp
        else "Core/periphery spread data partial.")

    # ── 4. FRAGMENTATION SCORE (0-100) ──
    all_sp = {c: countries[c]["spread_vs_bund_bp"] for c in COUNTRIES
              if c != BENCH and countries[c]["spread_vs_bund_bp"]
              is not None}
    widest_bp = max(all_sp.values()) if all_sp else None
    # the pace compares one month: a country still on an older month is not this month's move
    newest = max((countries[c]["spread_as_of"] for c in all_sp), default=None)
    sp_moms = [countries[c]["spread_change_1m_bp"] for c in all_sp
               if countries[c]["spread_change_1m_bp"] is not None
               and countries[c]["spread_as_of"] == newest]
    fastest_widening = max(sp_moms) if sp_moms else None
    sov_levels = [countries[c]["sovciss"] for c in COUNTRIES
                  if c != BENCH and countries[c]["sovciss"] is not None]
    dispersion = stdev(sov_levels)
    sov_moms = [countries[c]["sovciss_change_1m"] for c in COUNTRIES
                if countries[c]["sovciss_change_1m"] is not None]
    fastest_sov = max(sov_moms) if sov_moms else None

    score, comps = 0.0, {}
    sc1 = clamp((widest_bp or 0) / 300, 0, 1) * 30
    comps["widest_spread"] = round(sc1, 1); score += sc1
    sc2 = clamp((fastest_widening or 0) / 40, 0, 1) * 25
    comps["spread_widening_pace"] = round(sc2, 1); score += sc2
    sc3 = clamp((dispersion or 0) / 0.06, 0, 1) * 20
    comps["sovciss_dispersion"] = round(sc3, 1); score += sc3
    sc4 = clamp((fastest_sov or 0) / 0.04, 0, 1) * 15
    comps["sovciss_momentum"] = round(sc4, 1); score += sc4
    sc5 = 10.0 if core_stress_flag else 0.0
    comps["core_fragmentation_flag"] = sc5; score += sc5
    score = round(clamp(score, 0, 100), 1)

    if score >= 70:
        regime = "ACUTE FRAGMENTATION"
    elif score >= 48:
        regime = "FRAGMENTATION RISK"
    elif score >= 25:
        regime = "DISPERSION"
    else:
        regime = "COHESIVE"
    frag_read = (
        f"Euro-area fragmentation {score:.0f}/100 — {regime.lower()}. Widest "
        f"sovereign spread {widest_bp:.0f}bp; fastest 1m widening "
        f"{fastest_widening:+.0f}bp. "
        + ("Spreads are widening with core involvement — the union's bond "
           "market is pricing meaningful divergence; watch the ECB's "
           "response function." if score >= 48 else
           "The bloc's bond markets are pricing broadly as one currency; "
           "divergence is contained.")
        if widest_bp is not None and fastest_widening is not None
        else "Fragmentation score partial.")

    # ── 5. FRANCE DEEP-DIVE ──
    fr = countries["FR"]
    fr_read = (
        f"France OAT-Bund spread {fr['spread_vs_bund_bp']:.0f}bp "
        f"({fr['spread_change_3m_bp']:+.0f}bp / 3m); SovCISS at its "
        f"{fr['sovciss_percentile']:.0f}th percentile ({fr['sovciss_regime'].lower()}). "
        "France is the fragmentation locus that matters most: a core "
        "economy with a large deficit and fragile politics. Core "
        "fragmentation is harder to backstop than peripheral stress — "
        "France is too big for a Greece-style programme, and its access to "
        "the ECB's TPI is ambiguous while it runs an excessive deficit."
        if fr["spread_vs_bund_bp"] is not None
        and fr["sovciss_percentile"] is not None
        else "France detail partial.")
    france_focus = {
        "oat_bund_spread_bp": fr["spread_vs_bund_bp"],
        "spread_change_1m_bp": fr["spread_change_1m_bp"],
        "spread_change_3m_bp": fr["spread_change_3m_bp"],
        "sovciss": fr["sovciss"],
        "sovciss_percentile": fr["sovciss_percentile"],
        "sovciss_regime": fr["sovciss_regime"],
        "is_most_stressed_core": widest_core == "FR",
        "read": fr_read,
    }

    # ── 6. ECB backstop context ──
    ecb_backstop = {
        "instrument": "Transmission Protection Instrument (TPI)",
        "read": ("The ECB's TPI (created July 2022) can buy a member state's "
                 "bonds without limit to counter 'unwarranted, disorderly' "
                 "fragmentation — a powerful implicit cap on spreads. But "
                 "eligibility is conditional on sound fiscal policy, so the "
                 "backstop is most reliable exactly where it is least "
                 "needed; a large core sovereign under fiscal strain is the "
                 "uncomfortable edge case."),
    }

    # ── 7. cross-reference (do not rebuild) ──
    ssj = read_existing("data/systemic-stress.json") or {}
    cbi = read_existing("data/cb-injection.json") or {}
    ecd = read_existing("data/ecb-detail.json") or {}
    cross = {
        "systemic_stress_composite": (ssj.get("composite") or {}).get(
            "score_0_100"),
        "systemic_stress_regime": (ssj.get("composite") or {}).get("regime"),
        "cb_injection_global_impulse": (cbi.get("global_injection_impulse")
                                        or {}).get("label"),
        "ecb_stance": ecd.get("stance_label"),
    }

    headline = (
        f"Euro fragmentation {regime}. Score {score:.0f}/100 — widest "
        f"spread {widest_bp:.0f}bp ({NAME.get(max(all_sp, key=all_sp.get))}); "
        f"France OAT-Bund {fr['spread_vs_bund_bp']:.0f}bp."
        if widest_bp is not None and all_sp
        and fr["spread_vs_bund_bp"] is not None
        else f"Euro-area sovereign fragmentation: {regime} (partial data).")

    core_ok = (sum(1 for c in COUNTRIES if sov.get(c)) >= 6
               and bund is not None)
    out = {
        "schema_version": "1.0",
        "method": "euro_area_sovereign_fragmentation",
        "generated_at": now.isoformat(),
        "elapsed_s": round(time.time() - t0, 2),
        "ok": core_ok and len(errors) <= 8,
        "headline": headline,
        "fragmentation": {
            "score_0_100": score,
            "regime": regime,
            "components": comps,
            "widest_spread_bp": widest_bp,
            "fastest_widening_1m_bp": fastest_widening,
            "read": frag_read,
        },
        "bund_benchmark_10y_pct": round(bund, 3) if bund is not None else None,
        "countries": countries,
        "core_vs_periphery": {
            "core_avg_spread_bp": (round(mean(list(core_sp.values())), 1)
                                   if core_sp else None),
            "periphery_avg_spread_bp": (round(mean(list(peri_sp.values())), 1)
                                        if peri_sp else None),
            "widest_core": widest_core,
            "widest_periphery": widest_peri,
            "most_stressed_top3": top3,
            "core_stress_flag": core_stress_flag,
            "read": cvp_read,
        },
        "france_focus": france_focus,
        "ecb_backstop": ecb_backstop,
        "cross_reference": cross,
        "ciss_context": build_audit_donor_context(countries, now),
        "sources": ["ECB Data Portal — SovCISS (sovereign stress, daily)",
                    "FRED — OECD 10Y government bond yields"],
        "errors": errors,
    }

    missing = ["sovciss."+cc for cc,q in sov_quality.items() if q["status"] != "fresh"]
    missing += ["yield_10y."+cc for cc,q in yield_quality.items() if q["status"] != "fresh"]
    out["quality"] = {"observation_date": min((q["observation_date"] for q in sov_quality.values() if q["observation_date"]),default=None),
        "publication_date":now.isoformat(), "frequency":"daily", "freshness_basis":"canonical_ECB_daily_and_FRED_monthly_observations",
        "status":"incomplete" if missing else "fresh", "missing":missing, "yield_input_quality":yield_quality}
    out["ciss_warehouse"] = {"key":"data/ciss-stress.json", "generated_at":warehouse.get("generated_at"), "replay":warehouse.get("replay")}
    out["field_units"] = {"fragmentation.score_0_100":"score_0_100", "countries.*.spread_vs_bund_bp":"bp", "countries.*.yield_10y_pct":"pct"}
    out["yield_frequency_note"] = "Monthly OECD average 10-year yields; matched month spreads, not executable live quotes."
    if missing:
        out["fragmentation"].update(score_0_100=None, regime="UNAVAILABLE", read="Required current sovereign/yield inputs are incomplete.")
        out["headline"] = "Fragmentation assessment unavailable; dated observations remain below."
    out.update(calls_eligible=False,sizing_eligible=False,call=None,
        decision={"verb":"WAIT","meaning":"abstain","reason":"Dated stress measures and monthly yield averages do not establish a validated forecast or position weight."})
    out["quality"]["publication_date"]=None
    out["quality"]["warehouse_generated_at"]=warehouse.get("generated_at")
    out["quality"]["original_source_scope"]="CISS/SovCISS; monthly yield originals remain a separate migration"
    out["quality"]["calibration_status"]="HEURISTIC_REVIEW_ONLY"
    out["fragmentation"]["score_kind"]="unvalidated descriptive heuristic; not crisis probability, forecast or sizing input"
    out["fragmentation"]["calls_eligible"]=False
    s3.put_object(Bucket=S3_BUCKET, Key=OUT_KEY,
                  Body=json.dumps(out, indent=2).encode("utf-8"),
                  ContentType="application/json", CacheControl="max-age=300")
    print(f"[euro-fragmentation] {regime} {score}/100 | widest "
          f"{widest_bp}bp | France OAT-Bund {fr['spread_vs_bund_bp']}bp | "
          f"errors={len(errors)}")
    return {"statusCode": 200,
            "body": json.dumps({"ok": out["ok"], "score": score,
                                "regime": regime,
                                "france_oat_bund_bp":
                                    fr["spread_vs_bund_bp"],
                                "errors": len(errors)})}
