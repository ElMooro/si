"""Signal grades from dated bank closes: one deterministic ledger, rebuilt from the signals table every run.

A grade is a pure function of the signal record (what was called, on what, when) and the price banks (price_bank).
The ledger (data/signal-grades/ledger.json.gz) keeps every graded or refused window; rows whose signal record has
since expired are carried forward unchanged, so history is never lost. materialize() turns a ledger row back into the
outcome-row shape outcome_integrity.assess_outcome() checks, with marks that price_bank.verify_mark() re-derives
from the bank.

Scoring rules (unchanged in spirit from the outcome checker, applied to verified prices):
  UP / DOWN               correct when the price return is above / below zero
  OUTPERFORM / UNDERPERFORM  correct when the return minus the benchmark's return is above / below zero
  NEUTRAL                 correct when the move is within +/-0.5% (recorded; not a directional call)
Equity directional calls also carry SPY marks for the same sessions, so alpha vs SPY is measured, not looked up.
"""
from __future__ import annotations

from bisect import bisect_left, bisect_right
from datetime import datetime, timedelta, timezone
import gzip
import json
import math
import re

import price_bank as PB

CONTRACT = "signal-grade-ledger.v1"
LEDGER_KEY = "data/signal-grades/ledger.json.gz"
SUMMARY_KEY = "data/signal-grades/summary.json"
HISTORY_ROOT = "data/signal-grades/history/"
LINEAGE_CONTRACT = "outcome-lineage.v1"      # outcome_integrity.CONTRACT
NEUTRAL_BAND_PCT = 0.5
MATURE_GRACE_DAYS = 7                         # a window this far past its target with no close is refused, not waited on
UP = frozenset(("UP", "BULLISH", "LONG"))
DOWN = frozenset(("DOWN", "BEARISH", "SHORT"))
DIRECTIONAL = frozenset(("UP", "DOWN", "OUTPERFORM", "UNDERPERFORM"))
PLACEHOLDERS = frozenset(("", "TICKER", "TICKER_VS_BENCHMARK", "BASKET_VS_BENCHMARK", "TICKER_VS_BTC", "TICKER_VS_ACWX", "NONE"))
FIELDS = ["grade_id", "signal_id", "signal_type", "window_key", "window_days", "logged_at", "direction",
          "prediction_origin", "direction_basis", "regime", "status", "reason", "kind", "symbol",
          "entry_t", "entry_raw", "entry_factor", "plan", "exit_t", "exit_raw", "exit_rule",
          "bench", "bench_entry_raw", "bench_entry_factor", "bench_plan", "bench_exit_raw",
          "return_pct", "bench_return_pct", "excess_pct", "correct", "graded_at"]
IDX = {f: i for i, f in enumerate(FIELDS)}


def _f(v):
    try:
        x = float(v)
        return x if math.isfinite(x) else None
    except (TypeError, ValueError):
        return None


def _stamp(v):
    if v is None or isinstance(v, bool):
        return None
    if isinstance(v, (int, float)) or (hasattr(v, "is_finite") and not isinstance(v, str)):
        x = _f(v)
        if x is None or x <= 0:
            return None
        if x > 1e11:
            x /= 1000.0
        return datetime.fromtimestamp(x, timezone.utc)
    s = str(v).strip()
    if re.fullmatch(r"\d{9,13}(\.\d+)?", s):
        return _stamp(float(s))
    try:
        d = datetime.fromisoformat(s.replace("Z", "+00:00"))
        return d if d.tzinfo else d.replace(tzinfo=timezone.utc)
    except ValueError:
        return None


def _windows(item):
    out = []
    for w in item.get("check_windows") or []:
        m = re.fullmatch(r"(?:day_)?(\d{1,4})", str(w).strip())
        if m and 0 < int(m.group(1)) <= 1500:
            out.append(int(m.group(1)))
    if not out:
        for k in ("horizon_days", "horizon_days_primary"):
            n = _f(item.get(k))
            if n and 0 < n <= 1500:
                out.append(int(n))
                break
    return sorted(set(out))


def _symbol_from_id(sid):
    parts = str(sid or "").split("#")
    if len(parts) >= 3 and re.fullmatch(r"[A-Za-z][A-Za-z0-9.\-]{0,9}", parts[1]):
        return parts[1].upper()
    m = re.fullmatch(r"[a-z_]+_([A-Z][A-Z0-9.\-]{0,9})_\d{9,13}", str(sid or ""))
    return m.group(1) if m else None


def normalize(item):
    """A signal record (plain python values) -> the facts a grade needs. Never raises."""
    sid = str(item.get("signal_id") or "")
    stype = item.get("signal_type") or item.get("source") or "unknown"
    raw_dir = str(item.get("predicted_direction") or item.get("direction") or "").strip().upper()
    direction = "UP" if raw_dir in UP else "DOWN" if raw_dir in DOWN else raw_dir or None
    measure = str(item.get("measure_against") or "").strip()
    mu = measure.upper()
    symbol = measure if mu not in PLACEHOLDERS else None
    symbol = symbol or (str(item.get("ticker") or "").strip() or None) or _symbol_from_id(sid)
    bench = item.get("benchmark")
    bench = bench.strip().upper() if isinstance(bench, str) and bench.strip() else None
    basis = "recorded"
    if mu in ("TICKER_VS_BENCHMARK", "TICKER_VS_BTC", "TICKER_VS_ACWX"):
        bench = {"TICKER_VS_BTC": "BTC", "TICKER_VS_ACWX": "ACWX"}.get(mu, bench)
        if direction in ("UP", "DOWN"):
            direction = "OUTPERFORM" if direction == "UP" else "UNDERPERFORM"
            basis = "direction_vs_named_benchmark"
    sym = (symbol or "").upper()
    crypto = sym.endswith("-USD") or "crypto" in str(stype).lower() or bench == "BTC" or mu == "TICKER_VS_BTC"
    kind = "crypto" if crypto else "equity"
    if crypto:
        sym = sym.removesuffix("-USD")
    else:
        sym = PB.bank_symbol(sym)
    origin = item.get("prediction_origin")
    if not origin and direction in DIRECTIONAL:
        origin = "explicit_direction"
    md = item.get("metadata") if isinstance(item.get("metadata"), dict) else {}
    regime = item.get("regime_at_log")
    if not isinstance(regime, str) or not regime:
        mr = md.get("regime")
        if isinstance(mr, dict):
            regime = mr.get("label") or ("J%s|%s" % (mr.get("jsi_decile"), mr.get("gssi_band"))
                                         if mr.get("jsi_decile") is not None or mr.get("gssi_band") else None)
        elif isinstance(mr, str):
            regime = mr
    regime = regime or "UNKNOWN"
    reason = None
    if mu == "BASKET_VS_BENCHMARK":
        reason = "basket_not_a_single_instrument"
    elif not sym:
        reason = "no_instrument_recorded"
    elif direction is None:
        reason = "no_direction_recorded"
    elif direction not in DIRECTIONAL and direction != "NEUTRAL":
        reason = "unrecognised_direction"
    elif direction in ("OUTPERFORM", "UNDERPERFORM") and not bench:
        reason = "relative_call_without_benchmark"
    elif crypto and sym not in PB.CRYPTO_IDS:
        reason = "no_price_bank_for_instrument"
    logged = _stamp(item.get("logged_at")) or _stamp(item.get("logged_epoch")) or _stamp(item.get("ts_iso"))
    if reason is None and logged is None:
        reason = "log_time_unknown"
    outcomes = item.get("outcomes") if isinstance(item.get("outcomes"), dict) else None
    return {
        "signal_id": sid, "signal_type": str(stype), "status": item.get("status"), "direction": direction,
        "prediction_origin": origin, "direction_basis": basis, "symbol": sym, "kind": kind,
        "bench": bench, "logged": logged, "windows": _windows(item), "regime": str(regime)[:40],
        "reason": reason, "has_outcomes_attr": outcomes is not None,
        "decided_windows": sorted(k for k in (outcomes or {}) if k.startswith("day_")),
        "has_entry_mark": isinstance(item.get("entry_mark"), dict),
    }


# ------------------------------------------------------------------------------------------------ grading
def _first_after(series, when_utc, kind, after_t=None):
    """Index of the first row whose close is printed strictly after when_utc (and after after_t)."""
    if kind == "crypto":
        lo = bisect_right(series.t, int(when_utc.timestamp() * 1000) - 86_400_000)
    else:
        lo = bisect_left(series.t, int((when_utc - timedelta(hours=20)).timestamp() * 1000))
        while lo < len(series.t) and PB.close_time(series.t[lo]) <= when_utc:
            lo += 1
    if after_t is not None:
        lo = max(lo, bisect_right(series.t, after_t))
    return lo


def _first_at_or_after(series, when_utc, kind, after_t):
    if kind == "crypto":
        lo = bisect_left(series.t, int(when_utc.timestamp() * 1000) - 86_400_000)
    else:
        lo = bisect_left(series.t, int((when_utc - timedelta(hours=20)).timestamp() * 1000))
        while lo < len(series.t) and PB.close_time(series.t[lo]) < when_utc:
            lo += 1
    return max(lo, bisect_right(series.t, after_t))


def _pick(cal, k0, asset, bench):
    """First calendar row from k0 (within NEAR_SESSIONS) where asset and bench both printed. (t, ia, ib) or None."""
    for k in range(k0, min(k0 + PB.NEAR_SESSIONS + 1, len(cal.t))):
        t = cal.t[k]
        ia = asset.index(t)
        ib = bench.index(t) if bench is not None else None
        if ia is not None and (bench is None or ib is not None):
            return t, ia, ib
    return None


def _row(sig, n, **kw):
    r = [None] * len(FIELDS)
    base = {"grade_id": "%s|day_%d" % (sig["signal_id"], n), "signal_id": sig["signal_id"], "signal_type": sig["signal_type"],
            "window_key": "day_%d" % n, "window_days": n, "logged_at": sig["logged"].isoformat() if sig["logged"] else None,
            "direction": sig["direction"], "prediction_origin": sig["prediction_origin"], "direction_basis": sig["direction_basis"],
            "regime": sig["regime"], "kind": sig["kind"], "symbol": sig["symbol"], "bench": None}
    base.update(kw)
    for k, v in base.items():
        r[IDX[k]] = v
    return r


def _correct(direction, ret, excess):
    if direction == "UP":
        return None if ret == 0 else ret > 0
    if direction == "DOWN":
        return None if ret == 0 else ret < 0
    if direction == "OUTPERFORM":
        return None if excess is None or excess == 0 else excess > 0
    if direction == "UNDERPERFORM":
        return None if excess is None or excess == 0 else excess < 0
    if direction == "NEUTRAL":
        return abs(ret) <= NEUTRAL_BAND_PCT
    return None


def grade(sig, bank, now):
    """(rows, entry_mark) for one normalized signal. rows: graded or refused windows (waiting windows give no row)."""
    rows, entry_mark = [], None
    if not sig["windows"]:
        return rows, None
    mature = [n for n in sig["windows"] if sig["logged"] and sig["logged"] + timedelta(days=n + MATURE_GRACE_DAYS) <= now]

    def refuse(reason, windows):
        for n in windows:
            rows.append(_row(sig, n, status="unscoreable", reason=reason, graded_at=now.isoformat()))
        return rows, None

    if sig["reason"]:
        return refuse(sig["reason"], mature if sig["logged"] else sig["windows"])
    kind = sig["kind"]
    relative = sig["direction"] in ("OUTPERFORM", "UNDERPERFORM")
    if kind == "crypto":
        asset = bank.crypto(sig["symbol"])
        bench = bank.crypto(sig["bench"]) if relative else None
        if relative and sig["bench"] not in PB.CRYPTO_IDS:
            return refuse("benchmark_has_no_price_history", mature)
        cal = asset
    else:
        asset = bank.equity(sig["symbol"])
        bsym = PB.bank_symbol(sig["bench"]) if relative else "SPY"
        bench = bank.equity(bsym)
        if bench is None and relative:
            return refuse("benchmark_has_no_price_history", mature)
        cal = bank.calendar()
    if asset is None or not len(asset):
        return refuse("no_price_history", mature)
    if cal is None or not len(cal):
        return rows, None
    use_bench = bench if (relative or (kind == "equity" and bench is not None)) else None
    k0 = _first_after(cal, sig["logged"], kind)
    if k0 >= len(cal.t):
        return rows, None
    pick = _pick(cal, k0, asset, use_bench if relative else None)
    if pick is None:
        if k0 + PB.NEAR_SESSIONS < len(cal.t):
            return refuse("no_close_after_signal", mature)
        return rows, None
    e_t, ea, eb = pick
    eb = use_bench.index(e_t) if use_bench is not None else None
    if kind == "equity":
        entry_mark = PB.build_equity_mark(asset.symbol, e_t, asset.c[ea], 1.0, PB.session_of(e_t), [], asset.key)
    else:
        entry_mark = PB.build_crypto_mark(asset.symbol, e_t, asset.c[ea], asset.key)
    for n in sig["windows"]:
        target = sig["logged"] + timedelta(days=n)
        k1 = _first_at_or_after(cal, target, kind, e_t)
        if k1 >= len(cal.t):
            continue                                   # the close for this window is not banked yet
        hit = _pick(cal, k1, asset, use_bench if relative else None)
        rule = "scheduled"
        if hit is None:
            if asset.last_t is not None and asset.last_t < cal.t[k1] and k1 + PB.NEAR_SESSIONS < len(cal.t) and asset.last_t > e_t:
                t_last = asset.last_t
                if relative and use_bench.index(t_last) is None:
                    rows.append(_row(sig, n, status="unscoreable", reason="no_benchmark_close_at_delisting", graded_at=now.isoformat()))
                    continue
                hit, rule = (t_last, asset.index(t_last), None), "last_close_before_delisting"
            elif k1 + PB.NEAR_SESSIONS < len(cal.t):
                rows.append(_row(sig, n, status="unscoreable", reason="no_close_near_window_end", graded_at=now.isoformat()))
                continue
            else:
                continue
        x_t, xa, _ = hit
        em, xm, problem = PB.pair_marks(bank, asset, ea, xa)
        if problem:
            rows.append(_row(sig, n, status="unscoreable", reason=problem, graded_at=now.isoformat()))
            continue
        ret = (xm["price"] / em["price"] - 1.0) * 100.0
        b_fields, bret, excess = {}, None, None
        if use_bench is not None:
            be, bx = use_bench.index(e_t), use_bench.index(x_t)
            bem = bxm = None
            if be is not None and bx is not None and bx > be:
                bem, bxm, bproblem = PB.pair_marks(bank, use_bench, be, bx)
            else:
                bproblem = "benchmark_close_missing"
            if bproblem or bem is None:
                if relative:
                    rows.append(_row(sig, n, status="unscoreable", reason="benchmark_" + (bproblem or "unavailable"), graded_at=now.isoformat()))
                    continue
            else:
                bret = (bxm["price"] / bem["price"] - 1.0) * 100.0
                excess = ret - bret
                b_fields = {"bench": use_bench.symbol, "bench_entry_raw": float(use_bench.c[be]),
                            "bench_entry_factor": bem["split_factor"], "bench_plan": bem.get("pair_splits") or [],
                            "bench_exit_raw": float(use_bench.c[bx])}
        correct = _correct(sig["direction"], ret, excess)
        rows.append(_row(sig, n, status="graded", reason=None, entry_t=int(e_t), entry_raw=float(asset.c[ea]),
                         entry_factor=em["split_factor"], plan=em.get("pair_splits") or [], exit_t=int(x_t),
                         exit_raw=float(asset.c[xa]), exit_rule=rule, return_pct=ret, bench_return_pct=bret,
                         excess_pct=excess, correct=correct, graded_at=now.isoformat(), **b_fields))
    return rows, entry_mark


# --------------------------------------------------------------------------------------------- materialize
def get(row, f):
    return row[IDX[f]]


def materialize(row):
    """A ledger row as an outcome row for outcome_integrity.assess_outcome (graded rows only)."""
    g = lambda f: row[IDX[f]]  # noqa: E731
    direction = g("direction")
    relative = direction in ("OUTPERFORM", "UNDERPERFORM")
    out = {"outcome_id": g("grade_id"), "signal_id": g("signal_id"), "signal_type": g("signal_type"),
           "window_key": g("window_key"), "predicted_dir": direction, "prediction_origin": g("prediction_origin"),
           "logged_at": g("logged_at"), "regime_at_log": g("regime"), "correct": g("correct"),
           "grade_status": g("status"), "grade_reason": g("reason")}
    if g("status") != "graded":
        out["outcome"] = {"status": "UNSCOREABLE", "reason": g("reason")}
        return out
    if g("kind") == "crypto":
        key = PB.CRYPTO_ROOT + g("symbol") + ".json.gz"
        em = PB.build_crypto_mark(g("symbol"), g("entry_t"), g("entry_raw"), key)
        xm = PB.build_crypto_mark(g("symbol"), g("exit_t"), g("exit_raw"), key)
        bem = bxm = None
        if g("bench"):
            bkey = PB.CRYPTO_ROOT + g("bench") + ".json.gz"
            bem = PB.build_crypto_mark(g("bench"), g("entry_t"), g("bench_entry_raw"), bkey)
            bxm = PB.build_crypto_mark(g("bench"), g("exit_t"), g("bench_exit_raw"), bkey)
    else:
        basis = PB.session_of(g("exit_t"))
        key = PB.EOD_ROOT + g("symbol") + ".json.gz"
        plan = g("plan") or []
        em = PB.build_equity_mark(g("symbol"), g("entry_t"), g("entry_raw"), g("entry_factor"), basis, plan, key)
        xm = PB.build_equity_mark(g("symbol"), g("exit_t"), g("exit_raw"), 1.0, basis, plan, key)
        bem = bxm = None
        if g("bench"):
            bkey = PB.EOD_ROOT + g("bench") + ".json.gz"
            bplan = g("bench_plan") or []
            bem = PB.build_equity_mark(g("bench"), g("entry_t"), g("bench_entry_raw"), g("bench_entry_factor"), basis, bplan, bkey)
            bxm = PB.build_equity_mark(g("bench"), g("exit_t"), g("bench_exit_raw"), 1.0, basis, bplan, bkey)
    ret = (xm["price"] / em["price"] - 1.0) * 100.0
    oc = {"lineage_contract": LINEAGE_CONTRACT, "entry_marks": {"asset": em, "benchmark": bem}, "marks": {"asset": xm, "benchmark": bxm},
          "graded_at_session": xm["as_of"], "entry_session": em["as_of"], "exit_rule": g("exit_rule"),
          "actual_direction": "UP" if ret > NEUTRAL_BAND_PCT else "DOWN" if ret < -NEUTRAL_BAND_PCT else "NEUTRAL",
          "asset_return_pct": ret}
    if relative:
        bret = (bxm["price"] / bem["price"] - 1.0) * 100.0
        oc["excess_return"] = ret - bret
        oc["benchmark_return_pct"] = bret
    else:
        oc["return_pct"] = ret
        if bem is not None:
            bret = (bxm["price"] / bem["price"] - 1.0) * 100.0
            oc["benchmark_return_pct"] = bret
            oc["alpha_vs_benchmark_pct"] = ret - bret
    out["outcome"] = oc
    return out


# ---------------------------------------------------------------------------------------------- ledger io
def load(s3, bucket, key=LEDGER_KEY):
    """(doc, rows) of the stored ledger; ({}, []) when there is none yet."""
    try:
        raw = s3.get_object(Bucket=bucket, Key=key)["Body"].read()
    except Exception as e:  # noqa: BLE001
        code = str(((getattr(e, "response", None) or {}).get("Error") or {}).get("Code") or "")
        if code in ("NoSuchKey", "404") or "NoSuchKey" in type(e).__name__:
            return {}, []
        raise
    doc = json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
    if doc.get("contract") != CONTRACT or doc.get("fields") != FIELDS:
        return doc, []
    rows = doc.pop("rows", None) or []
    return doc, rows


def iter_outcomes(s3, bucket, key=LEDGER_KEY, graded_only=True):
    _, rows = load(s3, bucket, key)
    for r in rows:
        if graded_only and r[IDX["status"]] != "graded":
            continue
        yield materialize(r)


def dump(doc):
    return gzip.compress(json.dumps(doc, separators=(",", ":"), default=str).encode(), compresslevel=6)


def calibration_rows(rows):
    """Clean grades in the shape the calibrator's statistics read: explicit directional calls with a graded result."""
    for r in rows:
        if r[IDX["status"]] != "graded" or not isinstance(r[IDX["correct"]], bool):
            continue
        d = r[IDX["direction"]]
        if d not in DIRECTIONAL or r[IDX["prediction_origin"]] != "explicit_direction":
            continue
        rel = d in ("OUTPERFORM", "UNDERPERFORM")
        ret = r[IDX["return_pct"]]
        oc = {"actual_direction": "UP" if ret > NEUTRAL_BAND_PCT else "DOWN" if ret < -NEUTRAL_BAND_PCT else "NEUTRAL"}
        if rel:
            oc["excess_return"] = r[IDX["excess_pct"]]
        else:
            oc["return_pct"] = ret
        yield {"signal_type": r[IDX["signal_type"]], "window_key": r[IDX["window_key"]], "correct": r[IDX["correct"]],
               "predicted_dir": "UP" if d in ("UP", "OUTPERFORM") else "DOWN", "regime_at_log": r[IDX["regime"]], "outcome": oc}


def wilson_lower(hits, n, z=1.96):
    if not n:
        return 0.0
    p = hits / n
    den = 1 + z * z / n
    return (p + z * z / (2 * n) - z * math.sqrt(p * (1 - p) / n + z * z / (4 * n * n))) / den


def summarize(rows, now):
    """Counts and per-signal-type scores of the explicit directional calls (descriptive; overlapping windows)."""
    status, reasons, by_type = {}, {}, {}
    for r in rows:
        st = r[IDX["status"]]
        status[st] = status.get(st, 0) + 1
        if st != "graded":
            reasons[r[IDX["reason"]]] = reasons.get(r[IDX["reason"]], 0) + 1
            continue
        d = r[IDX["direction"]]
        if d not in DIRECTIONAL or not isinstance(r[IDX["correct"]], bool):
            continue
        origin = r[IDX["prediction_origin"]]
        g = by_type.setdefault(r[IDX["signal_type"]], {"n": 0, "hits": 0, "signed": [], "alpha": [], "rank_observation": 0,
                                                       "windows": {}, "signals": set(), "days": set()})
        if origin != "explicit_direction":
            g["rank_observation"] += 1
            continue
        sign = 1.0 if d in ("UP", "OUTPERFORM") else -1.0
        val = r[IDX["excess_pct"]] if d in ("OUTPERFORM", "UNDERPERFORM") else r[IDX["return_pct"]]
        if val is None:
            continue
        g["n"] += 1
        g["hits"] += r[IDX["correct"]]
        g["signals"].add(r[IDX["signal_id"]])
        if r[IDX["logged_at"]]:
            g["days"].add(str(r[IDX["logged_at"]])[:10])
        g["signed"].append(sign * val)
        if r[IDX["excess_pct"]] is not None and r[IDX["bench"]] == "SPY":
            g["alpha"].append(sign * r[IDX["excess_pct"]])
        w = g["windows"].setdefault(r[IDX["window_key"]], [0, 0])
        w[0] += 1
        w[1] += r[IDX["correct"]]
    types = {}
    for st, g in by_type.items():
        n = g["n"]
        days = sorted(g["days"])
        weeks = {datetime.fromisoformat(d).isocalendar()[:2] for d in days}
        types[st] = {"n": n, "signals": len(g["signals"]), "hit_rate": round(g["hits"] / n, 4) if n else None,
                     "wilson_lower": round(wilson_lower(g["hits"], n), 4) if n else None,
                     "avg_signed_return_pct": round(sum(g["signed"]) / n, 3) if n else None,
                     "n_alpha_vs_spy": len(g["alpha"]),
                     "avg_alpha_vs_spy_pct": round(sum(g["alpha"]) / len(g["alpha"]), 3) if g["alpha"] else None,
                     "rank_observation_rows": g["rank_observation"],
                     "first": days[0] if days else None, "last": days[-1] if days else None, "weeks": len(weeks),
                     "windows": {k: {"n": v[0], "hit_rate": round(v[1] / v[0], 4)} for k, v in sorted(g["windows"].items())}}
    return {"contract": CONTRACT, "generated_at": now.isoformat(), "rows": len(rows), "by_status": status,
            "unscoreable_reasons": dict(sorted(reasons.items(), key=lambda kv: -kv[1])),
            "note": "Explicit directional calls only. Windows of one signal and repeated daily calls overlap, so n overstates independent evidence.",
            "by_signal_type": dict(sorted(types.items(), key=lambda kv: -kv[1]["n"]))}


def encode(header, rows):
    """Gzipped ledger document, written row by row so the whole JSON text is never held at once."""
    import io
    buf = io.BytesIO()
    head = dict(header, contract=CONTRACT, fields=FIELDS, n_rows=len(rows))
    with gzip.GzipFile(fileobj=buf, mode="wb", compresslevel=6) as gz:
        gz.write(json.dumps(head, separators=(",", ":"), default=str)[:-1].encode() + b',"rows":[')
        for i, r in enumerate(rows):
            if i:
                gz.write(b",")
            gz.write(json.dumps(r, separators=(",", ":"), default=str).encode())
        gz.write(b"]}")
    return buf.getvalue()
