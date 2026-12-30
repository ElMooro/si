"""justhodl-sharadar-bank 2.3.0 - keeps Khalid's private Sharadar bank current, once a day.

Khalid, 2026-12-15: "Ok i signed up for sharadar"; 2026-12-24: "Anymore critical data we need ... especially institutional
data and institutional buying and selling".  2.0.0 (Dec 24 2026) reads Sharadar's own service (sharadar_api), where his
bundle was bought; every version before it asked Nasdaq Data Link, which does not know that key, and banked nothing.
Licensed for personal use, so every figure stays under the private sharadar-bank/ prefix; the public
data/sharadar.json carries only access, counts and freshness.

Each run (about 90 small calls, one a second at most):
  1. access check (one call): paid | sample | none. Anything but paid writes the summary and stops.
  2. reference tables: TICKERS (listed and delisted), SP500 membership history, ACTIONS and EVENTS of the last weeks merged.
  3. SEP (stocks), SFP (funds) and DAILY (valuations) since the last banked day (10 days at least), one file a day.
  4. SF1 as-first-reported rows (ARQ, ARY) updated in that window, merged per ticker.
  5. SF2 insider trades filed in that window, merged into their month.
  6. SF3A / SF3B 13F totals of the last two quarter ends, replaced whole (late filers keep changing them for weeks).
  7. names delisted in the last 60 days get their whole life of bars banked (sharadar-bank/dead/).
  8. what the bank holds, in counts, goes to data/sharadar-coverage.json for the Sharadar page (sharadar_cover).
  9. (2.2.0) S&P 500 market breadth: the new days' counts over that day's members (advancers, decliners, up and down dollar
     volume, members above their 50 and 200-day averages, new 52-week highs and lows) are added to data/sp500-breadth.json
     for the chart's breadth panes (sharadar_breadth). Counts only, no licensed price leaves the bank.
 10. (2.3.0) the chart's S&P 500 drop box (sharadar_index; Khalid, 2026-12-30): data/sp500-money.json, the index's total profits,
     sales, margins and valuation ratios by week over that day's members, and data/sp500-levels.json, members at all-time highs
     and lows, above and below their averages. Sums, ratios and counts only.
The history itself is loaded from Sharadar's bulk files on a GitHub runner (scripts/sharadar_history.py), then again each
month so later splits and dividends reach the old adjusted prices; its marks are in _state.json "history"."""
from datetime import datetime, timedelta, timezone
import json
import time

import sharadar_bank as B
import sharadar_cover as C
import sharadar_breadth as SB
import sharadar_index as SX

VERSION = "2.3.0"   # 2.3.0: the S&P 500 as one company, all-time highs and lows; 2.2.0: S&P 500 breadth counts for the chart; 2.1.0: the coverage document; 2.0.1: day-by-day questions and bulk files, never a question over several pages


def _iso(d):
    return d.isoformat()


def quarter_ends(today, n):
    """The last n calendar quarter ends before today, newest first."""
    out, y, q = [], today.year, (today.month - 1) // 3
    while len(out) < n:
        if q == 0:
            y, q = y - 1, 4
        out.append("%d-%s" % (y, ("03-31", "06-30", "09-30", "12-31")[q - 1]))
        q -= 1
    return out


def run(now=None, s3=None):
    now = now or datetime.now(timezone.utc)
    s3 = s3 or B.s3c()
    t0 = time.time()
    st = B.state(s3)
    acc = B.access()
    out = {"version": VERSION, "as_of": now.isoformat(timespec="seconds"), "access": acc, "steps": {}}
    if acc != "paid":
        out["note"] = "Sharadar's service did not open this month's prices (%s); nothing banked this run" % acc
        B.save_state(s3, st)
        _summary(s3, st, out)
        return out
    today = now.date()
    steps = out["steps"]
    last = min([st.get(k + "_last_day") or "9" for k in ("sep", "sfp", "daily")])
    since = min(_iso(today - timedelta(days=10)), max(last, _iso(today - timedelta(days=120))) if last != "9" else "9")

    def step(name, fn):
        try:
            steps[name] = fn()
        except Exception as e:  # noqa: BLE001
            steps[name] = {"error": str(e)[:160]}

    def days(table, cols):
        got = B.bank_days(s3, table, B.query_days(table, since, _iso(today)), cols)
        if got:
            k = "%s_last_day" % table.lower()
            st[k] = max(max(got), st.get(k) or "")
        return {"days": len(got), "last_day": max(got) if got else None, "names_last_day": got[max(got)] if got else 0}

    def sf1():
        rows = [r for dim in ("ARQ", "ARY")
                for r in B.query("SF1", {"dimension": dim, "lastupdated.gte": since, "date.gte": _iso(today - timedelta(days=400))})]
        return {"rows": len(rows), "tickers": B.bank_sf1(s3, rows)}

    def sf2():
        got = B.bank_insiders(s3, B.query_days("SF2", since, _iso(today)))
        return {"months": len(got), "rows_last_month": got[max(got)] if got else 0}

    def sf3(table):
        q = quarter_ends(today, 2)
        got = B.bank_13f(s3, table, (r for r in B.bulk(table, "5") if (r.get("calendardate") or "")[:10] in q))
        return {"quarters": len(got), "last_quarter": max(got) if got else None, "rows_last_quarter": got[max(got)] if got else 0}

    step("tickers", lambda: B.bank_tickers(s3))
    step("sp500", lambda: B.bank_sp500(s3, B.query("SP500", {"date.gte": _iso(today - timedelta(days=40))}), merge=True))
    step("actions", lambda: B.bank_actions(s3, B.query_days("ACTIONS", _iso(today - timedelta(days=14)), _iso(today)), merge=True))
    step("events", lambda: B.bank_events(s3, B.query_days("EVENTS", since, _iso(today)), merge=True))
    step("sep", lambda: days("SEP", B.SEP_COLS))
    step("sfp", lambda: days("SFP", B.SEP_COLS))
    step("daily", lambda: days("DAILY", B.DAILY_COLS))
    step("breadth", lambda: SB.refresh(s3, 300))
    step("levels", lambda: SX.refresh_levels(s3))
    step("sf1", sf1)
    step("money", lambda: SX.money(s3))
    step("sf2", sf2)
    step("sf3a", lambda: sf3("SF3A"))
    step("sf3b", lambda: sf3("SF3B"))
    B.save_state(s3, st)
    try:
        cut = _iso(today - timedelta(days=60))
        recent = {t: d for t, d in B.dead_tickers(s3).items() if d and d >= cut}
        done = set(st.get("dead_banked") or [])
        todo = [t for t in sorted(recent) if t not in done][:150]
        by = {}
        for t in todo:
            if time.time() - t0 > 700:
                break
            by[t] = [[r["date"][:10]] + [B.num(r.get(c)) for c in ("open", "high", "low", "close", "volume", "closeadj")]
                     for r in B.query("SEP", {"ticker": t}, max_pages=5)]
        n = B.append_dead(s3, {t: v for t, v in by.items() if v})
        st["dead_banked"] = sorted(done | set(by))[-20000:]
        steps["dead"] = {"recent": len(recent), "banked_now": n}
    except Exception as e:  # noqa: BLE001
        steps["dead"] = {"error": str(e)[:160]}
    st["last_run"] = out["as_of"]
    B.save_state(s3, st)
    _summary(s3, st, out)
    try:
        out["coverage_tables"] = len(C.light(s3, st, now, steps)["tables"])
    except Exception as e:  # noqa: BLE001
        out["coverage_error"] = str(e)[:160]
    return out


def _summary(s3, st, out):
    """Public: access, counts and freshness only. No prices, financials or names from Sharadar."""
    steps = out.get("steps") or {}
    doc = {"engine": "justhodl-sharadar-bank", "version": VERSION, "as_of": out["as_of"], "access": out["access"],
           "note": out.get("note") or "Sharadar data is licensed to Khalid for personal use; it is kept privately "
                                       "and used by JustHodl's back tests, never shown as raw figures here.",
           "stocks_last_day": st.get("sep_last_day"), "funds_last_day": st.get("sfp_last_day"),
           "valuations_last_day": st.get("daily_last_day"),
           "history": st.get("history") or {},
           "counts": {k: {kk: vv for kk, vv in (v or {}).items() if isinstance(vv, (int, str)) and kk != "error"}
                      for k, v in steps.items() if isinstance(v, dict)},
           "errors": {k: v["error"] for k, v in steps.items() if isinstance(v, dict) and v.get("error")}}
    B.put_json(s3, B.SUMMARY, doc, public=True)


def lambda_handler(event, context):
    try:
        out = run()
    finally:
        B.release()
    return {"statusCode": 200, "body": json.dumps(out, default=str)[:6000]}
