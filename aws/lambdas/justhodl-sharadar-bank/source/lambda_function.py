"""justhodl-sharadar-bank 1.1.0 - keeps Khalid's private Sharadar bank current, once a day.

Khalid, 2026-12-15: "Ok i signed up for sharadar" (Nasdaq Data Link; key in Parameter Store only).
Licensed for personal use, so every figure stays under the private sharadar-bank/ prefix; the public
data/sharadar.json carries only access, counts and freshness.

Each run:
  1. access check (one small call): paid | sample | none. Anything but paid writes the summary and stops.
  2. reference tables: TICKERS (listed and delisted), SP500 membership history, ACTIONS of the last 45 days merged.
  3. the last 10 calendar days of SEP (stocks), SFP (funds) and DAILY (valuations), one file a day.
  4. SF1 as-first-reported rows (ARQ, ARY) updated in the last 10 days, merged per ticker.
  5. names delisted in the last 60 days get their whole life of bars banked (sharadar-bank/dead/).
  6. (1.1.0) the first fill of the history, a piece at a time inside the same run, so the load starts by itself
     the first day the key opens prices: reference tables and all actions, then each calendar year from this year
     back to 1998 (as-first-reported SF1 for that year, then SEP, SFP and DAILY a quarter per bulk export), newest
     first. Progress is kept in _state.json "backfill" with the same marks ops 8002 uses, so ops 8002 can still be
     run by hand to finish faster; whichever runs skips what the other already banked.
"""
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta, timezone
import json
import time

import sharadar_bank as B

VERSION = "1.1.0"
FIRST_YEAR = 1998
START_BY_S = 420      # start a backfill piece only before this many seconds of the run (the Lambda allows 900)
QUARTERS = (("01-01", "03-31"), ("04-01", "06-30"), ("07-01", "09-30"), ("10-01", "12-31"))


def _iso(d):
    return d.isoformat()


def run(now=None, s3=None):
    now = now or datetime.now(timezone.utc)
    s3 = s3 or B.s3c()
    t0 = time.time()
    st = B.state(s3)
    acc = B.access()
    out = {"version": VERSION, "as_of": now.isoformat(timespec="seconds"), "access": acc, "steps": {}}
    if acc != "paid":
        out["note"] = ("the Nasdaq Data Link key in Parameter Store does not open this month's Sharadar prices "
                       "(%s); nothing banked this run" % acc)
        _summary(s3, st, out)
        return out
    today = now.date()
    since = _iso(today - timedelta(days=10))
    steps = out["steps"]
    try:
        steps["tickers"] = B.bank_tickers(s3)
    except Exception as e:  # noqa: BLE001
        steps["tickers"] = {"error": str(e)[:160]}
    try:
        steps["sp500"] = B.bank_sp500(s3)
    except Exception as e:  # noqa: BLE001
        steps["sp500"] = {"error": str(e)[:160]}
    try:
        steps["actions"] = B.bank_actions(s3, B.query("ACTIONS", {"date.gte": _iso(today - timedelta(days=45))}), merge=True)
    except Exception as e:  # noqa: BLE001
        steps["actions"] = {"error": str(e)[:160]}
    for table, cols in (("SEP", B.SEP_COLS), ("SFP", B.SEP_COLS), ("DAILY", B.DAILY_COLS)):
        try:
            got = B.bank_days(s3, table, B.query(table, {"date.gte": since}), cols)
            steps[table.lower()] = {"days": len(got), "last_day": max(got) if got else None,
                                    "names_last_day": got[max(got)] if got else 0}
            if got:
                st["%s_last_day" % table.lower()] = max(max(got), st.get("%s_last_day" % table.lower()) or "")
        except Exception as e:  # noqa: BLE001
            steps[table.lower()] = {"error": str(e)[:160]}
    try:
        rows = [r for dim in ("ARQ", "ARY") for r in B.query("SF1", {"dimension": dim, "lastupdated.gte": since})]
        steps["sf1"] = {"rows": len(rows), "tickers": B.bank_sf1(s3, rows)}
    except Exception as e:  # noqa: BLE001
        steps["sf1"] = {"error": str(e)[:160]}
    try:
        steps["backfill"] = backfill(s3, st, today, t0)
    except Exception as e:  # noqa: BLE001
        steps["backfill"] = {"error": str(e)[:160]}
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
    return out


def _sf1_year(s3, dim, y):
    """One calendar year of as-first-reported SF1, written per ticker across 24 threads (each ticker in one shard)."""
    rows = list(B.export_rows("SF1", {"dimension": dim, "calendardate.gte": "%d-01-01" % y,
                                       "calendardate.lte": "%d-12-31" % y}, wait_s=300))
    shards = {}
    for r in rows:
        shards.setdefault(hash(r.get("ticker")) % 24, []).append(r)
    with ThreadPoolExecutor(24) as ex:
        return sum(ex.map(lambda part: B.bank_sf1(s3, part), shards.values()))


def _todo(bf, this_year):
    """The pieces still to bank, newest first: ('ref',), ('sf1', dim, y), ('px', table, y, q)."""
    out = [] if bf.get("reference") else [("ref",)]
    for y in range(this_year, FIRST_YEAR - 1, -1):
        for dim in ("ARQ", "ARY"):
            if not bf.get("sf1_" + dim.lower()) and y not in (bf.get("sf1_%s_years" % dim.lower()) or []):
                out.append(("sf1", dim, y))
        for table in ("SEP", "SFP", "DAILY"):
            if y in (bf.get(table.lower() + "_years") or []):
                continue
            got = set(bf.get(table.lower() + "_quarters", {}).get(str(y)) or [])
            out.extend(("px", table, y, q) for q in range(4) if q not in got)
    return out


def backfill(s3, st, today, t0):
    """Bank pieces of the history until the run's time is used. Every finished piece is saved at once."""
    bf = st.setdefault("backfill", {})
    if bf.get("done_at"):
        return {"done_at": bf["done_at"]}
    this_year = today.year
    todo = _todo(bf, this_year)
    done = []
    dead = set(B.dead_tickers(s3)) if bf.get("reference") else set()
    for piece in todo:
        if time.time() - t0 > START_BY_S:
            break
        if piece[0] == "ref":
            bf["reference"] = {"tickers": B.bank_tickers(s3), "sp500": B.bank_sp500(s3),
                               "actions": B.bank_actions(s3, B.export_rows("ACTIONS", {}, wait_s=300), merge=True)}
            dead = set(B.dead_tickers(s3))
        elif piece[0] == "sf1":
            _, dim, y = piece
            _sf1_year(s3, dim, y)
            k = "sf1_%s_years" % dim.lower()
            bf[k] = sorted(set(bf.get(k) or []) | {y})
            if all(x in bf[k] for x in range(FIRST_YEAR, this_year + 1)):
                bf["sf1_" + dim.lower()] = {"years": len(bf[k]), "at": datetime.now(timezone.utc).isoformat(timespec="seconds")}
        else:
            _, table, y, q = piece
            a, b = QUARTERS[q]
            by = {}

            def stream():
                for x in B.export_rows(table, {"date.gte": "%d-%s" % (y, a), "date.lte": "%d-%s" % (y, b)}, wait_s=300):
                    if table == "SEP" and x.get("ticker") in dead:
                        by.setdefault(x["ticker"], []).append(
                            [x["date"][:10]] + [B.num(x.get(c)) for c in ("open", "high", "low", "close", "volume", "closeadj")])
                    yield x
            B.bank_days(s3, table, stream(), B.DAILY_COLS if table == "DAILY" else B.SEP_COLS, merge=(y == this_year))
            if by:
                B.append_dead(s3, by)
            qs = bf.setdefault(table.lower() + "_quarters", {})
            qs[str(y)] = sorted(set(qs.get(str(y)) or []) | {q})
            if len(qs[str(y)]) == 4:
                bf[table.lower() + "_years"] = sorted(set(bf.get(table.lower() + "_years") or []) | {y})
                qs.pop(str(y), None)
        done.append("-".join(str(x) for x in piece))
        B.save_state(s3, st)
    left = len(_todo(bf, this_year))
    if not left:
        bf["done_at"] = datetime.now(timezone.utc).isoformat(timespec="seconds")
    return {"pieces_now": len(done), "pieces_left": left, "last": done[-1] if done else None}


def _summary(s3, st, out):
    """Public: access, counts and freshness only. No prices, financials or names from Sharadar."""
    steps = out.get("steps") or {}
    doc = {"engine": "justhodl-sharadar-bank", "version": VERSION, "as_of": out["as_of"], "access": out["access"],
           "note": out.get("note") or "Sharadar data is licensed to Khalid for personal use; it is kept privately "
                                       "and used by JustHodl's backtests, never shown as raw figures here.",
           "stocks_last_day": st.get("sep_last_day"), "funds_last_day": st.get("sfp_last_day"),
           "valuations_last_day": st.get("daily_last_day"),
           "backfill": st.get("backfill") or {},
           "counts": {k: {kk: vv for kk, vv in (v or {}).items() if isinstance(vv, (int, str)) and kk != "error"}
                      for k, v in steps.items() if isinstance(v, dict)},
           "errors": {k: v["error"] for k, v in steps.items() if isinstance(v, dict) and v.get("error")}}
    B.put_json(s3, B.SUMMARY, doc, public=True)


def lambda_handler(event, context):
    out = run()
    return {"statusCode": 200, "body": json.dumps(out, default=str)[:6000]}
