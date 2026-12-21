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
  7. (1.2.0) the history load runs three pieces at once (at most one financials piece at a time, delisted bars
     merged under a lock), so each daily run banks about three times as much; the engine still runs once a day
     (its role may not create schedules, so it cannot start extra runs of itself).
  8. (1.2.0) the daily key check also asks Nasdaq whether the same key opens the Retail Trading Activity Tracker
     (NDAQ/RTAT) and notes when the account is locked; the first day each opens is kept in _state.json and shown
     in data/sharadar.json (status only, never a figure).
"""
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from datetime import date, datetime, timedelta, timezone
import json
import threading
import time

import sharadar_bank as B

VERSION = "1.2.1"   # 1.2.1: every Nasdaq call goes through ndl_limit (Dec 21 2026)
FIRST_YEAR = 1998
START_BY_S = 420      # start a backfill piece only before this many seconds of the run (the Lambda allows 900)
PARALLEL = 3          # history pieces in flight at once (Nasdaq export polling every 15 s each stays far under its limits)
RTAT_URL = "https://data.nasdaq.com/api/v3/datatables/NDAQ/RTAT.json?qopts.per_page=1&api_key="
QUARTERS = (("01-01", "03-31"), ("04-01", "06-30"), ("07-01", "09-30"), ("10-01", "12-31"))


def _iso(d):
    return d.isoformat()


def run(now=None, s3=None):
    now = now or datetime.now(timezone.utc)
    s3 = s3 or B.s3c()
    t0 = time.time()
    st = B.state(s3)
    acc = B.access()
    out = {"version": VERSION, "as_of": now.isoformat(timespec="seconds"), "access": acc, "steps": {},
           "key": key_check(st, acc, now)}
    if acc != "paid":
        out["note"] = ("the Nasdaq Data Link key in Parameter Store does not open this month's Sharadar prices "
                       "(%s); nothing banked this run" % acc)
        B.save_state(s3, st)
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


def key_check(st, acc, now):
    """Status only: does the Nasdaq Data Link key open Sharadar prices and the Retail Trading Activity Tracker?
    One one-row call for the tracker; no figure is kept. The first day each opens is remembered."""
    rtat, locked = "unknown", False
    try:
        res = B._get(RTAT_URL + B.key(), timeout=30, tries=1) if B.key() else (None, b"")
        code, raw = res if res else (None, b"")
        txt = (raw or b"")[:400].decode("utf-8", "replace").lower()
        if code == 200:
            rtat = "open"
        elif code == 429 and "disabled" in txt:
            rtat, locked = "account locked", True
        elif code == 429:
            rtat = "rate limited"
        elif code in (401, 403):
            rtat = "not in the subscription"
        else:
            rtat = "HTTP %s" % code
    except Exception as e:  # noqa: BLE001
        rtat = "error %s" % type(e).__name__
    seen = st.setdefault("key_first_open", {})
    stamp = now.isoformat(timespec="seconds")
    if acc == "paid":
        seen.setdefault("sharadar", stamp)
    if rtat == "open":
        seen.setdefault("retail_tracker", stamp)
    st["key_check"] = {"at": stamp, "sharadar": acc, "retail_tracker": rtat, "account_locked": locked}
    return st["key_check"]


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


def _piece(s3, piece, dead, lock, this_year):
    """Bank one piece; returns the marks to record (applied by the caller, one thread)."""
    if piece[0] == "sf1":
        _, dim, y = piece
        _sf1_year(s3, dim, y)
        return piece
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
        with lock:
            B.append_dead(s3, by)
    return piece


def _mark(bf, piece, this_year):
    if piece[0] == "sf1":
        _, dim, y = piece
        k = "sf1_%s_years" % dim.lower()
        bf[k] = sorted(set(bf.get(k) or []) | {y})
        if all(x in bf[k] for x in range(FIRST_YEAR, this_year + 1)):
            bf["sf1_" + dim.lower()] = {"years": len(bf[k]), "at": datetime.now(timezone.utc).isoformat(timespec="seconds")}
        return
    _, table, y, q = piece
    qs = bf.setdefault(table.lower() + "_quarters", {})
    qs[str(y)] = sorted(set(qs.get(str(y)) or []) | {q})
    if len(qs[str(y)]) == 4:
        bf[table.lower() + "_years"] = sorted(set(bf.get(table.lower() + "_years") or []) | {y})
        qs.pop(str(y), None)


def backfill(s3, st, today, t0):
    """Bank pieces of the history until the run's time is used, PARALLEL at once (never two financials pieces
    together: they merge into the same per-company files). Every finished piece is saved at once."""
    bf = st.setdefault("backfill", {})
    if bf.get("done_at"):
        return {"done_at": bf["done_at"]}
    this_year = today.year
    done, errors = [], []
    if not bf.get("reference"):
        bf["reference"] = {"tickers": B.bank_tickers(s3), "sp500": B.bank_sp500(s3),
                           "actions": B.bank_actions(s3, B.export_rows("ACTIONS", {}, wait_s=300), merge=True)}
        done.append("ref")
        B.save_state(s3, st)
    dead = set(B.dead_tickers(s3))
    queue = [p for p in _todo(bf, this_year) if p[0] != "ref"]
    lock = threading.Lock()
    running = {}
    with ThreadPoolExecutor(PARALLEL) as ex:
        while queue or running:
            while queue and len(running) < PARALLEL and time.time() - t0 <= START_BY_S:
                sf1_busy = any(p[0] == "sf1" for p in running.values())
                pick = next((p for p in queue if not (p[0] == "sf1" and sf1_busy)), None)
                if pick is None:
                    break
                queue.remove(pick)
                running[ex.submit(_piece, s3, pick, dead, lock, this_year)] = pick
            if not running:
                break
            fin, _ = wait(list(running), return_when=FIRST_COMPLETED)
            for f in fin:
                piece = running.pop(f)
                try:
                    f.result()
                except Exception as e:  # noqa: BLE001
                    errors.append("%s: %s" % ("-".join(map(str, piece)), str(e)[:100]))
                    continue
                _mark(bf, piece, this_year)
                done.append("-".join(str(x) for x in piece))
                B.save_state(s3, st)
            if errors and len(errors) >= PARALLEL:
                queue = []          # the source is failing: stop starting pieces this run
    left = len(_todo(bf, this_year))
    if not left:
        bf["done_at"] = datetime.now(timezone.utc).isoformat(timespec="seconds")
    out = {"pieces_now": len(done), "pieces_left": left, "last": done[-1] if done else None}
    if errors:
        out["error"] = errors[0]
        out["failed_pieces"] = len(errors)
    return out


def _summary(s3, st, out):
    """Public: access, counts and freshness only. No prices, financials or names from Sharadar."""
    steps = out.get("steps") or {}
    doc = {"engine": "justhodl-sharadar-bank", "version": VERSION, "as_of": out["as_of"], "access": out["access"],
           "note": out.get("note") or "Sharadar data is licensed to Khalid for personal use; it is kept privately "
                                       "and used by JustHodl's backtests, never shown as raw figures here.",
           "stocks_last_day": st.get("sep_last_day"), "funds_last_day": st.get("sfp_last_day"),
           "valuations_last_day": st.get("daily_last_day"),
           "backfill": st.get("backfill") or {},
           "key_check": st.get("key_check") or {}, "key_first_open": st.get("key_first_open") or {},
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
