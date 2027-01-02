"""justhodl-season - when in the year each stock and fund tends to rise or fall, and by how much.

Khalid, 2026-12-30 17:17 UTC: "another engine and page called season which tracks stocks and etfs seasonality and how much they pump or dump
during that season".  Every US company worth $1B or more and every plain fund trading $5M or more a day, with ten or more years of a month:
how many years the month was up, the typical, average, best and worst move, the move against the S&P 500 (both with dividends) and whether
the season repeated in both halves of its record.  Prices: FMP's closes with dividends and splits taken out, since 1988 (the first year of the
S&P 500 with dividends).

Once a month (after a month's last close) every history is read whole and only its month returns and average year are kept, privately, in
season-bank/v1/; on other days only this year's closes are read.  The judging rule was set on 2008-2016 and checked on 2017 on, on companies as
they were (scripts/season/): data/season/record.json.
Writes data/season.json (today), data/season/m/<1-12>.json (every judged name in that month), data/season/n/<00-47>.json (one name's years and
average year), data/season/live.json (each month's list, kept from before the month starts, and what came of it)."""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta, timezone
import gzip
import json
import os
import threading
import time
import urllib.error
import urllib.parse
import urllib.request

import flow_calendar as CAL
import sn_build as B
import sn_core as C
import fmp_guard; fmp_guard.install()                   # every FMP request of this engine: one refusal is enough, the last good documents stay (aws/shared/fmp_guard.py)

ENGINE, VERSION = "justhodl-season", "1.0.2"
RULES = 1                                     # raise it when what is kept of a history changes: every history is read again
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
BANK = "season-bank/v1/"
WIDE = "data/strength-wide.json"
FIRST = 1988 * 12                             # January 1988: the first month of the S&P 500 with dividends
WINDOWS = (("2020-01-01", None), ("2004-01-01", "2019-12-31"), ("1987-11-15", "2003-12-31"))
LONG = (("1927-12-01", "1946-12-31"), ("1947-01-01", "1965-12-31"), ("1966-01-01", "1984-12-31"), ("1985-01-01", "2003-12-31"), ("2004-01-01", None))
THREADS, PER_SECOND = 24, 38                  # well under FMP's limit, which other engines share
SOURCE = [{"name": "Financial Modeling Prep", "url": "https://site.financialmodelingprep.com/", "note": "daily closes with dividends and splits taken out, and the S&P 500 with dividends (^SP500TR)"},
          {"name": "JustHodl strength desk", "url": "/strong.html", "note": "which stocks and funds are listed today, their size and trading"}]


# ------------------------------------------------------------------------------------------------- plumbing
def s3():
    import boto3
    from botocore.config import Config
    return boto3.client("s3", config=Config(max_pool_connections=32, retries={"max_attempts": 4, "mode": "standard"}))


def get_json(client, key):
    try:
        raw = client.get_object(Bucket=BUCKET, Key=key)["Body"].read()
        return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
    except Exception:  # noqa: BLE001
        return None


def put_json(client, key, obj, max_age=900):
    body = gzip.compress(json.dumps(obj, separators=(",", ":"), allow_nan=False).encode(), 6)
    client.put_object(Bucket=BUCKET, Key=key, Body=body, ContentType="application/json", ContentEncoding="gzip", CacheControl="no-store" if key.startswith(BANK) else "max-age=%d" % max_age)
    return len(body)


class Fmp:
    """FMP's closes, at most PER_SECOND questions a second whatever the number of threads"""

    def __init__(self, key):
        self.key, self.calls, self.lock, self.next, self.errors = key, 0, threading.Lock(), 0.0, {}

    def turn(self):
        with self.lock:
            now = time.monotonic()
            self.next = max(self.next, now) + 1.0 / PER_SECOND
            wait = self.next - now
            self.calls += 1
        if wait > 0:
            time.sleep(wait)

    def get(self, path, **q):
        q["apikey"] = self.key
        last = None
        for k in range(4):
            self.turn()
            try:
                with urllib.request.urlopen(urllib.request.Request("https://financialmodelingprep.com/stable/%s?%s" % (path, urllib.parse.urlencode(q)), headers={"User-Agent": "JustHodl/1.0"}), timeout=60) as r:
                    return json.loads(r.read())
            except urllib.error.HTTPError as e:
                last = "HTTP %d" % e.code
                if e.code in (400, 401, 402, 403, 404):
                    break
                time.sleep(3.0 * (k + 1))
            except Exception as e:  # noqa: BLE001
                last = type(e).__name__
                time.sleep(1.5 * (k + 1))
        with self.lock:
            self.errors[last] = self.errors.get(last, 0) + 1
        raise RuntimeError(last)

    def closes(self, t, start, end=None):
        index = t.startswith("^")
        q = {"symbol": t if index else t.replace(".", "-"), "from": start}
        if end:
            q["to"] = end
        d = self.get("historical-price-eod/" + ("light" if index else "dividend-adjusted"), **q)
        out = {}
        for x in d if isinstance(d, list) else []:
            v = x.get("price") if index else x.get("adjClose")
            if isinstance(v, (int, float)) and v > 0 and len(str(x.get("date") or "")) >= 10:
                out[x["date"][:10]] = float(v)
        return out

    def whole(self, t, windows=WINDOWS):
        """newest window first; an older one is asked only when the newer one is full to its first days"""
        rows = {}
        for a, b in windows:
            got = self.closes(t, a, b)
            rows.update(got)
            if windows is WINDOWS and (not got or min(got) > (date.fromisoformat(a) + timedelta(days=12)).isoformat()):
                break
        return sorted(rows.items())


def last_closed(now):
    """the newest session whose closing bell has rung a quarter of an hour ago (New York)"""
    from zoneinfo import ZoneInfo
    ny = now.astimezone(ZoneInfo("America/New_York"))
    d = ny.date()
    bell = (13, 15) if CAL.half_day(d) else (16, 15)
    return d if CAL.is_open(d) and (ny.hour, ny.minute) >= bell else CAL.back(d - timedelta(days=1))


def bank_key(n):
    return BANK + "b/%02d.json.gz" % n


# ------------------------------------------------------------------------------------------------- the monthly reading
def refill(client, api, facts, month, left, log):
    """every shard whose histories stop before the last finished month is read again, whole; what does not fit this run waits for the next"""
    groups, waiting, took = {}, 0, []
    for t in facts:
        groups.setdefault(B.shard(t), []).append(t)
    for n in range(B.SHARDS):
        doc = get_json(client, bank_key(n)) or {}
        want = groups.get(n, [])
        fresh = doc.get("month") == month and doc.get("rules") == RULES
        names = [t for t in want if not fresh or t not in doc["t"]]
        if not names:
            continue
        pace = max(took) if took else 12.0
        if left() < 60 + 1.3 * pace:
            waiting += len(names)
            continue
        t0 = time.time()

        def one(t):
            try:
                rows = [x for x in api.whole(t) if C.ym(x[0]) <= month]
                return t, (B.bank_row(rows, FIRST, month) if len(rows) > 40 else {"k0": None, "r": []}), None
            except Exception as e:  # noqa: BLE001
                return t, None, str(e)[:60]
        kept, bad = (dict(doc["t"]) if fresh else {}), 0
        with ThreadPoolExecutor(THREADS) as ex:
            for t, row, err in ex.map(one, names):
                if err:
                    bad += 1
                    old = (doc.get("t") or {}).get(t)
                    if old:
                        kept[t] = old                     # last month's record stands until the next run
                else:
                    kept[t] = row
        if bad > max(3, len(names) // 5):
            log("shard %02d: %d of %d refused, kept as it was" % (n, bad, len(names)))
            waiting += len(names)
            continue
        put_json(client, bank_key(n), {"month": month, "rules": RULES, "at": datetime.now(timezone.utc).isoformat(timespec="seconds"), "t": kept})
        took.append(time.time() - t0)
    return waiting


def run(event=None, context=None, log=print):
    event = event or {}
    t0 = time.time()
    limit = (context.get_remaining_time_in_millis() / 1000.0) if context is not None and hasattr(context, "get_remaining_time_in_millis") else 880.0
    left = lambda: limit - (time.time() - t0)  # noqa: E731
    from managed_secret import managed_secret
    client, api = s3(), Fmp(managed_secret(("FMP_KEY", "FMP_API_KEY"), ("/justhodl/fmp/api-key",)))
    now = datetime.now(timezone.utc)
    closed = last_closed(now)
    ahead = CAL.ahead(closed + timedelta(days=1))
    month_now = ahead.year * 12 + ahead.month - 1                     # the month the next session belongs to
    done = month_now - 1                                              # the last finished month
    days_left = B.sessions_left(ahead)
    wide = get_json(client, WIDE)
    if not wide or len(wide.get("rows") or []) < 3000:
        raise RuntimeError("the whole-market table is missing or short")
    facts = B.universe(wide)
    log("%s: %d names; last close %s; running month %s with %d sessions left; histories to %s" % (VERSION, len(facts), closed, C.label(month_now), days_left, C.label(done)))

    sp_doc = get_json(client, BANK + "sp.json.gz") or {}
    if sp_doc.get("month") != done or sp_doc.get("rules") != RULES:
        tr = [x for x in api.whole("^SP500TR", WINDOWS[::-1]) if C.ym(x[0]) <= done]
        long = [x for x in api.whole("^GSPC", LONG) if C.ym(x[0]) <= done]
        sp_doc = {"month": done, "rules": RULES, "tr": B.bank_row(tr, FIRST, done, False), "long": B.bank_row(long, 1928 * 12, done, False)}
        log("S&P 500: with dividends %d months from %s, price only %d from %s" % (len(sp_doc["tr"]["r"]), sp_doc["tr"]["from"], len(sp_doc["long"]["r"]), sp_doc["long"]["from"]))
        if len(sp_doc["tr"]["r"]) < 400 or len(sp_doc["long"]["r"]) < 1100:
            raise RuntimeError("the S&P 500's own history came short")
        put_json(client, BANK + "sp.json.gz", sp_doc)
    waiting = refill(client, api, facts, done, left, log)
    log("histories: %d names wait for the next run; %d questions, %s, %.0f s" % (waiting, api.calls, api.errors or "no refusals", time.time() - t0))
    if waiting:
        return {"engine": ENGINE, "version": VERSION, "ok": True, "waiting": waiting, "published": False}

    bank = {}
    with ThreadPoolExecutor(12) as ex:
        for d in ex.map(lambda n: get_json(client, bank_key(n)), range(B.SHARDS)):
            bank.update((d or {}).get("t") or {})
    mend = get_json(client, BANK + "mend.json.gz") or {}              # names whose payouts were counted twice, worked out again once a month
    for t, fix in (mend.get("t") or {}).items():
        if t in bank:
            bank[t] = B.mended(bank[t], fix)
    facts = {t: f for t, f in facts.items() if t not in set(mend.get("out") or [])}
    log("mended %d, left out %d" % (len(mend.get("t") or {}), len(mend.get("out") or [])))
    sp = B.returns(sp_doc["tr"])
    cell = {t: C.cells(B.returns(bank[t]), sp, B.RULE) for t in facts if bank.get(t) and bank[t].get("r")}
    judged = [t for t, c in cell.items() if any(x and x[0] >= C.MIN_YEARS for x in c)]
    start = "%d-12-15" % (month_now // 12 - 1)

    def tape(t):
        try:
            return t, B.running([x for x in sorted(api.closes(t, start).items()) if x[0] <= closed.isoformat()], month_now)
        except Exception:  # noqa: BLE001
            return t, None
    with ThreadPoolExecutor(THREADS) as ex:
        live = dict(ex.map(tape, judged + ["^SP500TR"]))
    late = sum(1 for t in judged if not live.get(t) or live[t]["day"] != closed.isoformat())
    if not live.get("^SP500TR") or late > len(judged) // 4:
        raise RuntimeError("only %d of %d names have the close of %s" % (len(judged) - late, len(judged), closed))
    sp_cell = C.cells(sp, {}, B.RULE)
    return publish(client, facts, bank, cell, sp_cell, sp_doc, live, judged, month_now, days_left, closed, now, t0, log, len(mend.get("out") or []))


def publish(client, facts, bank, cell, sp_cell, sp_doc, live, judged, month_now, days_left, closed, now, t0, log, aside=0):
    keep = {t: facts[t] for t in judged}
    stamp = {"engine": ENGINE, "version": VERSION, "generated_at": now.isoformat(timespec="seconds"), "as_of": closed.isoformat()}
    months, tally = {}, []
    for m in range(12):
        rows = B.month_rows(m, keep, cell, live, month_now)
        months[m] = rows
        tally.append(B.counts(rows))
        put_json(client, "data/season/m/%d.json" % (m + 1), dict(stamp, month=m + 1, name=C.MONTHS[m], cols=B.ROW, sp=B.sp_row(m, sp_cell, live["^SP500TR"], month_now), rows=rows))
    shards = {}
    for t in cell:
        b, f = bank[t], facts[t]
        shards.setdefault(B.shard(t), {})[t] = dict(f, **{"from": b["from"], "grid": C.grid(B.returns(b)), "cells": cell[t], "three": C.stretches(B.returns(b)), "path": b["path"], "path10": b["path10"],
                                                          "path_years": b["years"], "year": (live.get(t) or {}).get("year"), "now": (live.get(t) or {}).get("now")})
    for n in range(B.SHARDS):
        put_json(client, "data/season/n/%02d.json" % n, dict(stamp, cell=C.CELL, t=shards.get(n, {})))
    sr, lr = B.returns(sp_doc["tr"]), B.returns(sp_doc["long"])
    put_json(client, "data/season/n/sp.json", dict(stamp, cell=C.CELL, t={B.SP: {"name": "S&P 500 with dividends", "kind": "index", "from": sp_doc["tr"]["from"], "grid": C.grid(sr), "cells": sp_cell, "three": C.stretches(sr),
             "path": sp_doc["tr"]["path"], "path10": sp_doc["tr"]["path10"], "path_years": sp_doc["tr"]["years"], "year": live["^SP500TR"]["year"], "now": live["^SP500TR"]["now"],
             "long": {"from": sp_doc["long"]["from"], "grid": C.grid(lr), "cells": C.cells(lr, {}, B.RULE), "note": "price only, without dividends"}}}))
    record = lists(client, months, cell, bank, sr, month_now, days_left, stamp, log)
    a = {k: i for i, k in enumerate(C.CELL)}
    small = lambda c: [[x[a["med"]], x[a["avg"]], x[a["up"]], x[a["n"]], x[a["verdict"]]] if x else None for x in c]  # noqa: E731
    cal = [{"t": B.SP, "name": "S&P 500", "group": "", "from": sp_doc["tr"]["from"][:4], "m": small(sp_cell)}]
    cal += [{"t": t, "name": n, "group": g, "from": bank[t]["from"][:4], "m": small(cell[t])} for t, n, g in B.CALENDAR if t in cell]
    focus = month_now + 1 if days_left <= 3 else month_now
    doc = dict(stamp, sources=SOURCE, rule={"t": B.RULE[0], "half": B.RULE[1], "years": C.MIN_YEARS}, running={"month": month_now % 12 + 1, "label": C.label(month_now), "sessions_left": days_left},
               focus=focus % 12 + 1, focus_label=C.label(focus), names=len(judged), stocks=sum(1 for t in judged if facts[t]["kind"] == "stock"), funds=sum(1 for t in judged if facts[t]["kind"] == "etf"),
               set_aside=aside, too_short=len(cell) - len(judged), calendar=cal, calendar_cols=["typical", "average", "up", "years", "verdict"], tally=tally, live=record,
               index=[[t, facts[t]["name"], facts[t]["kind"], B.shard(t), len(C.grid(B.returns(bank[t])))] for t in sorted(cell)], elapsed_seconds=round(time.time() - t0, 1))
    size = put_json(client, "data/season.json", doc)
    log("published: %d names judged, %d too short, focus %s, %d KB, %.0f s" % (len(judged), len(cell) - len(judged), C.label(focus), size // 1024, time.time() - t0))
    return {"engine": ENGINE, "version": VERSION, "ok": True, "published": True, "names": len(judged), "as_of": closed.isoformat()}


def lists(client, months, cell, bank, sp, month_now, days_left, stamp, log):
    """each month's list of seasons that held up is written before the month starts and never changed; a finished month is graded"""
    doc = get_json(client, "data/season/live.json") or {"entries": {}}
    ent = doc["entries"]
    target = month_now + 1 if days_left <= 5 else None                # the last five sessions of a month: the coming month's list is due
    if target and C.label(target) not in ent:
        ent[C.label(target)] = {"written": stamp["generated_at"], "up": B.held(months[target % 12], "up"), "down": B.held(months[target % 12], "down")}
        log("list for %s written: %d up, %d down" % (C.label(target), len(ent[C.label(target)]["up"]), len(ent[C.label(target)]["down"])))
    for k, e in ent.items():
        n = int(k[:4]) * 12 + int(k[5:7]) - 1
        if e.get("result") or n >= month_now or n not in sp:
            continue
        got = {t: r[n] for t, r in ((t, B.returns(bank[t])) for t in cell) if n in r}
        e["result"] = B.grade(e, got, sp[n], list(got.values()))
    put_json(client, "data/season/live.json", dict(stamp, entries=ent, how="The list is written in the last five sessions before the month and never changed."))
    return [{"month": k, "written": e["written"], "up": len(e["up"]), "down": len(e["down"]), "result": e.get("result")} for k, e in sorted(ent.items(), reverse=True)][:24]


def lambda_handler(event, context):
    return run(event if isinstance(event, dict) else {}, context)
