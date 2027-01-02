"""justhodl-dark-pool-weekly: FINRA's weekly dark-pool (ATS) and off-exchange file, per stock.

A bank and its reading in one function. FINRA's OTC transparency service is asked for the weekly summary, a week, a
tier and a kind at a time (the FINRA bank's own copy of this file stopped at 2023 - ops 7095), and every answer is kept:
  data/warm/dark-pool-weekly/weeks/<week>/<tier>_<kind>.json.gz    a week as FINRA gave it (kept; asked again only when
                                                                   FINRA's own update date for that week moves)
The documents are then built from the warehouse alone - those weeks, and the whole-market daily files
(data/warm/polygon-full/grouped/<year>/<date>.json.gz, else the stand-in data/warm/us-eod/grouped/...) for what each
stock traded everywhere in the same week:
  data/dark-pool-weekly.json               the headline: totals week by week, the boards, the venues
  data/dark-pool-weekly/stocks.json        every listed stock: its newest reported week against the four before
  data/dark-pool-weekly/t/<TICKER>.json    a stock: every week, and its venues
  data/warm/dark-pool-weekly/volumes/<week>.json.gz   a week's all-market volume per stock (written once)
  data/warm/dark-pool-weekly/_state/state.json.gz

It rebuilds only when a week was kept anew or the engine's version changed.
Events: {} | {"dry_run": true} (+ "keep": true, "weeks": n) | {"force": true} | {"bank_only": true, "budget_s": n}
"""
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import gzip
import hashlib
import json
import os
import re
import threading
import time
import urllib.error
import urllib.request

import boto3
from botocore.config import Config

import dp_build as B

S3_BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
API = "https://api.finra.org/data/group/otcMarket/name/"
GROUPED = ("data/warm/polygon-full/grouped/%s/%s.json.gz", "data/warm/us-eod/grouped/%s/%s.json.gz")
OUT = "data/dark-pool-weekly"
HEAD_KEY = OUT + ".json"
STOCKS_KEY = OUT + "/stocks.json"
WARM = "data/warm/dark-pool-weekly/"
STATE_KEY = WARM + "_state/state.json.gz"
VOLUME_KEY = WARM + "volumes/%s.json.gz"
WEEK_KEY = WARM + "weeks/%s/%s_%s.json.gz"          # week, tier, kind
HISTORY_WEEKS = 53             # weeks asked for and read (a stock's dark-pool share goes back a year)
VOLUME_WEEKS = 53              # weeks whose all-market volume is read
PAGE = 5000                    # rows FINRA gives in one answer
RATE = 3.0                     # requests a second, all threads together
BUDGET_S = int(os.environ.get("BUDGET_S", "600"))      # seconds spent asking FINRA in one run; what is left is asked at the next
KINDS = tuple(B.SYMBOL_TYPES) + tuple(B.FIRM_TYPES) + (B.VENUE_TYPE,)
KEEP = ("issueSymbolIdentifier", "issueName", "marketParticipantName", "MPID", "totalWeeklyShareQuantity", "totalNotionalSum", "totalWeeklyTradeCount", "lastUpdateDate")
SAFE = re.compile(r"[^A-Z0-9.\-]")

_S3 = None
_GATE = threading.Lock()
_NEXT = [0.0]
_AUTH = [None]                 # a bearer token, in memory only, asked for only if FINRA refuses the plain request


def s3():
    global _S3
    if _S3 is None:
        _S3 = boto3.client("s3", config=Config(retries={"max_attempts": 4, "mode": "standard"}, max_pool_connections=48))
    return _S3


def now_iso():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def get_json(key, default=None):
    try:
        body = s3().get_object(Bucket=S3_BUCKET, Key=key)["Body"].read()
    except Exception:                         # noqa: BLE001
        return default
    if body[:2] == b"\x1f\x8b":
        body = gzip.decompress(body)
    try:
        return json.loads(body)
    except ValueError:
        return default


def pack(doc, gz=False):
    body = json.dumps(doc, separators=(",", ":"), allow_nan=False).encode("utf-8")
    basis = json.dumps({k: v for k, v in doc.items() if k != "generated_at"}, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return (gzip.compress(body, 6) if gz else body), hashlib.sha1(basis).hexdigest()[:14]


def put(key, body, cache="max-age=300"):
    extra = {"ContentEncoding": "gzip"} if key.endswith(".gz") else {}
    s3().put_object(Bucket=S3_BUCKET, Key=key, Body=body, ContentType="application/json", CacheControl=cache, **extra)


def token():
    """A bearer token from the fleet's FINRA module (the credentials live in SSM); None when there is none."""
    try:
        import finra_si
        return finra_si.get_access_token()
    except Exception:                         # noqa: BLE001
        return None


def ask(name, payload):
    """(status, rows) from one of FINRA's OTC-market data sets. Never raises; never returns or logs a credential."""
    body = json.dumps(payload).encode("utf-8")
    status = 0
    for attempt in range(4):
        with _GATE:
            wait = _NEXT[0] - time.time()
            if wait > 0:
                time.sleep(wait)
            _NEXT[0] = max(time.time(), _NEXT[0]) + 1.0 / RATE
        headers = {"Accept": "application/json", "Content-Type": "application/json", "User-Agent": "justhodl-dark-pool-weekly"}
        if _AUTH[0]:
            headers["Authorization"] = "Bearer " + _AUTH[0]
        try:
            with urllib.request.urlopen(urllib.request.Request(API + name, data=body, headers=headers, method="POST"), timeout=90) as resp:
                raw = resp.read()
                if raw[:2] == b"\x1f\x8b":
                    raw = gzip.decompress(raw)
                rows = json.loads(raw) if raw.strip() else []
                return resp.status, rows if isinstance(rows, list) else []
        except urllib.error.HTTPError as exc:
            status = exc.code
            if status in (401, 403) and not _AUTH[0]:
                _AUTH[0] = token()
                if not _AUTH[0]:
                    return status, []
            elif status in (429, 500, 502, 503, 504):
                time.sleep(2 + 4 * attempt)
            else:
                return status, []
        except Exception:                     # noqa: BLE001 - a timeout or a reset is tried again
            time.sleep(2 + 2 * attempt)
    return status, []


def on_offer():
    """{(tier, kind, week): FINRA's update date} for the listed tiers, from FINRA's list of weekly files."""
    st, rows = ask("weeklyDownloadDetails", {"limit": PAGE})
    out = {}
    for r in rows:
        tier, kind, wk = str(r.get("tierIdentifier") or ""), str(r.get("summaryTypeCode") or ""), B.week_of(r.get("weekStartDate"))
        if tier in B.LISTED and kind in KINDS and wk:
            out[(tier, kind, wk)] = max(str(r.get("lastUpdateDate") or "")[:10], out.get((tier, kind, wk), ""))
    return st, out


def one_week(tier, kind, week):
    """Every row of a week, a tier and a kind, page after page. (rows, status of the last answer)."""
    rows, offset = [], 0
    while True:
        st, page = ask("weeklySummary", {"limit": PAGE, "offset": offset, "compareFilters": [
            {"compareType": "EQUAL", "fieldName": "weekStartDate", "fieldValue": week}, {"compareType": "EQUAL", "fieldName": "tierIdentifier", "fieldValue": tier},
            {"compareType": "EQUAL", "fieldName": "summaryTypeCode", "fieldValue": kind}]})
        if st != 200:
            return None, st
        rows.extend({k: r.get(k) for k in KEEP if r.get(k) is not None} for r in page)
        if len(page) < PAGE:
            return rows, st
        offset += PAGE


def bank(state, event, log, t0):
    """Ask FINRA for the weeks not kept yet (newest first, within the budget). -> ({(tier, kind, week): rows} asked now, the weeks to read)."""
    dry = bool(event.get("dry_run"))
    budget = float(event.get("budget_s", BUDGET_S))
    st, offer = on_offer()
    kept = dict(state.get("kept") or {})
    if not offer:
        log.append("FINRA's list of weekly files did not answer (status %s): the weeks already kept are read" % st)
        return {}, kept, 0
    newest = {t: max((wk for (tier, _k, wk) in offer if tier == t), default="") for t in B.LISTED}
    span = int(event.get("weeks", HISTORY_WEEKS))
    wanted = []
    for (tier, kind, wk), updated in offer.items():
        age = B.days_apart(newest[tier], wk) // 7 if newest[tier] else 0
        if age < (B.VENUE_WEEKS if kind == B.VENUE_TYPE else span):
            wanted.append((wk, tier, kind, updated))
    todo = sorted((w for w in wanted if kept.get("%s|%s|%s" % (w[0], w[1], w[2])) != w[3]), reverse=True)
    log.append("FINRA lists %d weekly files for the listed tiers, newest week %s; %d wanted (%d weeks, venues for %d), %d to ask now" % (
        len(offer), newest, len(wanted), span, B.VENUE_WEEKS, len(todo)))
    got, failed, stop = {}, {}, [False]

    def one(w):
        wk, tier, kind, updated = w
        if stop[0] or time.time() - t0 > budget:
            stop[0] = True
            return w, None, "left"
        rows, status = one_week(tier, kind, wk)
        if rows is None:
            return w, None, status
        if not dry:
            put(WEEK_KEY % (wk, tier, kind), gzip.compress(json.dumps({"week": wk, "tier": tier, "kind": kind, "updated": updated, "asked_at": now_iso(), "rows": rows},
                                                                      separators=(",", ":")).encode(), 6), cache="max-age=86400")
        return w, rows, None
    with ThreadPoolExecutor(3) as ex:
        for (wk, tier, kind, updated), rows, err in ex.map(one, todo):
            if rows is None:
                failed[str(err)] = failed.get(str(err), 0) + 1
                continue
            got[(tier, kind, wk)] = rows
            kept["%s|%s|%s" % (wk, tier, kind)] = updated
    log.append("asked now: %d weekly files, %d rows (%.0f s); not answered or left for the next run: %s" % (len(got), sum(len(v) for v in got.values()), time.time() - t0, failed or "none"))
    return got, kept, sum(failed.values())


def fold_weeks(kept, got, log):
    """The kept weeks (and those asked now, which stand in memory on a dry run) folded once through."""
    newest = {}
    for key in kept:
        wk, tier, kind = key.split("|")
        if wk > newest.get(tier, ""):
            newest[tier] = wk
    read = []
    for key in kept:
        wk, tier, kind = key.split("|")
        age = B.days_apart(newest[tier], wk) // 7
        if age < (B.VENUE_WEEKS if kind == B.VENUE_TYPE else B.KEEP_WEEKS):
            read.append((wk, tier, kind))

    def one(k):
        wk, tier, kind = k
        if (tier, kind, wk) in got:
            return k, got[(tier, kind, wk)]
        doc = get_json(WEEK_KEY % (wk, tier, kind))
        return k, (doc or {}).get("rows")
    fold, missing = B.Fold(), 0
    read.sort()                                                                # oldest first: a stock's name and tier are its newest week's
    with ThreadPoolExecutor(16) as ex:
        for i in range(0, len(read), 16):                                      # sixteen files at a time: a year of weeks is never in memory at once
            for (wk, tier, kind), rows in ex.map(one, read[i:i + 16]):
                if rows is None:
                    missing += 1
                    continue
                for r in rows:
                    r["weekStartDate"], r["tierIdentifier"], r["summaryTypeCode"] = wk, tier, kind
                    fold.add(r)
    log.append("weeks read from the warehouse: %d files (%d not found); rows by tier and kind: %s" % (len(read) - missing, missing, {"%s %s" % k: v for k, v in sorted(fold.rows.items())}))
    log.append("newest week of each: %s; oldest %s; FINRA's last update %s" % ({"%s %s" % k: v for k, v in sorted(fold.newest.items())}, min(fold.oldest.values(), default=None), fold.updated))
    return fold


def week_volume(week):
    """{symbol: [shares, dollars]} traded everywhere in the five sessions of a week; kept once read (a week does not change)."""
    kept = get_json(VOLUME_KEY % week)
    if kept and kept.get("sessions"):
        return kept["v"], kept["sessions"], False
    tot, sessions = {}, []
    for day in B.sessions_of(week):
        doc = None
        for pattern in GROUPED:
            doc = get_json(pattern % (day[:4], day))
            if doc:
                break
        rows = (doc or {}).get("results") if isinstance(doc, dict) else doc
        if not rows:
            continue
        sessions.append(day)
        for r in rows:
            sym, v = r.get("T"), r.get("v")
            if not sym or not v:
                continue
            t = tot.get(sym)
            if t is None:
                t = tot[sym] = [0.0, 0.0]
            t[0] += v
            t[1] += v * (r.get("vw") or r.get("c") or 0.0)
    return {k: [round(v[0]), round(v[1])] for k, v in tot.items()}, sessions, True


def volumes_for(weeks, dry, log):
    out, fresh = {}, 0
    newest = max(weeks) if weeks else ""

    def one(week):
        return week, week_volume(week)
    with ThreadPoolExecutor(6) as ex:
        for week, (vol, sessions, new) in ex.map(one, weeks):
            if not sessions:
                continue
            out[week] = vol
            # a week with fewer than five sessions on file is a holiday week or a week the tape bank is still missing a day of: it is kept
            # only once it is a month old (the bank has had its time to fill)
            if new and not dry and (len(sessions) == 5 or B.days_apart(newest, week) >= 28):
                put(VOLUME_KEY % week, gzip.compress(json.dumps({"week": week, "sessions": sessions, "v": vol}, separators=(",", ":")).encode(), 6), cache="max-age=86400")
                fresh += 1
    log.append("all-market volume: %d of %d weeks read (%d kept now)" % (len(out), len(weeks), fresh))
    return out


def build(fold, volumes, generated, src):
    weeks = set(B.weeks_wanted(fold))
    stocks, blobs = [], {}
    for sym, s in fold.sym.items():
        series = B.series_of(sym, s, volumes, weeks)
        row = B.stock_row(sym, s, series)
        if not row:
            continue
        stocks.append(row)
        venues = B.venues_of(fold, sym, s["tier"])
        blobs["%s/t/%s.json" % (OUT, SAFE.sub("_", sym)[:24])] = pack({
            "schema": "dark-pool-weekly-stock.v1", "generated_at": generated, **row,
            "series_columns": ["week", "ats_shares", "ats_usd", "ats_trades", "otc_shares", "otc_usd", "otc_trades", "all_usd", "ats_pct_of_volume", "off_exchange_pct_of_volume"],
            "series": series, "venue_weeks": B.VENUE_WEEKS, "venue_columns": ["venue", "usd", "shares", "share_pct"], "venues": venues})
    newest = {t: fold.newest.get((t, "ATS_W_SMBL")) for t in B.TIERS}
    current = [r for r in stocks if r["wk"] == newest.get(r["tier"])]
    tot = B.totals(fold, volumes, weeks)
    ats_week, ats_venues = B.firms_board(fold, "ats")
    otc_week, otc_firms = B.firms_board(fold, "otc")
    by_tier = {}
    for t in B.LISTED:
        rows = [r for r in current if r["tier"] == t]
        by_tier[t] = {"week": newest.get(t), "stocks": len(rows), "ats": sum(r["ats"] or 0 for r in rows), "otc": sum(r["otc"] or 0 for r in rows)}
    head = {"engine": "justhodl-dark-pool-weekly", "version": B.VERSION, "schema": B.SCHEMA, "generated_at": generated,
            "as_of": newest, "finra_updated": fold.updated,
            "note": "FINRA's OTC transparency weekly summary: what traded away from the exchanges, a week at a time, published two weeks late for the largest stocks (tier 1) "
                    "and four weeks late for the rest (tier 2). Dark pools are the alternative trading systems; the other off-exchange trading is wholesalers and "
                    "internalisers. The file carries shares, trades and dollars and no side: dollars here are dollars traded, not bought or sold. A stock's share of "
                    "volume is its off-exchange dollars over all the dollars it traded that week on the consolidated tape (the warehouse's whole-market daily files). "
                    "A week is ranked against the four before it.",
            "tiers": by_tier, "totals_columns": ["week", "ats_usd", "otc_usd", "ats_shares", "otc_shares", "all_usd", "ats_pct_of_volume", "off_exchange_pct_of_volume"],
            "totals": tot[-B.KEEP_WEEKS:], "stocks": len(stocks), "current": len(current),
            "boards": B.boards(current), "venues": {"week": ats_week, "rows": ats_venues}, "firms": {"week": otc_week, "rows": otc_firms},
            "source": {"what": src.get("key"), "finra_updated": src.get("written"), "rows": {"%s %s" % k: v for k, v in sorted(fold.rows.items())},
                       "weeks": len(weeks), "weeks_with_all_market_volume": len(volumes)},
            "files": {"stocks": STOCKS_KEY, "stock": OUT + "/t/<TICKER>.json"}}
    cols = ["t", "n", "tier", "wk", "ats", "ats_sh", "ats_tr", "otc", "otc_sh", "off", "ats_of_off", "vol", "ats_pct", "off_pct", "ats_4w", "ats_chg", "ats_pct_4w", "ats_pct_chg", "trade", "weeks"]
    table = {"schema": "dark-pool-weekly-stocks.v1", "generated_at": generated, "as_of": newest, "columns": cols,
             "rows": [[r.get(c) for c in cols] for r in sorted(stocks, key=lambda r: -(r["ats"] or 0))]}
    return head, table, blobs, stocks


def run(event, context):
    t0 = time.time()
    dry = bool(event.get("dry_run"))
    log = []
    state = get_json(STATE_KEY) or {}
    got, kept, unanswered = bank(state, event, log, t0)
    if not kept:
        return {"ok": False, "reason": "no week of FINRA's weekly summary is kept and FINRA did not answer", "notes": log}
    finger = hashlib.sha256(json.dumps([B.VERSION, sorted(kept.items())]).encode()).hexdigest()[:20]
    if event.get("bank_only") or (finger == state.get("fingerprint") and not dry and not event.get("force")):
        if not dry and kept != (state.get("kept") or {}):
            put(STATE_KEY, gzip.compress(json.dumps({**state, "kept": kept, "banked_at": now_iso()}, separators=(",", ":")).encode(), 6))
        return {"ok": True, "skipped": "banked only" if event.get("bank_only") else "no week was kept anew", "as_of": state.get("as_of"), "weeks_kept": len(kept),
                "asked_now": len(got), "unanswered": unanswered, "notes": log, "seconds": round(time.time() - t0, 1)}
    fold = fold_weeks(kept, got, log)
    if not fold.sym:
        return {"ok": False, "reason": "no weekly symbol row was read", "notes": log}
    weeks = B.weeks_wanted(fold)
    volumes = volumes_for(weeks[:VOLUME_WEEKS], dry, log)
    generated = now_iso()
    src = {"key": "FINRA OTC transparency weekly summary (api.finra.org), kept under " + WARM + "weeks/", "bytes": None, "written": fold.updated}
    head, table, blobs, stocks = build(fold, volumes, generated, src)
    head["source"].update(weekly_files_kept=len(kept), weekly_files_asked_now=len(got), weekly_files_unanswered=unanswered)
    head["run_seconds"] = round(time.time() - t0, 1)
    writes = dict(blobs)
    writes[STOCKS_KEY] = pack(table)
    writes[HEAD_KEY] = pack(head)
    hashes = dict(state.get("hashes") or {})
    changed = [k for k, (_b, mark) in writes.items() if hashes.get(k) != mark or k == HEAD_KEY]
    summary = {"ok": True, "dry_run": dry, "as_of": head["as_of"], "stocks": len(stocks), "current": head["current"], "weeks": len(weeks), "weeks_kept": len(kept), "asked_now": len(got),
               "unanswered": unanswered, "documents": len(writes), "documents_changed": len(changed), "notes": log, "seconds": round(time.time() - t0, 1)}
    if dry:
        if event.get("keep"):
            summary["kept"] = writes
        return summary
    named = (STOCKS_KEY, HEAD_KEY)
    with ThreadPoolExecutor(32) as ex:
        list(ex.map(lambda k: put(k, writes[k][0], "max-age=3600"), [k for k in changed if k not in named]))
    if STOCKS_KEY in changed:
        put(STOCKS_KEY, writes[STOCKS_KEY][0])                          # the whole table by name: what writes it can be traced from the code
    put(HEAD_KEY, writes[HEAD_KEY][0])                                  # the headline last: a reader that sees it sees the rest
    hashes.update({k: writes[k][1] for k in changed})
    put(STATE_KEY, gzip.compress(json.dumps({"fingerprint": finger, "as_of": head["as_of"], "kept": kept, "hashes": hashes, "updated_at": generated}, separators=(",", ":")).encode(), 6))
    summary["seconds"] = round(time.time() - t0, 1)
    return summary


def lambda_handler(event, context):
    out = run(event or {}, context)
    print(json.dumps({k: v for k, v in out.items() if k != "kept"}, default=str)[:6000])
    return out
