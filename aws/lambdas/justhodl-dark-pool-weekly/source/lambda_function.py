"""justhodl-dark-pool-weekly: FINRA's weekly dark-pool (ATS) and off-exchange file, per stock.

An engine, not a bank: it asks no provider. It reads
  * the FINRA bank's copy of the OTC transparency weekly summary (data/warm/finra-full/src/otcMarket__weeklySummary.jsonl.gz,
    drained by justhodl-finra-full), and
  * the warehouse's whole-market daily files (data/warm/polygon-full/grouped/<year>/<date>.json.gz, else the stand-in
    data/warm/us-eod/grouped/...), for what each stock traded everywhere in the same week,
and writes
  data/dark-pool-weekly.json               the headline: totals week by week, the boards, the venues
  data/dark-pool-weekly/stocks.json        every listed stock: its newest reported week against the four before
  data/dark-pool-weekly/t/<TICKER>.json    a stock: every week, and its venues
  data/warm/dark-pool-weekly/volumes/<week>.json.gz   a week's all-market volume per stock (written once)
  data/warm/dark-pool-weekly/_state/state.json.gz

It rebuilds only when the bank's file changed (FINRA publishes weekly) or the engine's version did.
Events: {} | {"dry_run": true} (+ "keep": true) | {"force": true}
"""
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import gzip
import hashlib
import json
import os
import re
import time

import boto3
from botocore.config import Config

import dp_build as B

S3_BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
SRC = "data/warm/finra-full/src/otcMarket__weeklySummary.jsonl.gz"
GROUPED = ("data/warm/polygon-full/grouped/%s/%s.json.gz", "data/warm/us-eod/grouped/%s/%s.json.gz")
OUT = "data/dark-pool-weekly"
HEAD_KEY = OUT + ".json"
STOCKS_KEY = OUT + "/stocks.json"
WARM = "data/warm/dark-pool-weekly/"
STATE_KEY = WARM + "_state/state.json.gz"
VOLUME_KEY = WARM + "volumes/%s.json.gz"
WORK = os.environ.get("WORK", "/tmp/darkpool")
VOLUME_WEEKS = 53              # weeks whose all-market volume is read (a stock's share of volume goes back a year)
WANTED = (b"_W_SMBL", b"_W_FIRM")
SAFE = re.compile(r"[^A-Z0-9.\-]")

_S3 = None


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


def fold_file(path, log):
    """The bank's file, a row a line, folded once through."""
    fold = B.Fold()
    lines = kept = bad = 0
    first = None
    with gzip.open(path, "rb") as fh:
        for line in fh:
            lines += 1
            if first is None:
                first = line[:400]
            if not any(w in line for w in WANTED):
                continue
            try:
                ok = fold.add(json.loads(line))
            except ValueError:
                bad += 1
                continue
            kept += 1 if ok else 0
    log.append("the bank's file: %d lines, %d weekly rows folded, %d unreadable; first line begins %s" % (lines, kept, bad, re.sub(rb"[0-9a-fA-F]{20,}", b"[hex]", first or b"")[:260].decode("utf-8", "replace")))
    log.append("rows by tier and kind: %s" % {"%s %s" % k: v for k, v in sorted(fold.rows.items())})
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
            "series_columns": ["week", "ats_shares", "ats_usd", "ats_trades", "otc_shares", "otc_usd", "otc_trades", "all_shares", "ats_pct_of_volume", "off_exchange_pct_of_volume"],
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
                    "volume is held against everything it traded that week on the consolidated tape (the warehouse's whole-market daily files). "
                    "A week is ranked against the four before it.",
            "tiers": by_tier, "totals_columns": ["week", "ats_usd", "otc_usd", "ats_shares", "otc_shares", "all_shares", "ats_pct_of_volume", "off_exchange_pct_of_volume"],
            "totals": tot[-B.KEEP_WEEKS:], "stocks": len(stocks), "current": len(current),
            "boards": B.boards(current), "venues": {"week": ats_week, "rows": ats_venues}, "firms": {"week": otc_week, "rows": otc_firms},
            "source": {"file": src.get("key"), "bytes": src.get("bytes"), "written": src.get("written"), "rows": {"%s %s" % k: v for k, v in sorted(fold.rows.items())},
                       "weeks": len(weeks), "weeks_with_all_market_volume": len(volumes)},
            "files": {"stocks": STOCKS_KEY, "stock": OUT + "/t/<TICKER>.json"}}
    cols = ["t", "n", "tier", "wk", "ats", "ats_sh", "ats_tr", "otc", "otc_sh", "off", "ats_of_off", "vol_sh", "ats_pct", "off_pct", "ats_4w", "ats_chg", "ats_pct_4w", "ats_pct_chg", "trade", "weeks"]
    table = {"schema": "dark-pool-weekly-stocks.v1", "generated_at": generated, "as_of": newest, "columns": cols,
             "rows": [[r.get(c) for c in cols] for r in sorted(stocks, key=lambda r: -(r["ats"] or 0))]}
    return head, table, blobs, stocks


def run(event, context):
    t0 = time.time()
    dry = bool(event.get("dry_run"))
    log = []
    try:
        h = s3().head_object(Bucket=S3_BUCKET, Key=SRC)
    except Exception as exc:                  # noqa: BLE001
        return {"ok": False, "reason": "the FINRA bank's weekly file is not in the warehouse (%s)" % type(exc).__name__}
    src = {"key": SRC, "bytes": h["ContentLength"], "etag": h["ETag"].strip('"'), "written": h["LastModified"].astimezone(timezone.utc).isoformat(timespec="seconds")}
    state = get_json(STATE_KEY) or {}
    finger = hashlib.sha256(json.dumps([B.VERSION, src["etag"], src["bytes"]]).encode()).hexdigest()[:20]
    if finger == state.get("fingerprint") and not dry and not event.get("force"):
        return {"ok": True, "skipped": "the bank's file has not changed", "as_of": state.get("as_of"), "source_written": src["written"]}
    os.makedirs(WORK, exist_ok=True)
    path = os.path.join(WORK, "weekly.jsonl.gz")
    s3().download_file(S3_BUCKET, SRC, path)
    fold = fold_file(path, log)
    os.remove(path)
    if not fold.sym:
        return {"ok": False, "reason": "no weekly symbol row was read from the bank's file", "notes": log}
    weeks = B.weeks_wanted(fold)
    volumes = volumes_for(weeks[:VOLUME_WEEKS], dry, log)
    generated = now_iso()
    head, table, blobs, stocks = build(fold, volumes, generated, src)
    head["run_seconds"] = round(time.time() - t0, 1)
    writes = dict(blobs)
    writes[STOCKS_KEY] = pack(table)
    writes[HEAD_KEY] = pack(head)
    hashes = dict(state.get("hashes") or {})
    changed = [k for k, (_b, mark) in writes.items() if hashes.get(k) != mark or k == HEAD_KEY]
    summary = {"ok": True, "dry_run": dry, "as_of": head["as_of"], "stocks": len(stocks), "current": head["current"], "weeks": len(weeks), "documents": len(writes),
               "documents_changed": len(changed), "notes": log, "seconds": round(time.time() - t0, 1)}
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
    put(STATE_KEY, gzip.compress(json.dumps({"fingerprint": finger, "as_of": head["as_of"], "source": src, "hashes": hashes, "updated_at": generated}, separators=(",", ":")).encode(), 6))
    summary["seconds"] = round(time.time() - t0, 1)
    return summary


def lambda_handler(event, context):
    out = run(event or {}, context)
    print(json.dumps({k: v for k, v in out.items() if k != "kept"}, default=str)[:6000])
    return out
