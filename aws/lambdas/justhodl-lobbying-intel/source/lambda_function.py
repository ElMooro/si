"""justhodl-lobbying-intel 2.0.0 - forward signal from Congressional lobbying, read from the official filings.

ROLE
════
Companies don't lobby hard on issues that don't matter to their P&L. When a company's lobbying spend SPIKES
against its own earlier quarters, when it starts lobbying on new issue areas, or when more public companies pile
onto the same issue area than before, that is often an early sign of policy change that prices have not shown yet.

DATA SOURCE (2.0.0, Khalid 2026-12-12: "Rebuild it")
════════════════════════════════════════════════════
  The Lobbying Disclosure Act filings themselves, from lda.gov (U.S. Senate Office of Public Records), free and with
  no key. v1 read Quiver's copy, which needed a paid key and had been stale since June 2026. lda_bank.py reads and
  stores the filings (one bank file per quarter under data/lobbying-bank/); lobby_model.py scores them.

  Each daily run reads the filings posted since the last run (anonymous limit 15 requests a minute, so a heavy
  filing week is read over several days; the cursor in data/lobbying-bank/_state.json keeps the place). The first
  five quarters were loaded once by scripts/lobbying_backfill.py (workflow lobbying-backfill.yml).

OUTPUT
══════
  data/lobbying-intel.json (same fields as v1; lobbying.html, political.html and convergence-radar read it)
  Emits lobbying.crowd_signal for the top issue clusters.
"""
import json
import os
import time
import urllib.request
from datetime import date, datetime, timedelta, timezone

import boto3
from _sentry_lite import track_errors

import lda_bank as B
import lobby_model as M

VERSION = "2.0.0"
REGION = "us-east-1"
BUCKET = B.BUCKET
OUTPUT_KEY = "data/lobbying-intel.json"
SEC_TICKERS_URL = "https://www.sec.gov/files/company_tickers.json"
SEC_UA = "JustHodl research admin@justhodl.ai"
WINDOW_QUARTERS = 6
STALE_AFTER_H = 24 * 8
FETCH_RESERVE_S = int(os.environ.get("FETCH_RESERVE_S", "150"))   # time kept back for scoring and writing

s3 = boto3.client("s3", region_name=REGION)


def load_sec_rows():
    req = urllib.request.Request(SEC_TICKERS_URL, headers={"User-Agent": SEC_UA, "Accept": "application/json"})
    with urllib.request.urlopen(req, timeout=30) as r:
        return list(json.loads(r.read()).values())


def incremental(reader, docs, state, window, log=print):
    """Read filings posted since the cursor and merge them into the quarter files in the window.
    Returns (pages read, records new or changed, finished)."""
    today = datetime.now(timezone.utc).date()
    cur_date = state.get("cursor_date")
    if not cur_date:
        fetched = [d.get("fetched_at") for d in docs.values() if d.get("fetched_at")]
        start = min(fetched)[:10] if fetched else (today - timedelta(days=3)).isoformat()
        cur_date = (date.fromisoformat(start) - timedelta(days=2)).isoformat()
    page = int(state.get("cursor_page") or 1)
    max_seen, pages, changed, finished = cur_date, 0, 0, False
    while True:
        try:
            b = reader.get("filings/", {"filing_dt_posted_after": cur_date, "ordering": "dt_posted", "page": page})
        except TimeoutError:
            break
        if b is None or not b.get("results"):
            finished = True
            break
        pages += 1
        by_q = {}
        for f in b["results"]:
            posted = str(f.get("dt_posted") or "")[:10]
            if posted > max_seen:
                max_seen = posted
            rec = B.normalize(f, None)
            if not rec:
                continue
            qk = B.quarter_key(rec["y"], rec["q"])
            if qk in window:
                by_q.setdefault(qk, []).append(rec)
                for a in f.get("lobbying_activities") or []:
                    if a.get("general_issue_code") and a.get("general_issue_code_display"):
                        docs[qk]["issue_names"][a["general_issue_code"]] = a["general_issue_code_display"]
        for qk, recs in by_q.items():
            changed += B.merge(docs[qk], recs)
        page += 1
        if not b.get("next"):
            finished = True
            break
    if finished:
        back = date.fromisoformat(max_seen) - timedelta(days=1)
        state.update(cursor_date=back.isoformat(), cursor_page=1)
    else:
        state.update(cursor_date=cur_date, cursor_page=page)
    log(f"[lobbying] incremental: {pages} pages, {changed} records new or changed, finished={finished}, "
        f"cursor {state['cursor_date']} page {state['cursor_page']}")
    return pages, changed, finished


@track_errors
def handler(event, context):
    started = time.time()
    now = datetime.now(timezone.utc)
    event = event or {}
    remaining = (context.get_remaining_time_in_millis() / 1000.0) if context else 840.0
    deadline = started + max(30.0, remaining - FETCH_RESERVE_S)
    reader = B.Reader(deadline=deadline)

    window = B.quarter_window(now, WINDOW_QUARTERS)
    docs = {qk: B.load_quarter(s3, qk) for qk in window}
    state = B.load_state(s3)
    before = {qk: len(d["records"]) for qk, d in docs.items()}

    fetch = {"pages": 0, "changed": 0, "finished": None, "error": None}
    if not event.get("skip_fetch"):
        try:
            fetch["pages"], fetch["changed"], fetch["finished"] = incremental(reader, docs, state, window)
        except Exception as e:  # noqa: BLE001  (the bank on file still scores)
            fetch["error"] = f"{type(e).__name__}: {e}"[:300]
            print(f"[lobbying] incremental read failed: {fetch['error']}")
    if fetch["changed"]:
        for qk, d in docs.items():
            if d["records"] or len(d["records"]) != before[qk]:
                B.save_quarter(s3, d)
    state.update(last_run=now.isoformat(timespec="seconds"), last_pages=fetch["pages"],
                 last_changed=fetch["changed"], last_error=fetch["error"], requests=reader.n_requests,
                 throttled=reader.n_throttled)
    B.save_state(s3, state)

    match = M.TickerMatcher(load_sec_rows())
    issue_names = {}
    for d in docs.values():
        issue_names.update(d.get("issue_names") or {})
    quarters = {qk: d["records"] for qk, d in docs.items() if d["records"]}
    res = M.analyse(quarters, match, issue_names)
    if not res:
        print("[lobbying] bank has no usable quarter yet - output left as it is")
        return {"statusCode": 200, "body": json.dumps({"ok": False, "reason": "bank_empty", "fetch": fetch})}

    rows = res["rows"]
    spike_alerts = [r for r in rows if r["acceleration_ratio"] is not None and r["acceleration_ratio"] >= 2.0
                    and r["recent_amount_usd"] >= 50_000][:25]
    new_lobbyists = [r for r in rows if r["is_new_entrant"] and r["recent_amount_usd"] >= 50_000][:20]
    clusters = res["clusters"]
    bills = res["bills"][:20]
    posted = [r.get("p") or "" for d in docs.values() for r in d["records"]]
    latest = max(posted)[:19] if posted else None
    age_h = None
    if latest:
        try:
            age_h = round((now - datetime.fromisoformat(latest).replace(tzinfo=timezone.utc)).total_seconds() / 3600, 1)
        except ValueError:
            age_h = None
    stale = age_h is not None and age_h > STALE_AFTER_H     # filings post every working day; a week without any means the read is broken
    out = {
        "source_status": f"STALE - newest filing on file is {age_h} h old" if stale else "LIVE",
        "stale_cache": bool(stale),
        "cache_age_h": age_h if stale else None,
        "schema_version": "2.0",
        "method": "lobbying_intel_v2_lda",
        "version": VERSION,
        "generated_at": now.isoformat(timespec="seconds"),
        "duration_s": None,
        "data_source": B.API + "filings/",
        "lobbying_source": B.SOURCE_NAME,
        "retrieved_at": now.isoformat(timespec="seconds"),
        "attribution": B.ATTRIBUTION,
        "latest_filing_posted": latest,
        "windows": {
            "recent_quarter": res["recent_quarter"],
            "baseline_quarters": res["baseline_quarters"],
            "recent_days": 91,
            "baseline_days": 91 * (len(res["baseline_quarters"]) + 1),
            "reports_per_quarter": res["counts"],
        },
        "fetch": fetch,
        "n_records_total": res["n_records_total"],
        "n_public_company_reports": res["n_public_reports"],
        "n_tickers": len(rows),
        "n_clusters": len(clusters),
        "n_spike_alerts": len(spike_alerts),
        "n_new_lobbyists": len(new_lobbyists),
        "n_bills_tracked": len(bills),
        "highlights": {
            "spike_alerts": spike_alerts,
            "new_lobbyists": new_lobbyists,
            "issue_clusters": clusters[:30],
            "bills_tracked": bills,
        },
        "all_tickers": rows[:200],
        "notes": (
            f"Lobbying Disclosure Act quarterly reports for {res['recent_quarter']} against the average of "
            f"{', '.join(res['baseline_quarters']) or 'no earlier quarter'}. SPIKE = a company's spend at least 2x "
            "its own average. NEW ISSUES = issue areas it did not lobby on before. NEW ENTRANT = no lobbying in the "
            "earlier quarters on file. CLUSTER = issue areas with 3+ public companies and $500k+, ordered by how many "
            "more companies lobby on them than before. Clients are matched to tickers through the SEC company list; "
            "a company's own report is counted instead of its outside firms' reports to avoid counting twice. "
            + B.ATTRIBUTION
        ),
    }
    out["duration_s"] = round(time.time() - started, 1)
    body = json.dumps(out, default=str, separators=(",", ":")).encode("utf-8")
    s3.put_object(Bucket=BUCKET, Key=OUTPUT_KEY, Body=body, ContentType="application/json",
                  CacheControl="public, max-age=3600")
    print(f"[lobbying] wrote {len(body):,}B quarter {res['recent_quarter']} tickers={len(rows)} "
          f"clusters={len(clusters)} spikes={len(spike_alerts)} new={len(new_lobbyists)} {out['duration_s']}s")

    try:
        from system_events import publish_many
        ev = [("lobbying.crowd_signal", {
            "issue": c["issue"], "n_clients": c["n_clients"], "n_tickers": c["n_tickers"],
            "total_amount": c["total_amount"], "top_tickers": c["top_tickers"][:5],
            "top_bill": c["top_bills"][0]["bill"] if c["top_bills"] else None,
            "quarter": res["recent_quarter"], "change_n_tickers": c["change_n_tickers"],
        }) for c in clusters[:3] if (c.get("change_n_tickers") or 0) > 0]
        if ev:
            publish_many(ev)
    except Exception as e:  # noqa: BLE001
        print(f"[lobbying] event publish failed: {e}")

    return {"statusCode": 200, "body": json.dumps({
        "ok": True, "version": VERSION, "quarter": res["recent_quarter"], "n_tickers": len(rows),
        "n_clusters": len(clusters), "n_spike_alerts": len(spike_alerts), "n_new_lobbyists": len(new_lobbyists),
        "fetch": fetch, "duration_s": out["duration_s"],
    })}


lambda_handler = handler
