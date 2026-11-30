"""justhodl-stakes-harvest: Schedule 13D and 13G filings, read from EDGAR and kept in the warehouse.

A bank: it asks the SEC (the quarter's form index, then each stake filing's own structured document) and keeps what
it reads; engines read the warehouse. Nothing else in the warehouse holds these filings parsed.

  data/warm/stakes-harvest/months/<YYYY-MM>.json.gz   the filings filed in a month, a row each (sk_parse.COLS): who,
                                                      on which company (SEC number and name), shares, percent, the
                                                      event's date, a 13D's stated purpose. No CUSIP is read or kept.
  data/warm/stakes-harvest/manifest.json              counts by month and form, the day it has read through
  data/warm/stakes-harvest/_state/state.json.gz       accessions read, those the SEC did not serve

One gate for every thread: never more than RATE requests a second. The SEC contact header comes from
aws/shared/edgar.py and is sent only as a header.
Events: {} | {"dry_run": true} (+ "max": n, "keep": true) | {"since": "YYYY-MM-DD"} | {"budget_s": n, "rate": n}
"""
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta, timezone
import gzip
import json
import os
import threading
import time
import urllib.error
import urllib.request

import boto3
from botocore.config import Config

import edgar
import sk_parse as P

S3_BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
ROOT = "data/warm/stakes-harvest/"
MONTH = ROOT + "months/%s.json.gz"
STATE = ROOT + "_state/state.json.gz"
MANIFEST = ROOT + "manifest.json"
INDEX = "https://www.sec.gov/Archives/edgar/full-index/%d/QTR%d/form.gz"
ARCHIVE = "https://www.sec.gov/Archives/"
RATE = float(os.environ.get("RATE", "6"))                # requests a second, all threads together
BUDGET_S = int(os.environ.get("BUDGET_S", "780"))
FIRST_DAYS = 45                                          # how far back the first run reads (a backfill reaches further by "since")
OVERLAP_DAYS = 5                                         # the index is read again this far behind the day read through
KEEP_DONE_DAYS = 400
GIVE_UP = 3                                              # a document the SEC does not serve three days running is told and left

_S3 = None
_GATE = threading.Lock()
_NEXT = [0.0]


def s3():
    global _S3
    if _S3 is None:
        _S3 = boto3.client("s3", config=Config(retries={"max_attempts": 4, "mode": "standard"}, max_pool_connections=16))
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
    return json.loads(body)


def put_json(key, doc, cache="no-cache"):
    body = json.dumps(doc, separators=(",", ":"), allow_nan=False).encode("utf-8")
    extra = {}
    if key.endswith(".gz"):
        body, extra = gzip.compress(body, 6), {"ContentEncoding": "gzip"}
    s3().put_object(Bucket=S3_BUCKET, Key=key, Body=body, ContentType="application/json", CacheControl=cache, **extra)
    return len(body)


def http(url, timeout=60, rate=None):
    """(status, body bytes) from the SEC's archive, one request at a time through the shared gate. Never raises."""
    if not url.startswith(ARCHIVE):
        return 0, b""
    with _GATE:
        wait = _NEXT[0] - time.time()
        if wait > 0:
            time.sleep(wait)
        _NEXT[0] = max(time.time(), _NEXT[0]) + 1.0 / (rate or RATE)
    try:
        req = urllib.request.Request(url, headers={"User-Agent": edgar.USER_AGENT, "Accept-Encoding": "gzip"})
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read()
            if resp.headers.get("Content-Encoding") == "gzip" or raw[:2] == b"\x1f\x8b" and not url.endswith(".gz"):
                raw = gzip.decompress(raw)
            return resp.status, raw
    except urllib.error.HTTPError as exc:
        return exc.code, b""
    except Exception:                         # noqa: BLE001 - a timeout or reset is a status, not a crash
        return 0, b""


def quarters(start, today):
    y, q = start.year, (start.month - 1) // 3 + 1
    out = []
    while (y, q) <= (today.year, (today.month - 1) // 3 + 1):
        out.append((y, q))
        y, q = (y + 1, 1) if q == 4 else (y, q + 1)
    return out


def read_index(since, today, log, rate):
    found = {}
    for y, q in quarters(date.fromisoformat(since), today):
        st, raw = http(INDEX % (y, q), timeout=120, rate=rate)
        if st != 200 or not raw:
            log.append("form index %d Q%d: status %s" % (y, q, st))
            continue
        text = gzip.decompress(raw).decode("latin-1") if raw[:2] == b"\x1f\x8b" else raw.decode("latin-1")
        got = P.form_index(text, since)
        log.append("form index %d Q%d: %d stake filings filed since %s" % (y, q, len(got), since))
        found.update(got)
    return found


def run(event, context):
    t0 = time.time()
    dry = bool(event.get("dry_run"))
    budget = float(event.get("budget_s", BUDGET_S))
    rate = min(8.0, float(event.get("rate", RATE)))
    log = []
    today = datetime.now(timezone.utc).date()
    state = get_json(STATE) or {}
    done = dict(state.get("done") or {})
    failed = dict(state.get("failed") or {})
    through = state.get("through")
    since = str(event.get("since") or ((date.fromisoformat(through) - timedelta(days=OVERLAP_DAYS)).isoformat() if through else (today - timedelta(days=FIRST_DAYS)).isoformat()))
    index = read_index(since, today, log, rate)
    if not index and not through:
        return {"ok": False, "reason": "the form index gave no stake filing", "notes": log}
    todo = sorted((a for a in index if a not in done and failed.get(a, [0])[0] < GIVE_UP), key=lambda a: (index[a][2], a))
    cap = int(event.get("max", 0)) or len(todo)
    rows, errors = [], Counter()
    stop = [False]

    def one(acc):
        if stop[0] or time.time() - t0 > budget:
            stop[0] = True
            return acc, None, "left for the next run"
        form, _cik, filed, path = index[acc]
        try:
            st, raw = http(ARCHIVE + P.document_path(path), rate=rate)
            if st != 200 or not raw:
                return acc, None, "status %s" % st
            return acc, P.parse(raw.decode("utf-8", "replace"), acc, form, filed), None
        except P.NotHandled as exc:
            return acc, None, str(exc)[:50]
        except Exception as exc:              # noqa: BLE001
            return acc, None, type(exc).__name__
    with ThreadPoolExecutor(6) as ex:
        for acc, row, err in ex.map(one, todo[:cap]):
            if row:
                rows.append(row)
                done[acc] = index[acc][2]
                failed.pop(acc, None)
            elif err == "left for the next run":
                errors[err] += 1
            else:
                errors[err] += 1
                n = failed.get(acc, [0])[0] + 1
                failed[acc] = [n, err, index[acc][2]]
                if err == "not a structured schedule" or err == "no reporting person":
                    done[acc] = index[acc][2]                     # read, and not a stake to keep: it is not asked again
                    failed.pop(acc, None)
    by_month = {}
    for r in rows:
        by_month.setdefault(r["filed"][:7], []).append(r)
    counts = dict(state.get("months") or {})
    written = 0
    for month, new in sorted(by_month.items()):
        doc = (get_json(MONTH % month) or {}) if not dry else {}
        have = {r["accession"]: r for r in doc.get("rows") or []}
        have.update({r["accession"]: r for r in new})
        merged = sorted(have.values(), key=lambda r: (r["filed"], r["accession"]))
        counts[month] = {"filings": len(merged), "by_form": dict(Counter(r["form"] for r in merged))}
        if not dry:
            written += put_json(MONTH % month, {"schema": P.SCHEMA, "month": month, "updated_at": now_iso(), "columns": P.COLS, "rows": merged})
    read_through = max([index[a][2] for a in index if a in done] + ([through] if through else []), default=through)
    left = len([a for a in index if a not in done and failed.get(a, [0])[0] < GIVE_UP])
    cutoff = (today - timedelta(days=KEEP_DONE_DAYS)).isoformat()
    done = {a: d for a, d in done.items() if d >= cutoff}
    manifest = {"engine": "justhodl-stakes-harvest", "version": P.VERSION, "schema": P.SCHEMA, "generated_at": now_iso(), "through": read_through if not left else state.get("through"),
                "read_now": len(rows), "left": left, "listed": len(index), "listed_since": since, "errors": dict(errors), "months": counts, "filings": sum(m["filings"] for m in counts.values()),
                "not_served": {a: v for a, v in failed.items() if v[0] >= GIVE_UP}, "run_seconds": round(time.time() - t0, 1), "dry_run": dry,
                "note": "Schedule 13D and 13G filings as filed since they became structured documents (2025). A row is a filing: the filer, the company by its SEC number and "
                        "name, the shares and percent of the class beneficially owned (for a group, the largest figure reported), the date of the event, and a 13D's stated purpose."}
    if not dry:
        put_json(MANIFEST, manifest, cache="max-age=300")
        # the day read through moves only once nothing filed up to it is left unread
        put_json(STATE, {"done": done, "failed": failed, "through": manifest["through"], "months": counts, "updated_at": manifest["generated_at"]})
    out = {"ok": True, **{k: v for k, v in manifest.items() if k != "note"}, "since": since, "bytes_written": written, "notes": log}
    if dry and event.get("keep"):
        out["rows"] = rows
    return out


def lambda_handler(event, context):
    out = run(event or {}, context)
    print(json.dumps({k: v for k, v in out.items() if k not in ("rows", "months")}, default=str)[:6000])
    return out
