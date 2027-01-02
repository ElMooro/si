"""justhodl-13f-harvest - a bank: the 13F holdings reports filed since the SEC's newest Form 13F data set, read
from EDGAR as they were filed and kept in the warehouse in the data sets' own layout.

Why: the SEC publishes a quarter's 13F data set weeks after the filings are in (the September quarter's, filed by
mid-November, in December). The filings themselves are public at once. This bank reads them so the quarter can be
read when it is filed, not when it is bundled.

What it asks the SEC for, once a day:
  - EDGAR's form index of the quarter(s) since the data sets end (one small file a quarter)
  - each 13F-HR and 13F-HR/A filed since then that it has not read yet (one file a filing), never faster than six a
    second, with the contact header the SEC asks for
What it writes:
  sec-datasets/harvest13f/harvest-<first day>.zip    SUBMISSION.tsv, COVERPAGE.tsv, INFOTABLE.tsv - as the SEC's files
                                                     (kept beside the raw data sets, outside data/: it holds identifiers)
  data/warm/13f-harvest/manifest.json                counts only: filings, filers, rows, by quarter and by filing day
  data/warm/13f-harvest/_state/state.json.gz         which filings are read

<first day> is the day after the newest data set's last filing day. When the SEC publishes the next data set the
harvest starts again from its end; the filings it had read past that day are carried over, not asked for again.
justhodl-institutions reads a harvest as its newest window; a filing in both is counted once.

Events: {} | {"dry_run": true} (reads a few filings, writes nothing; "max": n, "keep": true, "ciks": [..] first) |
        {"max": n} | {"budget_s": n, "rate": n} (a backfill on a runner; the rate is held to eight a second).
"""
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta, timezone
import gzip
import json
import os
import re
import shutil
import threading
import time
import urllib.error
import urllib.request
import zipfile

import boto3
from botocore.config import Config

import edgar  # aws/shared: the contact header the SEC asks for. Sent as a header only; never logged, returned or stored.
import hv_parse as P

S3_BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
SEC_MANIFEST = "data/warm/sec-datasets/manifest.json"
HARVEST_PREFIX = "sec-datasets/harvest13f/"
ROOT = "data/warm/13f-harvest/"
STATE = ROOT + "_state/state.json.gz"
MANIFEST = ROOT + "manifest.json"
INDEX = "https://www.sec.gov/Archives/edgar/full-index/%d/QTR%d/form.gz"
ARCHIVE = "https://www.sec.gov/Archives/"
RATE = float(os.environ.get("RATE", "6"))                # requests a second, all threads together
BUDGET_S = int(os.environ.get("BUDGET_S", "780"))
WORK = os.environ.get("WORK", "/tmp/harvest13f")
TABLES = (("SUBMISSION.tsv", P.SUB_COLS), ("COVERPAGE.tsv", P.COVER_COLS), ("INFOTABLE.tsv", P.INFO_COLS))
MONTHS = {m: i + 1 for i, m in enumerate(("JAN", "FEB", "MAR", "APR", "MAY", "JUN", "JUL", "AUG", "SEP", "OCT", "NOV", "DEC"))}
GIVE_UP = 3                                              # a file the SEC does not serve three days running is told and left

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
        body, extra["ContentEncoding"] = gzip.compress(body, 6), "gzip"
    s3().put_object(Bucket=S3_BUCKET, Key=key, Body=body, ContentType="application/json", CacheControl=cache, **extra)
    return len(body)


def held(key):
    try:
        return s3().head_object(Bucket=S3_BUCKET, Key=key)
    except Exception:                         # noqa: BLE001
        return None


def http(url, timeout=60):
    """(status, body bytes) from the SEC's archive, one request at a time through the shared gate. Never raises."""
    if not url.startswith(ARCHIVE):
        return 0, b""
    with _GATE:
        wait = _NEXT[0] - time.time()
        if wait > 0:
            time.sleep(wait)
        _NEXT[0] = max(time.time(), _NEXT[0]) + 1.0 / RATE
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


def window_end(name):
    """The last filing day a data set covers: '01jun2026-31aug2026_form13f.zip' -> 2026-08-31, '2023q4_form13f.zip' -> 2023-12-31."""
    m = re.search(r"-(\d{2})([a-z]{3})(\d{4})_form13f", name)
    if m and m.group(2).upper() in MONTHS:
        return "%s-%02d-%s" % (m.group(3), MONTHS[m.group(2).upper()], m.group(1))
    m = re.match(r"(\d{4})q([1-4])_form13f", name)
    if m:
        q = int(m.group(2))
        return "%s-%02d-%02d" % (m.group(1), q * 3, 31 if q in (1, 4) else 30)
    return None


def first_day():
    """The day after the newest 13F data set in the warehouse ends, and that data set's name."""
    man = get_json(SEC_MANIFEST) or {}
    ends = [(window_end(n), n) for n, rec in (((man.get("sets") or {}).get("form13f") or {}).get("files") or {}).items() if "#" not in n and rec.get("key")]
    ends = sorted(e for e in ends if e[0])
    if not ends:
        return None, None
    return (date.fromisoformat(ends[-1][0]) + timedelta(days=1)).isoformat(), ends[-1][1]


def quarters(start, today):
    y, q = int(start[:4]), (int(start[5:7]) + 2) // 3
    out = []
    while (y, q) <= (today.year, (today.month + 2) // 3):
        out.append((y, q))
        y, q = (y, q + 1) if q < 4 else (y + 1, 1)
    return out


def read_index(start, today, log):
    rows = []
    for y, q in quarters(start, today):
        st, raw = http(INDEX % (y, q), timeout=120)
        if st != 200 or not raw:
            log.append("form index %d Q%d: status %s" % (y, q, st))
            continue
        try:
            text = gzip.decompress(raw).decode("latin-1") if raw[:2] == b"\x1f\x8b" else raw.decode("latin-1")
        except Exception:                     # noqa: BLE001
            log.append("form index %d Q%d: not readable" % (y, q))
            continue
        got = P.form_index(text, since=start)
        log.append("form index %d Q%d: %d holdings reports filed since %s (%.1f MB)" % (y, q, len(got), start, len(text) / 1e6))
        rows += got
    return sorted(set(rows), key=lambda r: (r[2], r[3]))


def accessions_in(path):
    """{accession: (filed, period)} of a harvest file on disk."""
    out = {}
    with zipfile.ZipFile(path) as zf, zf.open("SUBMISSION.tsv") as fh:
        fh.readline()
        for raw in fh:
            c = raw.decode("utf-8", "replace").rstrip("\n").split("\t")
            if len(c) >= 5:
                out[c[0]] = (c[1], c[4])
    return out


def carry_over(old_key, start, log):
    """The filings of an earlier harvest filed on or after `start`, as three TSV bodies on disk (no header); the
    accessions kept."""
    keep = set()
    old = os.path.join(WORK, "old.zip")
    s3().download_file(S3_BUCKET, old_key, old)
    paths = {}
    with zipfile.ZipFile(old) as zf:
        with zf.open("SUBMISSION.tsv") as fh:
            lines = fh.read().decode("utf-8").split("\n")
        body = []
        for line in lines[1:]:
            c = line.split("\t")
            if len(c) >= 5 and c[1] >= start:
                keep.add(c[0])
                body.append(line)
        paths["SUBMISSION.tsv"] = os.path.join(WORK, "carry-SUBMISSION.tsv")
        with open(paths["SUBMISSION.tsv"], "w", encoding="utf-8") as out:
            out.write("".join(x + "\n" for x in body))
        for name in ("COVERPAGE.tsv", "INFOTABLE.tsv"):
            paths[name] = os.path.join(WORK, "carry-" + name)
            with zf.open(name) as fh, open(paths[name], "wb") as out:
                fh.readline()
                for raw in fh:
                    if raw.split(b"\t", 1)[0].decode("ascii", "replace") in keep:
                        out.write(raw)
    os.remove(old)
    log.append("carried over from %s: %d filings filed since %s" % (old_key.rsplit("/", 1)[-1], len(keep), start))
    return paths, keep


def run(event, context):
    t0 = time.time()
    dry = bool(event.get("dry_run"))
    budget = float(event.get("budget_s") or BUDGET_S)
    if context is not None and hasattr(context, "get_remaining_time_in_millis"):
        budget = min(budget, context.get_remaining_time_in_millis() / 1000.0 - 60)
    if event.get("rate"):                                 # a backfill may go a little faster; never as fast as the SEC's limit of ten a second
        globals()["RATE"] = max(1.0, min(8.0, float(event["rate"])))
    today = datetime.now(timezone.utc).date()
    log, errors = [], {}
    shutil.rmtree(WORK, ignore_errors=True)
    os.makedirs(WORK, exist_ok=True)

    start, newest_set = first_day()
    if not start:
        return {"ok": False, "error": "no 13F data set is listed in the warehouse: nothing to start from", "notes": log}
    key = HARVEST_PREFIX + "harvest-%s.zip" % start
    state = get_json(STATE) or {}
    done = dict(state.get("done") or {})                  # accession -> [filed, rows, period] or [filed, 0, None, reason]
    failed = dict(state.get("failed") or {})
    carried = None
    if state.get("start") and state.get("start") != start:
        log.append("the SEC's data sets now end %s: the harvest starts again from %s" % (newest_set, start))
        done = {a: v for a, v in done.items() if v[0] >= start}
        if state.get("key") and held(state["key"]) and not dry:
            carried, kept = carry_over(state["key"], start, log)
            done = {a: v for a, v in done.items() if a in kept or not v[1]}
    head = held(key)
    have_zip = bool(head) and carried is None
    old_zip = None
    if have_zip and (state.get("key") != key or state.get("etag") != head["ETag"]):
        # the file and the state were not written together (a run stopped between the two): the file is what is kept
        old_zip = os.path.join(WORK, "have.zip")
        s3().download_file(S3_BUCKET, key, old_zip)
        in_file = accessions_in(old_zip)
        gone = [a for a, v in done.items() if v[1] and a not in in_file]
        done = {a: v for a, v in done.items() if not v[1] or a in in_file}
        for a, (filed, period) in in_file.items():
            done.setdefault(a, [filed, 1, period])
        log.append("the file holds %d filings; %d the state called read are not in it and are read again" % (len(in_file), len(gone)))

    index = read_index(start, today, log)
    if not index:
        return {"ok": False, "error": "the form index gave no holdings report", "start": start, "notes": log}
    todo = [r for r in index if P.accession_of(r[3]) not in done]
    if event.get("ciks"):                                 # a probe: these filers first
        first = {int(c) for c in event["ciks"]}
        todo = [r for r in todo if r[1] in first] + [r for r in todo if r[1] not in first]
    cap = int(event.get("max") or (40 if dry else 10 ** 9))
    log.append("holdings reports filed since %s: %d; read already %d; to read %d" % (start, len(index), len(index) - len(todo), len(todo)))

    new = {name: open(os.path.join(WORK, "new-" + name), "w", encoding="utf-8", newline="") for name, _c in TABLES}
    got, rows_new, throttled, bytes_read, samples = 0, 0, False, 0, []
    reserve = 60 + (240 if (have_zip or carried) else 90)   # the time the file's rewrite and upload take

    def one(r):
        form, cik, filed, path = r
        st, raw = http(ARCHIVE + path)
        if st != 200 or not raw:
            return r, st, None, 0
        try:
            return r, st, P.parse_filing(raw.decode("utf-8", "replace"), form, cik, filed, path), len(raw)
        except P.NotHandled as exc:
            return r, st, str(exc), len(raw)
        except Exception as exc:              # noqa: BLE001 - one unreadable filing does not stop the rest
            return r, st, "not read: %s" % type(exc).__name__, len(raw)

    with ThreadPoolExecutor(4) as ex:
        for i in range(0, min(len(todo), cap), 24):
            if time.time() - t0 > budget - reserve or throttled:
                break
            refused = 0
            for r, st, res, size in ex.map(one, todo[i:min(i + 24, cap)]):
                acc = P.accession_of(r[3])
                bytes_read += size
                if isinstance(res, dict):
                    new["SUBMISSION.tsv"].write(P.tsv([res["sub"]]))
                    new["COVERPAGE.tsv"].write(P.tsv([res["cover"]]))
                    new["INFOTABLE.tsv"].write(P.tsv(res["info"]))
                    done[acc] = [r[2], res["n"], res["period"]]
                    failed.pop(acc, None)
                    got += 1
                    rows_new += res["n"]
                    if len(samples) < 12:
                        samples.append({"manager": res["name"][:60], "form": r[0], "filed": r[2], "period": res["period"], "rows": res["n"], "report": res["report_type"], "amended": res["amend"]})
                elif isinstance(res, str):
                    done[acc] = [r[2], 0, None, res[:60]]
                    errors[res[:60]] = errors.get(res[:60], 0) + 1
                else:
                    errors["status %s" % st] = errors.get("status %s" % st, 0) + 1
                    if st in (403, 429):
                        refused += 1
                    else:
                        failed[acc] = failed.get(acc, 0) + 1
                        if failed[acc] >= GIVE_UP:
                            done[acc] = [r[2], 0, None, "not served (status %s) on %d runs" % (st, GIVE_UP)]
            if refused >= 6:
                throttled = True
                log.append("the SEC refused %d requests in a row of 24: stopped, the rest waits for the next run" % refused)
    for fh in new.values():
        fh.close()
    left = sum(1 for r in todo if P.accession_of(r[3]) not in done)
    log.append("read now: %d filings, %d rows, %.0f MB, in %.0f s; left for the next run %d; not read %s" % (got, rows_new, bytes_read / 1e6, time.time() - t0, max(left, 0), errors))

    read = {a: v for a, v in done.items() if v[1]}
    by_period, by_day, filers = {}, {}, {}
    for a, v in read.items():
        by_period[v[2]] = by_period.get(v[2], 0) + 1
        by_day[v[0]] = by_day.get(v[0], 0) + 1
    for r in index:
        if P.accession_of(r[3]) in read:
            filers.setdefault(read[P.accession_of(r[3])][2], set()).add(r[1])
    manifest = {"engine": "justhodl-13f-harvest", "version": P.VERSION, "schema": P.SCHEMA, "generated_at": now_iso(), "first_day": start, "after_data_set": newest_set, "file": key,
                "filings_in_index": len(index), "filings_read": len(read), "rows": sum(v[1] for v in read.values()), "left_to_read": max(left, 0),
                "not_holdings_reports": sum(1 for v in done.values() if not v[1]), "newest_filing_day": max((v[0] for v in read.values()), default=None),
                "by_quarter": {p: {"filings": n, "filers": len(filers.get(p) or ())} for p, n in sorted(by_period.items(), reverse=True)[:8]},
                "by_filing_day": dict(sorted(by_day.items(), reverse=True)[:30]), "read_now": got, "rows_now": rows_new, "not_read_now": errors, "throttled": throttled,
                "run_seconds": round(time.time() - t0, 1), "dry_run": dry,
                "note": "13F-HR and 13F-HR/A filings read from EDGAR as filed, in the layout of the SEC's Form 13F data sets. Values and identifiers are the filers' own."}
    out = {"ok": True, **manifest, "notes": log}
    if dry:
        out["samples"] = samples
        if event.get("keep"):
            out["kept"] = {name: open(os.path.join(WORK, "new-" + name), encoding="utf-8").read() for name, _c in TABLES}
        return out
    if got or carried:
        fresh = os.path.join(WORK, "fresh.zip")
        old = old_zip
        if have_zip and old is None:
            old = os.path.join(WORK, "have.zip")
            s3().download_file(S3_BUCKET, key, old)
        with zipfile.ZipFile(fresh, "w", zipfile.ZIP_DEFLATED, compresslevel=6) as zf:
            src = zipfile.ZipFile(old) if old else None
            for name, cols in TABLES:
                with zf.open(name, "w", force_zip64=True) as dst:
                    if src is not None:
                        with src.open(name) as fh:
                            shutil.copyfileobj(fh, dst, 1 << 20)        # its heading and every filing kept so far
                    else:
                        dst.write(("\t".join(cols) + "\n").encode("utf-8"))
                        if carried:
                            with open(carried[name], "rb") as fh:
                                shutil.copyfileobj(fh, dst, 1 << 20)
                    with open(os.path.join(WORK, "new-" + name), "rb") as fh:
                        shutil.copyfileobj(fh, dst, 1 << 20)
            if src is not None:
                src.close()
        size = os.path.getsize(fresh)
        s3().upload_file(fresh, S3_BUCKET, key, ExtraArgs={"ContentType": "application/zip"})
        manifest["file_bytes"] = size
        head = held(key)
        log.append("%s written: %.1f MB, %d filings" % (key, size / 1e6, len(read)))
    else:
        manifest["file_bytes"] = (head or {}).get("ContentLength")
        log.append("nothing new: the file is as it was")
    manifest["run_seconds"] = round(time.time() - t0, 1)
    put_json(STATE, {"start": start, "key": key, "etag": (head or {}).get("ETag"), "done": done, "failed": failed, "updated_at": manifest["generated_at"], "version": P.VERSION})
    put_json(MANIFEST, manifest, cache="max-age=300")
    shutil.rmtree(WORK, ignore_errors=True)
    return {"ok": True, **manifest, "notes": log}


def lambda_handler(event, context):
    out = run(event or {}, context)
    print(json.dumps({k: v for k, v in out.items() if k not in ("kept", "samples")}, default=str)[:6000])
    return out
