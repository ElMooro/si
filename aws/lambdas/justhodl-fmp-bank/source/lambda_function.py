"""
justhodl-fmp-bank v1.2.0 -- the FMP Ultimate warehouse (bulk + EOD), banked verbatim on S3.

Why (Khalid, 2026-10-23: "I want 100% of the data pulled and used by my system"): the provider audit found FMP
Ultimate ($139/month) consumed live by 233 engines (~7,000 per-symbol calls a day) and banked NOWHERE - the data.html
card held 8 datasets / 10.9 MB.  Ultimate sells "full historical access" and "bulk and batch delivery"; the fleet was
pulling statements 1-6 periods at a time and never touched a bulk endpoint.  This engine is the warehouse-first
doctrine (2026-09-02) applied to FMP: one puller banks the provider; consumers read S3 (aws/shared/fmp_bank.py).

What it banks (all /stable, CSV as served, gzip'd verbatim - "each banked file is OURS forever")

  SNAPSHOT bulk (whole market, no history on the provider side -> we create the history by dating each pull):
      profile-bulk?part=N            rating-bulk        dcf-bulk        scores-bulk
      price-target-summary-bulk      upgrades-downgrades-consensus-bulk
      key-metrics-ttm-bulk           ratios-ttm-bulk    peers-bulk      etf-holder-bulk?part=N
    -> data/warm/fmp-bank/<endpoint>/latest.csv.gz   (the current file, overwritten)
    -> data/warm/fmp-bank/<endpoint>/daily/YYYY-MM-DD.csv.gz  (dated copy; only when the content hash changed)

  DATED bulk (per fiscal year x period; finished years are banked once, the two newest years are re-pulled every run
  because filings keep arriving):
      income-statement-bulk  balance-sheet-statement-bulk  cash-flow-statement-bulk
      income-statement-growth-bulk  balance-sheet-statement-growth-bulk  cash-flow-statement-growth-bulk
      key-metrics-bulk  ratios-bulk  financial-growth-bulk           (periods: annual, Q1, Q2, Q3, Q4)
      earnings-surprises-bulk                                       (year only)
    -> data/warm/fmp-bank/<endpoint>/<year>/<period>.csv.gz

  EOD bulk (every listed symbol's close for one trading day, global):
      eod-bulk?date=YYYY-MM-DD   from FMP_EOD_FLOOR (default 2000-01-01) to the last closed session
    -> data/warm/fmp-bank/eod-bulk/<year>/<date>.csv.gz      (empty/404 days are counted skips, never gaps)

Doctrine carried over from the other warehouse lanes
  * lease + wall-clock budget: one invoke does as much as fits in FMP_BANK_BUDGET_S, writes state, stops.  The daily
    schedule (and ops-driven kicks for the backfill) finish the catalog over days; nothing self-chains (no event loops).
  * an endpoint the plan does not serve is RECORDED (http status in the catalog), never guessed around and never
    fatal: the catalog on data.html says exactly which endpoints answered and which did not.
  * 429 -> exponential backoff (FMP's per-minute limit), 5xx -> retry, 401/403 -> key_status recorded and the run stops
    (never a silent empty warehouse).
  * verbatim bytes, gzip file-to-file through /tmp (bulk CSVs reach tens of MB), content hash kept per file so an
    unchanged snapshot does not create a new S3 version.
  * manifest.json carries objects / bytes (count_from for the catalog card, ops 5040 doctrine) and per-endpoint
    status; never derived by walking the prefix.

Key: managed_secret(("FMP_KEY", "FMP_API_KEY"), ("/justhodl/fmp/api-key",)).  Never printed.
Schedule: EventBridge Scheduler justhodl-fmp-bank-daily cron(13 23 * * ? *) UTC (after FMP's EOD prints ~21:30,
after justhodl-fmp-ratios 22:38; the provider-publication slot cap for FMP is 4/min - minute :13 is free).
Cost: ~10-14 min x 2 GB a day once the backfill is done (~$2.5/month); S3 ~1-3 GB/year of new objects.
v1.2.0 (2026-10-25, after reading the first runs' logs: 103-113 retries per 171-190 calls): a 429 means the bulk lane is
rate-limited per minute - the next call waits 61 s and the steady pace doubles (AIMD back toward 0.25 s after ten
clean calls); a 429 / 5xx / timeout never marks a (year, period) or an EOD date as done - it stays pending; earlier
transient "done" marks are re-queued.
v1.1.0 (2026-10-25, after the first live kicks): gzip streams straight to /tmp (ephemeral 4 GB; one ETF-holder part is
>400 MB raw), 600 s read timeout (bulk files are generated server-side), http verdict counts in the run record, the
dated walk takes FMP_BANK_DATED_SHARE of the budget so the EOD walk from 2000 progresses every run, and the end of a
parted bulk (http400 past the last part) is the end of the parts, not a refusal.
"""
from __future__ import annotations

import csv
import gzip
import hashlib
import io
import json
import os
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import date, datetime, timedelta, timezone

import boto3

from managed_secret import managed_secret

ENGINE = "justhodl-fmp-bank"
VERSION = "1.3.1"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
ROOT = "data/warm/fmp-bank/"
STATE_KEY = ROOT + "_state/state.json"
MANIFEST_KEY = ROOT + "manifest.json"
CATALOG_KEY = ROOT + "catalog.json"
STABLE = "https://financialmodelingprep.com/stable"
UA = {"User-Agent": "JustHodl Research (raafouis@gmail.com) fmp-bank/" + VERSION}
BUDGET_S = int(os.environ.get("FMP_BANK_BUDGET_S", "780") or 780)
PACE_S = float(os.environ.get("FMP_BANK_PACE_S", "0.25") or 0.25)
EOD_FLOOR = os.environ.get("FMP_EOD_FLOOR", "2000-01-01")
YEAR_FLOOR = int(os.environ.get("FMP_YEAR_FLOOR", "1985") or 1985)
REFRESH_YEARS = 2                      # this fiscal year and the one before (and next year's, already running for many companies) are re-pulled every run
STATEMENT_BULKS = 3                    # the first three of DATED: income statement, balance sheet, cash flow
MAX_BYTES = int(os.environ.get("FMP_BANK_MAX_BYTES", "3000000000") or 3_000_000_000)
BANDWIDTH_HOLD_S = int(os.environ.get("FMP_BANK_BANDWIDTH_HOLD_S", "72000") or 72000)   # v1.3.0: a "Bandwidth Limit Reach" answer parks the bank for 20 h   # raw bytes; gz lands in /tmp (ephemeral 4 GB)
TMP = "/tmp/fmp-bank.csv.gz"
READ_TIMEOUT_S = int(os.environ.get("FMP_BANK_READ_TIMEOUT_S", "600") or 600)      # bulk files are generated server-side; first byte can take minutes
DATED_SHARE = float(os.environ.get("FMP_BANK_DATED_SHARE", "0.6") or 0.6)          # of the budget left after the snapshots; the rest goes to the EOD walk

SNAPSHOT = [
    ("profile-bulk", True), ("rating-bulk", False), ("dcf-bulk", False), ("scores-bulk", False),
    ("price-target-summary-bulk", False), ("upgrades-downgrades-consensus-bulk", False),
    ("key-metrics-ttm-bulk", False), ("ratios-ttm-bulk", False), ("peers-bulk", False), ("etf-holder-bulk", True),
]
DATED = [
    ("income-statement-bulk", True), ("balance-sheet-statement-bulk", True), ("cash-flow-statement-bulk", True),
    ("income-statement-growth-bulk", True), ("balance-sheet-statement-growth-bulk", True),
    ("cash-flow-statement-growth-bulk", True), ("key-metrics-bulk", True), ("ratios-bulk", True),
    ("financial-growth-bulk", True), ("earnings-surprises-bulk", False),
]
PERIODS = ["annual", "Q1", "Q2", "Q3", "Q4"]

s3 = boto3.client("s3", region_name="us-east-1")
_t0 = time.time()
_last_call = [0.0]


def _now():
    return datetime.now(timezone.utc)


def _left():
    return BUDGET_S - (time.time() - _t0)


def _j(key, default=None):
    try:
        return json.loads(s3.get_object(Bucket=BUCKET, Key=key)["Body"].read())
    except Exception:  # noqa: BLE001
        return default


def _put_json(key, obj, cache="no-cache"):
    s3.put_object(Bucket=BUCKET, Key=key, Body=json.dumps(obj, separators=(",", ":"), default=str).encode(),
                  ContentType="application/json", CacheControl=cache)


def _key():
    return managed_secret(("FMP_KEY", "FMP_API_KEY"), ("/justhodl/fmp/api-key",))


class Fetch:
    """One bulk GET -> ('ok', gz_path, nbytes_raw, nrows, sha) | ('empty',..) | ('http<code>',..) | ('err:..',..).

    The body streams through gzip straight into /tmp (bulk CSVs reach hundreds of MB raw; only the gz touches disk) and is
    hashed and row-counted on the way; 429/5xx/timeouts retried with backoff.  Every verdict is counted in self.http so a
    run can say how many 429s / timeouts it saw (v1.1.0: the first live runs retried 103 of 171 calls silently).
    """

    COOLDOWN_S = float(os.environ.get("FMP_BANK_429_COOLDOWN_S", "61") or 61)   # bulk endpoints are limited per minute

    BYTES_PER_RUN = int(os.environ.get("FMP_BANK_BYTES_PER_RUN", str(2048 * 1024 * 1024)) or 2048 * 1024 * 1024)   # v1.3.0: the plan's bandwidth (150 GB / 30 days) is shared by the whole fleet

    def __init__(self, key):
        self.key = key
        self.calls = 0
        self.retries = 0
        self.http = {}
        self.pace = PACE_S
        self.cooldown_until = 0.0
        self.ok_streak = 0
        self.bytes = 0                         # raw bytes received this run
        self.bandwidth_limited = 0             # consecutive 429s whose body says "Bandwidth Limit Reach"

    def _count(self, v):
        self.http[v] = self.http.get(v, 0) + 1

    def over_budget(self):
        return self.bytes >= self.BYTES_PER_RUN

    def bandwidth_exhausted(self):
        return self.bandwidth_limited >= 5

    def _wait(self):
        """Honour the cooldown after a 429 (the next bulk call waits for the next minute) and the adaptive pace."""
        now = time.time()
        if self.cooldown_until > now:
            if _left() < (self.cooldown_until - now) + 40:
                return False
            time.sleep(self.cooldown_until - now)
        gap = self.pace - (time.time() - _last_call[0])
        if gap > 0:
            time.sleep(gap)
        _last_call[0] = time.time()
        return True

    def get(self, endpoint, params):
        q = dict(params or {})
        q["apikey"] = self.key
        url = "%s/%s?%s" % (STABLE, endpoint, urllib.parse.urlencode(q))
        delay = 3.0
        for attempt in range(5):
            if self.over_budget():
                self._count("err:bandwidth_budget")
                return ("err:bandwidth_budget", TMP, 0, 0, "")
            if self.bandwidth_exhausted():
                self._count("http429_bandwidth")
                return ("http429_bandwidth", TMP, 0, 0, "")
            if not self._wait():
                self._count("err:budget")
                return ("err:budget", TMP, 0, 0, "")
            self.calls += 1
            try:
                req = urllib.request.Request(url, headers=UA)
                with urllib.request.urlopen(req, timeout=READ_TIMEOUT_S) as r, gzip.open(TMP, "wb", compresslevel=6) as f:
                    h, n, rows, head, tail = hashlib.sha256(), 0, 0, b"", b""
                    while True:
                        chunk = r.read(1 << 20)
                        if not chunk:
                            break
                        if n == 0:
                            head = chunk[:512]
                        n += len(chunk)
                        if n > MAX_BYTES:
                            self._count("too_large")
                            return ("err:too_large", TMP, n, 0, "")
                        h.update(chunk)
                        f.write(chunk)
                        rows += chunk.count(b"\n")
                        tail = chunk[-1:]
                if n and tail not in (b"\n", b""):
                    rows += 1                                  # last line without a trailing newline
                rows = max(rows - 1, 0)                        # header
                if not head or head.lstrip()[:1] in (b"{", b"["):
                    rows = 0                                   # a JSON body (error / []) is not a CSV
                self.ok_streak += 1
                if self.ok_streak >= 10 and self.pace > PACE_S:
                    self.pace = max(PACE_S, self.pace / 2)         # AIMD: ten clean calls halve the pace back toward normal
                    self.ok_streak = 0
                self.bytes += n
                self.bandwidth_limited = 0
                if n == 0 or rows == 0:
                    self._count("empty")
                    return ("empty", TMP, n, 0, h.hexdigest())
                self._count("ok")
                return ("ok", TMP, n, rows, h.hexdigest())
            except urllib.error.HTTPError as e:
                code = e.code
                if code == 429:
                    try:
                        msg = e.read(400).decode("utf-8", "replace")
                    except Exception:  # noqa: BLE001
                        msg = ""
                    if "Bandwidth" in msg:                          # v1.3.0: not the per-minute limit - the plan's 30-day bandwidth is spent
                        self.bandwidth_limited += 1
                        self._count("http429_bandwidth")
                        return ("http429_bandwidth", TMP, 0, 0, "")
                self._count("http%d" % code)
                if code == 429:
                    self.ok_streak = 0
                    self.pace = min(60.0, max(self.pace * 2, 2.0))  # and the steady pace doubles
                    self.cooldown_until = time.time() + self.COOLDOWN_S
                    if attempt < 2:
                        self.retries += 1
                        continue                                    # _wait() sleeps through the cooldown
                    return ("http429", TMP, 0, 0, "")
                if code >= 500:
                    if attempt < 4 and _left() > delay + 30:
                        self.retries += 1
                        time.sleep(delay)
                        delay *= 2
                        continue
                return ("http%d" % code, TMP, 0, 0, "")
            except Exception as e:  # noqa: BLE001
                self._count("err:" + type(e).__name__)
                if attempt < 4 and _left() > delay + 30:
                    self.retries += 1
                    time.sleep(delay)
                    delay *= 2
                    continue
                return ("err:" + type(e).__name__, TMP, 0, 0, "")
        self._count("err:retries")
        return ("err:retries", TMP, 0, 0, "")


def _bank(key, gz_path, meta, state):
    """Upload the already-gzipped body at <gz_path> to <key>; records the object's size in state (objects/bytes derive from it)."""
    size = os.path.getsize(gz_path)
    with open(gz_path, "rb") as f:
        s3.put_object(Bucket=BUCKET, Key=key, Body=f, ContentType="text/csv", ContentEncoding="gzip",
                      Metadata={k: str(v)[:250] for k, v in meta.items()})
    state.setdefault("sizes", {})[key] = size
    return size


def _record(cat, name, verdict, nbytes=0, rows=0, extra=None):
    e = cat.setdefault(name, {"endpoint": name})
    e["last_verdict"] = verdict
    e["last_at"] = _now().isoformat()
    if verdict == "ok":
        e["last_ok_at"] = e["last_at"]
        e["last_bytes"] = nbytes
        e["last_rows"] = rows
        e["ok_runs"] = e.get("ok_runs", 0) + 1
    else:
        e["fail_runs"] = e.get("fail_runs", 0) + 1
    if extra:
        e.update(extra)


def _fresh_state():
    return {"version": VERSION, "started_at": _now().isoformat(), "sizes": {}, "hashes": {}, "dated_done": {}, "eod": {"cursor": EOD_FLOOR, "sessions": 0, "skips": 0, "failures": {}},
            "runs": 0, "key_status": "unknown", "phase": "BACKFILL"}


# ---------------------------------------------------------------- snapshot bulk ----------------------------------
def do_snapshot(fx, state, cat, today):
    for ep, parted in SNAPSHOT:
        if _left() < 60:
            return False
        part = 0
        while True:
            params = {"part": part} if parted else {}
            v, path, n, rows, sha = fx.get(ep, params)
            name = ep if not parted else "%s?part=%d" % (ep, part)
            if v != "ok":
                if parted and part > 0 and v in ("http400", "empty", "http404"):
                    _record(cat, ep, "ok", 0, 0, {"parts": part})  # the parts ended; the endpoint itself is served
                    break
                _record(cat, name, v, n, rows)
                if v in ("http401", "http403"):
                    state["key_status"] = "unauthorized"
                break
            base = ROOT + ep + ("/part-%d" % part if parted else "")
            hkey = base + "/latest.csv.gz"
            if state["hashes"].get(hkey) != sha:
                _bank(hkey, path, {"engine": ENGINE, "endpoint": ep, "part": part, "rows": rows, "sha256": sha}, state)
                dated = base + "/daily/%s.csv.gz" % today
                _bank(dated, path, {"engine": ENGINE, "endpoint": ep, "part": part, "rows": rows, "sha256": sha, "as_of": today}, state)
                state["hashes"][hkey] = sha
                _record(cat, name, "ok", n, rows, {"changed": True, "key": hkey})
            else:
                _record(cat, name, "ok", n, rows, {"changed": False, "key": hkey})
            if not parted:
                break
            part += 1
            if part > 40:
                break
    return True


# ---------------------------------------------------------------- dated bulk -------------------------------------
def _dated_jobs(state, cur_year):
    """(endpoint, year, period) in priority order: newest years first so a fresh warehouse is useful on day one."""
    done = state["dated_done"]
    for k in [k for k, d in done.items() if str(d.get("verdict", "")) not in ("ok", "empty", "http404", "http400")]:
        del done[k]                                                  # v1.2.0: transient verdicts recorded as done by v1.0/1.1 are re-queued
    jobs = []
    # A company whose fiscal year closes in January to September files under NEXT year's number long before December
    # (NVIDIA, Walmart, Microsoft: fiscal 2027 in calendar 2026), so that year is asked too: its three statements right
    # after this year's, the rest after this year's. The run stays inside the same time and byte budget.
    core = DATED[:STATEMENT_BULKS]
    order = [(y, eps) for eps in (core, DATED[STATEMENT_BULKS:]) for y in (cur_year, cur_year + 1)]
    order += [(y, DATED) for y in range(cur_year - 1, YEAR_FLOOR - 1, -1)]
    for y, endpoints in order:
        refresh = y >= cur_year - REFRESH_YEARS + 1
        for ep, has_period in endpoints:
            for p in (PERIODS if has_period else ["year"]):
                k = "%s/%d/%s" % (ep, y, p)
                d = done.get(k)
                if d and not refresh:
                    continue
                if d and refresh and d.get("day") == state.get("today"):
                    continue
                if d and d.get("verdict", "").startswith("http4") and d.get("day") == state.get("today"):
                    continue
                jobs.append((ep, y, p, k))
    return jobs


def do_dated(fx, state, cat, today, until=None):
    cur_year = int(today[:4])
    state["today"] = today
    jobs = _dated_jobs(state, cur_year)
    state["dated_pending"] = len(jobs)
    transient = 0
    for ep, y, p, k in jobs:
        if _left() < 45 or (until and time.time() > until):
            return False
        params = {"year": y}
        if p != "year":
            params["period"] = p
        v, path, n, rows, sha = fx.get(ep, params)
        rec = {"verdict": v, "day": today, "rows": rows, "bytes": n}
        if v == "ok":
            key = ROOT + "%s/%d/%s.csv.gz" % (ep, y, p)
            if state["hashes"].get(key) != sha:
                _bank(key, path, {"engine": ENGINE, "endpoint": ep, "year": y, "period": p, "rows": rows, "sha256": sha}, state)
                state["hashes"][key] = sha
            rec["key"] = key
            _record(cat, ep, "ok", n, rows, {"last_year": y, "last_period": p})
            transient = 0
        elif v == "empty" or v in ("http404", "http400"):
            _record(cat, ep, v, 0, 0, {"last_year": y, "last_period": p})   # a real answer: nothing for that year/period
            transient = 0
        else:
            _record(cat, ep, v, 0, 0, {"last_year": y, "last_period": p})
            if v in ("http401", "http403"):
                state["key_status"] = "unauthorized"
                return False
            transient += 1                                           # 429 / 5xx / timeout / budget: stays PENDING (v1.2.0)
            if v == "err:budget" or transient >= 3:
                return False
            continue
        state["dated_done"][k] = rec
        state["dated_pending"] -= 1
    return True


# ---------------------------------------------------------------- eod bulk ---------------------------------------
def do_eod(fx, state, cat):
    e = state["eod"]
    edge = (_now() - timedelta(hours=6)).date()          # last closed session (FMP EOD prints ~21:30 UTC)
    cur = date.fromisoformat(e["cursor"])
    while cur <= edge:
        if _left() < 40:
            return False
        if cur.weekday() >= 5:
            cur += timedelta(days=1)
            e["cursor"] = cur.isoformat()
            continue
        ds = cur.isoformat()
        v, path, n, rows, sha = fx.get("eod-bulk", {"date": ds})
        if v == "ok":
            key = ROOT + "eod-bulk/%s/%s.csv.gz" % (ds[:4], ds)
            _bank(key, path, {"engine": ENGINE, "endpoint": "eod-bulk", "date": ds, "rows": rows, "sha256": sha}, state)
            e["sessions"] += 1
            e["last_rows"] = rows
            _record(cat, "eod-bulk", "ok", n, rows, {"last_date": ds})
        elif v in ("empty", "http404"):
            e["skips"] += 1                               # holiday / not yet published / before coverage
        elif v in ("http401", "http403"):
            state["key_status"] = "unauthorized"
            _record(cat, "eod-bulk", v)
            return False
        elif v in ("http429", "err:budget"):
            _record(cat, "eod-bulk", v, 0, 0, {"last_date": ds})
            return False                                  # rate limit / out of time: the date stays at the cursor (v1.2.0)
        else:
            e["failures"][ds] = e["failures"].get(ds, 0) + 1
            _record(cat, "eod-bulk", v, 0, 0, {"last_date": ds})
            if e["failures"][ds] < 3:
                return False                              # retry this date next run; do not walk past a real failure
        cur += timedelta(days=1)
        e["cursor"] = cur.isoformat()
    e["edge"] = edge.isoformat()
    return True


# ---------------------------------------------------------------- manifest ---------------------------------------
def write_manifest(state, cat, fx, run):
    sizes = state.get("sizes") or {}
    state["objects"], state["bytes"] = len(sizes), sum(sizes.values())
    cat_doc = {"engine": ENGINE, "version": VERSION, "updated_at": _now().isoformat(), "endpoints": cat,
               "served": sorted(k for k, v in cat.items() if v.get("last_ok_at")),
               "not_served": sorted(k for k, v in cat.items() if not v.get("last_ok_at"))}
    _put_json(CATALOG_KEY, cat_doc)
    man = {"engine": ENGINE, "version": VERSION, "updated_at": _now().isoformat(),
           "objects": state["objects"], "bytes": state["bytes"], "pages": state["objects"], "pages_bytes": state["bytes"],
           "datasets": len([k for k in state["dated_done"] if state["dated_done"][k].get("verdict") == "ok"])
           + len([k for k in sizes if k.endswith("latest.csv.gz")]) + state["eod"]["sessions"],
           "eod": {k: v for k, v in state["eod"].items() if k != "failures"},
           "dated_pending": state.get("dated_pending"), "phase": state["phase"], "key_status": state["key_status"],
           "bandwidth_hold_until": state.get("bandwidth_hold_until"), "bandwidth_note": state.get("bandwidth_note"),
           "bytes_received_last_run": (run or {}).get("bytes_received"), "bytes_budget_per_run": Fetch.BYTES_PER_RUN,
           "endpoints_served": cat_doc["served"], "endpoints_not_served": cat_doc["not_served"],
           "dated_keys": sorted(k for k, v in state["dated_done"].items() if v.get("verdict") == "ok"),
           "label": "FMP Ultimate bulk + EOD warehouse (verbatim CSV, gz) - never LIVE; refreshed daily 23:13 UTC",
           "run": run}
    _put_json(MANIFEST_KEY, man)
    return man


def lambda_handler(event, context=None):
    global _t0
    _t0 = time.time()
    event = event or {}
    key = _key()
    if not key:
        return {"error": "no FMP key (env FMP_KEY / ssm /justhodl/fmp/api-key)"}
    state = _j(STATE_KEY) or _fresh_state()
    if event.get("reset_state"):
        state = _fresh_state()
    if float(state.get("lease_until") or 0) > time.time() and not event.get("force"):
        return {"skipped": "lease_held", "lease_until": state["lease_until"]}
    if float(state.get("bandwidth_hold_until") or 0) > time.time() and not event.get("force"):
        return {"skipped": "bandwidth_hold", "bandwidth_hold_until": state["bandwidth_hold_until"], "key_status": state.get("key_status")}
    state["lease_until"] = time.time() + BUDGET_S + 120
    state["runs"] = state.get("runs", 0) + 1
    _put_json(STATE_KEY, state)
    cat = (_j(CATALOG_KEY) or {}).get("endpoints") or {}
    fx = Fetch(key)
    today = _now().date().isoformat()
    run = {"started_at": _now().isoformat(), "steps": []}
    only = set(event.get("only") or [])
    try:
        shares = {}
        def _dated_until():
            shares["dated_until"] = time.time() + max(60.0, (_left() - 60) * DATED_SHARE)
            return shares["dated_until"]
        for name, fn in (("snapshot", lambda: do_snapshot(fx, state, cat, today)),
                         ("dated", lambda: do_dated(fx, state, cat, today, until=_dated_until())),
                         ("eod", lambda: do_eod(fx, state, cat))):
            if only and name not in only:
                continue
            if state["key_status"] == "unauthorized":
                break
            t = time.time()
            complete = fn()
            run["steps"].append({"step": name, "complete": bool(complete), "seconds": round(time.time() - t, 1)})
            if state["key_status"] == "unauthorized" or _left() < 60:
                break                                   # out of budget: the next run resumes from state
            # an incomplete dated step only used its share; the EOD walk still gets the rest of the budget
        if state["key_status"] != "unauthorized" and fx.calls and any(v.get("last_ok_at") for v in cat.values()):
            state["key_status"] = "ok"
        eod_edge_reached = state["eod"].get("edge") == (_now() - timedelta(hours=6)).date().isoformat()
        state["phase"] = "STEADY" if (state.get("dated_pending") == 0 and eod_edge_reached) else "BACKFILL"
    finally:
        run["calls"], run["retries"], run["http"], run["seconds"] = fx.calls, fx.retries, fx.http, round(time.time() - _t0, 1)
        run["bytes_received"], run["bytes_budget"] = fx.bytes, fx.BYTES_PER_RUN
        run["finished_at"] = _now().isoformat()
        if fx.bandwidth_exhausted():
            state["bandwidth_hold_until"] = time.time() + BANDWIDTH_HOLD_S
            state["bandwidth_note"] = "FMP 429 'Bandwidth Limit Reach' at %s: the plan's 30-day bandwidth is spent; holding %d h" % (_now().isoformat(timespec="seconds"), BANDWIDTH_HOLD_S // 3600)
            run["bandwidth_hold_until"] = state["bandwidth_hold_until"]
        elif fx.http.get("ok"):
            state.pop("bandwidth_hold_until", None)
            state.pop("bandwidth_note", None)
        state["last_run"] = run
        state["lease_until"] = 0
        state["updated_at"] = _now().isoformat()
        _put_json(STATE_KEY, state)
        man = write_manifest(state, cat, fx, run)
    return {"engine": ENGINE, "version": VERSION, "phase": state["phase"], "key_status": state["key_status"],
            "objects": man["objects"], "bytes": man["bytes"], "dated_pending": state.get("dated_pending"),
            "eod_cursor": state["eod"]["cursor"], "run": run}
