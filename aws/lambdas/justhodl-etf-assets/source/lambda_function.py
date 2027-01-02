"""justhodl-etf-assets - every US-listed fund's net assets, NAV and description as FMP carries them from the issuers'
own pages, kept day by day.

A bank: once a day it asks FMP for its description of each US-listed fund (one small document a fund) and keeps

  data/warm/etf-assets/ledger.json.gz    per fund [date, NAV, shares, net assets], newest first - shares are net
        assets over NAV; a row is added only when the figure has changed; a figure the issuer rounds (Vanguard,
        Fidelity ...) is never a row
  data/warm/etf-assets/info.json.gz      per fund: issuer, asset class, expense ratio, inception, number of holdings,
        its net assets and NAV as last read and how finely the figure is given
  data/warm/etf-assets/manifest.json     what the last run read

Why (Khalid, 2026-11-30: "i want all etf coverage and composition and inflows and outflows covered"): a fund's flow
is the change in its shares outstanding times its NAV. The issuers that publish a file of their own are read by
justhodl-etf-bank; ETF Global's feed (through Massive) covers the rest and ends with the account. FMP's figure is the
issuer's own (see ea_build): for the funds no issuer file covers it is the daily series that remains, and the
description is what a fund is when ETF Global's profiles are gone. Engines read these files; only this one asks.

Events: {} the daily run | {"dry_run": true} ask and build, write nothing | {"only": ["SCHD", ...]} | {"limit": n}
"""
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import gzip
import json
import os
import threading
import time
import urllib.error
import urllib.request

import boto3

import ea_build as B
import fmp_guard; fmp_guard.install()                   # every FMP request of this engine: one refusal is enough, the last good documents stay (aws/shared/fmp_guard.py)

ENGINE = "justhodl-etf-assets"
S3_BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
ROOT = "data/warm/etf-assets/"
LEDGER = ROOT + "ledger.json.gz"
INFO = ROOT + "info.json.gz"
MANIFEST = ROOT + "manifest.json"
CALENDAR = (("data/warm/etf-bank/ledger/ssga.json.gz", "SPY"), ("data/warm/etf-bank/ledger/ishares.json.gz", "IVV"))
FMP = "https://financialmodelingprep.com/stable/"
US = ("NASDAQ", "NYSE", "AMEX", "CBOE", "BATS", "ARCA")
WORKERS = int(os.environ.get("WORKERS", "8"))
PER_SECOND = float(os.environ.get("PER_SECOND", "16"))       # documents asked a second, all workers together
BUDGET_S = int(os.environ.get("BUDGET_S", "700"))
REFUSALS = 40                                                # "too many requests" this many times and the rest waits for the next run

s3 = boto3.client("s3")


def now_iso():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def _json(key):
    try:
        body = s3.get_object(Bucket=S3_BUCKET, Key=key)["Body"].read()
        return json.loads(gzip.decompress(body) if body[:2] == b"\x1f\x8b" else body)
    except Exception:                                # noqa: BLE001
        return None


def _put(key, doc, cache=None):
    raw = json.dumps(doc, separators=(",", ":")).encode()
    extra = {"CacheControl": cache} if cache else {}
    if key.endswith(".gz"):
        raw = gzip.compress(raw, 6)
    s3.put_object(Bucket=S3_BUCKET, Key=key, Body=raw, ContentType="application/json", Metadata={"engine": ENGINE}, **extra)
    return len(raw)


def fmp_key():
    from managed_secret import managed_secret
    return managed_secret(("FMP_KEY", "FMP_API_KEY"), ("/justhodl/fmp/api-key",))


def http(url, timeout=20):
    """-> (status, document or None, bytes). The address is never logged or returned: it carries the key."""
    req = urllib.request.Request(url, headers={"User-Agent": "justhodl-etf-assets/1.0", "Accept": "application/json", "Accept-Encoding": "gzip"})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read()
            size = len(raw)
            if resp.headers.get("Content-Encoding") == "gzip" or raw[:2] == b"\x1f\x8b":
                raw = gzip.decompress(raw)
            return resp.status, json.loads(raw), size
    except urllib.error.HTTPError as exc:
        return exc.code, None, 0
    except Exception:                                # noqa: BLE001 - a timeout, a reset or a body that is no document is a status
        return 0, None, 0


def universe():
    """[(ticker, name, market value)] of every US-listed fund in FMP's profile file (the FMP bank's), the largest first."""
    import fmp_bank
    out = {}
    for p in fmp_bank.snapshot("profile") or []:
        if p.get("isEtf") not in (True, "true", "True") or str(p.get("exchange") or "").upper() not in US:
            continue
        t = str(p.get("symbol") or "").upper().strip()
        price, cap = B.num(p.get("price")), B.num(p.get("marketCap") or p.get("mktCap"))
        if t and price and price > 0:
            out[t] = (t, str(p.get("companyName") or "")[:80], cap or 0.0)
    return sorted(out.values(), key=lambda x: (-x[2], x[0]))


class Pace:
    """So many askings a second, all workers together."""

    def __init__(self, per_second):
        self.gap, self.lock, self.next = 1.0 / per_second, threading.Lock(), 0.0

    def wait(self):
        with self.lock:
            now = time.time()
            at = max(now, self.next)
            self.next = at + self.gap
        if at > now:
            time.sleep(at - now)


def run(event, context):
    t0 = time.time()
    deadline = t0 + BUDGET_S
    dry = bool(event.get("dry_run"))
    key = fmp_key()
    if not key:
        raise RuntimeError("the FMP key is not readable: nothing is asked, nothing is written")
    funds = universe()
    listed = len(funds)
    if event.get("only"):
        only = {str(t).upper() for t in event["only"]}
        funds = [f for f in funds if f[0] in only]
    if event.get("limit"):
        funds = funds[:int(event["limit"])]
    ledger_doc = _json(LEDGER) or {}
    ledger = ledger_doc.get("funds") or {}
    info = (_json(INFO) or {}).get("funds") or {}
    sessions = B.sessions_of(*[(((_json(k) or {}).get("funds") or {}).get(t) or {}).get("rows") for k, t in CALENDAR])
    today = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    pace, stop = Pace(PER_SECOND), threading.Event()
    status, refused = Counter(), [0]

    def one(f):
        t = f[0]
        for attempt in range(3):
            if stop.is_set() or time.time() > deadline:
                return t, None, "left for the next run", 0
            pace.wait()
            st, doc, size = http(FMP + "etf/info?symbol=%s&apikey=%s" % (t, key))
            if st == 429:
                refused[0] += 1
                if refused[0] >= REFUSALS:
                    stop.set()
                time.sleep(4 + 4 * attempt)
                continue
            return t, (doc if st == 200 else None), "status %d" % st, size
        return t, None, "status 429", 0
    outcome, coarse_by, bytes_read, read_hours = Counter(), Counter(), 0, Counter()
    fine_aum = coarse_aum = 0.0
    with ThreadPoolExecutor(WORKERS) as ex:
        for (t, name, cap), (_t, doc, st, size) in zip(funds, ex.map(one, funds)):
            status[st] += 1
            bytes_read += size
            rd = B.reading(doc) if doc is not None else None
            if rd is None:
                outcome["no document" if st == "status 200" else st] += 1
                continue
            what = B.take(ledger, t, rd, sessions, today)
            outcome[what] += 1
            read_hours[rd["updated"][:10]] += 1
            entry = dict(rd["info"], aum=rd["aum"], nav=rd["nav"], read_by_fmp=rd["updated"], grain=rd["grain"], fine=rd["fine"], seen=today)
            entry.setdefault("name", name)
            info[t] = entry
            if rd["aum"]:
                if rd["fine"]:
                    fine_aum += rd["aum"]
                else:
                    coarse_aum += rd["aum"]
                    coarse_by[rd["info"].get("issuer") or "not named"] += rd["aum"]
    newest = Counter(f["rows"][0][0] for f in ledger.values() if f.get("rows"))
    manifest = {"engine": ENGINE, "version": B.VERSION, "schema": B.SCHEMA, "generated_at": now_iso(), "run_seconds": round(time.time() - t0, 1),
                "us_listed_funds": listed, "asked": len(funds), "answers": dict(status), "refused_too_many": refused[0], "bytes_read": bytes_read,
                "readings": dict(outcome), "funds_in_ledger": sum(1 for f in ledger.values() if f.get("rows")), "newest_days": dict(sorted(newest.items(), reverse=True)[:6]),
                "net_assets_given_finely": round(fine_aum), "net_assets_given_rounded": round(coarse_aum),
                "rounded_by_issuer": {k: round(v) for k, v in coarse_by.most_common(12)}, "fmp_read_days": dict(sorted(read_hours.items(), reverse=True)[:8]),
                "sessions_known": len(sessions), "described": len(info),
                "note": "A row is a fund's NAV, its net assets and their quotient (shares) on the session the figure belongs to, as FMP carries them from the issuer's own page. "
                        "A row is added only when the figure has changed. FMP gives NAV to the cent: a day's shares are off by up to half a cent in the NAV; a week's flow is not. "
                        "An issuer's rounded figure (Vanguard, Fidelity ...) is in the description and never a row."}
    if not dry and outcome and status.get("status 200", 0) >= 0.5 * max(1, len(funds)):
        _put(LEDGER, {"schema": B.SCHEMA, "updated_at": manifest["generated_at"], "columns": ["date", "nav", "shares", "net_assets"], "funds": ledger})
        _put(INFO, {"schema": B.SCHEMA, "updated_at": manifest["generated_at"], "funds": info})
        _put(MANIFEST, manifest, cache="max-age=300")
    elif not dry:
        manifest["not_written"] = "fewer than half the funds answered: the files on record are left as they are"
    out = {"ok": status.get("status 200", 0) >= 0.5 * max(1, len(funds)), **manifest}
    if dry:
        out["dry_run"] = True
        if event.get("keep"):
            out["ledger"], out["info"] = ledger, info
    return out


def lambda_handler(event, context):
    out = run(event or {}, context)
    print(json.dumps({k: v for k, v in out.items() if k not in ("ledger", "info")}, default=str)[:6000])
    return {k: v for k, v in out.items() if k not in ("ledger", "info")}
