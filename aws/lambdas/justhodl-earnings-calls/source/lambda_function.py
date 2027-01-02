"""justhodl-earnings-calls: when each company's earnings conference call starts and where to listen live
(data/earnings-calls.json).

Khalid, 2026-12-16: "Do we have a way to listening to earnings call live? If we do add to the engine earnings".

Sources, all free or already paid for:
  * Financial Modeling Prep earnings calendar (paid plan already in place): who reports, which day, before the open
    or after the close, for the past 6 days and the next 13.
  * The site's own S&P 500 market map and earnings desk (data/market-map.json, data/earnings.json): which reporters
    are S&P 500 members, names and market values.
  * SEC EDGAR (free): each company's newest earnings release (8-K Item 2.02, exhibit 99) and any newer 8-K that
    announces the call.  The release says when the call starts and gives the address of the live webcast.  Before
    this quarter's release is out, last quarter's time and webcast page are used and marked as expected.
  * The Motley Fool's public transcript index (fool.com sitemaps): the written transcript once it is posted.

Runs once a day (12:50 UTC, after most before-the-open releases have reached the SEC).  The page works out
"live now" from the start time in the visitor's browser, so the status stays right between runs.
"""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta, timezone
import gzip
import json
import os
import re
import threading
import time
import urllib.error
import urllib.parse
import urllib.request

import ec_build as B
import fmp_guard; fmp_guard.install()                   # every FMP request of this engine: one refusal is enough, the last good documents stay (aws/shared/fmp_guard.py)

ENGINE = "justhodl-earnings-calls"
VERSION = B.VERSION
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
DOC = "data/earnings-calls.json"
SEC_UA = "JustHodl Research raafouis@gmail.com"
WEB_UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) "
          "Chrome/126.0.0.0 Safari/537.36")
BACK_D, AHEAD_D = 6, 13
MIN_MCAP_B = 15.0          # reporters outside the S&P 500 are shown from this market value up
MAX_ROWS = 90
SOURCES = [
    {"name": "SEC EDGAR", "url": "https://www.sec.gov/edgar/search/",
     "note": "Each company's earnings release (8-K Item 2.02, exhibit 99) and call announcements: call time and "
             "webcast address."},
    {"name": "Financial Modeling Prep", "url": "https://site.financialmodelingprep.com/",
     "note": "Earnings calendar: report day, before the open or after the close."},
    {"name": "The Motley Fool", "url": "https://www.fool.com/earnings-call-transcripts/",
     "note": "Written call transcripts, linked once posted."},
]


def s3():
    import boto3
    return boto3.client("s3")


def fmp_key():
    from managed_secret import managed_secret
    return managed_secret(("FMP_KEY", "FMP_API_KEY"), ("/justhodl/fmp/api-key",))


def get_json(client, key):
    try:
        raw = client.get_object(Bucket=BUCKET, Key=key)["Body"].read()
    except Exception:  # noqa: BLE001
        return None
    if raw[:2] == b"\x1f\x8b":
        raw = gzip.decompress(raw)
    try:
        return json.loads(raw)
    except Exception:  # noqa: BLE001
        return None


def put_json(client, key, obj, max_age=300):
    body = json.dumps(obj, separators=(",", ":"), allow_nan=False).encode()
    client.put_object(Bucket=BUCKET, Key=key, Body=body, ContentType="application/json",
                      CacheControl="max-age=%d" % max_age)


class Sec:
    """Polite SEC client: a declared User-Agent and at most ~6 requests a second across threads."""

    def __init__(self):
        self.lock = threading.Lock()
        self.last = 0.0
        self.calls = 0
        self.errors = 0

    def get(self, url, cap=1_500_000, as_json=False):
        with self.lock:
            wait = self.last + 0.17 - time.time()
            if wait > 0:
                time.sleep(wait)
            self.last = time.time()
            self.calls += 1
        for k in range(3):
            try:
                req = urllib.request.Request(url, headers={"User-Agent": SEC_UA, "Accept-Encoding": "gzip"})
                with urllib.request.urlopen(req, timeout=30) as r:
                    raw = r.read(cap + 1)
                    if r.headers.get("Content-Encoding") == "gzip":
                        raw = gzip.decompress(raw)
                if as_json:
                    return json.loads(raw)
                return raw[:cap].decode("utf-8", "replace")
            except urllib.error.HTTPError as e:
                if e.code in (403, 404):
                    break
                time.sleep(1.5 * (k + 1))
            except Exception:  # noqa: BLE001
                time.sleep(1.5 * (k + 1))
        self.errors += 1
        return None


def web_get(url, cap=4_000_000):
    try:
        req = urllib.request.Request(url, headers={"User-Agent": WEB_UA, "Accept-Encoding": "identity"})
        with urllib.request.urlopen(req, timeout=25) as r:
            return r.read(cap).decode("utf-8", "replace")
    except Exception:  # noqa: BLE001
        return None


def fmp_calendar(key, a: date, b: date, depth=0):
    url = "https://financialmodelingprep.com/stable/earnings-calendar?%s" % urllib.parse.urlencode(
        {"from": a.isoformat(), "to": b.isoformat(), "apikey": key})
    rows = None
    for k in range(3):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "JustHodl-EarningsCalls/1.0"})
            with urllib.request.urlopen(req, timeout=60) as r:
                rows = json.loads(r.read())
            break
        except Exception:  # noqa: BLE001
            time.sleep(2 * (k + 1))
    rows = rows if isinstance(rows, list) else []
    if len(rows) >= 3900 and a < b and depth < 4:          # FMP caps one answer at 4,000 rows
        mid = a + (b - a) // 2
        return fmp_calendar(key, a, mid, depth + 1) + fmp_calendar(key, mid + timedelta(days=1), b, depth + 1)
    return rows


def pick_exhibits(index_json, primary):
    items = ((index_json or {}).get("directory") or {}).get("item") or []
    htm = [i for i in items if str(i.get("name", "")).lower().endswith((".htm", ".html", ".txt"))
           and "index" not in str(i.get("name", "")).lower() and i.get("name") != primary
           and not str(i.get("name", "")).lower().endswith("-index.htm")]
    good = [i for i in htm if re.search(r"ex[-_]?99|exhibit[-_]?99|99[-_.]?1|ex991|ex-99|press|pr\d|earnings|release",
                                        str(i.get("name", "")).lower())]
    rest = [i for i in htm if i not in good and not str(i.get("name", "")).lower().endswith(".txt")]

    def size(i):
        try:
            return int(i.get("size") or 0)
        except ValueError:
            return 0
    good.sort(key=lambda i: (not ("99" in str(i.get("name", "")) and "1" in str(i.get("name", ""))), -size(i)))
    rest.sort(key=lambda i: -size(i))
    out = [i["name"] for i in good][:2] + [i["name"] for i in rest][:1]
    if primary:
        out.append(primary)
    return out[:3]


def read_filing(sec, cik, f):
    """f = {"acc","primary","filed_utc"} -> (read_release dict or None, document url or None)."""
    acc = f["acc"].replace("-", "")
    base = "https://www.sec.gov/Archives/edgar/data/%d/%s/" % (cik, acc)
    idx = sec.get(base + "index.json", as_json=True)
    names = pick_exhibits(idx, f.get("primary")) if idx else [f.get("primary")]
    for n in [x for x in names if x]:
        raw = sec.get(base + n)
        if not raw:
            continue
        got = B.read_release(raw, f.get("filed_utc"))
        if got and (got.get("hh") is not None or got.get("url")):
            return got, base + n
    return None, None


def company_calls(sec, cik, report_dates):
    """Newest earnings release + newer call announcements for one company."""
    sub = sec.get("https://data.sec.gov/submissions/CIK%010d.json" % cik, as_json=True)
    if not sub:
        return None
    rec = (sub.get("filings") or {}).get("recent") or {}
    forms = rec.get("form") or []
    out = {"latest": None, "latest_filed": None, "latest_url": None, "announce": None, "announce_url": None}
    first_report = min(report_dates) if report_dates else None
    announces = []
    for i, form in enumerate(forms):
        if form not in ("8-K", "8-K/A"):
            continue
        items = str((rec.get("items") or [""] * len(forms))[i] or "")
        try:
            filed = datetime.strptime(str(rec["acceptanceDateTime"][i])[:19], "%Y-%m-%dT%H:%M:%S").replace(
                tzinfo=timezone.utc)
        except Exception:  # noqa: BLE001
            continue
        f = {"acc": rec["accessionNumber"][i], "primary": rec["primaryDocument"][i], "filed_utc": filed}
        if "2.02" in items:
            got, url = read_filing(sec, cik, f)
            if got:
                out.update(latest=got, latest_filed=filed, latest_url=url)
                break
            continue          # an older release may still name the call
        if ("7.01" in items or "8.01" in items) and first_report and len(announces) < 2:
            if (date.fromisoformat(first_report) - filed.date()).days <= 45:
                announces.append(f)
    for f in announces:
        if out["latest_filed"] and f["filed_utc"] < out["latest_filed"]:
            continue
        got, url = read_filing(sec, cik, f)
        if got and got.get("date") and got.get("hh") is not None:
            out.update(announce=got, announce_url=url)
            break
    return out


def lambda_handler(event=None, context=None):
    t0 = time.time()
    client = s3()
    now = datetime.now(timezone.utc)
    today = now.date()
    key = fmp_key()
    cal = fmp_calendar(key, today - timedelta(days=BACK_D), today + timedelta(days=AHEAD_D))
    mm = get_json(client, "data/market-map.json") or {}
    spx = {str(t.get("t")).upper(): (t.get("mc") or 0) / 1e9 for t in (mm.get("tiles") or []) if t.get("t")}
    desk = get_json(client, "data/earnings.json") or {}
    meta = {str(r.get("t")).upper(): r for r in (desk.get("upcoming") or []) if r.get("t")}
    prev = get_json(client, DOC) or {}
    prev_rows = {(r.get("t"), r.get("date")): r for r in (prev.get("calls") or [])}

    rows, seen = [], set()
    for r in cal:
        t = str(r.get("symbol") or "").upper()
        d = str(r.get("date") or "")[:10]
        if not t or "." in t or len(t) > 6 or not d or (t, d) in seen:
            continue
        m = meta.get(t) or {}
        mc = m.get("mcap_b") or spx.get(t) or 0
        sp = t in spx or bool(m.get("sp500"))
        if not sp and mc < MIN_MCAP_B:
            continue
        seen.add((t, d))
        tm = str(r.get("time") or m.get("time") or "").lower()
        rows.append({"t": t, "date": d, "session": tm if tm in ("bmo", "amc") else None, "sp500": sp,
                     "mcap_b": round(mc, 1) if mc else None, "name": m.get("name"), "sector": m.get("sector"),
                     "eps_e": r.get("epsEstimated"), "eps_a": r.get("epsActual"),
                     "confirmed": r.get("confirmed")})
    rows = B.order_rows(rows)[:MAX_ROWS]

    sec = Sec()
    ciks = sec.get("https://www.sec.gov/files/company_tickers.json", as_json=True) or {}
    cikmap = {}
    for v in ciks.values() if isinstance(ciks, dict) else []:
        tk = str(v.get("ticker") or "").upper().replace(".", "-")
        if tk and tk not in cikmap:
            cikmap[tk] = (int(v.get("cik_str") or 0), v.get("title"))
    by_t = {}
    for r in rows:
        by_t.setdefault(r["t"], []).append(r["date"])

    def one(t):
        c = cikmap.get(t) or cikmap.get(t.replace("-", ""))
        if not c or not c[0]:
            return t, None
        try:
            return t, company_calls(sec, c[0], by_t[t])
        except Exception as e:  # noqa: BLE001
            print("sec %s %s" % (t, type(e).__name__))
            return t, None
    with ThreadPoolExecutor(4) as ex:
        found = dict(ex.map(one, list(by_t)))

    fool = {}
    months = {today.strftime("%Y/%m"), (today - timedelta(days=BACK_D + 4)).strftime("%Y/%m")}
    for ym in sorted(months):
        xml = web_get("https://www.fool.com/sitemap/%s" % ym)
        for k, v in B.fool_index(xml or "").items():
            fool.setdefault(k, []).extend(v)

    out, counts = [], {"release": 0, "announced": 0, "last_quarter": 0, "page_only": 0, "unknown": 0}
    for r in rows:
        f = found.get(r["t"])
        if f:
            plan = B.plan_call(r["date"], r["session"], f.get("latest"), f.get("latest_filed"), f.get("announce"))
            src = f.get("announce_url") if plan["basis"] == "announced" else f.get("latest_url")
            plan["sec_url"] = None if plan.get("stale") else src
        else:
            old = prev_rows.get((r["t"], r["date"])) or {}
            plan = {k: old.get(k) for k in ("start_utc", "basis", "webcast_url", "quote", "zone", "sec_url")}
            plan["basis"] = plan.get("basis") or "unknown"
            plan["kept"] = bool(old)
        if not r.get("name"):
            ttl = (cikmap.get(r["t"]) or (0, None))[1]
            r["name"] = ttl.title() if isinstance(ttl, str) else None
        row = dict(r)
        row.update({k: plan.get(k) for k in ("start_utc", "basis", "webcast_url", "zone", "sec_url")})
        row["quote"] = (plan.get("quote") or "")[:240] or None
        row["status"] = B.status_at(row["start_utc"], now)
        cd = (row["start_utc"] or "")[:10] or row["date"]
        row["transcript_url"] = B.transcript_for(row["t"], cd, fool) if cd <= today.isoformat() else None
        counts[row["basis"]] = counts.get(row["basis"], 0) + 1
        out.append(row)

    doc = {
        "engine": ENGINE, "version": VERSION,
        "generated_at": now.isoformat().replace("+00:00", "Z"),
        "window": {"from": (today - timedelta(days=BACK_D)).isoformat(),
                   "to": (today + timedelta(days=AHEAD_D)).isoformat()},
        "live_minutes": B.LIVE_MIN,
        "basis_help": {
            "release": "Time and webcast from this quarter's earnings release at the SEC.",
            "announced": "Time from the company's call announcement at the SEC.",
            "last_quarter": "Expected: last quarter's call time on this quarter's report day, and last quarter's "
                            "webcast page.",
            "page_only": "Time not known yet; the webcast page is from last quarter's release.",
            "unknown": "No call details found at the SEC yet.",
        },
        "counts": counts, "n": len(out),
        "sec": {"requests": sec.calls, "failed": sec.errors},
        "transcripts_indexed": sum(len(v) for v in fool.values()),
        "sources": SOURCES,
        "calls": out,
        "seconds": round(time.time() - t0, 1),
    }
    put_json(client, DOC, doc)
    summary = {"ok": True, "n": len(out), "counts": counts, "sec": doc["sec"], "seconds": doc["seconds"],
               "calendar_rows": len(cal)}
    print(json.dumps(summary))
    return summary
