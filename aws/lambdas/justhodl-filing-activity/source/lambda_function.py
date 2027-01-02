"""justhodl-filing-activity: what companies file with the SEC, month by month since 1994, from the full filing index.

Khalid 2026-12-14: "there is a lot of the data that my system getting isnt used properly where it needs to. It isnt
even extracted." justhodl-edgar-full-index banks the SEC's full filing index (every filing since 1993: company, form,
date) under data/warm/edgar-filings/; only plumbing engines read it. Counted by kind of filing, it is a long record
of corporate behaviour: company events (8-K), late annual and quarterly reports (NT 10-K / NT 10-Q, a distress sign),
planned insider sales (Form 144), IPO registrations and pricings, share sales off shelves, merger and tender filings,
going-private deals, activist and passive stakes, proxy fights, deregistrations and delistings, spinoffs, private
raises (Form D). Each month's count goes back to 1994, with the year change on a 3-month total.

The newest 90 days of the filings that matter for single names (late filers, deregistrations, delistings, IPO
registrations, going private, tender offers, proxy fights, spinoffs) are listed with tickers, S&P 500 first.

Each quarter's index is read once and its counts cached under data/filing-activity/_c/; a quarter is read again only
when its source file changes. Outputs data/filing-activity.json. Real counts only.
"""
import gzip
import io
import json
import os
import time
from collections import defaultdict
from datetime import datetime, timedelta, timezone

ENGINE = "justhodl-filing-activity"
VERSION = "1.0.0"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
IDX_PREFIX = "data/warm/edgar-filings/full-index/"
JSON_PREFIX = "data/warm/edgar-filings/"
CACHE = "data/filing-activity/_c/%s.json.gz"
STATE = "data/filing-activity/_state.json"
OUT = "data/filing-activity.json"
TICKERS = "data/sec-cik-ticker-map.json"
SP500 = "data/sp500.json"
FIRST_YEAR = 1994
WATCH_DAYS = 92
SOURCE_LINK = "https://www.sec.gov/Archives/edgar/full-index/"

# key, name, forms (exact form types, originals only unless listed), what it tells
GROUPS = [
    ("events", "Company events (8-K)", ["8-K"], "Material events a company must report within four business days: deals, results, officer changes, defaults."),
    ("annual", "Annual reports (10-K)", ["10-K", "10-K405", "10-KSB", "10-KT"], "Yearly reports by US companies."),
    ("quarterly", "Quarterly reports (10-Q)", ["10-Q", "10-QSB"], "Quarterly reports by US companies."),
    ("late_annual", "Late annual report notices", ["NT 10-K"], "A company telling the SEC its annual report will be late: often trouble with the books, auditors or lenders."),
    ("late_quarterly", "Late quarterly report notices", ["NT 10-Q"], "A company telling the SEC its quarterly report will be late."),
    ("planned_sales", "Planned insider sales (Form 144)", ["144"], "Officers and large holders giving notice they plan to sell restricted or control shares."),
    ("insider", "Insider trades (Form 4)", ["4"], "Officers, directors and 10% owners reporting a trade."),
    ("ipo_reg", "IPO registrations", ["S-1", "F-1", "SB-2"], "First registrations to sell shares to the public (US and foreign companies)."),
    ("ipo_priced", "IPOs and offerings priced (424B4)", ["424B4"], "Final prospectus filed when a registered offering is priced, most often an IPO."),
    ("shelf", "Shelf registrations", ["S-3", "S-3ASR", "F-3", "F-3ASR"], "Registering shares or bonds to sell later off a shelf."),
    ("takedowns", "Shelf sales (424B5)", ["424B5"], "Shares and bonds actually sold off a shelf: follow-on offerings and at-the-market programs."),
    ("mergers", "Merger filings", ["425", "S-4", "F-4", "DEFM14A", "PREM14A"], "Deal communications, share-swap registrations and merger proxies."),
    ("tenders", "Tender offers", ["SC TO-T", "SC TO-I", "SC 14D9"], "Offers to buy shares straight from holders, by a buyer or the company itself, and the target's reply."),
    ("going_private", "Going-private deals", ["SC 13E3"], "Insiders or controlling holders buying out the public."),
    ("activist", "Activist stakes (13D)", ["SC 13D", "SCHEDULE 13D"], "A holder above 5% who may push for change."),
    ("passive", "Passive stakes (13G)", ["SC 13G", "SCHEDULE 13G"], "A holder above 5% with no plan to push for change."),
    ("proxy_fights", "Proxy fight filings", ["DFAN14A", "PREC14A", "DEFC14A"], "Material filed by holders campaigning against management."),
    ("dereg", "Deregistrations", ["15-12B", "15-12G", "15-15D", "15F-12B", "15F-12G", "15F-15D"], "Companies ending SEC reporting: going dark, bought out or gone."),
    ("delist", "Exchange delistings (25-NSE)", ["25-NSE", "25"], "An exchange or the company removing a security from listing."),
    ("spinoffs", "Spinoff registrations (Form 10)", ["10-12B", "10-12G"], "New companies registering shares, most often spinoffs."),
    ("private_raises", "Private raises (Form D)", ["D"], "Companies and funds selling securities privately."),
    ("reg_a", "Small public raises (Reg A)", ["1-A"], "Offerings of up to $75 million under Regulation A."),
    ("foreign", "Foreign company reports (6-K, 20-F)", ["6-K", "20-F", "40-F"], "Reports by companies listed in the US but based abroad."),
    ("holdings_13f", "13F holdings reports", ["13F-HR"], "Managers over $100 million reporting their US stock holdings."),
]
FORM_GROUP = {f: g[0] for g in GROUPS for f in g[2]}
GROUP_KEYS = [g[0] for g in GROUPS]
WATCH = ["late_annual", "late_quarterly", "dereg", "delist", "ipo_reg", "ipo_priced", "going_private", "tenders", "proxy_fights", "spinoffs", "activist"]


# ─────────────────────────────── parsing ───────────────────────────────
def count_rows(rows):
    """rows: iterable of (cik, company, form, date). -> monthly counts by group, 8-K filers, all filings, watch rows."""
    monthly = defaultdict(lambda: defaultdict(int))
    filers8k = defaultdict(set)
    allf = defaultdict(int)
    watch = []
    seen = set()
    for cik, company, form, d in rows:
        if not d or len(d) < 7:
            continue
        m = d[:7]
        allf[m] += 1
        g = FORM_GROUP.get(form)
        if not g:
            continue
        monthly[m][g] += 1
        if g == "events":
            filers8k[m].add(cik)
        if g in WATCH:
            k = (cik, form, d)
            if k not in seen:
                seen.add(k)
                watch.append([d, cik.lstrip("0"), company.strip(), form, g])
    return {"monthly": {m: dict(v) for m, v in monthly.items()}, "filers_8k": {m: len(v) for m, v in filers8k.items()},
            "all": dict(allf), "watch": watch}


def idx_rows(raw):
    text = gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw
    started = False
    for line in io.TextIOWrapper(io.BytesIO(text), encoding="latin-1"):
        if not started:
            if line.startswith("-----"):
                started = True
            continue
        p = line.rstrip("\n").split("|")
        if len(p) >= 4:
            yield p[0], p[1], p[2].strip(), p[3].strip()


def json_rows(raw):
    doc = json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
    for f in doc.get("filings") or []:
        yield str(f.get("cik") or ""), f.get("company") or "", (f.get("form") or "").strip(), (f.get("date") or "").strip()


# ─────────────────────────────── build ───────────────────────────────
def yoy(a, b):
    return round(100.0 * (a - b) / b, 1) if b else None


def sp500_members(doc):
    mem = (doc or {}).get("members") or []
    if isinstance(mem, dict):
        return {str(t).upper().replace("/", ".").replace("-", ".") for t in mem if t}
    out = set()
    for m in mem:
        t = (m.get("ticker") or m.get("symbol")) if isinstance(m, dict) else (m[0] if isinstance(m, list) and m else m)
        if isinstance(t, str) and t:
            out.add(t.upper().replace("/", ".").replace("-", "."))
    return out


def build(parts, now, tickers, sp500):
    monthly = defaultdict(lambda: defaultdict(int))
    filers = defaultdict(int)
    allf = defaultdict(int)
    watch = []
    cut = (now.date() - timedelta(days=WATCH_DAYS)).isoformat()
    for p in parts:
        for m, v in (p.get("monthly") or {}).items():
            for g, n in v.items():
                monthly[m][g] += n
        for m, n in (p.get("filers_8k") or {}).items():
            filers[m] += n
        for m, n in (p.get("all") or {}).items():
            allf[m] += n
        watch.extend(w for w in (p.get("watch") or []) if w[0] >= cut)
    this_month = now.strftime("%Y-%m")
    months = sorted(m for m in allf if "%d-01" % FIRST_YEAR <= m + "-01" and m <= this_month)
    cols = ["month", "all_filings", "filers_8k", "late_per_100_reports"] + GROUP_KEYS
    rows = []
    for i, m in enumerate(months):
        v = monthly[m]
        win = months[max(0, i - 11):i + 1]            # late notices are seasonal, so the ratio runs over 12 months
        rep = sum(monthly[w].get("annual", 0) + monthly[w].get("quarterly", 0) for w in win)
        late = sum(monthly[w].get("late_annual", 0) + monthly[w].get("late_quarterly", 0) for w in win)
        rows.append([m, allf[m], filers[m], round(100.0 * late / rep, 2) if rep and len(win) == 12 else None] + [v.get(g, 0) for g in GROUP_KEYS])
    # the year change compares the latest three complete months with the same three a year before
    full = {r[0]: r for r in rows if r[0] < this_month}
    yc = {}

    def back(m, n):
        y, mo = int(m[:4]), int(m[5:7]) - n
        while mo <= 0:
            y, mo = y - 1, mo + 12
        return "%04d-%02d" % (y, mo)
    if full:
        last = max(full)
        cur = [back(last, i) for i in range(3)]
        prev = [back(last, 12 + i) for i in range(3)]
        if any(m in full for m in prev):
            for i, c in enumerate(cols[1:], start=1):
                if c == "late_per_100_reports":
                    continue
                a = sum((full[m][i] or 0) for m in cur if m in full)
                b = sum((full[m][i] or 0) for m in prev if m in full)
                yc[c] = {"last_3m": a, "year_before_3m": b, "change_pct": yoy(a, b)}
            yc["through"] = last
    # watch lists with tickers, S&P 500 names first, newest first
    tmap = (tickers or {}).get("map") or {}
    lists = {}
    for g in WATCH:
        rs = []
        for d, cik, company, form, gg in watch:
            if gg != g:
                continue
            t = tmap.get(cik)
            rs.append([d, company, t, cik, form, bool(t and t.upper().replace("-", ".") in sp500)])
        rs.sort(key=lambda r: r[0], reverse=True)
        rs.sort(key=lambda r: (not r[5], r[2] is None))
        lists[g] = rs[:300]
    counts_90 = {g: len([w for w in watch if w[4] == g]) for g in WATCH}
    return {"columns": cols, "monthly": rows, "year_change": yc, "watch_columns": ["date", "company", "ticker", "cik", "form", "sp500"],
            "watch": lists, "watch_counts_92d": counts_90, "first_month": rows[0][0] if rows else None, "last_month": rows[-1][0] if rows else None,
            "partial_month": this_month if rows and rows[-1][0] == this_month else None}


def reading(doc):
    yc = doc.get("year_change") or {}
    bits = []
    for k, name in (("events", "company event filings (8-K)"), ("late_annual", "late annual report notices"), ("ipo_reg", "IPO registrations"),
                    ("planned_sales", "planned insider sales"), ("dereg", "deregistrations")):
        c = (yc.get(k) or {}).get("change_pct")
        if c is not None:
            bits.append("%s %+.0f%%" % (name, c))
    if not bits:
        return ""
    return "Over the three months through %s against a year before: %s." % (yc.get("through"), ", ".join(bits))


# ─────────────────────────────── S3 ───────────────────────────────
def _s3():
    import boto3
    return boto3.client("s3")


def get_json(s3, key):
    try:
        raw = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
        return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
    except Exception:  # noqa: BLE001
        return None


def put_json(s3, key, doc, gz=False, cache="max-age=600"):
    body = json.dumps(doc, separators=(",", ":"), default=str).encode("utf-8")
    kw = {"ContentType": "application/json", "CacheControl": cache}
    if gz:
        body = gzip.compress(body, 6)
        kw["ContentEncoding"] = "gzip"
    s3.put_object(Bucket=BUCKET, Key=key, Body=body, **kw)
    return len(body)


def list_keys(s3, prefix):
    out, tok = [], None
    while True:
        kw = {"Bucket": BUCKET, "Prefix": prefix}
        if tok:
            kw["ContinuationToken"] = tok
        res = s3.list_objects_v2(**kw)
        out.extend(res.get("Contents") or [])
        if not res.get("IsTruncated"):
            return out
        tok = res.get("NextContinuationToken")


def sources(s3):
    """quarter 'YYYY-QN' -> the newest source object for it (the nightly current-quarter JSON or the full-index file)."""
    best = {}
    for o in list_keys(s3, IDX_PREFIX):
        name = o["Key"][len(IDX_PREFIX):]
        if not name.endswith(".master.idx.gz"):
            continue
        q = name.replace(".master.idx.gz", "").replace("QTR", "Q")
        best[q] = {"key": o["Key"], "kind": "idx", "etag": o.get("ETag", "").strip('"'), "modified": o["LastModified"].isoformat()}
    for o in list_keys(s3, JSON_PREFIX):
        k = o["Key"][len(JSON_PREFIX):]
        p = k.split("/")
        if len(p) != 2 or not p[0].isdigit() or not p[1].startswith("QTR") or not p[1].endswith(".json.gz"):
            continue
        q = "%s-Q%s" % (p[0], p[1][3])
        rec = {"key": o["Key"], "kind": "json", "etag": o.get("ETag", "").strip('"'), "modified": o["LastModified"].isoformat()}
        if q not in best or rec["modified"] > best[q]["modified"]:
            best[q] = rec
    return {q: v for q, v in best.items() if int(q[:4]) >= FIRST_YEAR}


def lambda_handler(event=None, context=None):
    t0 = time.time()
    event = event or {}
    budget = float(event.get("budget_s") or 780)
    if context is not None and hasattr(context, "get_remaining_time_in_millis"):
        budget = min(budget, context.get_remaining_time_in_millis() / 1000.0 - 90)
    now = datetime.now(timezone.utc)
    s3 = _s3()
    state = get_json(s3, STATE) or {}
    seen = state.get("quarters") or {}
    src = sources(s3)
    read_now, failed = [], []
    for q in sorted(src, reverse=True):          # newest first, so the recent quarters land on the first run
        rec = src[q]
        if (seen.get(q) or {}).get("etag") == rec["etag"]:
            continue
        if time.time() - t0 > budget * 0.65:
            break
        try:
            raw = s3.get_object(Bucket=BUCKET, Key=rec["key"])["Body"].read()
            part = count_rows(idx_rows(raw) if rec["kind"] == "idx" else json_rows(raw))
            del raw
            put_json(s3, CACHE % q, part, gz=True)
            seen[q] = {"etag": rec["etag"], "kind": rec["kind"], "key": rec["key"], "filings": sum(part["all"].values()), "read_at": now.isoformat(timespec="seconds")}
            read_now.append(q)
        except Exception as e:  # noqa: BLE001
            failed.append([q, str(e)[:160]])
    state.update({"engine": ENGINE, "version": VERSION, "quarters": seen, "reading_at": now.isoformat(timespec="seconds")})
    put_json(s3, STATE, state, cache="no-cache")

    parts = []
    for q in sorted(seen):
        if q in src:
            p = get_json(s3, CACHE % q)
            if p:
                parts.append(p)
    doc = build(parts, now, get_json(s3, TICKERS), sp500_members(get_json(s3, SP500)))
    doc.update({"engine": ENGINE, "version": VERSION, "generated_at": now.isoformat(timespec="seconds"),
                "groups": [{"key": g[0], "name": g[1], "forms": g[2], "about": g[3]} for g in GROUPS],
                "coverage": {"quarters_listed": len(src), "quarters_read": len([q for q in seen if q in src]), "read_this_run": read_now, "failed": failed,
                             "sources": {q: seen[q]["kind"] for q in sorted(seen)[-6:]}},
                "source": {"name": "SEC EDGAR full index", "url": SOURCE_LINK, "banked_by": "justhodl-edgar-full-index"},
                "method": ["Each filing counts once in the month it was filed, by its exact form type; amendments (/A) are left out.",
                           "Year change: the latest three complete months against the same three months a year before.",
                           "Late notices per 100 reports: NT 10-K plus NT 10-Q filings for every 100 10-K and 10-Q filings over the last 12 months.",
                           "Tickers come from the SEC's company ticker list; a company without a listed ticker shows none."],
                "limitations": ["Counts are filings, not companies: a company can file several in a month.",
                                "The current month is partial; the newest quarter comes from the nightly index snapshot."]})
    doc["reading"] = reading(doc)
    size = put_json(s3, OUT, doc)
    state["updated_at"] = now.isoformat(timespec="seconds")
    put_json(s3, STATE, state, cache="no-cache")
    return {"ok": True, "read_now": len(read_now), "failed": failed, "months": len(doc["monthly"]), "bytes": size, "elapsed_s": round(time.time() - t0, 1)}
