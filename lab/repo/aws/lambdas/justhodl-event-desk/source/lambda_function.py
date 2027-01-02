"""justhodl-event-desk - event-driven desk: merger arbitrage with the market's implied deal odds, S&P 500 addition
candidates, spin-offs and activist stakes, with history since 1996.

Khalid, 2026-12-17 05:06 UTC: "I like these build all of them" (item 8 of the list: "Event-driven desk: merger
arbitrage spreads with implied deal-completion odds from SEC merger filings such as DEFM14A, S-4, SC TO, 8-K and
target/acquirer prices; likely S&P 500 and other index addition candidates; spin-offs (Form 10); activist stakes (13D)").

Deals: every company that filed a merger proxy (DEFM14A / PREM14A / DEFM14C / PREM14C), a tender response (SC 14D9),
a going-private statement (SC 13E3) or was the subject of a third-party tender offer (SC TO-T) in the last 15 months,
from the banked EDGAR index (data/warm/edgar-filings/), plus the S-4 deals the merger-arb engine already lists. Terms
(cash per share, exchange ratio, acquirer, expected close, unaffected date) are read from the deal's own filing on
sec.gov, newest first, and cached privately by accession under event-desk-bank/v1/. Prices from FMP. A deal without a
quote today (closed or delisted) drops off.

Writes data/event-desk.json, data/event-desk/history.json (one line a day: deals, median spread, median odds) and
data/event-desk/_state.json. Starts nothing and logs no signal.
"""
from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
import gzip
import io
import json
import os
import re
import statistics
import threading
import time
import urllib.parse
import urllib.request

import ed_build as B
try:  # no stock or fund goes out as a buy while Copp says no (Khalid, 2027-01-02; aws/shared/copp_gate_docs.py)
    import copp_gate_docs
    copp_gate_docs.install()
except ImportError:
    pass
import fmp_guard; fmp_guard.install()                   # every FMP request of this engine: one refusal is enough, the last good documents stay (aws/shared/fmp_guard.py)

ENGINE = "justhodl-event-desk"
VERSION = "1.0.3"
PARSE_V = 2          # bump when ed_build.parse_terms changes so cached filings are read again
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
DOC = "data/event-desk.json"
HIST = "data/event-desk/history.json"
STATE = "data/event-desk/_state.json"
TERMS = "event-desk-bank/v1/terms.json.gz"
ADDS = "event-desk-bank/v1/add-effect.json.gz"
PX = "event-desk-bank/v1/px/%s.json.gz"
IDX_PREFIX = "data/warm/edgar-filings/full-index/"
JSON_PREFIX = "data/warm/edgar-filings/"
FMP = "https://financialmodelingprep.com/stable/"
SEC = "https://www.sec.gov/"
TARGET_FORMS = {"DEFM14A", "PREM14A", "DEFM14C", "PREM14C", "SC 14D9", "SC 14D9/A", "SC 13E3", "SC 13E3/A",
                "SC TO-T", "SC TO-T/A"}
EVENT_FORMS = TARGET_FORMS | {"425", "SC TO-C", "SC14D9C", "S-4", "S-4/A", "F-4", "F-4/A", "PREM14A/A", "DEFM14A/A"}
TERMS_ORDER = ["SC TO-T/A", "SC TO-T", "DEFM14A", "DEFM14C", "SC 14D9", "SC 13E3", "PREM14A", "PREM14C", "S-4"]
MAX_READ = 1_600_000
SOURCE = [
    {"name": "SEC EDGAR", "url": "https://www.sec.gov/edgar/search/", "note": "Deal filings and their terms: merger proxies, tender offers, going-private statements, S-4 registrations; company tickers."},
    {"name": "Financial Modeling Prep", "url": "https://site.financialmodelingprep.com/developer/docs", "note": "Quotes and daily prices; S&P 500 change history since 1957."},
    {"name": "JustHodl engines", "url": "https://justhodl.ai/", "note": "filing-activity (deal and activist filing counts since 1994), index-recon, index-inclusion, spinoff-desk, activist-13d, merger-arb."},
]
METHOD = [
    "Offer value = cash per share + exchange ratio x the acquirer's price today. Spread = offer value / target price - 1. Annualised to the expected close.",
    "Implied odds (an estimate) = (target price - downside) / (offer value - downside). Downside = the target's unaffected close moved by the S&P 500 since then.",
    "Unaffected close: the date the deal filing names as the last trading day before the announcement. When the filing names none, the close before the largest one-day move in the 15 sessions before the first deal filing (marked estimate).",
    "Expected close: what the filing says (a quarter, a half, a month or a tender expiry). When it says nothing readable: tender offers 35 days after the first filing, mergers 200 days (marked estimate).",
    "S&P 500 additions: FMP's change history; the run-in is the stock's move against SPY over the 5 sessions before the effective date, the after-effect the 20 sessions from it.",
]
LIMITS = [
    "Terms are read by machine from the filing text. Collars, CVRs, election caps and later bumps can be missed; every row links its filing.",
    "Implied odds are a model estimate. They read low when the market expects a break, and above 100% (capped) when it expects a higher bid.",
    "Change history uses today's tickers; a reused ticker can point to a different company in old years.",
]

_lock = threading.Lock()
_last = [0.0]


def s3():
    import boto3
    return boto3.client("s3", region_name="us-east-1")


def fmp_key():
    from managed_secret import managed_secret
    return managed_secret(("FMP_KEY", "FMP_API_KEY"), ("/justhodl/fmp/api-key",))


def ua():
    try:
        from edgar import USER_AGENT
        return USER_AGENT
    except Exception:  # noqa: BLE001
        return "JustHodl Research"


def http(url, headers=None, timeout=40, tries=3, limit=None):
    last = None
    for i in range(tries):
        try:
            req = urllib.request.Request(url, headers=headers or {"User-Agent": "JustHodl/1.0"})
            with urllib.request.urlopen(req, timeout=timeout) as r:
                raw = r.read(limit) if limit else r.read()
                if r.headers.get("Content-Encoding") == "gzip" and not limit:
                    raw = gzip.decompress(raw)
                return raw
        except urllib.error.HTTPError as e:
            last = e
            if e.code in (403, 404):
                raise
            time.sleep(1.5 * (i + 1))
        except Exception as e:  # noqa: BLE001
            last = e
            time.sleep(1.5 * (i + 1))
    raise last


def http_json(url, **kw):
    return json.loads(http(url, **kw).decode("utf-8", "replace"))


def sec_get(path, limit=None):
    """SEC asks for at most 10 requests a second; this keeps well under it."""
    with _lock:
        wait = 0.15 - (time.time() - _last[0])
        if wait > 0:
            time.sleep(wait)
        _last[0] = time.time()
    return http(SEC + path, headers={"User-Agent": ua(), "Accept-Encoding": "identity"}, limit=limit)


def get_json(c, key, gz=False):
    try:
        raw = c.get_object(Bucket=BUCKET, Key=key)["Body"].read()
        return json.loads(gzip.decompress(raw) if gz else raw)
    except Exception:  # noqa: BLE001
        return None


def put_json(c, key, obj, gz=False, max_age=600):
    body = json.dumps(obj, separators=(",", ":"), default=str).encode()
    kw = {"Bucket": BUCKET, "Key": key, "ContentType": "application/json"}
    if gz:
        body = gzip.compress(body)
        kw["ContentEncoding"] = "gzip"
    else:
        kw["CacheControl"] = "public, max-age=%d" % max_age
    c.put_object(Body=body, **kw)
    return len(body)


def list_keys(c, prefix):
    out, tok = [], None
    while True:
        kw = {"Bucket": BUCKET, "Prefix": prefix}
        if tok:
            kw["ContinuationToken"] = tok
        res = c.list_objects_v2(**kw)
        out.extend(res.get("Contents") or [])
        if not res.get("IsTruncated"):
            return out
        tok = res.get("NextContinuationToken")


# ─────────────────────────── EDGAR deal filings ───────────────────────────
def quarter_sources(c, since):
    want = set()
    d = since
    while d <= date.today():
        want.add("%d-Q%d" % (d.year, (d.month - 1) // 3 + 1))
        d += timedelta(days=28)
    best = {}
    for o in list_keys(c, IDX_PREFIX):
        name = o["Key"][len(IDX_PREFIX):]
        if name.endswith(".master.idx.gz"):
            q = name.replace(".master.idx.gz", "").replace("QTR", "Q")
            if q in want:
                best[q] = ("idx", o["Key"], o["LastModified"])
    for q in sorted(want):
        y, n = q.split("-Q")
        k = "%s%s/QTR%s.json.gz" % (JSON_PREFIX, y, n)
        try:
            h = c.head_object(Bucket=BUCKET, Key=k)
            if q not in best or h["LastModified"] > best[q][2]:
                best[q] = ("json", k, h["LastModified"])
        except Exception:  # noqa: BLE001
            pass
    return best


def filings(c, since, notes):
    rows = []
    for q, (kind, key, _) in sorted(quarter_sources(c, since).items()):
        try:
            raw = c.get_object(Bucket=BUCKET, Key=key)["Body"].read()
            raw = gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw
            if kind == "json":
                for f in json.loads(raw).get("filings") or []:
                    form = (f.get("form") or "").strip()
                    if form in EVENT_FORMS:
                        rows.append((str(f.get("cik") or "").lstrip("0"), f.get("company") or "", form, (f.get("date") or "")[:10], f.get("path") or ""))
            else:
                started = False
                for line in io.TextIOWrapper(io.BytesIO(raw), encoding="latin-1"):
                    if not started:
                        started = line.startswith("-----")
                        continue
                    p = line.rstrip("\n").split("|")
                    if len(p) >= 5 and p[2].strip() in EVENT_FORMS:
                        rows.append((p[0].lstrip("0"), p[1], p[2].strip(), p[3].strip()[:10], p[4].strip()))
        except Exception as e:  # noqa: BLE001
            notes.append("EDGAR %s: %s" % (q, type(e).__name__))
    s = since.isoformat()
    return [r for r in rows if r[3] >= s]


def sec_tickers(notes):
    try:
        d = json.loads(sec_get("files/company_tickers.json"))
    except Exception as e:  # noqa: BLE001
        notes.append("SEC tickers: %s" % type(e).__name__)
        return {}, {}
    by_cik, titles = {}, {}
    for v in d.values():
        t = (v.get("ticker") or "").upper()
        cik = str(v.get("cik_str") or "")
        if not t or not cik:
            continue
        by_cik.setdefault(cik, (t, v.get("title") or t))       # first listed is the main class
        n = B.norm_name(v.get("title"))
        if n and (n not in titles or len(t) < len(titles[n])):
            titles[n] = t
    return by_cik, titles


def deal_candidates(rows, by_cik):
    """-> {target cik: {"filings": [(date, form, path, company)], "ambiguous": bool}}"""
    by_acc = {}
    for cik, company, form, d, path in rows:
        acc = B.accession_of(path)[1] or path
        by_acc.setdefault(acc, []).append((cik, company, form, d, path))
    fourteen = {cik for cik, _, form, _, _ in rows if form.startswith("SC 14D9")}
    deals = {}
    for acc, grp in by_acc.items():
        forms = {g[2] for g in grp}
        if not forms & TARGET_FORMS:
            # 425 / S-4 / communications: count toward the first-filing date of any listed company in it
            for g in grp:
                if g[0] in by_cik:
                    deals.setdefault(g[0], {"filings": [], "ambiguous": False, "anchor": False})["filings"].append((g[3], g[2], g[4], g[1]))
            continue
        cands = [g for g in grp if g[0] in by_cik]
        if not cands:
            continue
        if any(g[2].startswith("SC TO-T") for g in grp) and len(cands) > 1:
            pick = [g for g in cands if g[0] in fourteen] or cands
            amb = len(pick) > 1
            pick = pick[:1]
        else:
            pick, amb = cands, False
        for g in pick:
            d = deals.setdefault(g[0], {"filings": [], "ambiguous": False, "anchor": False})
            d["filings"].append((g[3], g[2], g[4], g[1]))
            d["anchor"] = True
            d["ambiguous"] = d["ambiguous"] or amb
    return {k: v for k, v in deals.items() if v["anchor"]}


def parse_doc(text):
    t = B.parse_terms(text)
    return {"terms": t if t.get("kind") else None, "unaffected": B.parse_unaffected(text), "close_text": close_snip(text)}


def close_snip(text):
    """Keep only the sentences that can carry an expected close or a tender expiry (the cache stays small)."""
    keep = []
    for m in re.finditer(r"[^.]{0,260}(?:expected to (?:close|be completed|be consummated)|will expire|Expiration Date|anticipate[sd]? (?:that )?the (?:merger|transaction))[^.]{0,200}\.", text):
        keep.append(m.group(0))
        if len(keep) >= 6:
            break
    return " ".join(keep)


def read_filing(cik, path, form, cache):
    """Parse a filing's main document; cached by accession."""
    _, acc = B.accession_of(path)
    if not acc:
        return None
    if acc in cache and not cache[acc].get("err") and cache[acc].get("pv") == PARSE_V:
        return cache[acc]
    base = "Archives/edgar/data/%s/%s/" % (int(cik), acc.replace("-", ""))
    out = {"form": form, "doc": None, "terms": None, "unaffected": None, "close_text": "", "err": None}
    try:
        items = json.loads(sec_get(base + "index.json")).get("directory", {}).get("item") or []
        name = B.pick_main_doc(items, form)
        if not name:
            out["err"] = "no main document"
        else:
            out["doc"] = SEC + base + name
            out.update(parse_doc(B.clean(sec_get(base + name, limit=MAX_READ))))
    except Exception as e:  # noqa: BLE001
        out["err"] = type(e).__name__
    out["read"] = date.today().isoformat()
    out["pv"] = PARSE_V
    cache[acc] = out
    return out


def read_url(url, form, cache):
    if url in cache and not cache[url].get("err") and cache[url].get("pv") == PARSE_V:
        return cache[url]
    out = {"form": form, "doc": url, "terms": None, "unaffected": None, "close_text": "", "err": None}
    try:
        if not url.startswith(SEC):
            raise ValueError("not sec.gov")
        out.update(parse_doc(B.clean(sec_get(url[len(SEC):], limit=MAX_READ))))
    except Exception as e:  # noqa: BLE001
        out["err"] = type(e).__name__
    out["read"] = date.today().isoformat()
    out["pv"] = PARSE_V
    cache[url] = out
    return out


def subject_of(cik, path, cache):
    """CIKs the filing's EDGAR header names as subject company (empty set when it cannot be read)."""
    _, acc = B.accession_of(path)
    if not acc:
        return set()
    k = "hdr:" + acc
    if k in cache and isinstance(cache[k], dict) and "subjects" in cache[k]:
        return set(cache[k]["subjects"])
    try:
        raw = sec_get("Archives/edgar/data/%s/%s/%s.hdr.sgml" % (int(cik), acc.replace("-", ""), acc), limit=60000)
        subj = B.subject_ciks(raw)
    except Exception:  # noqa: BLE001
        return set()
    cache[k] = {"subjects": sorted(subj), "read": date.today().isoformat()}
    return subj


# ─────────────────────────── prices ───────────────────────────
def fmp_sym(t):
    return t.replace(".", "-")


def quotes(key, syms, notes):
    out = {}
    syms = sorted({s for s in syms if s})
    for i in range(0, len(syms), 100):
        part = syms[i:i + 100]
        try:
            for r in http_json(FMP + "batch-quote?" + urllib.parse.urlencode({"symbols": ",".join(fmp_sym(s) for s in part), "apikey": key})) or []:
                if r.get("price"):
                    out[(r.get("symbol") or "").replace("-", ".")] = r
        except Exception as e:  # noqa: BLE001
            notes.append("quotes: %s" % type(e).__name__)
    return out


def light(key, sym, start, end=None):
    """Unadjusted daily closes [[date, price], ...] ascending, in windows of 15 years (FMP gives 5,000 rows a call)."""
    end = end or date.today().isoformat()
    a, out = date.fromisoformat(start), {}
    e = date.fromisoformat(end)
    while a <= e:
        b = min(e, a.replace(year=a.year + 15) - timedelta(days=1))
        try:
            rows = http_json(FMP + "historical-price-eod/light?" + urllib.parse.urlencode(
                {"symbol": fmp_sym(sym), "from": a.isoformat(), "to": b.isoformat(), "apikey": key}))
        except Exception:  # noqa: BLE001
            rows = []
        for r in rows if isinstance(rows, list) else []:
            d, p = str(r.get("date") or "")[:10], r.get("price", r.get("close"))
            if d and isinstance(p, (int, float)) and p > 0:
                out[d] = float(p)
        a = b + timedelta(days=1)
    return [[d, out[d]] for d in sorted(out)]


def adjusted(c, key, sym, start, today):
    """Dividend-adjusted closes kept in a private bank, topped up daily."""
    bank = get_json(c, PX % sym, gz=True) or {}
    rows = bank.get("rows") or []
    if rows and rows[-1][0] >= (date.fromisoformat(today) - timedelta(days=4)).isoformat() and rows[0][0] <= start[:4] + "-12-31":
        return rows
    out, a, e = {}, date.fromisoformat(start), date.fromisoformat(today)
    while a <= e:
        b = min(e, a.replace(year=a.year + 15) - timedelta(days=1))
        try:
            got = http_json(FMP + "historical-price-eod/dividend-adjusted?" + urllib.parse.urlencode(
                {"symbol": fmp_sym(sym), "from": a.isoformat(), "to": b.isoformat(), "apikey": key}))
        except Exception:  # noqa: BLE001
            got = []
        for r in got if isinstance(got, list) else []:
            d, p = str(r.get("date") or "")[:10], r.get("adjClose")
            if d and isinstance(p, (int, float)) and p > 0:
                out[d] = float(p)
        a = b + timedelta(days=1)
    rows = [[d, out[d]] for d in sorted(out)] or rows
    if out:
        put_json(c, PX % sym, {"sym": sym, "rows": rows, "updated": today}, gz=True)
    return rows


# ─────────────────────────── deals ───────────────────────────
def first_filing(fl):
    return min(f[0] for f in fl)


def default_close(fl, tender, filed_first):
    d = date.fromisoformat(filed_first) + timedelta(days=35 if tender else 200)
    return d.isoformat()


def build_deals(c, key, deals, arb, by_cik, titles, ticker_cik, sp500, today, budget_end, notes, cache):
    """-> priced deal rows and the deals that could not be read or priced (with the reason)."""
    work = []
    for cik, d in deals.items():
        t, name = by_cik[cik]
        work.append({"cik": cik, "target": t, "target_name": name, "filings": sorted(d["filings"]), "ambiguous": d["ambiguous"],
                     "hint": None, "extra_doc": None})
    known = {w["target"] for w in work}
    for r in (arb.get("all_priced") or []) + (arb.get("unverified") or []):
        t = (r.get("target") or "").upper()
        if not t:
            continue
        hint = {"acquirer": r.get("acquirer") or (r.get("acquirer_raw") if re.fullmatch(r"[A-Z.]{1,6}", r.get("acquirer_raw") or "") else None),
                "acquirer_name": r.get("acquirer_name"), "s4": r.get("s4_link"), "announced": r.get("announced")}
        if t in known:
            for w in work:
                if w["target"] == t:
                    w["hint"] = hint
        elif ticker_cik.get(t):
            work.append({"cik": ticker_cik[t], "target": t, "target_name": r.get("target_name") or t,
                         "filings": [(r.get("announced") or today, "S-4", "", r.get("acquirer_name") or "")], "ambiguous": False,
                         "hint": hint, "extra_doc": None, "hint_only": True})
    # tender / going-private filings are listed under the bidder too: keep a company only when the filing's header
    # names it as the subject company
    for w in work:
        tend = sorted([f for f in w["filings"] if f[2] and f[1] in ("SC TO-T", "SC TO-T/A", "SC 13E3", "SC 13E3/A")],
                      key=lambda f: f[0], reverse=True)
        if not tend or time.time() > budget_end:
            continue
        subj = subject_of(w["cik"], tend[0][2], cache)
        if subj and w["cik"] not in subj:
            w["buyer"] = True
    # read terms: newest filing first in TERMS_ORDER until one parses
    for w in work:
        if time.time() > budget_end or w.get("buyer"):
            w["read"] = None
            continue
        got = None
        tries = 0
        order = []                       # newest of each form; tender amendments first so a raised price wins
        for form in TERMS_ORDER:
            cand = sorted([f for f in w["filings"] if f[1] == form and f[2]], key=lambda f: f[0], reverse=True)
            order.extend(cand[:2])
        for d0, form, path, _ in order:
            if tries >= 4 or time.time() > budget_end:
                break
            tries += 1
            res = read_filing(w["cik"], path, form, cache)
            if res and res.get("terms"):
                got = dict(res, filed=d0)
                break
            if res and res.get("terms") is None and res.get("unaffected") and not w.get("unaffected_any"):
                w["unaffected_any"] = res["unaffected"]
            if res and res.get("close_text") and not w.get("close_any"):
                w["close_any"] = (res["close_text"], d0)
        if not got and w["hint"] and w["hint"].get("s4"):
            res = read_url(w["hint"]["s4"], "S-4", cache)
            if res.get("terms"):
                got = dict(res, filed=w["filings"][0][0])
        w["read"] = got
    # who is buying: names to tickers
    need = set()
    for w in work:
        tr = (w.get("read") or {}).get("terms") or {}
        aq = None
        if w["hint"] and w["hint"].get("acquirer"):
            aq = w["hint"]["acquirer"]
        if tr.get("ratio") and tr.get("acquirer_name"):
            m = B.match_ticker(tr["acquirer_name"], titles)
            if m and m != w["target"]:
                aq = m
        if aq == w["target"]:
            aq = None
        w["acquirer"] = aq
        w["acquirer_name"] = tr.get("acquirer_name") or (w["hint"] or {}).get("acquirer_name")
        need.add(w["target"])
        if aq:
            need.add(aq)
    q = quotes(key, need | {"SPY"}, notes)
    spy_q = (q.get("SPY") or {}).get("price")
    earliest = min([first_filing(w["filings"]) for w in work] or [today])
    spy = light(key, "SPY", (date.fromisoformat(earliest) - timedelta(days=500)).isoformat(), today)
    rows, skipped = [], []
    for w in work:
        tq = q.get(w["target"])
        rd = w.get("read")
        why = None
        if w.get("buyer"):
            why = "the filer is the buyer in this deal"
        elif not tq:
            why = "no quote today (closed, delisted or not traded)"
        elif not rd:
            why = "terms not read from the filing yet"
        if why and w.get("hint_only"):
            continue                     # named only by the older merger-arb list, no deal filing of its own here
        if why:
            skipped.append({"target": w["target"], "target_name": w["target_name"], "first_filed": first_filing(w["filings"]),
                            "forms": sorted({f[1] for f in w["filings"]}), "why": why,
                            "sp500": w["target"] in sp500, "mcap": (tq or {}).get("marketCap")})
            continue
        tr = rd["terms"]
        if tr.get("acquirer_name") and B.match_ticker(tr["acquirer_name"], titles) == w["target"] and not tr.get("cash"):
            skipped.append({"target": w["target"], "target_name": w["target_name"], "first_filed": first_filing(w["filings"]),
                            "forms": sorted({f[1] for f in w["filings"]}), "why": "the filer is the buyer in this deal", "sp500": w["target"] in sp500,
                            "mcap": tq.get("marketCap")})
            continue
        ff = first_filing(w["filings"])
        tender = any(f[1].startswith("SC TO-T") for f in w["filings"])
        hist = light(key, w["target"], (date.fromisoformat(ff) - timedelta(days=420)).isoformat(), today)
        ua_date = rd.get("unaffected") or w.get("unaffected_any")
        basis = "filing"
        ua = B.close_on(hist, ua_date) if ua_date else None
        if not ua:
            jd, jp = B.jump_day(hist, ff)
            ua = (jd, jp) if jd else None
            basis = "estimate"
        close, cbasis = None, None
        for txt, fd in ([(rd.get("close_text") or "", rd["filed"])] + ([w["close_any"]] if w.get("close_any") else [])):
            if txt:
                cd, cw = B.parse_close(txt, date.fromisoformat(fd))
                if cd and cd >= today:
                    close, cbasis = cd, cw
                    break
        if not close:
            close, cbasis = default_close(w["filings"], tender, ff), "estimate"
        aq_p = (q.get(w["acquirer"]) or {}).get("price") if w.get("acquirer") else None
        aq_mc = (q.get(w["acquirer"]) or {}).get("marketCap") if w.get("acquirer") else None
        if tr.get("ratio") and not tr.get("cash") and aq_mc and tq.get("marketCap") and aq_mc < 0.25 * tq["marketCap"]:
            # an all-share swap into a company a quarter its size reads as a split-off or exchange offer, not a takeover
            skipped.append({"target": w["target"], "target_name": w["target_name"], "first_filed": ff,
                            "forms": sorted({f[1] for f in w["filings"]}),
                            "why": "share exchange into a much smaller company (%s): looks like a split-off, not a takeover" % w["acquirer"],
                            "sp500": w["target"] in sp500, "mcap": tq.get("marketCap")})
            continue
        spx_then = B.close_on(spy, ua[0])[1] if ua and B.close_on(spy, ua[0]) else None
        pr = B.price_deal(tq["price"], tr.get("cash"), tr.get("ratio"), aq_p, ua[1] if ua else None, spx_then, spy_q, close, today)
        if pr.get("suspect"):
            skipped.append({"target": w["target"], "target_name": w["target_name"], "first_filed": ff,
                            "forms": sorted({f[1] for f in w["filings"]}),
                            "why": "terms read (%s) are far from today's price, so they are left out until a filing reads cleanly"
                                   % " + ".join(x for x in ("$%g cash" % tr["cash"] if tr.get("cash") else "",
                                                            "%g shares" % tr["ratio"] if tr.get("ratio") else "") if x),
                            "sp500": w["target"] in sp500, "mcap": tq.get("marketCap")})
            continue
        rows.append({
            "target": w["target"], "target_name": w["target_name"], "cik": w["cik"],
            "acquirer": w.get("acquirer"), "acquirer_name": w.get("acquirer_name"),
            "kind": tr["kind"], "cash": tr.get("cash"), "ratio": tr.get("ratio"), "cvr": tr.get("cvr"), "election": tr.get("election"),
            "price": tq["price"], "change_pct": tq.get("changePercentage"), "mcap": tq.get("marketCap"), "acquirer_price": aq_p,
            "offer_value": pr["offer_value"], "spread_pct": pr["spread_pct"], "annualized_pct": pr["annualized_pct"],
            "days_to_close": pr["days_to_close"], "expected_close": close, "close_basis": cbasis,
            "unaffected_date": ua[0] if ua else None, "unaffected_price": ua[1] if ua else None, "unaffected_basis": basis if ua else None,
            "downside": pr["downside"], "implied_odds_pct": pr["implied_odds_pct"], "premium_pct": pr["premium_pct"],
            "flags": pr["flags"] + (["more than one company named in the tender filing"] if w["ambiguous"] else []),
            "tender": tender, "first_filed": ff, "last_filed": max(f[0] for f in w["filings"]),
            "forms": sorted({f[1] for f in w["filings"]}), "terms_form": rd["form"], "terms_filed": rd["filed"],
            "doc": rd.get("doc"), "snippet": (tr.get("snippet") or "")[:320],
            "sp500": w["target"] in sp500 or (w.get("acquirer") in sp500),
            "sp500_target": w["target"] in sp500, "sp500_acquirer": w.get("acquirer") in sp500,
            "path": [[d, p] for d, p in hist if d >= (ua[0] if ua else ff)][-260:]})
    rows.sort(key=lambda r: (0 if r["sp500"] else 1, -(r["mcap"] or 0)))
    skipped.sort(key=lambda r: (0 if r["sp500"] else 1, -(r["mcap"] or 0)))
    return rows, skipped


# ─────────────────────────── index changes ───────────────────────────
def index_side(c, key, sp500, today, budget_end, notes):
    out = {}
    try:
        ch = http_json(FMP + "historical-sp500-constituent?apikey=" + key) or []
    except Exception as e:  # noqa: BLE001
        notes.append("S&P 500 changes: %s" % type(e).__name__)
        ch = []
    out["years"] = B.sp500_changes(ch)
    recent = sorted([r for r in ch if str(r.get("date") or "") >= (date.fromisoformat(today) - timedelta(days=400)).isoformat()],
                    key=lambda r: r.get("date") or "", reverse=True)
    bank = get_json(c, ADDS, gz=True) or {}
    spy = adjusted(c, key, "SPY", "1995-01-01", today)
    todo = [r for r in ch if r.get("addedTicker") and str(r.get("date") or "")[:4] >= "1996" and str(r.get("date") or "") < (date.fromisoformat(today) - timedelta(days=32)).isoformat()]
    todo.sort(key=lambda r: r.get("date") or "", reverse=True)
    done = 0
    for r in todo:
        k = "%s|%s" % (r["addedTicker"], str(r["date"])[:10])
        if k in bank:
            continue
        if done >= 300 or time.time() > budget_end:
            break
        done += 1
        d = date.fromisoformat(str(r["date"])[:10])
        rows = light(key, r["addedTicker"], (d - timedelta(days=30)).isoformat(), (d + timedelta(days=45)).isoformat())
        eff = B.addition_effect(rows, spy, d.isoformat()) if rows else None
        bank[k] = eff or {"miss": 1}
    if done:
        put_json(c, ADDS, bank, gz=True)
    per = {}
    for r in todo:
        k = "%s|%s" % (r["addedTicker"], str(r["date"])[:10])
        e = bank.get(k)
        if e and "run_in_pct" in e:
            per.setdefault(k.split("|")[1][:4], []).append(e)
    eff_years = []
    for y in sorted(per):
        xs = per[y]
        eff_years.append({"year": y, "n": len(xs), "run_in_pct": round(statistics.mean(x["run_in_pct"] for x in xs), 2),
                          "after_pct": round(statistics.mean(x["after_pct"] for x in xs), 2),
                          "run_in_median": round(statistics.median(x["run_in_pct"] for x in xs), 2)})
    for i, r in enumerate(eff_years):
        if i:
            p = eff_years[i - 1]
            r["run_in_change_pts"] = round(r["run_in_pct"] - p["run_in_pct"], 2)
    out["effect_years"] = eff_years
    out["effect_coverage"] = {"done": sum(1 for v in bank.values() if "run_in_pct" in v), "missing": sum(1 for v in bank.values() if v.get("miss")),
                              "pending": sum(1 for r in todo if "%s|%s" % (r["addedTicker"], str(r["date"])[:10]) not in bank)}
    rec = []
    for r in recent[:40]:
        k = "%s|%s" % (r.get("addedTicker"), str(r.get("date"))[:10])
        rec.append({"date": str(r.get("date"))[:10], "added": r.get("addedTicker"), "added_name": r.get("addedSecurity"),
                    "removed": r.get("removedTicker"), "removed_name": r.get("removedSecurity"), "reason": (r.get("reason") or "")[:200],
                    "effect": bank.get(k) if bank.get(k) and "run_in_pct" in bank.get(k) else None})
    out["recent"] = rec
    last5 = [y for y in eff_years if y["year"] >= str(date.fromisoformat(today).year - 5)]
    if last5:
        n = sum(y["n"] for y in last5)
        out["typical_recent"] = {"years": "%s-%s" % (last5[0]["year"], last5[-1]["year"]), "n": n,
                                 "run_in_pct": round(sum(y["run_in_pct"] * y["n"] for y in last5) / n, 2),
                                 "after_pct": round(sum(y["after_pct"] * y["n"] for y in last5) / n, 2)}
    return out


def candidates(recon, incl, sp500):
    by = {}
    for r in (recon or {}).get("sp500_candidates") or []:
        t = r.get("symbol")
        if not t or t in sp500:
            continue
        by[t] = {"ticker": t, "name": r.get("name"), "sector": r.get("sector"), "mcap_bn": r.get("market_cap_bil"),
                 "price": r.get("price"), "one_year_pct": r.get("one_year_return_pct"), "adv_mil": r.get("dollar_adv_mil"),
                 "size_rank": r.get("rank"), "passes_profit_rule": None, "sources": ["size and liquidity screen"]}
    for r in (incl or {}).get("watch_list") or []:
        t = r.get("ticker")
        if not t or t in sp500:
            continue
        x = by.setdefault(t, {"ticker": t, "name": r.get("name"), "sector": r.get("sector"), "mcap_bn": r.get("mcap_bn"), "sources": []})
        x["passes_profit_rule"] = r.get("passes_profit_rule")
        x["ni_ttm_bn"] = r.get("ni_ttm_bn")
        x["sources"].append("profit rule check")
        if not x.get("mcap_bn"):
            x["mcap_bn"] = r.get("mcap_bn")
    out = list(by.values())
    for x in out:
        x["both"] = len(x["sources"]) > 1
    out.sort(key=lambda x: (0 if x.get("passes_profit_rule") else 1 if x.get("passes_profit_rule") is None else 2, -(x.get("mcap_bn") or 0)))
    return out


# ─────────────────────────── run ───────────────────────────
def sp500_set(c):
    d = get_json(c, "data/sp500.json") or {}
    m = d.get("members") or {}
    return set(m) if isinstance(m, dict) else {x.get("symbol") if isinstance(x, dict) else x for x in m}


def median(xs):
    xs = [x for x in xs if isinstance(x, (int, float))]
    return round(statistics.median(xs), 2) if xs else None


def run(event=None, context=None):
    t0 = time.time()
    event = event or {}
    budget = float(event.get("budget_s") or 780)
    if context is not None and hasattr(context, "get_remaining_time_in_millis"):
        budget = min(budget, context.get_remaining_time_in_millis() / 1000.0 - 60)
    budget_end = t0 + budget
    c = s3()
    key = fmp_key()
    now = datetime.now(timezone.utc)
    today = now.date().isoformat()
    notes = []
    sp500 = sp500_set(c)
    since = now.date() - timedelta(days=455)
    rows = filings(c, since, notes)
    by_cik, titles = sec_tickers(notes)
    ticker_cik = {t: cik for cik, (t, _) in by_cik.items()}
    deals = deal_candidates(rows, by_cik)
    arb = get_json(c, "data/merger-arb.json") or {}
    cache = get_json(c, TERMS, gz=True) or {}
    priced, skipped = build_deals(c, key, deals, arb, by_cik, titles, ticker_cik, sp500, today, budget_end - 240, notes, cache)
    put_json(c, TERMS, cache, gz=True)
    ix = index_side(c, key, sp500, today, budget_end - 60, notes)
    fa = get_json(c, "data/filing-activity.json") or {}
    years = B.year_table(fa.get("monthly") or [], fa.get("columns") or [], ["mergers", "tenders", "going_private", "activist", "spinoffs", "proxy_fights"]) if fa.get("monthly") else []
    mna = adjusted(c, key, "MNA", "2009-01-01", today)
    spy_adj = adjusted(c, key, "SPY", "1995-01-01", today)
    ry_m, ry_s = B.yearly_returns(mna), B.yearly_returns(spy_adj)
    for y in years:
        y["spy_pct"] = ry_s.get(y["year"])
        y["arb_etf_pct"] = ry_m.get(y["year"])
    sx = {r["year"]: r for r in ix.get("years") or []}
    for y in years:
        s = sx.get(y["year"])
        if s:
            y["sp500_added"] = s["added"]
            y["sp500_removed_takeover"] = s["removed_takeover"]
    recon = get_json(c, "data/index-recon.json") or {}
    incl = get_json(c, "data/index-inclusion.json") or {}
    cands = candidates(recon, incl, sp500)
    spin = get_json(c, "data/spinoff-desk.json") or {}
    act = get_json(c, "data/activist-13d.json") or {}
    fwatch = (fa.get("watch") or {}).get("activist") or []

    def spin_row(r):
        return {k: r.get(k) for k in ("symbol", "name", "sector", "industry", "price", "market_cap", "filed_date", "ipo_date", "days_trading",
                                      "filing_url", "parent", "from_52w_high_pct", "spinoff_score", "tier", "thesis")} | {"sp500": r.get("symbol") in sp500}
    spins = {"fresh": [spin_row(r) for r in spin.get("fresh_spinoffs") or []], "seasoned": [spin_row(r) for r in spin.get("seasoned_spinoffs") or []],
             "top": [spin_row(r) for r in spin.get("top_setups") or []],
             "pending": [{k: r.get(k) for k in ("name", "cik", "filed_date", "filing_url", "note")} for r in spin.get("pending_registrations") or []],
             "generated_at": spin.get("generated_at")}
    for k in ("fresh", "seasoned", "top"):
        spins[k].sort(key=lambda r: (0 if r["sp500"] else 1, -(r.get("market_cap") or 0)))
    stakes = []
    for r in act.get("new_13d_all_filers") or []:
        stakes.append({"date": r.get("filing_date"), "form": r.get("form"), "target": r.get("target_ticker"), "target_name": r.get("target_name"),
                       "filer": r.get("filer"), "filer_type": r.get("filer_type"), "pct": r.get("pct_owned"), "purpose": (r.get("purpose") or "")[:220], "url": r.get("filing_url"), "sp500": r.get("target_ticker") in sp500})
    stakes.sort(key=lambda r: r["date"] or "", reverse=True)
    stakes.sort(key=lambda r: 0 if r["sp500"] else 1)
    sp_stakes = [{"date": w[0], "company": w[1], "ticker": w[2], "form": w[4]} for w in fwatch if len(w) >= 6 and w[5]][:40]
    # boards
    live = [r for r in priced if r["spread_pct"] is not None]
    board = {
        "tight_carry": sorted([r["target"] for r in live if (r["implied_odds_pct"] or 0) >= 85 and (r["annualized_pct"] or 0) > 4],
                              key=lambda t: -next(x["annualized_pct"] for x in live if x["target"] == t))[:12],
        "doubted": sorted([r["target"] for r in live if (r["implied_odds_pct"] is not None and r["implied_odds_pct"] < 60) or (r["spread_pct"] or 0) > 15],
                          key=lambda t: next(x["implied_odds_pct"] if x["implied_odds_pct"] is not None else 0 for x in live if x["target"] == t))[:12],
        "above_terms": [r["target"] for r in live if (r["spread_pct"] or 0) < -0.5][:12],
    }
    summ = {"deals": len(priced), "priced": len(live), "cash": sum(1 for r in priced if r["kind"] == "cash"),
            "stock": sum(1 for r in priced if r["kind"] == "stock"), "mixed": sum(1 for r in priced if r["kind"] in ("cash and stock", "election")),
            "sp500": sum(1 for r in priced if r["sp500"]), "median_spread_pct": median([r["spread_pct"] for r in live]),
            "median_annualized_pct": median([r["annualized_pct"] for r in live]), "median_odds_pct": median([r["implied_odds_pct"] for r in live]),
            "not_read": len(skipped), "index_candidates": len(cands), "spinoffs": len(spins["fresh"]) + len(spins["seasoned"]),
            "pending_spinoffs": len(spins["pending"]), "stakes_new": len(stakes)}
    hist = get_json(c, HIST) or {"engine": ENGINE, "rows": []}
    hist["rows"] = [r for r in hist.get("rows") or [] if r.get("date") != today] + [
        {"date": today, "deals": summ["priced"], "median_spread_pct": summ["median_spread_pct"],
         "median_annualized_pct": summ["median_annualized_pct"], "median_odds_pct": summ["median_odds_pct"]}]
    hist["rows"] = hist["rows"][-4000:]
    hist["updated"] = now.isoformat(timespec="seconds")
    doc = {"engine": ENGINE, "version": VERSION, "generated_at": now.isoformat(timespec="seconds"), "as_of": today,
           "summary": summ, "deals": priced, "board": board, "not_priced": skipped[:80],
           "index_candidates": cands, "index": ix, "spinoffs": spins, "stakes": stakes[:80], "sp500_stakes": sp_stakes,
           "years": years, "estimates": ["implied_odds_pct", "downside", "unaffected_price when unaffected_basis is estimate",
                                         "expected_close when close_basis is estimate", "index effect"],
           "source": SOURCE, "method": METHOD, "limitations": LIMITS, "notes": notes[:40]}
    doc["reading"] = reading(doc)
    size = put_json(c, DOC, doc)
    put_json(c, HIST, hist)
    st = {"engine": ENGINE, "version": VERSION, "updated": now.isoformat(timespec="seconds"), "elapsed_s": round(time.time() - t0, 1),
          "bytes": size, "edgar_rows": len(rows), "deal_companies": len(deals), "cache": len(cache), "notes": notes[:20]}
    put_json(c, STATE, st, max_age=60)
    return {"ok": True, "deals": len(priced), "not_priced": len(skipped), "candidates": len(cands), "bytes": size,
            "elapsed_s": st["elapsed_s"], "notes": notes[:10]}


def reading(doc):
    s = doc["summary"]
    parts = ["%d pending deals priced; median spread %s%%, median implied odds %s%% (estimate)." % (
        s["priced"], s["median_spread_pct"], s["median_odds_pct"])]
    sp = [r for r in doc["deals"] if r["sp500"]]
    if sp:
        r = sp[0]
        parts.append("Largest S&P 500 deal: %s%s at %s%% spread." % (r["target"], (" by " + r["acquirer"]) if r.get("acquirer") else "", r["spread_pct"]))
    tr = (doc.get("index") or {}).get("typical_recent")
    if tr:
        parts.append("S&P 500 additions %s: %+.1f%% against SPY in the week before the effective date, %+.1f%% in the 20 sessions after." % (
            tr["years"], tr["run_in_pct"], tr["after_pct"]))
    return " ".join(parts)


def lambda_handler(event, context):
    return run(event or {}, context)
