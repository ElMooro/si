"""
justhodl-insider-trades — SEC EDGAR Form 4 pipeline

Pulls the last ~200 Form 4 filings from SEC EDGAR's atom feed, parses each
filing's structured XML for transaction data, filters for open-market purchases
above a value threshold, aggregates cluster buys (multiple insiders in the
same ticker within a rolling window), and writes a normalized JSON to S3.

Data flow:
    SEC EDGAR atom feed   →   filing index pages   →   primary XML docs
                          →   transaction records
                          →   merge with rolling 30d window from S3
                          →   compute cluster buys + sector rollup
                          →   write data/insider-trades.json

Design decisions
================
- Pure Python stdlib + boto3. No dependencies. Lambda zip stays tiny.
- Concurrent fetch with ThreadPoolExecutor (workers=8) — SEC rate limit is
  10 req/sec; at 8 workers + small sleeps we stay under it.
- User-Agent header is REQUIRED by SEC. Without it the response is 403.
- Rolling 30d window: read existing JSON from S3, append new, dedupe by
  accession_no, drop entries older than 30d. This means each Lambda
  invocation is incremental (cheap) and the file grows then stabilizes.
- Schedule: every 30 min via EB rule justhodl-insider-trades-30min.

What's a 'cluster buy'?
=======================
3+ different insiders at the same company purchasing within 14 days.
Strongest single-source insider signal — academic literature (Cohen,
Malloy, Pomorski 2012) shows clusters outperform broad insider buy
signals by ~3% annualized.

Output schema (data/insider-trades.json)
========================================
{
  "generated_at": ISO8601,
  "window_days": 30,
  "stats": {
    "total_buys": int,
    "total_value_usd": float,
    "unique_companies": int,
    "cluster_count": int,
  },
  "clusters": [
    {
      "ticker": str, "company": str, "cik": str,
      "insider_count": int,        # distinct insiders
      "transactions": int,         # total Form 4 lines
      "total_shares": int,
      "total_value": float,        # USD
      "avg_price": float,
      "first_filing": ISO8601, "last_filing": ISO8601,
      "insiders": [{"name", "role", "shares", "value"}],
    }
  ],
  "big_buys": [   # single transactions > $1M, all-time
    {ticker, company, insider, role, shares, price, value, filed_at}
  ],
  "sector_heat": [   # rough sector roll-up by SIC code prefix
    {sector, buy_count, total_value}
  ],
}
"""
from __future__ import annotations
import json
import os
import re
import time
import boto3
import urllib.request
import urllib.error
import xml.etree.ElementTree as ET
from concurrent.futures import ThreadPoolExecutor, as_completed, TimeoutError as FuturesTimeout
from datetime import datetime, timezone, timedelta
from collections import defaultdict
from html.parser import HTMLParser

S3_BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
S3_KEY    = os.environ.get("S3_KEY", "data/insider-trades.json")
USER_AGENT = os.environ.get("SEC_USER_AGENT", "JustHodl Research raafouis@gmail.com")

# Filtering thresholds
MIN_BUY_VALUE_USD   = float(os.environ.get("MIN_BUY_VALUE_USD", "25000"))     # $25k minimum to filter noise
WINDOW_DAYS         = int(os.environ.get("WINDOW_DAYS", "30"))               # Rolling window kept in S3
CLUSTER_WINDOW_DAYS = int(os.environ.get("CLUSTER_WINDOW_DAYS", "14"))       # Cluster definition
CLUSTER_MIN_INSIDERS = int(os.environ.get("CLUSTER_MIN_INSIDERS", "3"))      # Distinct insiders for cluster
BIG_BUY_USD         = float(os.environ.get("BIG_BUY_USD", "1000000"))        # Single-tx threshold
MAX_FETCH_PARALLEL  = int(os.environ.get("MAX_PARALLEL", "8"))
ATOM_FEED_COUNT     = int(os.environ.get("ATOM_COUNT", "200"))               # SEC caps at ~200

# SIC code prefix → sector buckets (rough but useful)
SIC_SECTORS = {
    ("0", "1"): "Energy & Materials",
    ("2",): "Manufacturing",
    ("3",): "Industrials & Tech Hardware",
    ("4",): "Transport & Utilities",
    ("5",): "Retail & Wholesale",
    ("6",): "Financials & Real Estate",
    ("7",): "Services & Software",
    ("8",): "Healthcare & Education",
    ("9",): "Public Admin",
}

# Form 4 transaction codes
TXN_CODES = {
    "P": "Open-market purchase",
    "S": "Open-market sale",
    "A": "Grant/award",
    "D": "Disposition (gift/other)",
    "M": "Option exercise",
    "F": "Tax withholding",
    "G": "Gift",
    "X": "Option exercise (in-money)",
    "C": "Conversion of derivative",
    "I": "Discretionary transaction",
    "J": "Other (footnoted)",
}


# ─── HTTP helpers ─────────────────────────────────────────────────────────
def _fetch(url: str, accept: str = "application/atom+xml,application/xml,text/html") -> bytes:
    """SEC requires User-Agent. Use it on every request."""
    req = urllib.request.Request(url, headers={
        "User-Agent": USER_AGENT,
        "Accept": accept,
        "Accept-Encoding": "gzip, deflate",
    })
    with urllib.request.urlopen(req, timeout=15) as r:
        data = r.read()
        if r.headers.get("Content-Encoding") == "gzip":
            import gzip
            data = gzip.decompress(data)
        return data


# ─── Atom feed parsing ─────────────────────────────────────────────────────
def fetch_recent_form4_filings():
    """Returns list of {cik, accession, company, filed_at, index_url}."""
    url = (
        "https://www.sec.gov/cgi-bin/browse-edgar"
        f"?action=getcurrent&type=4&output=atom&count={ATOM_FEED_COUNT}"
    )
    body = _fetch(url, accept="application/atom+xml")
    root = ET.fromstring(body)
    ns = {"a": "http://www.w3.org/2005/Atom"}

    out = []
    for entry in root.findall("a:entry", ns):
        title = (entry.findtext("a:title", default="", namespaces=ns) or "").strip()
        link_el = entry.find("a:link", ns)
        link = (link_el.get("href") if link_el is not None else "") or ""
        updated = entry.findtext("a:updated", default="", namespaces=ns)
        id_text = (entry.findtext("a:id", default="", namespaces=ns) or "").strip()
        summary = (entry.findtext("a:summary", default="", namespaces=ns) or "").strip()

        # Accession number lives in the <id> field as
        #   urn:tag:sec.gov,2008:accession-number=0001127602-26-012345
        # Falls back to <summary> body which contains "AccNo: NNNNNNNNNN-NN-NNNNNN"
        # and to <link> href as a final attempt.
        accession = None
        for source_text in (id_text, summary, link):
            m = re.search(r"\b(\d{10}-\d{2}-\d{6})\b", source_text)
            if m:
                accession = m.group(1)
                break

        # Filer CIK extraction. The atom <link> for /cgi-bin/browse-edgar entries
        # has CIK= as a query param. The title also contains CIK in parentheses
        # like 'WARREN BUFFETT (0001067983)'. Try both.
        cik_match = (re.search(r"CIK=(\d+)", link)
                     or re.search(r"/data/(\d+)/", link)
                     or re.search(r"\((\d{10})\)", title))
        cik = cik_match.group(1) if cik_match else None

        if not accession or not cik:
            continue

        out.append({
            "company": title.replace("4 - ", "").split(" (")[0].strip()[:120],
            "cik": cik,
            "accession": accession,
            "filed_at": updated,
            "index_url": link,
        })
    return out


# ─── Form 4 XML parsing ───────────────────────────────────────────────────
def _build_filing_paths(filer_cik: str, accession: str):
    """Return possible XML doc URLs for a filing.

    SEC archives every filing under the FILER (reporting person) CIK,
    not the issuer's. The filer CIK is the prefix of the accession number:
    accession '0001127602-26-012345' → filer CIK '0001127602' → int form '1127602'.

    The CIK in the atom feed's <link> is typically the issuer's CIK and
    points at the wrong directory — we ignore it and use accession's prefix.
    """
    cik_int = str(int(filer_cik))
    acc_clean = accession.replace("-", "")
    base = f"https://www.sec.gov/Archives/edgar/data/{cik_int}/{acc_clean}"
    return base + "/", base + "/index.json"


# Files in a filing's directory that are NEVER the primary Form 4 XML.
# Used to filter when we have multiple .xml files in the listing.
_EXCLUDE_XML_NAMES = {
    "filing-summary.xml",
    "metalinks.json",
    "financial_report.xml",
    "report.xml",
}
# Files matching these substrings are de-prioritized (only chosen as last resort).
_DEPRIORITIZE_XML_SUBSTR = ("filing-summary", "metadata", "metalinks", "financial-report", "financial_report")


class _AnchorFinder(HTMLParser):
    """Find the .xml link that's the primary Form 4 document."""
    def __init__(self):
        super().__init__()
        self.candidates = []
    def handle_starttag(self, tag, attrs):
        if tag != "a":
            return
        href = dict(attrs).get("href", "")
        if href.lower().endswith(".xml"):
            self.candidates.append(href)


def _pick_form4_xml(filenames):
    """From a list of filenames in the filing directory, pick the most-likely Form 4 ownership XML."""
    xmls = [f for f in filenames if f.lower().endswith(".xml") and f.lower() not in _EXCLUDE_XML_NAMES]
    if not xmls:
        return None
    # Strong preference for filenames containing 'form4', 'wf-form', 'wk-form', or 'primary_doc'
    for kw in ("form4", "wf-form", "wk-form", "primary_doc"):
        for f in xmls:
            if kw in f.lower():
                return f
    # Otherwise filter out de-prioritized
    good = [f for f in xmls if not any(sub in f.lower() for sub in _DEPRIORITIZE_XML_SUBSTR)]
    if good:
        return good[0]
    return xmls[0]


def fetch_form4_xml(filer_cik: str, accession: str, errlog=None):
    """Fetch the primary Form 4 XML document for a given filing.

    errlog is an optional dict for surfacing per-error-type counts
    (used by diagnostic instrumentation).
    """
    base, index_json_url = _build_filing_paths(filer_cik, accession)

    # Prefer the JSON directory listing — most reliable
    try:
        idx = json.loads(_fetch(index_json_url, accept="application/json"))
        names = [item.get("name", "") for item in idx.get("directory", {}).get("item", [])]
        chosen = _pick_form4_xml(names)
        if chosen:
            return _fetch(base + chosen, accept="application/xml")
        if errlog is not None:
            errlog["no_xml_in_listing"] = errlog.get("no_xml_in_listing", 0) + 1
    except urllib.error.HTTPError as e:
        if errlog is not None:
            errlog[f"http_{e.code}_index"] = errlog.get(f"http_{e.code}_index", 0) + 1
    except urllib.error.URLError as e:
        if errlog is not None:
            errlog["url_err_index"] = errlog.get("url_err_index", 0) + 1
    except Exception as e:
        if errlog is not None:
            etype = type(e).__name__
            errlog[f"err_index_{etype}"] = errlog.get(f"err_index_{etype}", 0) + 1

    # Fallback: scrape the HTML index page for .xml links
    try:
        html = _fetch(base + "/", accept="text/html").decode("utf-8", errors="ignore")
        f = _AnchorFinder()
        f.feed(html)
        cleaned = [c.split("/")[-1] for c in f.candidates]
        chosen = _pick_form4_xml(cleaned)
        if chosen:
            for cand in f.candidates:
                if cand.endswith(chosen):
                    if cand.startswith("/"):
                        return _fetch("https://www.sec.gov" + cand, accept="application/xml")
                    if cand.startswith("http"):
                        return _fetch(cand, accept="application/xml")
                    return _fetch(base + chosen, accept="application/xml")
    except urllib.error.HTTPError as e:
        if errlog is not None:
            errlog[f"http_{e.code}_html"] = errlog.get(f"http_{e.code}_html", 0) + 1
    except Exception as e:
        if errlog is not None:
            etype = type(e).__name__
            errlog[f"err_html_{etype}"] = errlog.get(f"err_html_{etype}", 0) + 1
    return None


def parse_form4(xml_bytes: bytes):
    """Extract structured transactions from a Form 4 XML.

    Returns list of dicts:
      {ticker, company, cik, insider_name, insider_role,
       code, code_meaning, shares, price, value, txn_date, accession}
    """
    if not xml_bytes:
        return []

    try:
        root = ET.fromstring(xml_bytes)
    except ET.ParseError:
        return []

    # The Form 4 schema doesn't use namespaces (or uses an empty default ns)
    def t(elem, path):
        e = elem.find(path)
        if e is None:
            return None
        # Handle the SEC's <value>123</value> pattern wrapped in <foo><value>...</value></foo>
        v = e.find("value")
        if v is not None and v.text:
            return v.text.strip()
        return e.text.strip() if e.text else None

    issuer = root.find("issuer")
    if issuer is None:
        return []

    ticker = t(issuer, "issuerTradingSymbol")
    company = t(issuer, "issuerName")
    cik = t(issuer, "issuerCik")
    if not ticker or ticker.upper() in ("NONE", "NA"):
        return []

    # Reporting owner
    owner = root.find("reportingOwner")
    insider_name = None
    insider_role = []
    if owner is not None:
        insider_name = t(owner, "reportingOwnerId/rptOwnerName")
        rel = owner.find("reportingOwnerRelationship")
        if rel is not None:
            for tag, label in [
                ("isDirector", "Director"),
                ("isOfficer", "Officer"),
                ("isTenPercentOwner", "10% Owner"),
                ("isOther", "Other"),
            ]:
                e = rel.find(tag)
                if e is not None:
                    val = (e.text or "").strip()
                    if val in ("1", "true", "True"):
                        insider_role.append(label)
            # If officer, get title
            title = t(rel, "officerTitle")
            if title and "Officer" in insider_role:
                insider_role = [r if r != "Officer" else f"{title}" for r in insider_role]

    role_str = ", ".join(insider_role) if insider_role else "Insider"

    # Non-derivative transactions (= the actual stock buys/sells we care about)
    txns = []
    nd_table = root.find("nonDerivativeTable")
    if nd_table is None:
        return []

    for tx in nd_table.findall("nonDerivativeTransaction"):
        amounts = tx.find("transactionAmounts")
        coding = tx.find("transactionCoding")
        if amounts is None or coding is None:
            continue

        try:
            shares = float(t(amounts, "transactionShares") or 0)
            price = float(t(amounts, "transactionPricePerShare") or 0)
        except (TypeError, ValueError):
            continue

        code = t(coding, "transactionCode") or ""
        ad = t(amounts, "transactionAcquiredDisposedCode") or ""

        # 'A' = acquired, 'D' = disposed. Combined with the code, lets us
        # determine if it's a real buy. Genuine open-market buy = code 'P' + A.
        is_buy = code == "P" and ad == "A"
        is_sell = code == "S" and ad == "D"

        value = abs(shares * price)
        if not (is_buy or is_sell):
            continue
        if is_buy and value < MIN_BUY_VALUE_USD:
            continue

        txn_date_el = tx.find("transactionDate")
        txn_date = t(txn_date_el, "value") if txn_date_el is not None else None

        txns.append({
            "ticker": ticker.upper().strip(),
            "company": (company or "")[:80],
            "cik": cik,
            "insider": (insider_name or "Unknown")[:80],
            "role": role_str[:60],
            "code": code,
            "code_meaning": TXN_CODES.get(code, "Other"),
            "side": "buy" if is_buy else "sell",
            "shares": int(shares),
            "price": round(price, 2),
            "value": round(value, 2),
            "txn_date": txn_date,
        })

    return txns


# ═══════════ v3.0 (ops 4373): structural coverage — the crypto doctrine ═══════════
def _leaves_v3(v):
    if isinstance(v, dict):
        return sum(_leaves_v3(x) for x in v.values())
    if isinstance(v, list):
        return sum(_leaves_v3(x) for x in v)
    return 1


def _trim_v3(v, collect=False, _path="", _cut=None):
    """Full fidelity; only huge arrays head-truncate with in-band markers."""
    if _cut is None:
        _cut = []
    if isinstance(v, list):
        if len(v) > 600:
            _cut.append(_path or "root")
            v = v[:60] + [{"_truncated": len(v)}]
        out = [_trim_v3(x, False, _path + "[]", _cut) for x in v]
    elif isinstance(v, dict):
        out = {k: _trim_v3(x, False, (_path + "." + str(k)).lstrip("."), _cut)
               for k, x in v.items()}
    else:
        out = v
    return (out, _cut) if collect else out


def _days_before(day, n):
    try:
        return (datetime.strptime(day, "%Y-%m-%d") - timedelta(days=n)).strftime("%Y-%m-%d")
    except ValueError:
        return ""


def build_full_surface(all_txns):
    """Emit the ENTIRE analytical surface — every rollup the store supports."""
    buys = [x for x in all_txns if x.get("side") == "buy"]

    def roll(txns, key):
        d = defaultdict(lambda: {"n": 0, "value": 0.0,
                                 "insiders": set(), "tickers": set()})
        for x in txns:
            k = x.get(key) or "Unknown"
            r = d[k]
            r["n"] += 1
            r["value"] += float(x.get("value") or 0)
            if x.get("insider"):
                r["insiders"].add(x["insider"])
            if x.get("ticker"):
                r["tickers"].add(x["ticker"])
        rows = [{key: k, "n": v["n"], "value": round(v["value"], 0),
                 "insiders": len(v["insiders"]), "tickers": len(v["tickers"])}
                for k, v in d.items()]
        return sorted(rows, key=lambda r: -r["value"])

    bt = defaultdict(lambda: {"buys": 0, "buy_value": 0.0, "sells": 0,
                              "sell_value": 0.0, "insiders": set(),
                              "roles": set(), "sector": None,
                              "industry": None, "first": None, "last": None})
    for x in all_txns:
        tk = x.get("ticker") or "?"
        r = bt[tk]
        if x.get("side") == "buy":
            r["buys"] += 1
            r["buy_value"] += float(x.get("value") or 0)
        else:
            r["sells"] += 1
            r["sell_value"] += float(x.get("value") or 0)
        if x.get("insider"):
            r["insiders"].add(x["insider"])
        if x.get("role"):
            r["roles"].add(str(x["role"])[:24])
        r["sector"] = r["sector"] or x.get("sector")
        r["industry"] = r["industry"] or x.get("industry")
        d = (x.get("txn_date") or x.get("filed_at") or "")[:10]
        if d:
            r["first"] = min(r["first"] or d, d)
            r["last"] = max(r["last"] or d, d)
    by_ticker = [{"ticker": k, "buys": v["buys"],
                  "buy_value": round(v["buy_value"], 0),
                  "sells": v["sells"],
                  "sell_value": round(v["sell_value"], 0),
                  "net_value": round(v["buy_value"] - v["sell_value"], 0),
                  "insiders": len(v["insiders"]),
                  "roles": sorted(v["roles"])[:4],
                  "sector": v["sector"], "industry": v["industry"],
                  "first": v["first"], "last": v["last"]}
                 for k, v in bt.items()]
    by_ticker.sort(key=lambda r: -r["buy_value"])

    bd = defaultdict(lambda: {"buys": 0, "buy_value": 0.0,
                              "sells": 0, "sell_value": 0.0})
    for x in all_txns:
        d = (x.get("txn_date") or x.get("filed_at") or "")[:10]
        filed = (x.get("filed_at") or "")[:10]
        # a late or corrected form can report a trade of years ago: it stays in every total, but a chart of recent
        # days starts no earlier than the window before its filing
        if not d or (filed and d < _days_before(filed, WINDOW_DAYS)):
            continue
        r = bd[d]
        if x.get("side") == "buy":
            r["buys"] += 1
            r["buy_value"] += float(x.get("value") or 0)
        else:
            r["sells"] += 1
            r["sell_value"] += float(x.get("value") or 0)
    by_day = [{"date": k,
               "buys": v["buys"], "buy_value": round(v["buy_value"], 0),
               "sells": v["sells"], "sell_value": round(v["sell_value"], 0)}
              for k, v in sorted(bd.items())]

    bands = [(25e3, "25-100K"), (100e3, "100-500K"), (500e3, "500K-1M"),
             (1e6, "1-5M"), (5e6, "5M+")]
    dist = defaultdict(lambda: {"n": 0, "value": 0.0})
    for x in buys:
        v = float(x.get("value") or 0)
        lab = "<25K"
        for lo, name in bands:
            if v >= lo:
                lab = name
        dist[lab]["n"] += 1
        dist[lab]["value"] += v
    size_distribution = [{"band": k, "n": v["n"],
                          "value": round(v["value"], 0)}
                         for k, v in dist.items()]

    return {"by_ticker": by_ticker,
            "by_sector": roll(buys, "sector"),
            "by_industry": roll(buys, "industry")[:60],
            "by_role": roll(buys, "role"),
            "by_day": by_day,
            "size_distribution": size_distribution,
            "top_insiders": roll(buys, "insider")[:40],
            "sell_by_ticker": sorted(
                [r for r in by_ticker if r["sells"] > 0],
                key=lambda r: -r["sell_value"])[:80]}
# ═══════════ end v3.0 helpers ═══════════

# ═══════════ v2.0 (ops 4372): daily-index backfill · sector join · fleet ═══════════
BACKFILL_BUDGET = int(os.environ.get("INSIDER_BACKFILL_BUDGET", "350"))
CURSOR_KEY = "data/_insider/backfill-cursor.json"

def _s3_json_v2(s3, key):
    try:
        o = s3.get_object(Bucket=S3_BUCKET, Key=key)
        d = json.loads(o["Body"].read())
        lm = o.get("LastModified")
        age = round((datetime.now(timezone.utc)-lm).total_seconds()/3600, 1) if lm else None
        return d, age
    except Exception as e:
        return None, f"{type(e).__name__}"[:40]

def load_universe_map(s3):
    """symbol -> {sector, industry} from universe-builder v4 output."""
    d, _ = _s3_json_v2(s3, "data/universe.json")
    mp = {}
    rows = (d or {}).get("stocks") or (d or {}).get("rows") or (d or {}).get("universe") or []
    if isinstance(rows, dict):
        rows = list(rows.values())
    for r in rows:
        if isinstance(r, dict) and r.get("symbol"):
            mp[str(r["symbol"]).upper()] = {"sector": r.get("sector"),
                                             "industry": r.get("industry")}
    return mp

def soft_deadline(started: float, context, reserve_s: float = 75.0, cap_s: float = 840.0) -> float:
    """Epoch second by which BOTH fetch phases must stop so that merge, aggregate, the v3 surface and the two S3
    writes still fit inside the function's real remaining time (2026-11-14: every run since Nov 12 died
    `Status: timeout` at 300 s because the backfill loop fetched up to 350 EDGAR submissions sequentially with a
    15 s socket timeout each and no wall clock - the AUTONOMY.md 'slow-drip livelock' class; the output stopped
    writing). Pure given `remaining_ms`: the same shape as corporate-actions' soft_budget_s (e5ac1318)."""
    try:
        remaining = float(context.get_remaining_time_in_millis()) / 1000.0
    except Exception:  # noqa: BLE001 - no Lambda context (local run / test harness): assume the 300 s default
        remaining = 300.0
    return started + max(30.0, min(cap_s, remaining - reserve_s))


def backfill_from_daily_index(s3, deadline: float | None = None):
    """Heal the window: EDGAR daily form.idx lists EVERY Form 4 for a day
    (getcurrent atom caps at ~200 and has zero lookback, so outages lose days
    forever). Newest-first, budgeted per run, cursor-persisted; the full
    submission .txt embeds the ownershipDocument XML -> existing parse_form4.
    Self-heals complete WINDOW_DAYS coverage over a few runs, stays complete.
    `deadline` (epoch s): stop fetching once passed - the cursor keeps the
    day's progress, so the next run resumes where this one stopped."""
    cursor, _ = _s3_json_v2(s3, CURSOR_KEY)
    cursor = cursor if isinstance(cursor, dict) else {}
    done = cursor.get("done") or {}
    txns, scanned, budget = [], 0, BACKFILL_BUDGET
    stopped_at_deadline = False
    now = datetime.now(timezone.utc)
    for back in range(0, WINDOW_DAYS + 1):
        if budget <= 0 or stopped_at_deadline:
            break
        if deadline and time.time() > deadline:
            stopped_at_deadline = True
            break
        day = now - timedelta(days=back)
        if day.weekday() >= 5:
            continue
        ymd = day.strftime("%Y%m%d")
        q = (day.month - 1) // 3 + 1
        st = done.get(ymd) or {}
        if st.get("complete"):
            continue
        try:
            idx = _fetch(f"https://www.sec.gov/Archives/edgar/daily-index/"
                         f"{day.year}/QTR{q}/form.{ymd}.idx",
                         accept="text/plain").decode("latin-1", "replace")
        except Exception as e:
            if back == 0:
                continue          # today's idx may not exist yet — not an error
            done[ymd] = {"complete": True, "err": str(e)[:60]}
            continue
        paths = []
        for line in idx.splitlines():
            if line[:12].strip() == "4":
                pth = line.split()[-1]
                if pth.startswith("edgar/"):
                    paths.append(pth)
        start = int(st.get("next", 0))
        todo = paths[start:start + budget]
        n_done = 0
        for pth in todo:
            if deadline and time.time() > deadline:
                stopped_at_deadline = True
                break
            n_done += 1
            scanned += 1
            try:
                body = _fetch("https://www.sec.gov/Archives/" + pth,
                              accept="text/plain").decode("utf-8", "replace")
                mx = re.search(r"<ownershipDocument[\s\S]*?</ownershipDocument>", body)
                if not mx:
                    continue
                accession = pth.rsplit("/", 1)[-1].replace(".txt", "")
                recs = parse_form4(mx.group(0).encode("utf-8", "replace")) or []
                for rec in recs:
                    rec.setdefault("accession", accession)
                    rec.setdefault("filed_at",
                                   day.strftime("%Y-%m-%dT00:00:00+00:00"))
                    txns.append(rec)
            except Exception:
                continue
            time.sleep(0.04)
        budget -= n_done
        nxt = start + n_done
        done[ymd] = {"complete": nxt >= len(paths), "next": nxt, "total": len(paths)}
    try:
        s3.put_object(Bucket=S3_BUCKET, Key=CURSOR_KEY,
                      Body=json.dumps({"done": done,
                                       "updated": now.isoformat()}).encode(),
                      ContentType="application/json")
    except Exception as e:
        print("cursor write err:", str(e)[:60])
    complete_days = sum(1 for v in done.values() if v.get("complete"))
    return txns, {"filings_scanned_this_run": scanned,
                  "backfill_days_complete": complete_days,
                  "backfill_days_target": WINDOW_DAYS,
                  "stopped_at_deadline": stopped_at_deadline}

FLEET_JOINS = [("radar", "data/insider-radar.json", 26),
               ("industry_cluster", "data/insider-industry-cluster.json", 26),
               ("sell_cluster", "data/insider-sell-cluster.json", 26),
               ("aggregate", "data/insider-aggregate.json", 26),
               ("buyback_confluence", "data/insider-buyback-confluence.json", 26)]

def _slim_v2(v):
    if isinstance(v, list) and len(v) > 400:
        return v[:60] + [{"_truncated": len(v)}]
    if isinstance(v, dict):
        return {k: _slim_v2(x) for k, x in v.items()}
    return v

def fetch_insider_fleet(s3):
    out = {"sections": {}, "ledger": []}
    for name, key, maxh in FLEET_JOINS:
        d, age = _s3_json_v2(s3, key)
        if d is None:
            out["ledger"].append({"feed": name, "status": "missing", "note": age})
            continue
        stale = isinstance(age, (int, float)) and age > maxh
        out["sections"][name] = {"age_h": age, "stale": stale, "data": _slim_v2(__import__("insider_research").guard(key,d))}
        out["ledger"].append({"feed": name,
                              "status": "stale" if stale else "ok", "age_h": age})
    return out
# ═══════════ end v2.0 block ═══════════

# ─── S3 rolling-window helpers ────────────────────────────────────────────
def load_existing(s3) -> list:
    """Return list of prior transactions from S3 (or empty)."""
    try:
        obj = s3.get_object(Bucket=S3_BUCKET, Key=S3_KEY)
        body = json.loads(obj["Body"].read())
        return (body.get("transactions", []) +
                body.get("sell_transactions", []) +   # v2: sells persist too
                body.get("set_aside_as_filed", []))   # v3.1: rows set aside stay in the store, so they are checked again
    except s3.exceptions.NoSuchKey:
        return []
    except Exception as e:
        print(f"load_existing error: {e}")
        return []


def merge_and_window(prior: list, fresh: list) -> list:
    """Dedupe by (accession, ticker, insider, side, shares) and drop > WINDOW_DAYS."""
    cutoff = datetime.now(timezone.utc) - timedelta(days=WINDOW_DAYS)

    seen = set()
    out = []
    # Process fresh first so newest entries win on dupe
    for record in fresh + prior:
        if not isinstance(record, dict):
            continue
        # ops 5108: legacy prior rows carried no `side` and no date, so they never
        # aged out of the window and stats_summary raised KeyError('side') on every
        # run (667 errors/7d). Undated rows cannot be windowed -> dropped; side is
        # derived from the Form 4 code when missing (P = open-market purchase).
        if not (record.get("filed_at") or record.get("txn_date")):
            continue
        if not record.get("side"):
            record["side"] = "buy" if str(record.get("code") or "P").upper() in ("P", "A") else "sell"
        key = (record.get("accession"), record.get("ticker"), record.get("insider"),
               record.get("side"), record.get("shares"))
        if key in seen:
            continue
        seen.add(key)

        # Drop too-old
        try:
            filed = record.get("filed_at") or record.get("txn_date") or ""
            filed_dt = datetime.fromisoformat(filed.replace("Z", "+00:00"))
        except Exception:
            filed_dt = datetime.now(timezone.utc)
        if filed_dt < cutoff:
            continue
        out.append(record)
    return out


# ─── Aggregations ─────────────────────────────────────────────────────────
def detect_clusters(transactions: list) -> list:
    """Group by ticker; flag if >=N distinct insiders bought in CLUSTER_WINDOW_DAYS."""
    by_ticker = defaultdict(list)
    for t in transactions:
        if t.get("side") != "buy":
            continue
        by_ticker[t["ticker"]].append(t)

    clusters = []
    cutoff = datetime.now(timezone.utc) - timedelta(days=CLUSTER_WINDOW_DAYS)

    for ticker, txns in by_ticker.items():
        # Filter to last 14 days
        recent = []
        for x in txns:
            try:
                dt = datetime.fromisoformat((x.get("filed_at") or x.get("txn_date") or "").replace("Z", "+00:00"))
            except Exception:
                continue
            if dt >= cutoff:
                recent.append(x)
        if not recent:
            continue

        # Count distinct insiders
        insiders = {x["insider"]: x for x in recent}
        if len(insiders) < CLUSTER_MIN_INSIDERS:
            continue

        total_value = sum(x["value"] for x in recent)
        total_shares = sum(x["shares"] for x in recent)
        avg_price = total_value / total_shares if total_shares else 0

        # Per-insider rollup (sum across multiple buys by same person)
        per_insider = defaultdict(lambda: {"shares": 0, "value": 0, "role": ""})
        for x in recent:
            p = per_insider[x["insider"]]
            p["shares"] += x["shares"]
            p["value"] += x["value"]
            p["role"] = x.get("role", "")

        clusters.append({
            "ticker": ticker,
            "company": recent[0]["company"],
            "cik": recent[0]["cik"],
            "insider_count": len(insiders),
            "transactions": len(recent),
            "total_shares": int(total_shares),
            "total_value": round(total_value, 2),
            "avg_price": round(avg_price, 2),
            "first_filing": min((x.get("filed_at") or "") for x in recent),
            "last_filing": max((x.get("filed_at") or "") for x in recent),
            "insiders": [
                {"name": k, "role": v["role"], "shares": int(v["shares"]), "value": round(v["value"], 2)}
                for k, v in sorted(per_insider.items(), key=lambda kv: -kv[1]["value"])
            ],
        })

    clusters.sort(key=lambda c: -c["total_value"])
    return clusters


def detect_big_buys(transactions: list) -> list:
    out = [t for t in transactions if t.get("side") == "buy" and t["value"] >= BIG_BUY_USD]
    out.sort(key=lambda t: -t["value"])
    return out[:50]


def stats_summary(transactions: list) -> dict:
    buys = [t for t in transactions if t.get("side") == "buy"]
    return {
        "total_buys": len(buys),
        "total_value_usd": round(sum(t["value"] for t in buys), 2),
        "unique_companies": len({t["ticker"] for t in buys}),
        "unique_insiders": len({t["insider"] for t in buys}),
    }


# ─── Price check against the tape (v3.1, audit of 2026-11-26) ──────────────
def screen_against_tape(transactions: list, lookup=None):
    """(counted, as_filed, set_aside, summary). A Form 4 price is whatever the filer typed. On 2026-11-26 one line -
    3,149,470 LONA shares "at $3,149.47" - was $9.92B of the page's $10.69B of insider buying, for a company the tape
    prices near $3 and values in the millions. The cluster scanner has set such rows aside since 2026-11-17
    (insider_hygiene.tape_check, the same file, kept here as a byte copy); this engine now does too. Every row is
    compared with the factor book's tape; only a price that cannot be (five times off the tape AND worth more than
    the whole company, or a hundred times off) is set aside, and it is published
    with its reason. `as_filed` keeps those rows as filed so the next run checks them again. With no factor book
    every row is counted and labelled no_tape - nothing is dropped on a guess."""
    import insider_hygiene as H
    if lookup is None:
        try:
            import bank_enrich
            lookup = lambda sym: bank_enrich.lookup(sym, fields=list(H.REF_FIELDS))  # noqa: E731
        except Exception as e:  # noqa: BLE001 - the check never stops the engine
            print("factor book unavailable for the price check:", str(e)[:80])
            lookup = lambda sym: None  # noqa: E731
    refs = {}
    for tk in {str(t.get("ticker") or "") for t in transactions if isinstance(t, dict)}:
        if not tk:
            continue
        try:
            row = lookup(tk)
        except Exception:  # noqa: BLE001
            row = None
        if row:
            refs[tk] = row
    counted, as_filed, set_aside = [], [], []
    summary = {"n_checked": 0, "n_in_range": 0, "n_off_tape": 0, "n_no_tape": 0, "n_set_aside": 0,
               "usd_set_aside_buys": 0.0, "usd_set_aside_sells": 0.0, "tickers_on_the_book": len(refs)}
    for t in transactions:
        chk = H.tape_check(t, refs.get(t.get("ticker")))
        summary["n_checked"] += 1
        if chk["status"] == "impossible":
            summary["n_set_aside"] += 1
            summary["usd_set_aside_sells" if t.get("side") == "sell" else "usd_set_aside_buys"] += float(t.get("value") or 0)
            as_filed.append({k: v for k, v in t.items() if k not in ("price_check", "tape_ratio")})
            set_aside.append({"ticker": t.get("ticker"), "company": t.get("company"), "cik": t.get("cik"),
                              "insider": t.get("insider"), "role": t.get("role"), "side": t.get("side"),
                              "shares": t.get("shares"), "price": t.get("price"), "value": t.get("value"),
                              "txn_date": t.get("txn_date"), "filed_at": t.get("filed_at"), "accession": t.get("accession"),
                              "tape_price": chk["tape_price"], "tape_ratio": chk["ratio"],
                              "market_value": chk["market_value"], "reason": chk["reason"]})
            continue
        summary["n_" + chk["status"]] += 1
        row = dict(t)
        row["price_check"] = chk["status"]
        if chk["ratio"] is not None:
            row["tape_ratio"] = chk["ratio"]
        counted.append(row)
    summary["usd_set_aside_buys"] = round(summary["usd_set_aside_buys"], 2)
    summary["usd_set_aside_sells"] = round(summary["usd_set_aside_sells"], 2)
    return counted, as_filed, set_aside, summary


def screen_not_trades(transactions: list):
    """(counted, as_filed, set_aside) - the lines that are no trade of their own (insider_hygiene.not_trades): transfers,
    one block reported by related holders, funds with no ticker, dates after the filing. Kept as filed, like the price check."""
    import insider_hygiene as H
    sides = {s: [t for t in transactions if (t.get("side") == "sell") == (s == "sell")] for s in ("buy", "sell")}
    out, as_filed, aside = {}, [], []
    for side, opposite in (("buy", "sell"), ("sell", "buy")):
        kept, dropped = H.not_trades(sides[side], sides[opposite])
        out[side] = {id(t) for t in kept}
        for t, why in dropped:
            as_filed.append({k: v for k, v in t.items() if k not in ("price_check", "tape_ratio")})
            aside.append({**{k: t.get(k) for k in ("ticker", "company", "cik", "insider", "role", "side", "shares", "price", "value", "txn_date", "filed_at", "accession")},
                          "tape_price": None, "tape_ratio": None, "market_value": None, "reason": why})
    return [t for t in transactions if id(t) in out["sell" if t.get("side") == "sell" else "buy"]], as_filed, aside


# ─── Lambda entry point ───────────────────────────────────────────────────
def lambda_handler(event, context):
    s3 = boto3.client("s3")
    started = time.time()
    deadline = soft_deadline(started, context)
    print(f"fetch deadline in {deadline - started:.0f} s (function remaining minus the merge/write reserve)")

    # 1. List recent Form 4 filings. A failed atom feed is NOT fatal (daily health run 2026-11-18, ops 6837): EDGAR's
    # getcurrent endpoint answered 404 (Nov 13-14) and then 400 (Nov 16-17) and the run exited here with 502 - no
    # backfill, no merge, no write - so data/insider-trades.json aged 62 h while the daily form.idx index (a different,
    # archive endpoint) still listed every Form 4. Now the atom phase is skipped, the error kept in the diagnostics, and
    # the daily-index backfill feeds the window on its own.
    atom_feed_error = None
    try:
        filings = fetch_recent_form4_filings()
    except Exception as e:
        atom_feed_error = f"{type(e).__name__}: {str(e)[:160]}"
        filings = []
        print(f"atom feed fetch failed: {atom_feed_error} - continuing with the daily-index backfill alone")
    print(f"Atom feed returned {len(filings)} Form 4 filings")

    # 2. Fetch + parse each filing's XML in parallel (small batch to stay under SEC rate)
    fresh_txns = []
    fetch_errors = 0
    diag = {
        "filings_seen": 0,
        "xml_fetched": 0,
        "xml_parse_failed": 0,
        "no_issuer_or_ticker": 0,
        "no_nonderivative_table": 0,
        "txn_seen": 0,
        "skipped_not_buy_or_sell": 0,
        "skipped_below_threshold": 0,
        "buys_kept": 0,
        "sells_kept": 0,
    }
    if atom_feed_error:
        diag["atom_feed_error"] = atom_feed_error
    errlog = {}  # per-error-type counter — see fetch_form4_xml

    def process(filing):
        diag["filings_seen"] += 1
        try:
            # Filer (reporting person) CIK is the prefix of the accession number,
            # NOT what's in filing["cik"] (which can be the issuer CIK from atom).
            # SEC archives every filing under the filer's CIK directory.
            filer_cik = filing["accession"].split("-")[0]
            xml = fetch_form4_xml(filer_cik, filing["accession"], errlog=errlog)
            if not xml:
                return None
            diag["xml_fetched"] += 1

            # Inline parse with diagnostics rather than calling parse_form4
            try:
                root = ET.fromstring(xml)
            except ET.ParseError:
                diag["xml_parse_failed"] += 1
                return []

            def t(elem, path):
                e = elem.find(path)
                if e is None:
                    return None
                v = e.find("value")
                if v is not None and v.text:
                    return v.text.strip()
                return e.text.strip() if e.text else None

            issuer = root.find("issuer")
            if issuer is None:
                diag["no_issuer_or_ticker"] += 1
                return []

            ticker = t(issuer, "issuerTradingSymbol")
            company = t(issuer, "issuerName")
            cik = t(issuer, "issuerCik")
            if not ticker or ticker.upper() in ("NONE", "NA"):
                diag["no_issuer_or_ticker"] += 1
                return []

            owner = root.find("reportingOwner")
            insider_name = None
            insider_role = []
            if owner is not None:
                insider_name = t(owner, "reportingOwnerId/rptOwnerName")
                rel = owner.find("reportingOwnerRelationship")
                if rel is not None:
                    for tag, label in [
                        ("isDirector", "Director"),
                        ("isOfficer", "Officer"),
                        ("isTenPercentOwner", "10% Owner"),
                        ("isOther", "Other"),
                    ]:
                        e = rel.find(tag)
                        if e is not None:
                            val = (e.text or "").strip()
                            if val in ("1", "true", "True"):
                                insider_role.append(label)
                    title = t(rel, "officerTitle")
                    if title and "Officer" in insider_role:
                        insider_role = [r if r != "Officer" else f"{title}" for r in insider_role]
            role_str = ", ".join(insider_role) if insider_role else "Insider"

            nd_table = root.find("nonDerivativeTable")
            if nd_table is None:
                diag["no_nonderivative_table"] += 1
                return []

            txns = []
            for tx in nd_table.findall("nonDerivativeTransaction"):
                diag["txn_seen"] += 1
                amounts = tx.find("transactionAmounts")
                coding = tx.find("transactionCoding")
                if amounts is None or coding is None:
                    continue

                try:
                    shares = float(t(amounts, "transactionShares") or 0)
                    price = float(t(amounts, "transactionPricePerShare") or 0)
                except (TypeError, ValueError):
                    continue

                code = t(coding, "transactionCode") or ""
                ad = t(amounts, "transactionAcquiredDisposedCode") or ""
                is_buy = code == "P" and ad == "A"
                is_sell = code == "S" and ad == "D"
                value = abs(shares * price)

                if not (is_buy or is_sell):
                    diag["skipped_not_buy_or_sell"] += 1
                    continue
                if is_buy and value < MIN_BUY_VALUE_USD:
                    diag["skipped_below_threshold"] += 1
                    continue

                if is_buy:
                    diag["buys_kept"] += 1
                else:
                    diag["sells_kept"] += 1

                txn_date_el = tx.find("transactionDate")
                txn_date = t(txn_date_el, "value") if txn_date_el is not None else None

                txns.append({
                    "ticker": ticker.upper().strip(),
                    "company": (company or "")[:80],
                    "cik": cik,
                    "insider": (insider_name or "Unknown")[:80],
                    "role": role_str[:60],
                    "code": code,
                    "code_meaning": TXN_CODES.get(code, "Other"),
                    "side": "buy" if is_buy else "sell",
                    "shares": int(shares),
                    "price": round(price, 2),
                    "value": round(value, 2),
                    "txn_date": txn_date,
                    "accession": filing["accession"],
                    "filed_at": filing["filed_at"],
                })

            return txns
        except Exception as e:
            print(f"parse error {filing['accession']}: {e}")
            return None

    # The atom phase gets at most 60% of the fetch budget; the rest is the backfill's. Filings still queued at
    # that point are cancelled (the <=8 in flight finish within their own socket timeouts) and counted in diag.
    atom_deadline = started + 0.6 * (deadline - started)
    pool = ThreadPoolExecutor(max_workers=MAX_FETCH_PARALLEL)
    futures = [pool.submit(process, f) for f in filings]
    try:
        for fut in as_completed(futures, timeout=max(5.0, atom_deadline - time.time())):
            r = fut.result()
            if r is None:
                fetch_errors += 1
            else:
                fresh_txns.extend(r)
            time.sleep(0.05)
    except FuturesTimeout:
        diag["atom_phase_cut"] = sum(1 for f in futures if not f.done())
        print(f"atom phase cut at the deadline: {diag['atom_phase_cut']} filings left unfetched (the daily-index backfill covers them)")
    finally:
        pool.shutdown(wait=False, cancel_futures=True)

    print(f"DIAG: {json.dumps(diag)}")
    print(f"Parsed {len(fresh_txns)} kept transactions; fetch_errors={fetch_errors}; errlog={json.dumps(errlog)}")

    # 3a. v2 backfill from EDGAR daily index (heals outage gaps + storms)
    try:
        back_txns, coverage = backfill_from_daily_index(s3, deadline=deadline)
        fresh_txns.extend(back_txns)
        print(f"backfill: +{len(back_txns)} txns, {coverage}")
    except Exception as e:
        coverage = {"backfill_error": str(e)[:100]}
        print("backfill err:", str(e)[:80])

    # 3. Merge with rolling 30-day window from S3
    prior = load_existing(s3)
    all_txns = merge_and_window(prior, fresh_txns)

    # 3b. v2 real sectors from universe.json (page was alphabet-bucketing)
    try:
        umap = load_universe_map(s3)
        hit = 0
        for tx in all_txns:
            u = umap.get(str(tx.get("ticker", "")).upper())
            if u:
                tx["sector"] = u.get("sector"); tx["industry"] = u.get("industry")
                hit += 1
        coverage["sector_mapped"] = hit
        coverage["universe_size"] = len(umap)
    except Exception as e:
        print("universe join err:", str(e)[:80])
    print(f"After merge+window: {len(all_txns)} transactions in window")

    # 3c. v3.1 price check against the factor book's tape: a price that cannot be is set aside, never counted
    as_filed, set_aside, price_check = [], [], {}
    try:
        all_txns, as_filed0, aside0 = screen_not_trades(all_txns)
        all_txns, as_filed, set_aside, price_check = screen_against_tape(all_txns)
        as_filed, set_aside = as_filed0 + as_filed, aside0 + set_aside
        price_check["n_not_a_trade"] = len(aside0)
        print(f"price check: {json.dumps(price_check)}")
    except Exception as e:
        price_check = {"error": str(e)[:120]}
        print("price check err:", str(e)[:100])

    # 4. Aggregate
    clusters = detect_clusters(all_txns)
    big_buys = detect_big_buys(all_txns)
    summary = stats_summary(all_txns)

    # 5. Compose output
    output = {
        "generated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "window_days": WINDOW_DAYS,
        "cluster_window_days": CLUSTER_WINDOW_DAYS,
        "thresholds": {
            "min_buy_value_usd": MIN_BUY_VALUE_USD,
            "cluster_min_insiders": CLUSTER_MIN_INSIDERS,
            "big_buy_usd": BIG_BUY_USD,
        },
        "stats": {
            **summary,
            "cluster_count": len(clusters),
            "big_buy_count": len(big_buys),
            "fetch_errors": fetch_errors,
            "fetch_duration_s": round(time.time() - started, 1),
            "diagnostics": diag,
            "fetch_errlog": errlog,
            "atom_feed_count": len(filings),
        },
        "version": "2.0",
        "coverage": coverage,
        "fleet": fetch_insider_fleet(s3),
        "clusters": clusters[:30],
        "big_buys": big_buys[:30],
        "transactions": [t for t in all_txns if t.get("side") == "buy"][:1200],   # cap for size
        # management SELLING (share-flows joins this; parsed all along,
        # was dropped at output until 2026-07-11)
        "sell_transactions": [t for t in all_txns if t.get("side") == "sell"][:500],
        # v3.1: what the price check set aside (with its reason), the same rows as filed (kept so the next run
        # checks them again), and the check's own tally
        "set_aside": set_aside,
        "set_aside_as_filed": as_filed,
        "price_check": price_check,
    }

    # ── v3.0 structural coverage: full surface + honest caps + ledger + ratchet ──
    try:
        buys_all = [x for x in all_txns if x.get("side") == "buy"]
        sells_all = [x for x in all_txns if x.get("side") == "sell"]
        output["transactions"] = buys_all[:5000]
        if len(buys_all) > 5000:
            output["transactions"].append({"_truncated": len(buys_all)})
        output["sell_transactions"] = sells_all[:3000]
        if len(sells_all) > 3000:
            output["sell_transactions"].append({"_truncated": len(sells_all)})
        surf, surf_cut = _trim_v3(build_full_surface(all_txns), collect=True)
        output["surface"] = surf
        output["version"] = "3.2"
        prev_doc, _ = _s3_json_v2(s3, S3_KEY)
        prev_leaves = ((prev_doc or {}).get("coverage") or {}).get("total_leaves")
        cov_leaves = {k: _leaves_v3(v) for k, v in output.items()
                      if k != "coverage"}
        total = sum(cov_leaves.values())
        output["coverage"].update({
            "leaves_by_section": cov_leaves,
            "total_leaves": total,
            "sections": len(cov_leaves),
            "truncated_paths": (surf_cut
                + (["transactions"] if len(buys_all) > 5000 else [])
                + (["sell_transactions"] if len(sells_all) > 3000 else [])),
            "store_totals": {"buys": len(buys_all), "sells": len(sells_all)},
            "ratchet": {"prev": prev_leaves, "now": total,
                        "regression": bool(prev_leaves
                                           and total < prev_leaves * 0.9)},
            "contract": ("every store field is emitted or marker-truncated; "
                         "full store in data/insider-trades-full.json")})
        s3.put_object(Bucket=S3_BUCKET, Key="data/insider-trades-full.json",
                      Body=json.dumps({"generated_at": output["generated_at"],
                                       "transactions": all_txns,
                                       "set_aside_as_filed": as_filed},
                                      default=str).encode(),
                      ContentType="application/json",
                      CacheControl="max-age=600")
    except Exception as _e3:
        output["v3_error"] = str(_e3)[:120]
        print("v3 surface err:", str(_e3)[:100])

    body = json.dumps(output).encode("utf-8")
    s3.put_object(
        Bucket=S3_BUCKET,
        Key=S3_KEY,
        Body=body,
        ContentType="application/json",
        CacheControl="no-cache",
    )

    print(f"Wrote {len(body)} bytes to s3://{S3_BUCKET}/{S3_KEY}")
    print(f"Stats: {json.dumps(output['stats'])}")

    return {
        "statusCode": 200,
        "headers": {"Content-Type": "application/json", "Access-Control-Allow-Origin": "*"},
        "body": json.dumps({
            "ok": True,
            "stats": output["stats"],
            "preview": {
                "top_cluster": clusters[0] if clusters else None,
                "biggest_buy": big_buys[0] if big_buys else None,
            },
        }),
    }
