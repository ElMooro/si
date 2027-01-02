"""justhodl-share-flows-desk - buybacks, dilution and insider money, from the companies' own filings.

Khalid, 2026-12-03: "rebuild share flows". The desk he had asked FMP for every company's statements (11,305 requests a
sweep). This one asks no provider at all: it reads what the warehouse already keeps.

Reads
    data/xbrl-fundamentals-index.json                      who files under which ticker (justhodl-xbrl-fundamentals)
    data/xbrl-raw/                                         each filer's company-facts document as the SEC publishes it
                                                           (refreshed every night by justhodl-sec-ratios)
    data/warm/polygon-full/grouped/<Y>/<day>.json.gz       the newest close of every ticker
    data/warm/massive-standin/tickers-stocks-active/latest.json.gz   what each ticker is: a company's shares, or a fund, note, warrant
    data/warm/massive-standin/_index/reference-state.json.gz   shares outstanding
    data/ownership-feed.json, data/ownership-feed/stocks.json  insiders' open-market buys and sells from SEC Form 4
                                                           (justhodl-ownership-feed)
Writes
    data/share-flows-desk/table.json                       every company: columns and rows
    data/share-flows-desk.json                             the desk: headline, boards, rules, notes (written last)

Every company is worked out again on every run (about ten gigabytes read inside the region, a few minutes): there is
no state to go stale. A pass that does not reach every copy, or that yields far fewer companies than the run before,
writes nothing. {"dry_run": true} writes nothing; {"tickers": [...]} with it works those tickers only.
Rows are keyed by ticker; no filer number or other identifier is copied.
"""
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import gzip
import json
import os
import time

import boto3
from botocore.config import Config

import sf_build as B

ENGINE = "justhodl-share-flows-desk"
S3_BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
INDEX = "data/xbrl-fundamentals-index.json"
RAW_PREFIX = "data/xbrl-raw/"
RAW = RAW_PREFIX + "CIK%010d.json"
PRICES = "data/warm/polygon-full/grouped/"
SHELF = "data/warm/massive-standin/_index/reference-state.json.gz"
LIST = "data/warm/massive-standin/tickers-stocks-active/latest.json.gz"
INSIDER_HEAD = "data/ownership-feed.json"
INSIDER_STOCKS = "data/ownership-feed/stocks.json"
DESK = "data/share-flows-desk.json"
TABLE = "data/share-flows-desk/table.json"
READERS = 6
CHUNK = 60
BUDGET_S = 760                  # the copies are read until this many seconds into the run; a pass that is not whole writes nothing
MIN_ROWS = 2000                 # fewer companies than this: nothing is written
MIN_CLOSES = 3000               # a day file with fewer closes than this is not a whole session
MIN_SHARE = 0.8                 # ... or fewer than this share of the run before
NOTES = [
    "The share count is the weighted average number of shares outstanding (basic) of the newest reported period against the same period a year before, both read from one filing. A filing restates its year-ago figure for every split, so a split cannot pass for dilution or a buyback. The diluted count is shown beside it; it also moves when a company swings between profit and loss.",
    "A company that listed, merged for stock or reorganized within the year shows a jump in its count: a year ago it had few shares or none. That is what the filings say; it is not the same thing as a company printing shares to cover its losses, which Death spiral marks (a company with three years of filings, extreme dilution, stock sold for a fifth of its market value, and cash from operations negative). The name is the old desk's; the rule is only those facts.",
    "Buybacks, stock sold for cash, stock pay and dividends are the last twelve months of the company's own cash-flow statement. A line a company does not report is a dash, never a zero. Where its own reports contradict each other on a line (stock sold with a minus sign, or a year smaller than its own nine months) the line is a dash too, named under cash_suspect, and no yield is worked from it.",
    "Yields are those dollars over the company's market value: the newest close times shares outstanding.",
    "Cash paid for buybacks is not shares retired: stock pay hands out new shares at the same time. The share count is the ground truth. SBC wash and Buyback bluff mark the companies where the cash says one thing and the count another.",
    "Insider figures are open-market buys and sells reported on SEC Form 4 over the window named above the boards. Grants and option exercises are not counted.",
    "The reads, from Buyback heavy to Extreme dilution, are thresholds on the share count, listed under the rules. They describe what the filings say; they are not a call to buy or sell.",
    "Covered: companies that file a 10-K and 10-Q in US dollars. Foreign filers, funds and a company with no full year under its present SEC registration are not.",
]

s3 = boto3.client("s3", config=Config(max_pool_connections=40, retries={"max_attempts": 4, "mode": "standard"}))


def _get(key):
    try:
        body = s3.get_object(Bucket=S3_BUCKET, Key=key)["Body"].read()
        return json.loads(gzip.decompress(body) if body[:2] == b"\x1f\x8b" else body)
    except Exception:  # noqa: BLE001
        return None


def _encode(value):
    return json.dumps(value, separators=(",", ":"), ensure_ascii=False, allow_nan=False).encode("utf-8")


def _put(key, raw):
    s3.put_object(Bucket=S3_BUCKET, Key=key, Body=raw, ContentType="application/json", CacheControl="no-cache")


def _keys(prefix):
    out, token = set(), None
    while True:
        kw = {"Bucket": S3_BUCKET, "Prefix": prefix, "MaxKeys": 1000}
        if token:
            kw["ContinuationToken"] = token
        page = s3.list_objects_v2(**kw)
        out.update(o["Key"] for o in page.get("Contents", []))
        token = page.get("NextContinuationToken")
        if not token:
            return out


def spell(ticker):
    """The index writes a share class with a dash (BRK-B); the price files and the shelf write a dot (BRK.B)."""
    return str(ticker or "").strip().upper().replace("-", ".")


def filers(only=None):
    """{raw copy: [tickers of that filer, sorted]} for every filer with a copy kept."""
    index = (_get(INDEX) or {}).get("tickers") or {}
    kept = _keys(RAW_PREFIX)
    out = {}
    for t, v in index.items() if isinstance(index, dict) else ():
        try:
            key = RAW % int(v.get("cik"))
        except (AttributeError, TypeError, ValueError):
            continue
        t = str(t).upper()
        if key in kept and (not only or t in only or spell(t) in only):
            out.setdefault(key, []).append(t)
    return {k: sorted(v) for k, v in out.items()}


def market(now, missing):
    """What the warehouse knows of each ticker: -> (price day, {ticker: close}, {ticker: shares outstanding}, {ticker: listing type} or None)."""
    found = {}
    for year in (now.year, now.year - 1):
        for key in _keys("%s%d/" % (PRICES, year)):
            name = key.rsplit("/", 1)[1]
            if name.endswith(".json.gz") and len(name) == 18 and name[:10] <= now.date().isoformat():
                found[name[:10]] = key
        if found:
            break
    day, closes = None, {}
    for d in sorted(found, reverse=True)[:3]:                 # the newest session the warehouse holds whole
        doc = _get(found[d]) or {}
        got = {str(r.get("T")): float(r["c"]) for r in doc.get("results") or [] if isinstance(r, dict) and r.get("T") and isinstance(r.get("c"), (int, float)) and r["c"] > 0}
        if len(got) > MIN_CLOSES:
            day, closes = d, got
            break
    if not closes:
        missing.append("closes")
    shelf = (_get(SHELF) or {}).get("shares") or {}
    shares = {t: v.get("w") for t, v in shelf.items() if isinstance(v, dict) and isinstance(v.get("w"), (int, float)) and v["w"] > 0}
    if not shares:
        missing.append("shares outstanding")
    listing = (_get(LIST) or {}).get("results") or []
    kinds = {str(r.get("ticker")): str(r.get("type") or "") for r in listing if isinstance(r, dict) and r.get("ticker")} or None
    if not kinds:
        missing.append("the list of listings")
    return day, closes, shares, kinds


def insiders(missing):
    """Insiders' open-market buys and sells per ticker over the feed's window: -> ({ticker: {...}}, the window)."""
    head, stocks = _get(INSIDER_HEAD) or {}, _get(INSIDER_STOCKS) or {}
    cols, rows = stocks.get("columns") or [], stocks.get("rows") or []
    if not cols or "t" not in cols:
        missing.append("insider trades (the ownership feed)")
        return {}, None
    at = {c: i for i, c in enumerate(cols)}
    out = {}
    for r in rows:
        if isinstance(r, list) and len(r) == len(cols) and r[at["t"]]:
            got = {k: r[at[k]] for k in ("buyers", "sellers", "bought", "sold") if k in at}
            if got.get("bought") or got.get("sold"):
                out[str(r[at["t"]]).upper()] = got
    window = head.get("window") if isinstance(head.get("window"), dict) else {}
    return out, {"since": window.get("since") or stocks.get("since"), "days": window.get("days"), "as_of": stocks.get("generated_at") or head.get("generated_at")}


def lambda_handler(event=None, context=None):
    event = event if isinstance(event, dict) else {}
    dry = event.get("dry_run") is True
    only = {spell(t) for t in event.get("tickers") or []} if dry else set()
    started = time.time()
    now = datetime.now(timezone.utc)
    today, generated = now.date().isoformat(), now.isoformat(timespec="seconds")
    missing = []
    by_file = filers(only)
    day, closes, shares, kinds = market(now, missing)
    ins, window = insiders(missing)
    account = {"filers": len(by_file), "read": 0, "unreadable": 0, "no_twelve_months": 0, "not_a_companys_shares": 0, "too_old": 0, "left": 0}
    rows = []

    def one(key):
        facts = _get(key)
        return key, (None if facts is None else (B.company(facts) or False))
    todo = sorted(by_file)
    for i in range(0, len(todo), CHUNK):
        if time.time() - started > BUDGET_S:
            account["left"] = len(todo) - i
            break
        with ThreadPoolExecutor(READERS) as pool:
            for key, got in pool.map(one, todo[i:i + CHUNK]):
                if got is None:
                    account["unreadable"] += 1
                    continue
                account["read"] += 1
                if not got:
                    account["no_twelve_months"] += 1
                    continue
                own = B.listed(sorted({spell(t) for t in by_file[key]}), kinds)
                if not own:
                    account["not_a_companys_shares"] += 1
                for n, s in enumerate(own):
                    r = B.row(s, got, today, closes.get(s), shares.get(s), ins.get(s))
                    if r is None:
                        account["too_old"] += 1
                        continue
                    r["first_of_filer"] = n == 0
                    rows.append(r)
    seconds = round(time.time() - started, 1)
    head = B.headline(rows)
    table = B.table(rows)
    desk = {
        "engine": ENGINE, "version": B.VERSION, "contract": "share-flows-desk.v1", "generated_at": generated, "price_day": day,
        "source": {"publisher": "U.S. Securities and Exchange Commission", "file": "company facts (10-K and 10-Q)", "kept_at": RAW_PREFIX, "filers": account,
                   "market_values": "the newest close times shares outstanding (the reference shelf, else the filing's cover)", "insiders": "justhodl-ownership-feed (SEC Form 4)", "missing": missing},
        "insider_window": window, "headline": head, "boards": B.boards(rows),
        "table": {"key": TABLE, "rows": len(table["rows"]), "cols": table["cols"]},
        "rules": {"reads_on_share_count_yoy_pct": {"EXTREME_DILUTION": [B.EXTREME, None], "HEAVY_DILUTION": [B.HEAVY, B.EXTREME], "DILUTING": [B.DILUTING, B.HEAVY],
                                                 "NEUTRAL": [B.SHRINKING, B.DILUTING], "SHRINKING": [B.BUYBACK_HEAVY, B.SHRINKING], "BUYBACK_HEAVY": [None, B.BUYBACK_HEAVY]},
                  "sbc_wash": {"buyback_yield_pct": B.WASH_BUYBACK_YIELD, "stock_pay_and_stock_sold_share_of_buyback": B.WASH_SHARE, "share_count_between_pct": [B.WASH_FLAT, B.HEAVY]},
                  "buyback_bluff": {"buyback_yield_pct": B.WASH_BUYBACK_YIELD, "share_count_between_pct": [B.BLUFF_RISE, B.HEAVY]},
                  "mgmt_selling_into_buyback": {"buyback_yield_pct": B.SELLING_BUYBACK_YIELD, "insider_net_sold_usd": B.SELLING_NET_USD, "and_share_of_market_value_pct": 100 * B.SELLING_NET_SHARE},
                  "insider_conviction": {"reads": ["BUYBACK_HEAVY", "SHRINKING"], "insider_bought_usd": B.CONVICTION_USD, "or_buyers": 2},
                  "death_spiral": {"extreme_dilution": True, "stock_sold_pct_of_market_value": B.SPIRAL_ISSUED, "cash_from_operations": "negative", "years_of_filings": 3},
                  "rows": {"listing_types": list(B.COMMON), "fund_trust_over_tickers": B.MANY_TICKERS},
                  "boards": {"rows": B.BOARD, "min_market_value_usd": B.MIN_CAP, "min_buyback_usd": B.MIN_CASH},
                  "old_after_days": B.OLD_AFTER, "dropped_after_days": B.MAX_AGE},
        "notes": NOTES, "calls_eligible": False, "sizing_eligible": False, "forecast_qualified": False,
    }
    table = {"engine": ENGINE, "version": B.VERSION, "generated_at": generated, "price_day": day, **table}
    raw_table, raw_desk = _encode(table), _encode(desk)
    out = {"ok": True, "version": B.VERSION, "dry_run": dry, "seconds": seconds, "filers": account, "rows": len(rows), "companies": head["companies"], "reads": head["reads"],
           "flags": head["flags"], "price_day": day, "missing": missing, "desk_bytes": len(raw_desk), "table_bytes": len(raw_table), "written": []}
    if dry:
        if only:
            out["shown"] = [r for r in rows][:20]
        return out
    before = (_get(DESK) or {}).get("table") or {}
    if account["left"] or account["unreadable"] > 0.02 * max(1, account["filers"]) or len(rows) < MIN_ROWS or len(rows) < MIN_SHARE * (before.get("rows") or 0):
        out.update(ok=False, not_written="the pass was not whole or yielded too few companies: %s, %d rows (the run before: %s)" % (account, len(rows), before.get("rows")))
        print("[share-flows-desk] %s" % json.dumps(out))
        return out
    _put(TABLE, raw_table)
    _put(DESK, raw_desk)
    out["written"] = [TABLE, DESK]
    print("[share-flows-desk] %s" % json.dumps(out))
    return out
