"""justhodl-leverage-pulse: margin debt and 3x funds for the desktop side bar.

- FINRA margin debt (customer debit balances), every month FINRA publishes (back to 1997), banked so it only grows.
- 3x bull and 3x inverse funds: money in or out (creations less redemptions) over a day, a week, a month and three
  months, from smart money footprints' fund table, and how the funds performed from their prices.
Writes data/leverage-pulse.json (today) and data/leverage-pulse-history.json (one row a day).
{"dry_run": true} builds and writes nothing.
"""
try:  # the site's sign-in door (aws/shared/jh_pass): our own addresses are told who is asking
    import jh_pass  # noqa: F401
except Exception:  # noqa: BLE001 - never blocks the engine
    pass
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import gzip
import json
import os
import re
import time
import urllib.parse
import urllib.request

import lp_core as C

ENGINE = "justhodl-leverage-pulse"
VERSION = "1.0.0"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
OUT = "data/leverage-pulse.json"
OUT_HISTORY = "data/leverage-pulse-history.json"
BANK = "data/warm/finra-margin/history.json"
OLD_BANK = "data/history/finra-margin.json"
ETFS = "data/smart-money-footprints/etfs.json"
PROXY = os.environ.get("JH_RESOLVER", "https://justhodl-data-proxy.raafouis.workers.dev")
CLIENT = "JustHodl-LeveragePulse/1.0"
FINRA_PAGES = ("https://www.finra.org/rules-guidance/key-topics/margin-accounts/margin-statistics",
               "https://www.finra.org/investors/investing/investment-products/stocks/margin-statistics")
MIN_PRICE_AUM = 20e6  # price every 3x fund holding at least $20 million


def read_bucket(s3, key, default=None):
    try:
        raw = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
    except Exception:  # noqa: BLE001
        return default
    return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)


def put(s3, key, doc, cache="max-age=300"):
    s3.put_object(Bucket=BUCKET, Key=key, Body=json.dumps(doc, separators=(",", ":"), allow_nan=False).encode(),
                  ContentType="application/json", CacheControl=cache)


def http(url, timeout=40, binary=False, ua=CLIENT):
    with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": ua}), timeout=timeout) as resp:
        b = resp.read()
    return b if binary else b.decode("utf-8", "ignore")


def finra_live(anchor, log=print):
    """FINRA's margin statistics workbook -> {YYYY-MM: $M}, with how it was read."""
    for page in FINRA_PAGES:
        try:
            html = http(page, ua="Mozilla/5.0 (X11; Linux x86_64) jh/1")
        except Exception as e:  # noqa: BLE001
            log("finra page %s: %s" % (page[-40:], str(e)[:80]))
            continue
        for href in re.findall(r'href="([^"]+\.xlsx[^"]*)"', html, re.I):
            if "margin" not in href.lower():
                continue
            url = href if href.startswith("http") else "https://www.finra.org" + href
            try:
                rows = C.xlsx_rows(http(url, binary=True, timeout=60, ua="Mozilla/5.0 (X11; Linux x86_64) jh/1"))
            except Exception as e:  # noqa: BLE001
                log("finra xlsx %s: %s" % (url[-40:], str(e)[:80]))
                continue
            got, how = C.finra_months(rows, anchor)
            log("finra xlsx %d rows -> %d months (%s)" % (len(rows), len(got), how))
            if got:
                return got, how, url
    return {}, "FINRA workbook not read", None


def bars(sym):
    doc = json.loads(http("%s/yf-ohlc?symbol=%s&range=2y&interval=1d" % (PROXY, urllib.parse.quote(sym)), timeout=40))
    out = []
    for b in doc.get("bars") or []:
        t, c = b.get("time"), b.get("close")
        if t is None or c is None:
            continue
        try:
            out.append([datetime.fromtimestamp(int(t), tz=timezone.utc).strftime("%Y-%m-%d"), float(c)])
        except (TypeError, ValueError):
            continue
    out.sort()
    return out


def prices(tickers, log=print):
    perf, missing = {}, []

    def one(t):
        for attempt in range(2):
            try:
                b = bars(t)
                if len(b) >= 30:
                    return t, b
            except Exception:  # noqa: BLE001
                time.sleep(1 + attempt)
        return t, None

    with ThreadPoolExecutor(max_workers=8) as ex:
        for t, b in ex.map(one, tickers):
            if b:
                perf[t] = dict(C.returns(b), last=b[-1][1], asOf=b[-1][0])
            else:
                missing.append(t)
    log("prices: %d of %d funds" % (len(perf), len(tickers)))
    return perf, missing


def lean_words(sums, bb, eb):
    bull, bear = sums["bull"], sums["bear"]
    w = []
    m1 = sums["bull_minus_bear"].get("m1_m")
    if bull.get("m1_m") is not None and bear.get("m1_m") is not None:
        w.append("Over the last month $%s went %s 3x bull funds and $%s went %s 3x inverse funds." % (
            fmt_m(abs(bull["m1_m"])), "into" if bull["m1_m"] >= 0 else "out of", fmt_m(abs(bear["m1_m"])), "into" if bear["m1_m"] >= 0 else "out of"))
    if bull["aum_b"] and bear["aum_b"]:
        w.append("Bull funds hold $%.1f billion, %.0f times the $%.1f billion in inverse funds." % (bull["aum_b"], bull["aum_b"] / bear["aum_b"], bear["aum_b"]))
    if bb.get("m1") is not None and eb.get("m1") is not None:
        w.append("Past month: 3x bull funds %s%.1f%%, 3x inverse funds %s%.1f%% (weighted by assets)." % (
            "+" if bb["m1"] > 0 else "", bb["m1"], "+" if eb["m1"] > 0 else "", eb["m1"]))
    return w, m1


def fmt_m(m):
    return "%.1f billion" % (m / 1000) if m >= 1000 else "%.0f million" % m


def build(bank, etf_doc, perf, now=None, finra_how=None, finra_url=None):
    now = now or datetime.now(timezone.utc)
    margin = C.margin_summary(bank) if bank else None
    if margin:
        margin["source"] = {"name": "FINRA margin statistics (customer debit balances)", "link": FINRA_PAGES[0], "read": finra_how, "file": finra_url}
    funds = C.three_x_funds(etf_doc or {})
    for f in funds:
        p = perf.get(f["t"])
        if p:
            f["perf"] = {k: p.get(k) for k in ("d1", "w1", "m1", "m3", "ytd", "y1")}
            f["px"] = p.get("last")
    sums = C.flow_sums(funds)
    for side in ("bull", "bear"):
        if (sums[side].get("m3_n") or 0) < max(3, sums[side]["n"] // 2):
            sums[side]["m3_m"] = None  # too few funds carry a three-month figure to add up
    if (sums["bull"].get("m3_m") is None) or (sums["bear"].get("m3_m") is None):
        sums["bull_minus_bear"]["m3_m"] = None
    bb, eb = C.basket(perf, funds, "bull"), C.basket(perf, funds, "bear")
    words, net_m1 = lean_words(sums, bb, eb)
    top = lambda side, n: [f for f in sorted(funds, key=lambda f: -(f["aum"] or 0)) if f["side"] == side][:n]
    movers = sorted([f for f in funds if isinstance(f.get("m1"), (int, float))], key=lambda f: -abs(f["m1"]))[:8]
    lean = None
    if net_m1 is not None:
        lean = "piling into bull funds" if net_m1 > 1500 else "leaning to bull funds" if net_m1 > 250 else \
            "piling into inverse funds" if net_m1 < -1500 else "leaning to inverse funds" if net_m1 < -250 else "even"
    headline = []
    if margin:
        headline.append("Margin debt $%.0f billion, %s%.1f%% on the year (%s)." % (margin["debt_b"], "+" if (margin["yoy_pct"] or 0) > 0 else "", margin["yoy_pct"] or 0, margin["pace"]))
    if lean:
        headline.append("3x money: %s." % lean)
    doc = {
        "engine": ENGINE, "version": VERSION, "generated_at": now.isoformat(timespec="seconds"),
        "as_of": (etf_doc or {}).get("as_of"), "headline": " ".join(headline),
        "margin": margin,
        "three_x": {
            "as_of": (etf_doc or {}).get("as_of"), "lean": lean, "why": words, "flows": sums,
            "perf": {"bull": bb, "bear": eb},
            "top_bull": top("bull", 8), "top_bear": top("bear", 8), "movers": movers, "funds": funds,
            "source": "Creations less redemptions from smart money footprints' fund table; prices from the site's price feed. "
                      "Funds counted are those whose name says 3x, -3x or UltraPro.",
        },
    }
    return doc


def history_row(doc):
    t = doc["three_x"]
    f = t["flows"]
    m = doc.get("margin") or {}
    return {"d": doc["generated_at"][:10], "bull_aum_b": f["bull"]["aum_b"], "bear_aum_b": f["bear"]["aum_b"],
            "bull_m1_m": f["bull"].get("m1_m"), "bear_m1_m": f["bear"].get("m1_m"), "bull_w1_m": f["bull"].get("w1_m"),
            "bear_w1_m": f["bear"].get("w1_m"), "bull_ret_m1": t["perf"]["bull"].get("m1"), "bear_ret_m1": t["perf"]["bear"].get("m1"),
            "margin_month": m.get("month"), "margin_b": m.get("debt_b"), "margin_yoy": m.get("yoy_pct")}


def lambda_handler(event=None, context=None):
    import boto3
    event = event or {}
    s3 = boto3.client("s3")
    t0 = time.time()
    log = print
    bank = {k: v for k, v in (read_bucket(s3, BANK, {}) or {}).items() if re.match(r"\d{4}-\d{2}$", str(k)) and v}
    old = {k: v for k, v in (read_bucket(s3, OLD_BANK, {}) or {}).items() if re.match(r"\d{4}-\d{2}$", str(k)) and v}
    anchor = dict(bank)
    anchor.update(old)
    live, how, url = {}, None, None
    try:
        live, how, url = finra_live(anchor, log)
    except Exception as e:  # noqa: BLE001
        how = "FINRA workbook error: %s" % str(e)[:80]
    merged = dict(anchor)
    merged.update({k: round(v, 0) for k, v in live.items()})
    etf_doc = read_bucket(s3, ETFS, {}) or {}
    funds = C.three_x_funds(etf_doc)
    tickers = [f["t"] for f in funds if (f["aum"] or 0) >= MIN_PRICE_AUM]
    perf, pmiss = prices(tickers, log)
    doc = build(merged, etf_doc, perf, finra_how=how or ("banked months only" if merged else None), finra_url=url)
    doc["missing_prices"] = pmiss
    doc["duration_s"] = round(time.time() - t0, 1)
    if not doc["margin"] or not funds:
        raise RuntimeError("leverage pulse incomplete: margin %s, 3x funds %d" % (bool(doc["margin"]), len(funds)))
    hist = read_bucket(s3, OUT_HISTORY, {}) or {}
    rows = [r for r in hist.get("rows") or [] if r.get("d") != doc["generated_at"][:10]]
    rows.append(history_row(doc))
    rows = rows[-2000:]
    if not event.get("dry_run"):
        if len(merged) >= len(bank):
            put(s3, BANK, dict(sorted(merged.items())), cache="max-age=3600")
        put(s3, OUT, doc)
        put(s3, OUT_HISTORY, {"engine": ENGINE, "rows": rows}, cache="max-age=3600")
    return {"ok": True, "headline": doc["headline"], "margin_months": len(merged), "finra": how, "funds": len(funds),
            "priced": len(perf), "missing_prices": pmiss[:10], "dry_run": bool(event.get("dry_run"))}
