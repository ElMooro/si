"""justhodl-category-odds 1.0.0: what each kind of stock (blue chips, growth, value, small caps, dividend payers,
defensive and cyclical sectors, each sector...) did over the next 1 month, 3 months and 1 year after past months whose
macro, liquidity and risk conditions looked like today's; whether that history favors holding; and how often that call
was right since 2000. The desktop app's This stock reads it next to the stock's own history.

Method in co_core (docstring). Inputs, all free and monthly, through the JustHodl data proxy:
  Yahoo Finance monthly closes for indexes and funds (^GSPC, ^DJI, ^RLG, ^RLV, ^RUT, ^RUO, ^IXIC, DVY, SPLV, IWF,
  IWD, IWO and the 11 SPDR sector funds); FRED: Baa minus 10-year Treasury (BAA10Y), 10-year minus 3-month (T10Y3M),
  VIX (VIXCLS), unemployment (UNRATE), 10-year yield (DGS10), Fed balance sheet (WALCL) and the monetary base
  (BOGMBASE) before WALCL starts.

Writes data/category-odds.json (public) and data/category-odds/calendar.json (public: every month since 1990 with its
seven readings and whether it counts as like today, so the app can read any stock's own history the same way).
"""
from __future__ import annotations
try:  # the site's sign-in door (aws/shared/jh_pass): our own addresses are told who is asking
    import jh_pass  # noqa: F401
except Exception:  # noqa: BLE001 - never blocks the engine
    pass

from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import json
import os
import time
import urllib.parse
import urllib.request

import co_core as C

ENGINE = "justhodl-category-odds"
VERSION = "1.0.0"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
DOCUMENT = "data/category-odds.json"
CALENDAR = "data/category-odds/calendar.json"
PROXY = "https://justhodl-data-proxy.raafouis.workers.dev"
UA = "JustHodl-CategoryOdds/1.0"

SERIES = {
    "spx": ("YF:^GSPC", "last"), "dji": ("YF:^DJI", "last"), "rlg": ("YF:^RLG", "last"), "rlv": ("YF:^RLV", "last"),
    "rut": ("YF:^RUT", "last"), "ruo": ("YF:^RUO", "last"), "ixic": ("YF:^IXIC", "last"),
    "iwf": ("YF:IWF", "last"), "iwd": ("YF:IWD", "last"), "iwo": ("YF:IWO", "last"),
    "dvy": ("YF:DVY", "last"), "splv": ("YF:SPLV", "last"),
    "xlk": ("YF:XLK", "last"), "xlc": ("YF:XLC", "last"), "xlv": ("YF:XLV", "last"), "xly": ("YF:XLY", "last"),
    "xli": ("YF:XLI", "last"), "xlf": ("YF:XLF", "last"), "xle": ("YF:XLE", "last"), "xlp": ("YF:XLP", "last"),
    "xlu": ("YF:XLU", "last"), "xlb": ("YF:XLB", "last"), "xlre": ("YF:XLRE", "last"),
    "baa": ("FRED:BAA10Y", "avg"), "curve": ("FRED:T10Y3M", "avg"), "vix": ("FRED:VIXCLS", "avg"),
    "unrate": ("FRED:UNRATE", "avg"), "gs10": ("FRED:DGS10", "avg"), "walcl": ("FRED:WALCL", "avg"),
    "base": ("FRED:BOGMBASE", "avg"),
}

# id, label, how it is read, the series (a list means an equal-weight basket), a backup spliced in before it starts
CATEGORIES = [
    ("market", "The S&P 500", "S&P 500 index", "spx", None),
    ("blue_chip", "Blue chips", "Dow Jones Industrial Average", "dji", None),
    ("growth", "Large growth stocks", "Russell 1000 Growth index", "rlg", "iwf"),
    ("value", "Large value stocks", "Russell 1000 Value index", "rlv", "iwd"),
    ("tech", "Tech and fast-growing large caps", "Nasdaq Composite", "ixic", None),
    ("small", "Small caps", "Russell 2000 index", "rut", None),
    ("speculative", "Small fast growers", "Russell 2000 Growth index", "ruo", "iwo"),
    ("dividend", "Dividend payers", "iShares Select Dividend fund (DVY)", "dvy", None),
    ("low_vol", "Low-volatility stocks", "Invesco S&P 500 Low Volatility fund (SPLV)", "splv", None),
    ("defensive", "Defensive sectors", "staples, utilities and health care funds, equal weight", ["xlp", "xlu", "xlv"], None),
    ("cyclical", "Cyclical sectors", "consumer, industrial and materials funds, equal weight", ["xly", "xli", "xlb"], None),
    ("sector_xlk", "Technology sector", "SPDR XLK", "xlk", None),
    ("sector_xlc", "Communication sector", "SPDR XLC", "xlc", None),
    ("sector_xlv", "Health care sector", "SPDR XLV", "xlv", None),
    ("sector_xly", "Consumer cyclical sector", "SPDR XLY", "xly", None),
    ("sector_xli", "Industrial sector", "SPDR XLI", "xli", None),
    ("sector_xlf", "Financial sector", "SPDR XLF", "xlf", None),
    ("sector_xle", "Energy sector", "SPDR XLE", "xle", None),
    ("sector_xlp", "Consumer staples sector", "SPDR XLP", "xlp", None),
    ("sector_xlu", "Utilities sector", "SPDR XLU", "xlu", None),
    ("sector_xlb", "Materials sector", "SPDR XLB", "xlb", None),
    ("sector_xlre", "Real estate sector", "SPDR XLRE", "xlre", None),
]
SOURCES = {
    "prices": "Yahoo Finance monthly closes through the JustHodl data proxy (indexes are price only, so dividends are not counted; funds are split-adjusted)",
    "baa": "FRED BAA10Y, Moody's Baa company bond yield minus the 10-year Treasury",
    "curve": "FRED T10Y3M, 10-year Treasury minus 3-month bill", "vix": "FRED VIXCLS, Cboe VIX",
    "unrate": "FRED UNRATE, BLS unemployment rate", "gs10": "FRED DGS10, 10-year Treasury yield",
    "walcl": "FRED WALCL, Federal Reserve total assets", "base": "FRED BOGMBASE, monetary base (before WALCL starts in 2002)",
}


def http_json(url, timeout=60, tries=3):
    last = None
    for k in range(tries):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": UA, "Accept": "application/json"})
            with urllib.request.urlopen(req, timeout=timeout) as r:
                return json.loads(r.read())
        except Exception as e:  # noqa: BLE001
            last = e
            time.sleep(1.5 * (k + 1))
    raise last


def load(sid, how):
    prov, sym = sid.split(":", 1)
    if prov == "YF":
        d = http_json(PROXY + "/yf-ohlc?symbol=%s&range=max&interval=1mo&nowarehouse=1" % urllib.parse.quote(sym))
        pairs = [[datetime.fromtimestamp(int(b.get("time") or 0), timezone.utc).strftime("%Y-%m-%d"), b.get("close")]
                 for b in (d or {}).get("bars") or []]
        return C.to_monthly(pairs, "last")
    d = http_json(PROXY + "/series?id=" + urllib.parse.quote(sid))
    obs = [o if isinstance(o, list) else [o.get("date"), o.get("value")] for o in (d or {}).get("obs") or []]
    return C.to_monthly(obs, how)


def fetch_all(log=print, workers=6):
    data, missing = {}, []

    def one(item):
        key, (sid, how) = item
        try:
            return key, load(sid, how), None
        except Exception as e:  # noqa: BLE001
            return key, None, str(e)[:80]

    with ThreadPoolExecutor(max_workers=workers) as ex:
        for key, rows, err in ex.map(one, SERIES.items()):
            if rows:
                data[key] = rows
            else:
                missing.append("%s (%s): %s" % (key, SERIES[key][0], err or "empty"))
    log("[fetch] %d of %d series" % (len(data), len(SERIES)))
    return data, missing


def r(v, n=1):
    return None if v is None else round(v, n)


def rs(st):
    if not st or not st.get("n"):
        return {"n": 0}
    out = {k: r(st.get(k)) for k in ("median", "mean", "p25", "p75")}
    out.update({"n": st["n"], "up": r(st.get("up"), 3)})
    if "episodes" in st:
        out["episodes"] = st["episodes"]
    return out


VERDICT_TEXT = {
    "FAVORS": "History favors holding: after months like this it was up a year later at least 65% of the time.",
    "AGAINST": "History is against holding: after months like this it was down a year later more often than not, or its usual year was a loss.",
    "MIXED": "History is mixed: after months like this it was up more often than down, but not clearly.",
    "TOO_FEW": "Too few past months like this to say.",
}


def price_series(data, spec, backup):
    if isinstance(spec, list):
        members = [data[k] for k in spec if data.get(k)]
        return C.basket(members) if members else {}
    s = data.get(spec) or {}
    return C.splice(s, data.get(backup) or {}) if backup else dict(s)


def build(data, now, missing, log=print):
    table = C.condition_table(data)
    if len(table) < 200:
        raise RuntimeError("only %d months have all seven readings" % len(table))
    months = sorted(table)
    today_m = months[-1]
    today = table[today_m]
    spx_last = max(data["spx"])                    # the newest (maybe part) month: windows end before it
    last_full = C.month_add(spx_last, -1)
    pool = [m for m in months if m < today_m]
    full = {m for m in pool if C.month_add(m, 12) <= last_full}
    sim, thr = C.similar_months(table, today, pool, full=full)
    eps = C.episodes(sim)
    cats = []
    for cid, label, how, spec, backup in CATEGORIES:
        px = price_series(data, spec, backup)
        if len(px) < 36:
            continue
        first = min(px)
        sim_c = [m for m in sim if m in px]
        all_c = [m for m in pool if m in px]
        hs = C.horizon_stats(px, sim_c, last_full)
        ha = C.horizon_stats(px, all_c, last_full)
        verdict = C.call(hs["12m"])
        run = C.runs(px, 0.20)
        rec = C.record(px, table, last_full)
        cats.append({
            "id": cid, "label": label, "read_through": how, "since": first,
            "similar": {k: rs(v) for k, v in hs.items()}, "all": {k: rs(v) for k, v in ha.items()},
            "verdict": verdict, "verdict_text": VERDICT_TEXT[verdict],
            "run": None if not run else {
                "now": {k: (r(v) if isinstance(v, float) else v) for k, v in run["now"].items()},
                "typical": {k: (r(v) if isinstance(v, float) else v) for k, v in run["typical"].items()},
                "room": None if not run["room"] else {k: r(v, 2 if k == "share_of_runs_bigger" else 1) for k, v in run["room"].items()},
                "runs_counted": len(run["done"]), "drop_pct": run["drop_pct"]},
            "record": None if not rec else {
                "from": rec["from"], "months": rec["months"], "base_up": r(rec["base_up"], 3), "base_avg_pct": r(rec["base_avg_pct"]),
                "favors": {k: r(v, 3) if k == "right" else (r(v) if isinstance(v, float) else v) for k, v in rec["favors"].items()},
                "against": {k: r(v, 3) if k == "right" else (r(v) if isinstance(v, float) else v) for k, v in rec["against"].items()},
                "mixed": rec["mixed"], "too_few": rec["too_few"]},
        })
    doc = {
        "engine": ENGINE, "version": VERSION, "generated_at": now.isoformat(), "as_of": today_m,
        "conditions": {"month": today_m, "readings": C.describe(today),
                       "similar": {"months": len(sim), "full_year_months": len([m for m in sim if m in full]),
                                   "differ_at_most": thr, "episodes": len(eps),
                                   "spans": [[a, b] for a, b in eps][-12:]}},
        "categories": cats,
        "method": ("Each month since 1990 gets seven yes/no readings (market trend, credit spreads, Fed balance sheet, "
                   "yield curve, VIX, unemployment, 10-year yield). Months whose readings match today's (all seven, or "
                   "all but one or two when too few match) are the similar months. For each kind of stock, what it did "
                   "1, 3 and 12 months after them is shown next to every month since 1990. The record makes the same "
                   "1-year call every month since 2000 with only what was known then."),
        "note": ("These are what usually happened after similar months, not a forecast. Similar months overlap, so "
                 "the number of separate episodes says more than the month count. Indexes are price only."),
        "sources": SOURCES, "missing": missing,
    }
    cal = {"engine": ENGINE, "version": VERSION, "generated_at": now.isoformat(), "today": today_m,
           "keys": [k for k, *_ in C.FEATURES], "differ_at_most": thr,
           "months": [[m] + [1 if table[m][k] else 0 for k, *_ in C.FEATURES] + [1 if m in set(sim) else 0] for m in months],
           "note": "Each row: month, the seven readings (1 = yes) in the order of keys, then 1 if the month counts as like today."}
    log("[category-odds] %s: %d similar months (%d episodes, differ <= %d), %d categories" % (
        today_m, len(sim), len(eps), thr, len(cats)))
    return doc, cal


def run(s3, now=None, dry=False, log=print, data=None):
    now = now or datetime.now(timezone.utc)
    missing = []
    if data is None:
        data, missing = fetch_all(log=log)
    if not data.get("spx"):
        raise RuntimeError("no S&P 500 history")
    doc, cal = build(data, now, missing, log=log)
    if dry:
        return doc, cal
    for key, body in ((DOCUMENT, doc), (CALENDAR, cal)):
        raw = json.dumps(body, separators=(",", ":"), allow_nan=False).encode("utf-8")
        s3.put_object(Bucket=BUCKET, Key=key, Body=raw, ContentType="application/json", CacheControl="public, max-age=300")
    log("[category-odds] wrote %s and %s" % (DOCUMENT, CALENDAR))
    return doc, cal


def lambda_handler(event=None, context=None):
    import boto3
    event = event or {}
    s3 = boto3.client("s3", region_name="us-east-1")
    doc, _ = run(s3, dry=bool(event.get("dry_run")))
    return {"ok": True, "as_of": doc["as_of"], "similar": doc["conditions"]["similar"],
            "categories": {c["id"]: c["verdict"] for c in doc["categories"]}, "missing": doc["missing"][:10]}
