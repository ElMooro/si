"""justhodl-brain-check 1.0.0: the brain notes' market ideas, tested on history since 1996.

Khalid, 2026-12-12: "there is an engine called brain where i have put notes before and im about to add a lot more.
Use it to improve my system in areas that needs it. Make sure you read it, and understand it first and check its
accuracy against history before implementing".

The notes were read in full on 2026-12-12 (13,075 notes, 8,379 about markets). Their recurring, testable ideas are
written as rules in bc_core.RULES, in our own words. No note text is stored here or published.

Each day this engine:
  1. reads the free monthly history each rule needs through the JustHodl data proxy (FRED and Yahoo month-end);
  2. tests every rule against what it claims comes next, 1996-2009 and 2010-2025 separately (bc_core docstring);
  3. says which rules are firing now;
  4. checks the brain store for notes added since the last review and counts which tested themes they touch, so new
     ideas are queued for the next review (counts only; the notes stay private).
Writes data/brain-check.json (public) and data/brain-check/_state.json. Logs a graded signal when a rule that held
up in both halves switches on for the S&P 500, emerging markets or bitcoin.
"""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import json
import os
import time
import urllib.parse
import urllib.request

import bc_core as C

ENGINE = "justhodl-brain-check"
VERSION = "1.0.0"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
DOCUMENT = "data/brain-check.json"
STATE = "data/brain-check/_state.json"
PROXY = "https://justhodl-data-proxy.raafouis.workers.dev"
BRAIN_URL = PROXY + "/brain"
BRAIN_STORE = "brain-930ffa48-60a1-4b11-8726-8848d1b827f9"
UA = "JustHodl-BrainCheck/1.0"
SIGNAL_TYPE = "brain_rule"
# the review behind the rules: notes up to this point were read and turned into rules
REVIEWED = {"date": "2026-12-12", "notes": 13075, "market_notes": 8379, "newest_note": "2026-09-25",
            "newest_ms": 1790368754931}

SERIES = {
    "spx": ("YF:^GSPC", "last"), "spy": ("YF:SPY", "last"), "rsp": ("YF:RSP", "last"), "eem": ("YF:EEM", "last"),
    "btc": ("YF:BTC-USD", "last"), "xlu": ("YF:XLU", "last"), "kre": ("YF:KRE", "last"), "hsi": ("YF:^HSI", "last"),
    "gold": ("YF:GC=F", "last"),
    "usrec": ("FRED:USREC", "avg"), "unrate": ("FRED:UNRATE", "avg"), "broad": ("FRED:DTWEXBGS", "avg"),
    "broad_old": ("FRED:DTWEXB", "avg"), "hy": ("FRED:BAMLH0A0HYM2", "avg"), "baa": ("FRED:BAA10Y", "avg"),
    "tb3": ("FRED:TB3MS", "avg"), "dff": ("FRED:DFF", "avg"), "sofr_max": ("FRED:SOFR", "max"),
    "effr": ("FRED:EFFR", "avg"), "jpy": ("FRED:DEXJPUS", "last"), "t10y3m": ("FRED:T10Y3M", "avg"),
    "dgs10": ("FRED:DGS10", "avg"), "walcl": ("FRED:WALCL", "avg"), "tga": ("FRED:WTREGEN", "avg"),
    "rrp": ("FRED:RRPONTSYD", "avg"), "reserves": ("FRED:TOTRESNS", "avg"),
    "margin": ("FRED:BOGZ1FL663067003Q", "quarter"), "oil": ("FRED:WTISPLC", "avg"),
    "neworder": ("FRED:NEWORDER", "avg"), "btp": ("FRED:IRLTLT01ITM156N", "avg"),
    "bund": ("FRED:IRLTLT01DEM156N", "avg"), "eur": ("FRED:DEXUSEU", "last"), "vix": ("FRED:VIXCLS", "avg"),
    "ea3m": ("FRED:IR3TIB01EZM156N", "avg"),
}

# themes a new note can touch (lower-case words); the tested rules carry the same theme names
THEME_WORDS = {
    "Dollar": ["dollar", "dxy", "usd", "yen", "jpy", "carry trade", "milkshake", "eurodollar"],
    "Credit": ["high yield", "high-yield", "credit spread", "junk", "hy spread", "baa", "corporate bond"],
    "Plumbing": ["sofr", "repo", "collateral", "t-bill", "bill yield", "funding", "basis trade"],
    "Liquidity": ["liquidity", "balance sheet", "reserves", "tga", "rrp", "reverse repo", " qe", " qt", "margin debt"],
    "Rates": ["yield curve", "inversion", "inverted", "rate cut", "cuts rates", "hike", "10y", "10-year", "treasury",
              "btp", "bund", "fed funds"],
    "Jobs": ["unemployment", "jobless", "claims", "layoff", "payroll", "new orders", "ism", "pmi"],
    "Breadth": ["equal weight", "equal-weight", "rsp", "breadth", "utilities", "xlu", "regional bank", "kre", "bkx"],
    "Global": ["hang seng", "hsi", "china", "emerging", " em "],
    "Volatility": ["vix", "volatility", "move index"],
    "Commodities": ["gold", "oil", "crude", "brent", "wti", "copper", "silver"],
    "Crypto": ["bitcoin", "btc", "halving", "crypto", "ethereum", "altcoin"],
}
UNTESTED_WORDS = {
    "Inflation": ["inflation", "cpi", "pce"], "Earnings and valuation": ["earnings", "p/e", "valuation", "eps"],
    "Housing": ["housing", "home sales", "mortgage"], "Chart patterns": ["wyckoff", "support", "resistance",
                                                                       "moving average", "rsi", "breakout"],
    "Europe": ["ecb", "euro area", "eurozone"], "Japan": ["boj", "japan"], "Sentiment": ["sentiment", "put/call", "aaii"],
}


def http_json(url, timeout=60, tries=3, headers=None):
    last = None
    for k in range(tries):
        try:
            h = {"User-Agent": UA, "Accept": "application/json"}
            h.update(headers or {})
            with urllib.request.urlopen(urllib.request.Request(url, headers=h), timeout=timeout) as r:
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
    if how == "quarter":
        return C.carry(C.to_monthly(obs, "last"), 3)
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


def rnd(v, n=2):
    return None if not C.is_num(v) else round(v, n)


def slim_stats(st):
    keep = ("months", "events", "fire_mean", "base_mean", "event_mean", "diff", "fire_up", "base_up", "call", "span")
    return {k: (rnd(st[k]) if isinstance(st.get(k), float) else st.get(k)) for k in keep if k in st}


def build(data, now, missing=None, log=print):
    targets = C.build_targets(data)
    last_month = now.strftime("%Y-%m")
    rules = []
    for r in C.RULES:
        res = C.evaluate(r, data, targets, last_month)
        row = {"key": r["key"], "theme": r["theme"], "idea": r["idea"], "stated": r.get("stated"),
               "target": r["target"], "target_name": C.TARGETS[r["target"]]["name"],
               "target_unit": C.TARGETS[r["target"]]["unit"], "dir": r["dir"], "lag": r.get("lag", 0),
               "unit": r.get("unit"), "line": r.get("line"), "window": r.get("window", 0), "verdict": res["verdict"]}
        if res["verdict"] != "no_data":
            row.update(first=res["first"], measure_month=res["measure_month"], measure_now=rnd(res["measure_now"], 3),
                       on_now=res["on_now"], on_month=res["on_month"], onsets=res["onsets"],
                       events=res["events_total"], full=slim_stats(res["full"]),
                       halves=[slim_stats(h) for h in res["halves"]],
                       strength=rnd(C.strength(res, r), 2), robust=res.get("robust"), trigger=[r["op"], r["x"]],
                       chart=[[m, rnd(v, 3), f] for m, v, f in res["chart"]])
        rules.append(row)
    rules.sort(key=lambda x: (C.VERDICT_ORDER.get(x["verdict"], 9), -(x.get("strength") or 0)))
    counts = {}
    for x in rules:
        counts[x["verdict"]] = counts.get(x["verdict"], 0) + 1
    spx = data.get("spx") or {}
    head = {}
    if spx:
        ks = sorted(spx)
        m = ks[-1]
        y = spx.get(C.add_months(m, -12))
        head = {"month": m, "level": rnd(spx[m]), "yoy": rnd((spx[m] / y - 1) * 100 if y else None, 1),
                "high_12m": rnd(max(spx[k] for k in ks[-12:]))}
    firing = [{"key": x["key"], "idea": x["idea"], "verdict": x["verdict"], "target_name": x["target_name"],
               "dir": x["dir"], "since": (x.get("onsets") or [None])[-1]}
              for x in rules if x.get("on_now") and x["verdict"] in ("held", "held_thin", "partly")]
    rec = data.get("usrec") or {}
    doc = {"engine": ENGINE, "version": VERSION, "generated": now.isoformat(), "spx": head, "counts": counts,
           "firing_now": firing, "rules": rules, "reviewed": REVIEWED, "targets": C.TARGETS,
           "halves": [list(h) for h in C.HALVES],
           "recessions": [m for m in sorted(rec) if rec[m] >= 0.5 and m >= C.START],
           "spx_chart": [[m, rnd(spx[m])] for m in sorted(spx) if m >= C.START],
           "method": C.__doc__.strip(),
           "source": "FRED (Federal Reserve, BLS, Treasury, ICE BofA, Moody's, OECD, Census copies) and Yahoo month-end "
                     "closes, through the JustHodl data proxy",
           "missing": sorted(missing or []), "series_read": len(data), "series_listed": len(SERIES)}
    log("[build] %s" % json.dumps(counts))
    return doc


def _service_token():
    import boto3
    return boto3.client("ssm", region_name="us-east-1").get_parameter(
        Name="/justhodl/api-admin/token", WithDecryption=True)["Parameter"]["Value"]


def themes_of(text):
    t = " " + (text or "").lower() + " "
    hit = [k for k, words in THEME_WORDS.items() if any(w in t for w in words)]
    other = [k for k, words in UNTESTED_WORDS.items() if any(w in t for w in words)]
    return hit, other


def intake(state, log=print, notes=None):
    """Count notes added since the review and the themes they touch. Returns counts only."""
    if notes is None:
        try:
            doc = http_json(BRAIN_URL + "?sync=1&uid=" + BRAIN_STORE, timeout=40,
                            headers={"X-JH-Service-Token": _service_token()})
            notes = [n for n in (doc or {}).get("notes") or [] if isinstance(n, dict)]
        except Exception as e:  # noqa: BLE001
            log("[intake] brain store not read: %s" % type(e).__name__)
            return {"ok": False, "reason": "brain store not reachable today"}
    since_ms = REVIEWED["newest_ms"]
    new = [n for n in notes if int(n.get("created") or 0) > since_ms]
    by_theme, other, none = {}, {}, 0
    for n in new:
        hit, oth = themes_of(n.get("text"))
        for k in hit:
            by_theme[k] = by_theme.get(k, 0) + 1
        for k in oth:
            other[k] = other.get(k, 0) + 1
        if not hit and not oth:
            none += 1
    newest = max((int(n.get("created") or 0) for n in notes), default=0)
    out = {"ok": True, "notes_now": len(notes), "new_since_review": len(new),
           "newest_note": datetime.fromtimestamp(newest / 1000, timezone.utc).date().isoformat() if newest else None,
           "tested_themes": dict(sorted(by_theme.items(), key=lambda kv: -kv[1])),
           "untested_topics": dict(sorted(other.items(), key=lambda kv: -kv[1])), "no_market_theme": none,
           "needs_review": len(new) > 0,
           "how": "New notes are matched to the tested themes by their words. A new idea becomes a tested rule at the "
                  "next review; this count is the queue."}
    prev = state.get("intake_new") or 0
    out["new_since_last_run"] = max(0, len(new) - prev)
    return out


def log_signals(doc, state, table=None, log=print):
    """One graded signal when a rule that held in both halves switches on (a new onset this month)."""
    tick = {"spx": "SPY", "eem": "EEM", "btc": "BTC-USD"}
    done = set(state.get("signaled") or [])
    logged = 0
    for x in doc["rules"]:
        if x["verdict"] != "held" or not x.get("on_now") or not x.get("onsets"):
            continue
        onset = x["onsets"][-1]
        if onset != x.get("on_month") or (x["key"] + ":" + onset) in done:
            continue
        sym = tick.get(x["target"].split("_")[0])
        if not sym:
            continue
        try:
            from signals_emit import log_signal
            if table is None:
                import boto3
                table = boto3.resource("dynamodb", region_name="us-east-1").Table("justhodl-signals")
            px = price_now(sym)
            if not px:
                continue
            ok = log_signal(table, SIGNAL_TYPE, sym, "UP" if x["dir"] > 0 else "DOWN", [91, 182, 365], float(px),
                            confidence=0.5, rationale="Brain rule switched on: %s" % x["idea"][:150],
                            signal_value=x["key"], metadata={"engine": ENGINE, "rule": x["key"], "onset": onset})
            if ok:
                logged += 1
                done.add(x["key"] + ":" + onset)
        except Exception as e:  # noqa: BLE001
            log("[signals] %s: %s" % (x["key"], e))
    state["signaled"] = sorted(done)[-200:]
    return logged


def price_now(sym):
    try:
        d = http_json(PROXY + "/yf-ohlc?symbol=%s&range=5d&interval=1d&nowarehouse=1" % urllib.parse.quote(sym), 30)
        bars = [b for b in (d or {}).get("bars") or [] if C.is_num(b.get("close"))]
        return float(bars[-1]["close"]) if bars else None
    except Exception:  # noqa: BLE001
        return None


def run(s3, now=None, dry=False, log=print, data=None, signals=True, notes=None):
    now = now or datetime.now(timezone.utc)
    t0 = time.time()
    missing = []
    if data is None:
        data, missing = fetch_all(log=log)
    doc = build(data, now, missing, log=log)
    state = {}
    if s3 is not None:
        try:
            state = json.loads(s3.get_object(Bucket=BUCKET, Key=STATE)["Body"].read())
        except Exception:  # noqa: BLE001
            pass
    doc["intake"] = intake(state, log=log, notes=notes)
    doc["took_seconds"] = round(time.time() - t0, 1)
    if dry:
        return doc, 0
    body = json.dumps(doc, separators=(",", ":"), allow_nan=False).encode("utf-8")
    s3.put_object(Bucket=BUCKET, Key=DOCUMENT, Body=body, ContentType="application/json",
                  CacheControl="public, max-age=300")
    logged = log_signals(doc, state, log=log) if signals else 0
    if doc["intake"].get("ok"):
        state["intake_new"] = doc["intake"]["new_since_review"]
    state.update({"at": now.isoformat(), "bytes": len(body), "counts": doc["counts"], "signals_logged": logged,
                  "missing": len(doc["missing"])})
    s3.put_object(Bucket=BUCKET, Key=STATE, Body=json.dumps(state).encode("utf-8"), ContentType="application/json")
    log("[brain-check] wrote %s (%d bytes)" % (DOCUMENT, len(body)))
    return doc, logged


def lambda_handler(event=None, context=None):
    import boto3
    event = event or {}
    s3 = boto3.client("s3", region_name="us-east-1")
    doc, logged = run(s3, dry=bool(event.get("dry")), signals=not event.get("no_signals"))
    return {"ok": True, "counts": doc["counts"], "firing": [f["key"] for f in doc["firing_now"]],
            "intake": {k: doc["intake"].get(k) for k in ("ok", "new_since_review", "notes_now")},
            "missing": doc["missing"][:10], "signals": logged}
