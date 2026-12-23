"""justhodl-trend-turns 1.0.0: every recent trend turn across the long view's measures, and how many are improving.

Khalid, 2026-12-12: "Continue with visuals for the engines ... make sure it goes at least back to 1996 and add year change
to detect trends reversal", then "Continue" after the long view went live on the engine pages.

For each of the long view's official series (series.json, copied from jh-long-history.js) this engine reads the month by
month history through the same data proxy the pages use, works out the change from a year earlier, and finds:
  - turns: the year change crossed zero and held for three months (the same rule the long view's triangles use);
  - waiting: it crossed in the last three months and has not been undone yet;
  - losing steam / gaining: the year change is on one side of zero but has moved the other way for three months or more.

It also builds, month by month since 1996, the share of measures whose year change improved over the last three months
("improving breadth"; rises in unemployment, spreads, inflation and the like count as getting worse; yields, currencies
and oil count as neither). Tested against the S&P 500's next 6 and 12 months: see TEST below.

Writes data/trend-turns.json (public) and data/trend-turns/_state.json. Logs one graded signal per data month on SPY
when the economy's improving breadth is at or above 65% (UP) or below 35% (DOWN).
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
import statistics
import time
import urllib.parse
import urllib.request

import tt_core as T

ENGINE = "justhodl-trend-turns"
VERSION = "1.0.0"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
DOCUMENT = "data/trend-turns.json"
STATE = "data/trend-turns/_state.json"
PROXY = "https://justhodl-data-proxy.raafouis.workers.dev"
UA = "JustHodl-TrendTurns/1.0"
SIGNAL_TYPE = "trend_breadth"
HIGH, LOW = 65.0, 35.0
START = "1996-01"
SPARK = 60
STALE_MONTHS = 9
HERE = os.path.dirname(os.path.abspath(__file__))

# market prices and market-priced gauges; everything else counts as the economy for the headline breadth
MARKET_KEYS = {"vix", "hy", "ig", "ccc", "baa", "emspread", "nfci", "stlfsi", "spx", "wilshire", "nasdaq", "dji", "sp400",
               "sp600", "r2000", "termprem"}

# The test behind the headline, run on 2026-12-12 over the long view's 141 series as the data proxy served them
# (ops 7620): economy-only improving breadth, read two months late for publication, against the S&P 500's change
# over the following months. Revised data, not the figures as first published, so treat it as a guide.
TEST = {
    "what": "Share of the economy's measures whose year change improved over the last three months, read two months "
            "late, against the S&P 500's change over the next 6 and 12 months",
    "data": "Revised data as published today (not as first released), monthly, 1996 to 2025",
    "corr": {"6m": {"1996-2009": 0.216, "2010-2025": 0.310}, "12m": {"1996-2009": 0.275, "2010-2025": 0.281}},
    "baseline": {"name": "S&P 500 own 3-month change", "12m": {"1996-2009": 0.138, "2010-2025": -0.175}},
    "markets_only": {"12m": {"1996-2009": 0.079, "2010-2025": 0.172}},
    "buckets_12m": [
        {"range": "below 35%", "months": 56, "avg_pct": 3.4, "up_share": 55},
        {"range": "35 to 50%", "months": 131, "avg_pct": 7.7, "up_share": 76},
        {"range": "50 to 65%", "months": 125, "avg_pct": 11.9, "up_share": 85},
        {"range": "65% and up", "months": 46, "avg_pct": 16.0, "up_share": 89},
    ],
    "note": "Each bucket was higher than the one below it in both halves (1996-2009 and 2010-2025). The 12-month "
            "windows overlap, so the months are not independent.",
}


def catalog():
    with open(os.path.join(HERE, "series.json")) as f:
        return json.load(f)["series"]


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


def load_series(sid):
    prov, sym = sid.split(":", 1)
    if prov == "YF":
        d = http_json(PROXY + "/yf-ohlc?symbol=%s&range=max&interval=1mo&nowarehouse=1" % urllib.parse.quote(sym))
        bars = (d or {}).get("bars") or []
        pairs = [[datetime.fromtimestamp(int(b.get("time") or 0), timezone.utc).strftime("%Y-%m-%d"), b.get("close")]
                 for b in bars]
        return T.monthly(pairs, last=True)
    d = http_json(PROXY + "/series?id=" + urllib.parse.quote(sid))
    obs = (d or {}).get("obs") or []
    return T.monthly([o if isinstance(o, list) else [o.get("date"), o.get("value")] for o in obs])


def fetch_all(specs, log=print, workers=6):
    raw, missing = {}, []
    ids = sorted({s["id"] for s in specs} | {"FRED:USREC"})

    def one(sid):
        try:
            return sid, load_series(sid), None
        except Exception as e:  # noqa: BLE001
            return sid, None, str(e)[:80]

    with ThreadPoolExecutor(max_workers=workers) as ex:
        for sid, rows, err in ex.map(one, ids):
            if rows:
                raw[sid] = rows
            else:
                missing.append("%s: %s" % (sid, err or "empty"))
    log("[fetch] %d of %d series" % (len(raw), len(ids)))
    return raw, missing


def rnd(v, n=2):
    return None if not T.is_num(v) else round(v, n)


def headline_month(rows, field, count_field):
    """Newest month whose count is at least 75% of the median count of the 12 months before it (late releases)."""
    for i in range(len(rows) - 1, 11, -1):
        r = rows[i]
        if r.get(field) is None:
            continue
        med = statistics.median([x[count_field] for x in rows[i - 12:i]] or [0])
        if med and r[count_field] >= 0.75 * med:
            return i
    return None


def bucket_of(v):
    if v is None:
        return None
    return 0 if v < 35 else 1 if v < 50 else 2 if v < 65 else 3


def build(raw, specs, now, missing=None, log=print):
    spec_by = {s["key"]: s for s in specs}
    prepared = {}
    for s in specs:
        rows = raw.get(s["id"])
        if rows and len(rows) >= 14:
            prepared[s["key"]] = T.prepare(s, rows)
    now_m = now.strftime("%Y-%m")

    measures, recent = [], []
    counts = {"turned_good": 0, "turned_bad": 0, "turned_neutral": 0, "waiting": 0, "losing_steam": 0, "gaining": 0,
              "stale": 0}
    for s in specs:
        p = prepared.get(s["key"])
        if not p:
            continue
        rd = p["read"]
        month = rd.get("month")
        stale = not month or T.months_between(month, now_m) > STALE_MONTHS
        g = T.good_sign(s)
        yc = rd.get("yc")
        row = {"key": s["key"], "id": s["id"], "name": s["name"], "unit": s.get("unit"), "how": s.get("how"),
               "bad": s.get("bad") or "", "themes": s.get("themes") or [], "first": p["first"], "month": month,
               "level": rnd(rd.get("level"), 4), "level_month": rd.get("level_month"), "yc": rnd(yc, 3),
               "move3": rnd(rd.get("move3"), 3), "dir": rd.get("dir"), "run": rd.get("run"),
               "cross": rd.get("cross"), "cross_dir": rd.get("cross_dir"), "cross_held": rd.get("cross_held"),
               "stale": stale, "market": s["key"] in MARKET_KEYS or s["id"].startswith("YF:"),
               "spark": [rnd(v, 2) for _, v in p["yc"][-SPARK:]], "spark_from": p["yc"][-SPARK:][0][0] if p["yc"] else None}
        if T.is_num(yc):
            row["tone"] = T.tone(s, yc > 0)
        # what the latest stretch says
        state = None
        if not stale and T.is_num(yc) and rd.get("cross") and T.months_between(rd["cross"], month) < 3:
            state = "waiting"
        elif not stale and T.is_num(yc) and rd.get("dir") in ("rising", "falling") and (rd.get("run") or 0) >= 3:
            against = (yc > 0 and rd["dir"] == "falling") or (yc < 0 and rd["dir"] == "rising")
            if against:
                state = "losing_steam" if (g == 0 or (yc > 0) == (g > 0)) else "gaining"
        row["state"] = state
        if stale:
            counts["stale"] += 1
        elif state:
            counts[state] += 1
        for mk in p["marks"]:
            age = T.months_between(mk["m"], now_m)
            if age > 12:
                continue
            tn = T.tone(s, mk["dir"] == "up")
            recent.append({"key": s["key"], "name": s["name"], "m": mk["m"], "dir": mk["dir"], "tone": tn,
                           "held": mk["held"], "age": age, "market": row["market"]})
            if age <= 6 and mk["held"] and not stale:
                counts["turned_" + ("good" if tn == "good" else "bad" if tn == "bad" else "neutral")] += 1
        measures.append(row)
    # S&P 500 first, then the order of the catalog
    measures.sort(key=lambda r: 0 if r["key"] == "spx" else 1)
    recent.sort(key=lambda r: r["m"], reverse=True)
    recent.sort(key=lambda r: 0 if r["key"] == "spx" else 1)

    econ = {k: v for k, v in prepared.items() if k not in MARKET_KEYS and not spec_by[k]["id"].startswith("YF:")}
    mkts = {k: v for k, v in prepared.items() if k not in econ and k != "spx"}
    b_all = T.breadth({k: v for k, v in prepared.items() if k != "spx"}, spec_by, START)
    b_econ = {r["m"]: r for r in T.breadth(econ, spec_by, START)}
    b_mkt = {r["m"]: r for r in T.breadth(mkts, spec_by, START)}
    rec = {m: v for m, v in raw.get("FRED:USREC", [])}
    spx = {m: v for m, v in prepared["spx"]["rows"]} if "spx" in prepared else {}
    series = []
    for r in b_all:
        e, mk = b_econ.get(r["m"], {}), b_mkt.get(r["m"], {})
        series.append({"m": r["m"], "econ": e.get("better"), "n_econ": e.get("n_better", 0), "markets": mk.get("better"),
                       "all": r["better"], "above": r["above"], "n": r["n_better"],
                       "rec": 1 if (rec.get(r["m"]) or 0) >= 0.5 else 0, "spx": rnd(spx.get(r["m"]), 2)})
    # turns per month since 1996 (held), split by good and bad news
    tbm = {}
    for k, p in prepared.items():
        for mk in p["marks"]:
            if mk["m"] < START or not mk["held"]:
                continue
            tn = T.tone(spec_by[k], mk["dir"] == "up")
            t = tbm.setdefault(mk["m"], {"m": mk["m"], "good": 0, "bad": 0, "neutral": 0})
            t[tn if tn in ("good", "bad") else "neutral"] += 1
    turns_by_month = [tbm[m] for m in sorted(tbm)]

    hi = headline_month(series, "econ", "n_econ")
    head = {}
    if hi is not None:
        h = series[hi]
        prev = series[hi - 3] if hi >= 3 else {}
        b = bucket_of(h["econ"])
        head = {"month": h["m"], "econ": h["econ"], "econ_3m_ago": prev.get("econ"), "n_econ": h["n_econ"],
                "markets": h["markets"], "all": h["all"], "above": h["above"],
                "bucket": TEST["buckets_12m"][b] if b is not None else None,
                "reading": ("strong" if h["econ"] >= HIGH else "weak" if h["econ"] < LOW else "middling")}
        # newer partial months, shown as partial
        head["partial"] = [{"m": x["m"], "econ": x["econ"], "n_econ": x["n_econ"]} for x in series[hi + 1:]]
    doc = {"engine": ENGINE, "version": VERSION, "generated": now.isoformat(), "head": head, "counts": counts,
           "measures": measures, "recent_turns": recent, "breadth": series, "turns_by_month": turns_by_month,
           "test": TEST, "thresholds": {"high": HIGH, "low": LOW, "stale_months": STALE_MONTHS, "hold_months": T.HOLD},
           "source": "Official series as the long view reads them (FRED copies of BLS, BEA, Census, Federal Reserve, "
                     "ICE BofA, Cass, AAR and others; Yahoo month-end closes for markets) through the JustHodl data proxy",
           "missing": sorted(missing or []), "measures_read": len(prepared), "measures_listed": len(specs)}
    log("[build] %d measures, headline %s %s" % (len(prepared), head.get("month"), head.get("econ")))
    return doc


def spy_close(log=print):
    try:
        d = http_json(PROXY + "/yf-ohlc?symbol=SPY&range=5d&interval=1d&nowarehouse=1", timeout=30)
        bars = [b for b in (d or {}).get("bars") or [] if T.is_num(b.get("close"))]
        return float(bars[-1]["close"]) if bars else None
    except Exception as e:  # noqa: BLE001
        log("[spy] %s" % e)
        return None


def log_signal_if_new(doc, price, table=None, log=print):
    h = doc.get("head") or {}
    v = h.get("econ")
    if v is None or not price or LOW <= v < HIGH:
        return 0
    from signals_emit import log_signal
    if table is None:
        import boto3
        table = boto3.resource("dynamodb", region_name="us-east-1").Table("justhodl-signals")
    direction = "UP" if v >= HIGH else "DOWN"
    ok = log_signal(table, SIGNAL_TYPE, "SPY", direction, [91, 182, 365], float(price), confidence=0.5,
                    rationale="%.0f%% of the economy's measures improved over three months (data month %s)" % (v, h["month"]),
                    signal_value="%.1f" % v, metadata={"engine": ENGINE, "data_month": h["month"], "n": h.get("n_econ")})
    log("[signals] %s" % ("logged" if ok else "not logged"))
    return 1 if ok else 0


def run(s3, now=None, dry=False, log=print, raw=None, signals=True):
    now = now or datetime.now(timezone.utc)
    t0 = time.time()
    specs = catalog()
    missing = []
    if raw is None:
        raw, missing = fetch_all(specs, log=log)
    doc = build(raw, specs, now, missing, log=log)
    doc["took_seconds"] = round(time.time() - t0, 1)
    if dry:
        return doc, 0
    body = json.dumps(doc, separators=(",", ":"), allow_nan=False).encode("utf-8")
    s3.put_object(Bucket=BUCKET, Key=DOCUMENT, Body=body, ContentType="application/json", CacheControl="public, max-age=300")
    state = {}
    try:
        state = json.loads(s3.get_object(Bucket=BUCKET, Key=STATE)["Body"].read())
    except Exception:  # noqa: BLE001
        pass
    logged = 0
    month = (doc.get("head") or {}).get("month")
    if signals and month and month != state.get("signal_month"):
        logged = log_signal_if_new(doc, spy_close(log), log=log)
        state["signal_month"] = month
    state.update({"at": now.isoformat(), "month": month, "bytes": len(body), "signals_logged": logged,
                  "measures_read": doc["measures_read"], "missing": len(doc["missing"])})
    s3.put_object(Bucket=BUCKET, Key=STATE, Body=json.dumps(state).encode("utf-8"), ContentType="application/json")
    log("[trend-turns] wrote %s (%d bytes), headline month %s" % (DOCUMENT, len(body), month))
    return doc, logged


def lambda_handler(event=None, context=None):
    import boto3
    event = event or {}
    s3 = boto3.client("s3", region_name="us-east-1")
    doc, logged = run(s3, dry=bool(event.get("dry")), signals=not event.get("no_signals"))
    return {"ok": True, "head": doc["head"].get("month"), "econ": doc["head"].get("econ"), "counts": doc["counts"],
            "measures": doc["measures_read"], "missing": doc["missing"][:10], "signals": logged}
