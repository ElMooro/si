"""justhodl-return-outlook 1.0.3: what the S&P 500 is likely to do over the next 1 month, 6 months and 1 year,
judged from what it did after past months that looked like today.

Khalid, 2026-12-13: "You should also add in watch: where system would anazlyze and predict return over 1m , 6, 1
year based on history."

Method in ro_core (docstring). Inputs, all free and monthly:
  S&P 500 month-end closes since 1927 (Yahoo through the JustHodl data proxy; the newest close from the world
  indices bank when fresher), and from FRED: Baa minus 10-year Treasury (BAA10YM), 10-year yield (GS10), 3-month
  bill (TB3MS), fed funds (FEDFUNDS), unemployment (UNRATE), market value of company stock (Fed Z.1, NCBEILQ027S)
  and GDP. Shown alongside but not used in the calls: VIX (VIXCLS) and the high-yield spread (BAMLH0A0HYM2).

Writes data/return-outlook.json (public), data/return-outlook/history.json (public: the S&P 500 monthly and every
call since 1975 next to what happened) and data/return-outlook/_state.json. No signal is logged.
"""
from __future__ import annotations
try:  # FRED first, the publisher's own number when FRED is missing or late (aws/shared/direct_stand_in)
    import direct_stand_in  # noqa: F401
except Exception:  # noqa: BLE001 - it never blocks the engine
    pass
try:  # the site's sign-in door (aws/shared/jh_pass): our own addresses are told who is asking
    import jh_pass  # noqa: F401
except Exception:  # noqa: BLE001 - never blocks the engine
    pass

from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import gzip
import json
import os
import time
import urllib.parse
import urllib.request

import ro_core as C

ENGINE = "justhodl-return-outlook"
VERSION = "1.0.3"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
DOCUMENT = "data/return-outlook.json"
HISTORY = "data/return-outlook/history.json"
STATE = "data/return-outlook/_state.json"
PROXY = "https://justhodl-data-proxy.raafouis.workers.dev"
BANK_SPX = "world-indices-bank/%5EGSPC.json.gz"
UA = "JustHodl-ReturnOutlook/1.0"

FRED = {
    "baa10y": ("BAA10YM", "avg"), "gs10": ("GS10", "avg"), "tb3": ("TB3MS", "avg"), "ff": ("FEDFUNDS", "avg"),
    "unrate": ("UNRATE", "avg"), "equities": ("NCBEILQ027S", "last"), "gdp": ("GDP", "last"),
    "vix": ("VIXCLS", "avg"), "hy": ("BAMLH0A0HYM2", "avg"),
}
SOURCES = {
    "spx": "S&P 500 month-end close (Yahoo Finance through the JustHodl data proxy; newest close from Financial Modeling Prep; months the closes do not reach from Robert Shiller's monthly data, scaled to the closes)",
    "baa10y": "FRED BAA10YM, Moody's Baa company bond yield minus the 10-year Treasury",
    "gs10": "FRED GS10, 10-year Treasury yield", "tb3": "FRED TB3MS, 3-month Treasury bill",
    "ff": "FRED FEDFUNDS, effective fed funds rate", "unrate": "FRED UNRATE, BLS unemployment rate",
    "equities": "FRED NCBEILQ027S, Federal Reserve Z.1 market value of company stock",
    "gdp": "FRED GDP, BEA nominal GDP", "vix": "FRED VIXCLS, Cboe VIX", "hy": "FRED BAMLH0A0HYM2, ICE BofA high-yield spread",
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
            time.sleep(2 * (k + 1))
    raise last


_FRED_KEY = None


def fred_key():
    """FRED's own key from managed configuration (SSM), never from source; "" when not configured."""
    global _FRED_KEY
    if _FRED_KEY is None:
        try:
            from managed_secret import managed_secret
            _FRED_KEY = managed_secret(("FRED_API_KEY", "FRED_KEY"), ("/justhodl/fred/api-key",)) or ""
        except Exception:  # noqa: BLE001
            _FRED_KEY = ""
    return _FRED_KEY


def fred_direct(sid, how):
    key = fred_key()
    if not key:
        raise RuntimeError("no FRED key configured")
    url = "https://api.stlouisfed.org/fred/series/observations?" + urllib.parse.urlencode(
        {"series_id": sid, "api_key": key, "file_type": "json", "observation_start": "1920-01-01"})
    d = http_json(url, timeout=45)
    obs = [[o.get("date"), o.get("value")] for o in (d or {}).get("observations") or [] if o.get("value") not in (None, ".")]
    return C.to_monthly(obs, how)


def fred(sid, how):
    """FRED straight from St. Louis first (so the engine does not depend on the data proxy), the proxy as backup."""
    try:
        rows = fred_direct(sid, how)
        if rows:
            return rows
    except Exception as e:  # noqa: BLE001
        print("[fred] %s direct: %s; trying the proxy" % (sid, str(e)[:80]))
    d = http_json(PROXY + "/series?id=" + urllib.parse.quote("FRED:" + sid))
    obs = [o if isinstance(o, list) else [o.get("date"), o.get("value")] for o in (d or {}).get("obs") or []]
    return C.to_monthly(obs, how)


def spx_yahoo_direct():
    """Yahoo's own chart answer for ^GSPC (monthly closes since 1927), read straight from the Lambda."""
    u = "https://query1.finance.yahoo.com/v8/finance/chart/%5EGSPC?range=max&interval=1mo"
    req = urllib.request.Request(u, headers={"User-Agent": "Mozilla/5.0 (JustHodl research)", "Accept": "application/json"})
    with urllib.request.urlopen(req, timeout=60) as resp:
        j = json.loads(resp.read())
    r0 = ((j.get("chart") or {}).get("result") or [{}])[0]
    ts = r0.get("timestamp") or []
    cl = (((r0.get("indicators") or {}).get("quote") or [{}])[0]).get("close") or []
    pairs = [[datetime.fromtimestamp(int(t), timezone.utc).strftime("%Y-%m-%d"), c] for t, c in zip(ts, cl) if c is not None]
    return C.to_monthly(pairs, "last")


SHILLER_CSV = "https://raw.githubusercontent.com/datasets/s-and-p-500/main/data/data.csv"


def spx_shiller():
    """Robert Shiller's monthly S&P composite since 1871 (monthly average of daily closes), from the public
    datasets/s-and-p-500 copy of his data. Used only for months before the month-end close series starts,
    scaled to it where the two overlap."""
    req = urllib.request.Request(SHILLER_CSV, headers={"User-Agent": UA})
    with urllib.request.urlopen(req, timeout=60) as resp:
        text = resp.read().decode("utf-8", "replace")
    pairs = []
    for line in text.splitlines()[1:]:
        cells = line.split(",")
        if len(cells) >= 2 and cells[1].strip():
            pairs.append([cells[0][:10], cells[1]])
    return C.to_monthly(pairs, "last")


def splice_before(closes, older, overlap=24):
    """Put the older series in front of closes, scaled by the median ratio over their first shared months."""
    if not closes or not older:
        return closes
    first = min(closes)
    shared = [m for m in sorted(closes) if m in older and older[m]][:overlap]
    if len(shared) < 6:
        return closes
    ratios = sorted(closes[m] / older[m] for m in shared)
    k = ratios[len(ratios) // 2]
    out = {m: v * k for m, v in older.items() if m < first}
    out.update(closes)
    return dict(sorted(out.items()))


def spx_yahoo():
    """Deep S&P 500 month-end closes: the data proxy first, Yahoo direct when the proxy answers short or not at all."""
    rows = {}
    try:
        d = http_json(PROXY + "/yf-ohlc?symbol=%s&range=max&interval=1mo&nowarehouse=1" % urllib.parse.quote("^GSPC"))
        pairs = [[datetime.fromtimestamp(int(b.get("time") or 0), timezone.utc).strftime("%Y-%m-%d"), b.get("close")]
                 for b in (d or {}).get("bars") or []]
        rows = C.to_monthly(pairs, "last")
    except Exception as e:  # noqa: BLE001
        print("[spx] proxy: %s" % str(e)[:80])
    if len(rows) < 600:
        try:
            direct = spx_yahoo_direct()
            if len(direct) > len(rows):
                rows = direct
        except Exception as e:  # noqa: BLE001
            print("[spx] Yahoo direct: %s" % str(e)[:80])
    return rows


def spx_bank(s3):
    if s3 is None:
        return {}
    try:
        raw = s3.get_object(Bucket=BUCKET, Key=BANK_SPX)["Body"].read()
        rows = json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
        rows = rows.get("rows") if isinstance(rows, dict) else rows
        pairs = []
        for r in rows or []:
            if isinstance(r, dict):
                pairs.append([r.get("date"), r.get("close", r.get("adjClose"))])
            elif isinstance(r, (list, tuple)) and len(r) >= 2:
                pairs.append([r[0], r[-1] if len(r) == 2 else r[4] if len(r) > 4 else r[1]])
        return C.to_monthly(sorted(pairs, key=lambda p: str(p[0])), "last")
    except Exception:  # noqa: BLE001
        return {}


def fetch_all(s3, log=print):
    data, missing = {}, []

    def one(item):
        key, (sid, how) = item
        try:
            return key, fred(sid, how), None
        except Exception as e:  # noqa: BLE001
            return key, None, str(e)[:100]

    with ThreadPoolExecutor(max_workers=3) as ex:
        for key, rows, err in ex.map(one, FRED.items()):
            if rows:
                data[key] = rows
            else:
                missing.append("%s (FRED %s): %s" % (key, FRED[key][0], err or "empty"))
    try:
        spx = spx_yahoo()
    except Exception as e:  # noqa: BLE001
        spx = {}
        missing.append("spx (Yahoo): %s" % str(e)[:100])
    if len(spx) < 600:
        missing.append("spx deep history (Yahoo): only %d months" % len(spx))
    bank = spx_bank(s3)
    for m, v in bank.items():           # the bank's newer or same-month closes win (daily, freshest)
        if not spx or m >= max(spx):
            spx[m] = v
    if spx and bank:
        for m in sorted(bank):
            if m not in spx:
                spx[m] = bank[m]
    if spx and min(spx) > "1950-01":
        try:
            n0 = len(spx)
            spx = splice_before(spx, spx_shiller())
            log("[spx] Shiller monthly averages added: %d months, now from %s" % (len(spx) - n0, min(spx)))
            missing[:] = [x for x in missing if not x.startswith("spx deep history")]
        except Exception as e:  # noqa: BLE001
            print("[spx] Shiller: %s" % str(e)[:80])
    data["spx"] = dict(sorted(spx.items()))
    log("[fetch] %d FRED series, S&P 500 %s months (%s to %s); missing %s" % (
        len(data) - 1, len(spx), min(spx) if spx else "-", max(spx) if spx else "-", missing))
    return data, missing


def r(v, n=2):
    return None if not C.is_num(v) else round(v, n)


def build(data, now_iso):
    spx = data["spx"]
    last = max(spx)
    feats = C.build_features(data, last)
    ok = C.complete(feats)
    if not ok:
        raise RuntimeError("no month has every reading")
    now = max(ok)
    hist, test = C.walk_forward(ok, spx, last)
    th = C.thirds(ok, spx)
    horizons = {}
    for key, k in C.HORIZONS:
        c = C.call(ok, spx, now, k)
        if not c:
            continue
        horizons[key] = {
            "months": k, "expected": r(c["expected"]), "prob_up": r(c["prob_up"], 0),
            "range_low": r(c["p10"]), "middle": r(c["p50"]), "range_high": r(c["p90"]),
            "look_alike_mean": r(c["look_alike_mean"]), "look_alike_up": r(c["look_alike_up"], 0),
            "usual": r(c["base_mean"]), "usual_up": r(c["base_up"], 0), "months_of_history": c["pool"],
            "verdict": C.verdict(key, c["expected"], c["base_mean"]), "record": C.reliability(test.get(key)),
            "analogs": c["analogs"],
        }
    cur = ok[now]
    c12 = C.call(ok, spx, now, 12) or {}
    c6 = C.call(ok, spx, now, 6) or {}
    z = c12.get("z") or {}
    factors = []
    for key, label, high in C.FACTORS:
        t = th.get(key)
        g = C.which_third(t, cur.get(key))
        row = {"key": key, "label": label, "high_means": high, "now": r(cur.get(key)), "z": r(z.get(key)),
               "third": g, "cuts": [r(x) for x in (t or {}).get("cuts", [])],
               "push_12m": r((c12.get("pushes") or {}).get(key)), "push_6m": r((c6.get("pushes") or {}).get(key))}
        if t:
            row["groups"] = {gg: {kk: (r(vv, 1) if isinstance(vv, float) else vv) for kk, vv in res.items()}
                             for gg, res in t["groups"].items()}
            row["series"] = [[m, r(ok[m][key])] for m in sorted(ok) if m >= "1990-01"]
        factors.append(row)
    analogs = []
    for m in (horizons.get("12m") or {}).get("analogs", [])[:15]:
        analogs.append({"month": m, "spx": r(spx.get(m)), "next_1m": r(C.forward(spx, m, 1)),
                        "next_6m": r(C.forward(spx, m, 6)), "next_12m": r(C.forward(spx, m, 12)),
                        "trend": r(ok[m]["trend"], 1), "credit": r(ok[m]["credit"], 2), "curve": r(ok[m]["curve"], 2)})
    for h in horizons.values():
        h["analogs"] = h["analogs"][:30]
    extras = {}
    for key in ("vix", "hy"):
        s = data.get(key) or {}
        if s:
            mm = max(s)
            extras[key] = {"month": mm, "value": r(s[mm]), "source": SOURCES[key]}
    calls = []
    for m in sorted(hist):
        h = hist[m]
        calls.append([m, r(spx.get(m)), r(h.get("1m"), 2), r(h.get("1m_actual"), 2), r(h.get("6m"), 2),
                      r(h.get("6m_actual"), 2), r(h.get("12m"), 2), r(h.get("12m_actual"), 2), r(h.get("12m_up"), 0)])
    rest = [[m, r(spx[m])] for m in sorted(spx) if m >= "1950-01"]
    t_out = {}
    for key, per in test.items():
        t_out[key] = {era: ({kk: r(vv) for kk, vv in st.items()} if st else None) for era, st in per.items()}
    h12 = horizons.get("12m") or {}
    head = {
        "as_of": now, "spx": r(spx.get(now)), "spx_month": last,
        "headline": "1 month %+.1f%%, 6 months %+.1f%%, 1 year %+.1f%%" % (
            (horizons.get("1m") or {}).get("expected") or 0, (horizons.get("6m") or {}).get("expected") or 0,
            h12.get("expected") or 0) if len(horizons) == 3 else None,
        "verdict_12m": h12.get("verdict"), "prob_up_12m": h12.get("prob_up"),
    }
    doc = {
        "engine": ENGINE, "version": VERSION, "generated": now_iso, "head": head, "horizons": horizons,
        "factors": factors, "analogs": analogs, "test": t_out, "extras": extras,
        "method": {
            "look_alikes": C.K, "apart_months": C.GAP, "ridge_shrink": C.LAMBDA, "test_from": C.TEST_FROM,
            "eras": ["%s to %s" % (a[:4], b[:4]) for a, b in C.ERAS], "verdict_band_pp": C.VERDICT_BAND,
            "returns": "S&P 500 price change, dividends not included",
            "text": "Ten readings describe each month since the 1950s. Today is matched with the 30 past months that looked "
                    "most like it (kept at least 3 months apart), and the outlook is halfway between what the S&P 500 did "
                    "after them and its usual result. The same rule was run month by month from 1975 using only what was "
                    "known at the time, and scored against what came next.",
        },
        "sources": SOURCES,
    }
    history = {"engine": ENGINE, "generated": now_iso,
               "calls_columns": ["month", "spx", "call_1m", "actual_1m", "call_6m", "actual_6m", "call_12m", "actual_12m", "prob_up_12m"],
               "calls": calls, "spx": rest}
    return doc, history


def run(s3, now=None, data=None, log=print, dry=False):
    t0 = time.time()
    now = now or datetime.now(timezone.utc)
    missing = []
    if data is None:
        data, missing = fetch_all(s3, log)
    need = ("spx", "baa10y", "gs10", "tb3", "ff", "unrate", "equities", "gdp")
    gone = [k for k in need if not data.get(k)]
    if gone:
        raise RuntimeError("missing inputs: %s (%s)" % (gone, missing))
    doc, history = build(data, now.isoformat())
    doc["missing"] = missing
    doc["took_seconds"] = round(time.time() - t0, 1)
    if dry or s3 is None:
        return doc, history
    s3.put_object(Bucket=BUCKET, Key=DOCUMENT, Body=json.dumps(doc, separators=(",", ":")).encode(),
                  ContentType="application/json", CacheControl="max-age=300")
    s3.put_object(Bucket=BUCKET, Key=HISTORY, Body=json.dumps(history, separators=(",", ":")).encode(),
                  ContentType="application/json", CacheControl="max-age=900")
    s3.put_object(Bucket=BUCKET, Key=STATE, Body=json.dumps({"last_run": now.isoformat(), "as_of": doc["head"]["as_of"],
                  "headline": doc["head"].get("headline"), "missing": missing}).encode(), ContentType="application/json")
    log("[done] %s; %s" % (doc["head"].get("headline"), doc["took_seconds"]))
    return doc, history


def lambda_handler(event=None, context=None):
    import boto3
    event = event or {}
    s3 = boto3.client("s3", region_name="us-east-1")
    doc, _ = run(s3, dry=bool(event.get("dry")))
    return {"ok": True, "as_of": doc["head"]["as_of"], "headline": doc["head"].get("headline"),
            "missing": doc.get("missing"), "took": doc.get("took_seconds")}
