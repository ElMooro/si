"""justhodl-sp500-watch 1.0.0 -- the S&P 500 Watch screens for the desktop app's Watch section.

The largest S&P 500 members (by market value) screened daily from their own bars: dumping over a day, a week and a
month; at their year lows and highs; near a ceiling; with a floor under them; biggest and smallest candles; tightest and
most stretched Bollinger bands; double bottoms and double tops (confirmed, formed, about to form).

Data: S&P 500 members, names and sectors from FMP /stable/sp500-constituent; market values from data/stock-order.json
(justhodl-leaders); daily bars from FMP /stable/historical-price-eod/full, answered from the warehouse bank when it
holds the last session (aws/shared/fmp_bankfirst). Output: data/sp500-watch.json. {"dry_run": true} writes nothing.
"""
try:
    from fmp_bankfirst import install as _fmp_bankfirst_install
    _fmp_bankfirst_install()
except Exception:  # noqa: BLE001 - the shim never blocks the engine
    pass

import concurrent.futures as cf
import json
import os
import time
import urllib.error
import urllib.request
from datetime import datetime, timedelta, timezone

import sw_core as C

VERSION = "1.0.0"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
OUT_KEY = "data/sp500-watch.json"
ORDER_KEY = "data/stock-order.json"
BASE = "https://financialmodelingprep.com/stable"
BIG_N = 200          # the largest 200 members by market value
THREADS = 8


def now_iso():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def fmp(path, params=""):
    key = os.environ.get("FMP_KEY", "")
    url = f"{BASE}/{path}?apikey={key}{params}"
    for attempt in range(3):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "JustHodl-SP500Watch/1.0"})
            with urllib.request.urlopen(req, timeout=30) as r:
                return json.loads(r.read().decode("utf-8"))
        except urllib.error.HTTPError as e:
            if e.code == 429:
                time.sleep(1 + attempt * 3)
                continue
            return None
        except Exception:  # noqa: BLE001
            time.sleep(0.5 + attempt)
    return None


def members():
    data = fmp("sp500-constituent")
    out = {}
    for r in data if isinstance(data, list) else []:
        t = str((r or {}).get("symbol") or "").strip().upper()
        if t:
            out[t] = {"n": str(r.get("name") or ""), "sec": str(r.get("sector") or "")}
    return out


def bars_of(t, since):
    data = fmp("historical-price-eod/full", f"&symbol={t}&from={since}")
    rows = data if isinstance(data, list) else (data or {}).get("historical") if isinstance(data, dict) else None
    out = []
    for r in rows or []:
        try:
            out.append({"d": str(r["date"])[:10], "o": float(r["open"]), "h": float(r["high"]), "l": float(r["low"]),
                        "c": float(r["close"]), "v": float(r.get("volume") or 0)})
        except (KeyError, TypeError, ValueError):
            continue
    out.sort(key=lambda b: b["d"])
    return out


def caps_from(s3):
    try:
        doc = json.loads(s3.get_object(Bucket=BUCKET, Key=ORDER_KEY)["Body"].read())
        return {k.upper(): v for k, v in (doc.get("caps_musd") or {}).items() if isinstance(v, (int, float))}
    except Exception as e:  # noqa: BLE001
        print(f"[sp500-watch] no market values: {type(e).__name__}")
        return {}


def build(mem, caps, fetch):
    """mem {t:{n,sec}}, caps {t: $M}, fetch(t) -> bars. Returns the document."""
    alias = {t: t.replace(".", "-") for t in mem}
    def cap(t):
        return caps.get(t) or caps.get(t.replace("-", ".")) or caps.get(t.replace(".", "-"))
    ranked = sorted([t for t in mem if cap(t)], key=lambda t: -cap(t))
    big = ranked[:BIG_N]
    meta = {t: {**mem[t], "cap_b": cap(t) / 1000.0} for t in big}
    spy = fetch("SPY")
    reads, missing = [], []
    with cf.ThreadPoolExecutor(THREADS) as ex:
        futs = {ex.submit(fetch, alias[t]): t for t in big}
        for f in cf.as_completed(futs):
            t = futs[f]
            try:
                r = C.stock_read(t, f.result() or [], spy)
            except Exception as e:  # noqa: BLE001
                print(f"[sp500-watch] {t}: {type(e).__name__}: {e}")
                r = None
            (reads.append(r) if r else missing.append(t))
    if len(reads) < 50:
        raise RuntimeError(f"only {len(reads)} stocks read")
    as_of = max(r["as_of"] for r in reads)
    fresh = [r for r in reads if r["as_of"] == as_of]
    stale = sorted(r["t"] for r in reads if r["as_of"] != as_of)
    sc = C.screens(fresh, meta)
    lists = [{"id": k, **sc[k]} for k in C.SCREEN_ORDER if k in sc]
    spy_r = C.stock_read("SPY", spy) if spy else None
    return {
        "engine": "justhodl-sp500-watch", "version": VERSION, "generated_at": now_iso(), "as_of": as_of,
        "universe": {"members": len(mem), "screened": len(fresh), "rule": f"the largest {BIG_N} S&P 500 members by market value",
                     "missing": sorted(missing), "stale": stale},
        "spy": {"px": spy_r["px"], "d1": spy_r["d1"], "w1": spy_r["w1"], "m1": spy_r["m1"]} if spy_r else None,
        "lists": lists,
        "sources": ["FMP S&P 500 members", "FMP daily bars (warehouse bank first)", "market values: justhodl-leaders"],
        "note": "Screens read price only. They describe what each chart shows today; they are not a recommendation.",
    }


def lambda_handler(event=None, context=None):
    import boto3
    event = event or {}
    s3 = boto3.client("s3")
    mem = members()
    if len(mem) < 400:
        raise RuntimeError(f"S&P 500 members not read ({len(mem)})")
    since = (datetime.now(timezone.utc) - timedelta(days=400)).strftime("%Y-%m-%d")
    doc = build(mem, caps_from(s3), lambda t: bars_of(t, since))
    summary = {x["id"]: x["n"] for x in doc["lists"]}
    print(json.dumps({"as_of": doc["as_of"], "screened": doc["universe"]["screened"], "lists": summary}))
    if not event.get("dry_run"):
        s3.put_object(Bucket=BUCKET, Key=OUT_KEY, Body=json.dumps(doc, separators=(",", ":")).encode(),
                      ContentType="application/json", CacheControl="max-age=300")
    try:
        from fmp_bankfirst import print_stats
        print_stats()
    except Exception:  # noqa: BLE001
        pass
    return {"ok": True, "as_of": doc["as_of"], "screened": doc["universe"]["screened"], "lists": summary, "written": not event.get("dry_run")}
