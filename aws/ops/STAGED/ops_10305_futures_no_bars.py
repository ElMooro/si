"""ops 10305 - futures ids with no bars at all get Yahoo's continuous front month (follow-up to ops 10303).

ops 10303 found most front-month futures (NQ1!, CL1!, ZN1!, 6E1! ...) answer an error because no TradingView bank was ever
saved for them and the directory has no other source for a futures contract; only ids with an old bank could be checked
day by day.  A continuous front-month id (CL1!) and Yahoo's continuous front month (CL=F) are the same instrument by
definition, so where the directory has no bars and Yahoo's are fresh, add the alias without a day-by-day comparison (there is
nothing to compare against), after a sanity check that Yahoo's last close sits within the instrument's usual range.
Khalid, 2026-12-17/18: "Fix and map everything so they can show on my watchlist".
"""

from pathlib import Path
from concurrent.futures import ThreadPoolExecutor
import importlib.util
import json
import statistics
import sys
import time
import urllib.parse
import urllib.request
from datetime import date, datetime, timezone

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
PROXY = "https://justhodl-data-proxy.raafouis.workers.dev"
BUCKET = "justhodl-dashboard-live"
MAP_KEY = "data/warm/free-lanes/alias-map.json"
UA = {"User-Agent": "Mozilla/5.0 (JustHodl personal research)"}


def get(url, timeout=60):
    err = None
    for attempt in range(3):
        try:
            return json.loads(urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=timeout).read())
        except Exception as exc:  # noqa: BLE001
            err = exc
            time.sleep(2 + attempt * 3)
    return {"_error": str(err)[:160]}


def series(i, nocache=False):
    q = {"id": i}
    if nocache:
        q["nocache"] = "1"
    d = get(PROXY + "/series?" + urllib.parse.urlencode(q), timeout=90)
    obs = d.get("obs") or []
    return {str(o[0])[:10]: float(o[1]) for o in obs if o and o[1] is not None}, d


def yahoo(sym):
    d = get(PROXY + "/yf-ohlc?" + urllib.parse.urlencode({"symbol": sym, "range": "2y", "interval": "1d", "nowarehouse": "1"}))
    out = {}
    for b in d.get("bars") or []:
        try:
            out[datetime.fromtimestamp(int(b["time"]), timezone.utc).strftime("%Y-%m-%d")] = float(b["close"])
        except (KeyError, TypeError, ValueError):
            continue
    return out


def age(last):
    try:
        return (date.today() - date.fromisoformat(last)).days
    except Exception:  # noqa: BLE001
        return 9999


def main():
    from ops_report import report
    import boto3
    spec = importlib.util.spec_from_file_location("bsn", ROOT / "scripts/build_std_names.py")
    B = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(B)
    futs = [(root, name, yh, tv) for root, name, yh, tv in B.FUT if yh.endswith("=F")]
    with report("ops_10305_futures_no_bars") as r:
        s3 = boto3.client("s3")
        cur = json.loads(s3.get_object(Bucket=BUCKET, Key=MAP_KEY)["Body"].read())
        amap = cur["map"]
        r.kv(futures=len(futs), map_size_before=len(amap))

        def check(f):
            root, name, yh, tv = f
            mine, d = series(tv)
            last = max(mine) if mine else ""
            if mine and age(last) <= 4:
                return tv, None, "fresh already (last %s)" % last
            if tv.upper() in amap:
                return tv, None, "already in alias map (last %s)" % last
            y = yahoo(yh)
            if not y:
                return tv, None, "Yahoo %s gave no bars" % yh
            ylast = max(y)
            if age(ylast) > 4:
                return tv, None, "Yahoo %s also old (last %s)" % (yh, ylast)
            shared = sorted(set(mine) & set(y))[-30:]
            if not mine and len(y) >= 200:
                closes = [y[k] for k in sorted(y)[-250:]]
                lo, hi = min(closes), max(closes)
                if not (lo > 0 and hi / lo < 6):
                    return tv, None, "Yahoo %s closes look broken (low %s, high %s)" % (yh, lo, hi)
                return tv, {"kind": "yahoo", "symbol": yh, "name": name, "rule": "F",
                            "why": "%s, Yahoo's continuous front month %s (the same contract roll as %s); the directory had no bars for "
                                   "this id, checked %s" % (name, yh, tv, date.today().isoformat())}, "none"
            if len(shared) < 10:
                return tv, None, "only %d shared days with Yahoo %s (directory last %s, %s)" % (
                    len(shared), yh, last or "none", (d.get("error") or d.get("_error") or "")[:80])
            gap = statistics.median(abs(mine[s] - y[s]) / abs(y[s]) for s in shared if y[s])
            if gap > 0.01:
                return tv, None, "closes differ from Yahoo %s: median gap %.2f%% over %d days" % (yh, gap * 100, len(shared))
            return tv, {"kind": "yahoo", "symbol": yh, "name": name, "rule": "F",
                        "why": "%s, Yahoo's continuous front month %s; closes agree with TradingView's (median gap %.2f%% over %d days to %s), "
                               "checked %s" % (name, yh, gap * 100, len(shared), shared[-1], date.today().isoformat())}, last
        found, notes = {}, {}
        with ThreadPoolExecutor(max_workers=4) as ex:
            for tv, e, why in ex.map(check, futs):
                if e:
                    found[tv.upper()] = e
                    r.log("alias %s -> %s (directory last %s)" % (tv, e["symbol"], why))
                else:
                    notes[tv] = why
                    r.log("left %s: %s" % (tv, why))
        r.kv(aliases_added=len(found))
        if found:
            stamp = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
            s3.put_object(Bucket=BUCKET, Key="backups/alias-map-20261218/alias-map-10305-%s.json" % stamp,
                          Body=json.dumps(cur).encode(), ContentType="application/json")
            amap.update(found)
            cur.update(map=amap, built_by=str(cur.get("built_by") or "") + " + ops 10305",
                       built_at=time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()))
            s3.put_object(Bucket=BUCKET, Key=MAP_KEY, Body=json.dumps(cur, indent=1).encode(),
                          ContentType="application/json", CacheControl="no-store")
            r.kv(map_size_after=len(amap))
            time.sleep(660)                                   # free_lanes rereads the map every 10 minutes
            fixed = 0
            for tv in sorted(found):
                root = next(f[0] for f in futs if f[3].upper() == tv)
                got = {}
                for sid in (tv, root + "1!"):
                    mine, d = series(sid, nocache=True)
                    got[sid] = (max(mine) if mine else None, (d.get("source") or d.get("error") or d.get("_error") or "")[:110])
                    time.sleep(1.5)
                ok = got[tv][0] and age(got[tv][0]) <= 4
                fixed += bool(ok)
                r.log("%s %s: %s | %s: %s" % ("FRESH" if ok else "still old", tv, got[tv], root + "1!", got[root + "1!"]))
            r.kv(fresh_after=fixed)


if __name__ == "__main__":
    main()
