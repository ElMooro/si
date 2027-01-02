"""justhodl-crisis-alarm: one alarm with three levels, read by every page that suggests buys, the phone app and the Windows app.

Khalid, 2027-01-02: no stock or ETF buys while the dollar index rises in Copp; the dollar and ICE BofA CCC "semiworst" both rising is "a major major
warning sign"; and "sofr repo rate starting to spike overnight is your final straw to flash red crisis and to suggest to go all inncash immediately".
The rules are in ca_core.py, the test since 1996 in ca_test.py, the words in ca_build.py. Buys themselves are closed by the Copp switch
(aws/shared/copp_gate.py, data/copp-gate.json), which has the dollar in it: this engine reads that switch and never writes it.

Reads   data/copp-gate.json; the dollar index, the S&P 500 and its version with dividends as his chart reads them (data proxy, Yahoo);
        ICE BofA CCC yield to worst and spread, the Fed's range, interest on reserves and 3-month bills (our warehouse's long history, FRED for the newest days);
        SOFR from the New York Fed itself, and its dealer survey of 1998-2018 (data/repo-history/GC_SURVEY.json); six other stress engines' answers
Keeps   crisis-alarm-bank/v1/rows.json.gz (private): the last good copy of every source
Writes  data/crisis-alarm.json (small, what the banners read), data/crisis-alarm/history.json (the page), data/crisis-alarm/day/<day>.json (six past days)
Once a day, 13:25 UTC, after SOFR is out (8:00 in New York) and the Copp switch has run (12:05). Starts nothing, trades nothing, sends nothing."""
import gzip
import json
import os
import time
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor

import ca_build as B
import ca_core as C
import jh_pass  # noqa: F401  (the site's sign-in door)

BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
DOC, HIST, DAY, BANK = "data/crisis-alarm.json", "data/crisis-alarm/history.json", "data/crisis-alarm/day/%s.json", "crisis-alarm-bank/v1/rows.json.gz"
PROXY = "https://justhodl-data-proxy.raafouis.workers.dev"
NYFED = "https://markets.newyorkfed.org/api/rates/secured/sofr/last/20.json"
FRED = "https://api.stlouisfed.org/fred/series/observations?file_type=json&series_id=%s&observation_start=%s&api_key=%s"
SERIES = {"ccc": "BAMLH0A3HYCSYTW", "oas": "BAMLH0A3HYC", "bills": "DTB3", "iorb": "IORB", "sofr": "SOFR", "tar": "DFEDTAR", "top": "DFEDTARU", "low": "DFEDTARL"}
ENDED = ("tar",)
LEAST = {"dxy": 10000, "spx": 10000, "total": 9000, "ccc": 7000, "oas": 7000, "bills": 10000, "iorb": 1000, "sofr": 1500, "tar": 9000, "top": 5000, "low": 5000, "gc": 4900}
OTHERS = {"risk": "data/risk-on-off.json", "crisis": "data/crisis-score.json", "money": "data/money-markets.json", "repo": "data/repo-market.json", "board": "data/alarm-board.json", "plumb": "data/plumbing-gauges.json"}


def raw(s3, key):
    b = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
    return json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)


def web(url, tries=3):
    for k in range(tries):
        try:
            q = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0 (JustHodl research)", "Accept-Encoding": "gzip"})
            with urllib.request.urlopen(q, timeout=60) as f:
                b = f.read()
            return json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)
        except Exception as exc:  # noqa: BLE001
            if k == tries - 1:
                raise RuntimeError(type(exc).__name__) from None          # an address may hold a key: never in a message
            time.sleep(3 * (k + 1))


def bars(sym):
    return [(int(x["time"] // 86400), x["close"]) for x in web(PROXY + "/yf-ohlc?range=max&interval=1d&nowarehouse=1&symbol=" + urllib.parse.quote(sym, safe="")).get("bars") or [] if x.get("close")]


def fred_key():
    from managed_secret import managed_secret
    return managed_secret(("FRED_API_KEY", "FRED_KEY"), ("/justhodl/fred/api-key",))


def series(sid, tail=True):
    """our warehouse's whole history, and FRED's own newest days over it"""
    rows = {C.DN(d): float(v) for d, v in web(PROXY + "/series?id=FRED:" + sid).get("obs") or [] if v is not None}
    if tail:
        try:
            for x in web(FRED % (sid, C.ISO(max(rows) - 20), fred_key()))["observations"]:
                if x["value"] not in (".", ""):
                    rows[C.DN(x["date"])] = float(x["value"])
        except Exception as exc:  # noqa: BLE001 - the warehouse has its own daily refresh
            print("[crisis-alarm] newest days of %s: %s" % (sid, exc))
    return sorted(rows.items())


def sofr():
    rows = dict(series("SOFR"))
    try:
        for x in web(NYFED).get("refRates") or []:
            if x.get("percentRate") is not None:
                rows[C.DN(x["effectiveDate"])] = float(x["percentRate"])
    except Exception as exc:  # noqa: BLE001
        print("[crisis-alarm] New York Fed: %s" % exc)
    return sorted(rows.items())


def gather(s3, today):
    """every source, or its last good copy. -> (rows by name, what was kept)"""
    try:
        old = raw(s3, BANK)
    except Exception:  # noqa: BLE001 - the first run has none
        old = {}

    def survey():
        d = raw(s3, "data/repo-history/GC_SURVEY.json")
        return [(C.DN(a), v) for a, v in zip(d["dates"], d["values"]) if v is not None]
    jobs = {"dxy": lambda: bars("DX-Y.NYB"), "spx": lambda: bars("^GSPC"), "total": lambda: bars("^SP500TR"), "gc": survey, "sofr": sofr}
    for k, sid in SERIES.items():
        jobs.setdefault(k, lambda sid=sid, k=k: series(sid, k not in ENDED))
    got, kept = {}, []
    with ThreadPoolExecutor(6) as ex:
        runs = {k: ex.submit(f) for k, f in jobs.items()}
        for k, f in runs.items():
            have = [tuple(x) for x in old.get(k) or []]
            try:
                new = f.result()
                if len(new) < LEAST[k] or (have and new[-1][0] < have[-1][0]):
                    raise RuntimeError("%d rows" % len(new))
                got[k] = new
            except Exception as exc:  # noqa: BLE001
                print("[crisis-alarm] %s: %s, copy of %d rows" % (k, exc, len(have)))
                got[k] = have
                kept.append(k)
    now = C.DN(today)
    for k in got:                                                      # a day that is still running is not a close
        if k in ("dxy", "spx", "total"):
            got[k] = [x for x in got[k] if x[0] < now]
    return got, kept


def inputs(got):
    first = got["sofr"][0][0] if got["sofr"] else 10 ** 6
    rate = {d: v for d, v in got["gc"] if d < first}
    rate.update(got["sofr"])
    return {"dxy": got["dxy"], "ccc": got["ccc"], "oas": got["oas"], "spx": got["spx"], "total": got["total"], "bills": got["bills"], "iorb": got["iorb"], "rate": rate,
            "top": {**dict(got["tar"]), **dict(got["top"])}, "low": {**dict(got["tar"]), **dict(got["low"])}}


def run(s3, now=None, write=True):
    t0 = time.time()
    now = now or t0
    today, made = time.strftime("%Y-%m-%d", time.gmtime(now)), time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(now))
    got, kept = gather(s3, today)
    for k in ("dxy", "spx", "total", "gc", "bills"):
        if not got[k]:
            raise RuntimeError("no %s at all: the last alarm stays, and turns stale by itself" % k)

    def maybe(key):
        try:
            return raw(s3, key)
        except Exception:  # noqa: BLE001
            return None
    with ThreadPoolExecutor(7) as ex:
        gate = ex.submit(maybe, "data/copp-gate.json")
        docs = {k: ex.submit(maybe, v) for k, v in OTHERS.items()}
        gate, docs = gate.result(), {k: f.result() for k, f in docs.items()}
    doc, hist, days = B.build(today, made, inputs(got), gate, B.others_from(docs))
    doc["sources"] = hist["sources"] = [{"name": "Yahoo Finance", "url": "https://finance.yahoo.com/", "what": "the dollar index and the S&P 500, the same bars as on the chart"},
                                       {"name": "FRED", "url": "https://fred.stlouisfed.org/series/BAMLH0A3HYCSYTW", "what": "ICE BofA CCC & Lower US High Yield Index, semi-annual yield to worst and spread; the Fed's range"},
                                       {"name": "New York Fed", "url": "https://www.newyorkfed.org/markets/reference-rates/sofr", "what": "SOFR since April 2018, the dealers' repo survey from 1998 to 2018"}]
    doc["copies"] = kept
    doc["same_as_switch"] = bool(gate) and ((gate.get("market") or {}).get("dxy") or {}).get("s") == {"rising": "r", "falling": "f"}.get(doc["readings"][0]["state"])
    doc["seconds"] = round(time.time() - t0, 1)
    if write:
        def put(key, body, public=True):
            b = gzip.compress(json.dumps(body, separators=(",", ":"), allow_nan=False).encode(), 6)
            s3.put_object(Bucket=BUCKET, Key=key, Body=b, ContentType="application/json", ContentEncoding="gzip", CacheControl="public, max-age=300" if public else "no-store")
        put(BANK, got, public=False)
        for d, x in days.items():
            put(DAY % d, x)
        put(HIST, hist)
        put(DOC, doc)
    return doc, hist, days


def lambda_handler(event=None, context=None):
    import boto3
    doc, _, _ = run(boto3.client("s3", region_name="us-east-1"))
    out = {"level": doc["level"], "since": doc["since"], "readings": {r["id"]: [r["state"], r["since"], r["value"], r["date"]] for r in doc["readings"]}, "same_as_switch": doc["same_as_switch"], "copies": doc["copies"], "seconds": doc["seconds"]}
    print(json.dumps(out))
    return out
