"""ops 15801 - the bond history behind the emerging and frontier bond baskets (Khalid Dec 23 03:47 UTC).

BlackRock's own dated holdings of its dollar emerging-market bond funds (EMB, EMHY) and its local-currency one (LEMB), read
with justhodl-em-baskets' own reader: every month end since each fund began and every session of the last 13 months, about one
request a second, a day already kept is never asked again.  Kept in the engine's private bank (em-baskets-bank/v1/), with a
copy in this task's working folder that the engine's first run removes.  Also: which frontier bond funds have a public price
history, and the first years of the BIS's month-end exchange rates."""
import gzip
import json
import pathlib
import sys
import threading
import time
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from datetime import date, timedelta

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws/lambdas/justhodl-em-baskets/source"))
import eb_core as C  # noqa: E402
import eb_holdings as H  # noqa: E402

BUCKET, DEV, BANK = "justhodl-dashboard-live", "data/em-baskets/_dev/", "em-baskets-bank/v1/"
UA = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0 Safari/537.36", "Accept-Encoding": "gzip"}
gate, last = threading.Lock(), [0.0]


def paced(gap):
    with gate:
        w = last[0] + gap - time.time()
        if w > 0:
            time.sleep(w)
        last[0] = time.time()


def ask(url, timeout=60, tries=3, gap=0.0):
    err = None
    for k in range(tries):
        if gap:
            paced(gap)
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=timeout) as r:
                b = r.read()
                return gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b
        except Exception as ex:  # noqa: BLE001
            err = ex
            if getattr(ex, "code", 500) in (403, 404):
                break
            time.sleep(5 * (k + 1))
    raise RuntimeError(repr(err)[:120])


def last_weekday(m):
    d = date.fromisoformat(C.month_end(m))
    while d.weekday() > 4:
        d -= timedelta(days=1)
    return d


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", "us-east-1")
    t0, today = time.time(), date(2026, 12, 22)

    def put(key, doc):
        b = gzip.compress(json.dumps(doc, separators=(",", ":")).encode(), 6)
        s3.put_object(Bucket=BUCKET, Key=key, Body=b, ContentType="application/gzip", CacheControl="no-cache")
        return len(b)

    def get(key):
        try:
            return json.loads(gzip.decompress(s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()))
        except Exception:  # noqa: BLE001
            return None

    with report("ops_15801_em_baskets_holdings") as r:
        r.heading("Holdings by date")
        for fund in ("EMB", "EMHY", "LEMB"):
            bank = get(BANK + "h/%s.json.gz" % fund) or {}
            want = []
            for m in C.months_between(H.FROM[fund], "2026-11"):
                d = last_weekday(m)
                want.append([(d - timedelta(days=k)).isoformat() for k in range(0, 4) if (d - timedelta(days=k)).weekday() < 5])
            if fund != "LEMB":
                d = date(2025, 11, 28)
                while d <= today:
                    if d.weekday() < 5:
                        want.append([d.isoformat()])
                    d += timedelta(days=1)
            odd, none = {}, []

            def one(days):
                """the first of these days the fund has holdings for (a month end can be a holiday)"""
                if any(x in bank for x in days):
                    return
                for x in days:
                    if time.time() - t0 > 1500:
                        return
                    try:
                        got, rows, o = H.read(json.loads(ask(H.url(fund, x), gap=0.75)))
                    except Exception as ex:  # noqa: BLE001
                        none.append("%s %s" % (x, repr(ex)[:60]))
                        return
                    if got == x and rows:
                        bank[x] = rows
                        for k, v in o.items():
                            odd[k] = odd.get(k, 0) + v
                        return
                none.append(days[0] + " none")
            with ThreadPoolExecutor(4) as ex:
                list(ex.map(one, want))
            n = put(BANK + "h/%s.json.gz" % fund, bank)
            put(DEV + "h_%s.json.gz" % fund, bank)
            ds = sorted(bank)
            r.log("%s: %d days kept, %s to %s, %d KB; not known: %s; no answer: %d %s; %.0f s" % (fund, len(ds), ds[0] if ds else None, ds[-1] if ds else None, n // 1024, odd, len(none), none[:6], time.time() - t0))

        r.heading("Frontier bond funds with a public price history")
        found = {}
        for q in ("LU0501220262", "LU0501220429", "LU0501220775", "LU0963865083", "LU0963865166", "LU0963865836", "LU1725895616", "LU2360316595", "LU2596346796", "LU2930101451",
                  "LU3038555309", "Global Evolution Frontier Markets", "abrdn Frontier Markets Bond", "Aktia Frontier Bond", "Ashmore Frontier", "Frontier Markets Bond Fund", "Frontier Local"):
            try:
                for x in json.loads(ask("https://query2.finance.yahoo.com/v1/finance/search?quotesCount=30&newsCount=0&q=" + urllib.parse.quote(q))).get("quotes", []):
                    if x.get("quoteType") in ("MUTUALFUND", "ETF"):
                        found[x["symbol"]] = x.get("longname") or x.get("shortname")
            except Exception as ex:  # noqa: BLE001
                r.warn("%s %s" % (q, repr(ex)[:80]))
            time.sleep(0.5)
        for t in ("0P0001CHEZ.F", "0P0001EOLT.F", "0P0001HHWC.ST", "0P0001PAFI.IR", "0P0001DB2I.F", "0P0001CHEY.F", "0P0001IG2X"):
            found.setdefault(t, "Aktia")
        hist = {}
        for t, name in list(found.items())[:60]:
            try:
                v = json.loads(ask("https://query1.finance.yahoo.com/v8/finance/chart/%s?period1=0&period2=%d&interval=1d&events=div" % (urllib.parse.quote(t), int(time.time()))))["chart"]["result"][0]
                ts = v.get("timestamp") or []
                px = v["indicators"]["quote"][0].get("close") or []
                rows = [[time.strftime("%Y-%m-%d", time.gmtime(a)), b] for a, b in zip(ts, px) if b]
                hist[t] = {"name": name, "ccy": v["meta"].get("currency"), "rows": rows}
                r.log("%s | %s | %s | %d closes %s to %s" % (t, name, v["meta"].get("currency"), len(rows), rows[0][0] if rows else None, rows[-1][0] if rows else None))
            except Exception as ex:  # noqa: BLE001
                r.log("%s | %s | %s" % (t, name, repr(ex)[:80]))
            time.sleep(0.4)
        put(DEV + "frontier_funds.json.gz", hist)

        r.heading("Fund prices, daily, with dividends")
        fd = {}
        for t in ("FNMIX", "PREMX", "SCEMX", "PEBIX", "EMB", "PELBX", "EMLC", "LEMB", "EBND", "CEW", "PCY", "IEF", "EEM"):
            v = json.loads(ask("https://query1.finance.yahoo.com/v8/finance/chart/%s?period1=0&period2=%d&interval=1d&events=div" % (t, int(time.time()))))["chart"]["result"][0]
            adj = v["indicators"]["adjclose"][0]["adjclose"]
            fd[t] = [[time.strftime("%Y-%m-%d", time.gmtime(a)), b] for a, b in zip(v["timestamp"], adj) if b]
            r.log("%s %d %s %s" % (t, len(fd[t]), fd[t][0], fd[t][-1]))
            time.sleep(0.4)
        put(DEV + "funds_daily.json.gz", fd)
        r.ok("done in %.0f s" % (time.time() - t0))


if __name__ == "__main__":
    main()
    sys.exit(0)
