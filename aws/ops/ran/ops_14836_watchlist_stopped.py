#!/usr/bin/env python3
"""ops 14836 - READ-ONLY. Which US listings in the watchlists have stopped trading under the name they are listed by (renamed, merged, delisted):
the last month Yahoo holds for each, through the site's own route, which costs the lookup engine nothing."""
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import json
import re
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402
P = "https://justhodl-data-proxy.raafouis.workers.dev"
B = "https://justhodl-dashboard-live.s3.us-east-1.amazonaws.com/"
H = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/131 Safari/537.36 jh-ops", "Origin": "https://justhodl.ai", "Referer": "https://justhodl.ai/"}
T0 = time.time()


def get(u, tries=2):
    for i in range(tries):
        try:
            with urllib.request.urlopen(urllib.request.Request(u, headers=H), timeout=60) as x:
                return x.status, json.loads(x.read())
        except urllib.error.HTTPError as e:
            code = e.code
            if code not in (429, 502, 503):
                return code, {}
        except Exception as e:  # noqa: BLE001
            code = type(e).__name__
        time.sleep(3)
    return code, {}


def yahoo(k):
    ns, s = k.split(":", 1)
    if ns not in ("I", "C", "X"):
        return s.replace(".", "-") if re.match(r"^[A-Z]{1,5}\.[A-Z]{1,2}$", s) else s
    if ns == "I":
        return "^" + s
    if ns == "C":
        return s + "=X"
    if ns == "X":
        return re.sub(r"(USDT|USDC|USD)$", "-USD", s)
    return None


def day(t):
    if isinstance(t, (int, float)):
        return time.strftime("%Y-%m-%d", time.gmtime(t if t < 1e11 else t / 1000))
    return str(t)[:10]


def span(j):
    for k in ("bars", "obs", "points", "data"):
        v = j.get(k) if isinstance(j, dict) else None
        if isinstance(v, list) and v:
            a, z = v[0], v[-1]
            f = (lambda r: day(r.get("time") or r.get("date") or r.get("t"))) if isinstance(a, dict) else (lambda r: day(r[0]))
            return len(v), f(a), f(z)
    return 0, "", ""


def one(k):
    y = yahoo(k)
    if y and re.match(r"^[A-Za-z0-9.=^\-]{1,20}$", y):
        c, j = get(P + "/yf-ohlc?symbol=%s&range=max&interval=1mo&nowarehouse=1" % urllib.parse.quote(y, safe=""))
        n, a, z = span(j)
        return k, "Y", c, n, a, z
    return k, "-", 0, 0, "", ""


def main():
    with report("ops_14836_watchlist_stopped") as r:
        r.heading("ops 14836 - what loads without the price lookup")
        ven = ("NASDAQ", "NYSE", "AMEX", "NYSEARCA", "ARCA", "BATS", "CBOE", "OTC")
        ids = sorted({x for l in get(B + "data/tv-watchlists.json")[1].get("lists", []) for x in l.get("symbols") or []})
        todo = [x for x in ids if x.split(":")[0] in ven and re.match(r"^[A-Z]+:[A-Z]{1,5}([.][A-Z])?$", x)]
        r.log("symbols: %d" % len(todo))
        with ThreadPoolExecutor(6) as ex:
            first = list(ex.map(one, todo))
        r.log("yahoo pass %ds: %d answered" % (time.time() - T0, sum(1 for x in first if x[3])))
        out = {x[0]: x for x in first}
        r.section("rows")
        r.log("ROWS " + "|".join("%s,%s,%s,%s,%s,%s" % out[k] for k in todo))
    return 0


if __name__ == "__main__":
    sys.exit(main())
