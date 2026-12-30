"""ops 19302 - puts the history of two documents of the chart's S&P 500 drop box in place (Khalid, 2026-12-30 16:41 and 16:42 UTC: Shiller P/E,
price to sales, total profits; stocks above and below their 200-day average, at all-time highs and lows). aws/shared/sharadar_index.py over
the private Sharadar bank, members of each day, reports as first filed. Writes data/sp500-money.json, data/sp500-levels.json (sums, ratios and
counts only) and the private sharadar-bank/index/levels-state.json.gz; justhodl-sharadar-bank adds each new day afterwards. This page shows
coverage only; the rows go to the session that asked, sealed. Arg-free; run again any time, it replaces both documents."""
from pathlib import Path
import base64
import gzip
import json
import multiprocessing as mp
import sys
import time
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/ops/checks", "aws/shared"):
    sys.path.insert(0, str(ROOT / p))
from ops_report import report  # noqa: E402
import jh_pass  # noqa: E402,F401  (the site's sign-in door, for the data proxy)
from sealed_report import seal  # noqa: E402
import sharadar_bank as B  # noqa: E402
import sharadar_breadth as SB  # noqa: E402
import sharadar_index as SX  # noqa: E402

CERT = """-----BEGIN CERTIFICATE-----
MIIEGzCCAoOgAwIBAgIUByJa8VW4Mc9FqcTpUUGttxWKLwcwDQYJKoZIhvcNAQEL
BQAwHTEbMBkGA1UEAwwSb3BzLXNlYWxlZC1zcHgtYm94MB4XDTI2MTIzMDE1Mjcw
M1oXDTI3MDIwODE1MjcwM1owHTEbMBkGA1UEAwwSb3BzLXNlYWxlZC1zcHgtYm94
MIIBojANBgkqhkiG9w0BAQEFAAOCAY8AMIIBigKCAYEA1XOY4MOXTyXgAu7mD1IT
ZfZa18P2bwMc4fURDId0mieBTAUwDn4b+SeLAKRb6vJqWfEKW85YrUZcvkj3iktL
tbikehzsJ3t2ddHmkS56KeXDaP8dJk1fgFZ/kU6LSvn+sr6orkjGQYLXy0UWmzTc
90SlCyVyCLUAajHJY/G5qPIiVv8ENoxHQqEjdxmFgd4/aahDzlGgrrDJ+d7/FxXJ
4k60H5Vi4IbND9DpMLDfYPnF1wocJ4RBzOpT7fR3yPg6MN/4EGrdFa9OM1Kw66qv
Ymn1sBTrMuqR6I03fIAhWKzIFD5f9etb769i4KfzRsDvHqCxYVjUoqgCzaDTUCsu
k6wyNedH0EDbpc6JaM8M+4yxlOsHSIHmaD5IqVpaSRwfyDwDZIT629q9hyl2Ezc3
SBtHaHuqdPoXs2lPzYBWUu11Xk5nKpacILukQuAJn0TrlAjFZu12hI/3OhN54pU6
YJfI6Qfj50bNBozzgdWSuTeVi0EwkF2Rg07mvg5zAzqrAgMBAAGjUzBRMB0GA1Ud
DgQWBBQ1ceKtYuEKawCy6fLzodxbdfFqjzAfBgNVHSMEGDAWgBQ1ceKtYuEKawCy
6fLzodxbdfFqjzAPBgNVHRMBAf8EBTADAQH/MA0GCSqGSIb3DQEBCwUAA4IBgQBT
qzYUsHpGtz//yMJ2qWJXoR9zjMSxPjInRYN33U4JBl1l9Piz7qfkHypREmn+WD5F
jLq8eU5DS3msuQfTBHtpYQ+/cRWAFG4A5eFMZNhvy+5cwkfn9+DRyVtxn79wbVzY
RQTLU+MCzHnPjs1ZxK5GxM8eCor5U4bNKvlq7n4cPp+20rWdGKW7zAEc3CL89c+y
8qlly/tlG62bmbVUpgOgoOb1y2KKMbj94+M9fa4WgfbCzLNuxKUyUziOSd+1F7xK
KWUxyyfGiUaBxU399vvXsXdsNwEyngKBzehx4lSzUQFZuLfrleCko2iUdu9EJ/P6
7Cc3Z2E1aFw7LBXFrdfLphQqoCC34QN4ezwkImNtvxSSn01NflkaQb5PFCG0kWW7
uOlATLxjdqfdXS6jRwf1p1VsjzVDgiRt2iQhp9jEfNmN30QUUl+91YHSkJ2aMPJV
iXhSs+CRVDPtNujZRNAL8nyJ1zoACG8VsScTdEZugvXYz+zkd6UBwGmmROe/ifY=
-----END CERTIFICATE-----
"""
PX = "https://justhodl-data-proxy.raafouis.workers.dev"
_c = {}


def day(dk):
    if "s3" not in _c:
        _c["s3"] = B.s3c()
    return dk[0], SX.slim(SB._load(_c["s3"], dk[1]))


def yahoo(t):
    for i in range(3):
        try:
            q = urllib.request.Request("%s/yf-ohlc?symbol=%s&range=max&interval=1d" % (PX, urllib.parse.quote(t.replace(".", "-"))), headers={"User-Agent": "Mozilla/5.0"})
            b = json.loads(urllib.request.urlopen(q, timeout=60).read()).get("bars") or []
            return {(x["time"][:10] if isinstance(x["time"], str) else time.strftime("%Y-%m-%d", time.gmtime(x["time"]))): x["close"] for x in b if x.get("close")}
        except Exception:  # noqa: BLE001
            time.sleep(2 + 3 * i)
    return {}


def main():
    with report("ops_19302_spx_money_levels") as r:
        s3, t0, fails = B.s3c(), time.time(), []
        got = SX.money(s3, from_scratch=True)
        m = B.get_json(s3, SX.MONEY, {}) or {}
        ix = {c: i for i, c in enumerate(m["cols"])}
        r.log("money: %s in %ds" % (json.dumps(got), time.time() - t0))
        for y in range(1998, 2027, 2):
            w = [x for x in m["rows"] if x[0][:4] == str(y)]
            if w:
                r.log("%s: companies with figures %s of %s members, record known for %s" % (w[-1][0], w[-1][ix["cov"]], w[-1][ix["n"]], w[-1][ix["recn"]]))
        if not (m["rows"] and m["rows"][-1][ix["cov"]] >= 460 and len(m.get("shiller") or []) > 1800):
            fails.append("money covers too few companies")

        have = B.get_json(s3, SX.LEVELS, {}) or {}
        if have.get("version") == SX.VERSION and len(have.get("rows") or []) > 7000:                     # counted already: only the daily way of adding is tried
            r.log("the daily way: money %s; levels %s" % (json.dumps(SX.money(s3)), json.dumps(SX.refresh_levels(s3))))
            out = seal(json.dumps({"z": base64.b64encode(gzip.compress(json.dumps({"money": B.get_json(s3, SX.MONEY, {}), "levels": B.get_json(s3, SX.LEVELS, {})}).encode())).decode()}), CERT)
            r.lines += ["<!-- SEALED", out if isinstance(out, str) else out.decode(), "SEALED-END -->"]
            if fails:
                r.fail("; ".join(fails))
                sys.exit(1)
            r.ok("money again, levels kept")
            return
        t0 = time.time()
        days = SB.bank_days(s3, "1997")
        tk = SX.tickers(s3)
        mem = SB.members_by_day(B.get_json(s3, "sharadar-bank/sp500.json", {}) or {}, [d for d, _ in days])
        ever = set().union(*mem.values())
        common = {t for t, x in tk.items() if x["common"]}
        head = dict(map(day, days[:60]))
        state, old, seeded, off = {}, [], 0, 0
        for d in sorted(head):
            for t, (ca, cl, un) in head[d].items():
                if t in ever and t not in state and (tk.get(t) or {}).get("first", "9") <= "1998-01-10" and un and cl:
                    state[t] = [un, un, cl / un, 0]
                    old.append((t, d))
        with ThreadPoolExecutor(8) as ex:
            ya = dict(zip([t for t, _ in old], ex.map(lambda x: {} if (tk.get(x[0]) or {}).get("dead") else yahoo(x[0]), old)))
        hd = sorted(head)
        for t, d in old:
            y, later = ya.get(t) or {}, [x for x in hd if x > d and t in head[x]]
            pre = [v for k, v in y.items() if k < d]
            if not later or d not in y or later[-1] not in y or len(pre) < 20:
                continue
            a, b = head[d][t], head[later[-1]][t]
            if abs((a[1] / y[d]) / (b[1] / y[later[-1]]) - 1) > 0.03:                  # not the same stock, or a break between the two
                off += 1
                continue
            k = a[2] / y[d]
            state[t] = [max(max(pre) * k, a[2]), min(min(pre) * k, a[2]), a[1] / a[2], 1]
            seeded += 1
        r.log("stocks older than 1998 that were members: %d, whole history from Yahoo for %d, not matching %d (%ds)" % (len(old), seeded, off, time.time() - t0))
        sp = SX.split_map(s3)
        r.log("splits listed: %d; NVDA %s, AAPL %s" % (len(sp), [k[0] for k in sp if k[1] == "NVDA"][-2:], [k[0] for k in sp if k[1] == "AAPL"][-2:]))
        _c.clear()                                                                   # each worker opens its own connection
        with mp.get_context("fork").Pool(4) as pool:
            rows = SX.levels(pool.imap(day, days, chunksize=8), mem, state, common, sp, start=days[0][0], first={t: x["first"] for t, x in tk.items()})
        lx = {c: i for i, c in enumerate(SX.LCOLS)}
        r.log("levels: %d days %s to %s in %ds" % (len(rows), rows[0][0], rows[-1][0], time.time() - t0))
        for y in range(1998, 2027, 2):
            w = [x for x in rows if x[0][:4] == str(y)]
            r.log("%s: members counted %s, whole price history known for %s" % (w[-1][0], w[-1][lx["n"]], w[-1][lx["kn"]]))
        br = {x[0]: x for x in (B.get_json(s3, SB.DOC, {}) or {}).get("rows") or []}
        both = [(x, br[x[0]]) for x in rows if x[0] in br and x[lx["n200"]]]
        diff = sum(1 for a, b in both if abs(a[lx["a200"]] - b[SB.COLS.index("a200")]) > 2)
        r.log("the 200-day count equals the breadth document's on %d of %d days (within 2)" % (len(both) - diff, len(both)))
        if len(rows) < 7000 or rows[-1][lx["kn"]] < 450 or diff > len(both) * 0.02:
            fails.append("levels look wrong")
        else:
            SX.write_levels(s3, rows, state)
        out = seal(json.dumps({"z": base64.b64encode(gzip.compress(json.dumps({"money": m, "levels": {"cols": SX.LCOLS, "rows": rows}}).encode())).decode()}), CERT)
        r.lines.append("<!-- SEALED")
        r.lines.append(out if isinstance(out, str) else out.decode())
        r.lines.append("SEALED-END -->")
        r.kv(problems=len(fails), weeks=len(m["rows"]), days=len(rows))
        if fails:
            r.fail("; ".join(fails))
            sys.exit(1)
        r.ok("both documents are in place")


if __name__ == "__main__":
    main()
