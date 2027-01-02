#!/usr/bin/env python3
"""ops 19913 - are coins that are cheap against their fees, or whose fees grow, better to hold? (Khalid, Dec 31 21:14 UTC, the crypto round.) Reads each
protocol's daily fees from DefiLlama's open pages and the private coin bank; every 28 days ranks the coins by what was known that day, four start days side
by side, costs of the other coin tests. Prints results only, never a price. Keeps the fee histories in the private bank for the engine."""
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor
import gzip
import json
import math
import sys
import time
import urllib.request
from datetime import datetime, timezone

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/shared", "aws/lambdas/justhodl-crypto-strategies/source"):
    sys.path.insert(0, str(ROOT / p))
from ops_report import report  # noqa: E402
import boto3  # noqa: E402
import cs_picks as K  # noqa: E402

B_ = "justhodl-dashboard-live"


def ask(u):
    for k in range(3):
        try:
            q = urllib.request.Request(u, headers={"User-Agent": "Mozilla/5.0 (research)", "Accept": "application/json"})
            with urllib.request.urlopen(q, timeout=40) as f:
                return json.loads(f.read())
        except Exception as e:  # noqa: BLE001
            err = e
            time.sleep(1 + k)
    return {"err": str(err)[:80]}


def stats(g, a, b):
    w = g[a:b]
    pk, dd = w[0], 0
    for v in w:
        pk = max(pk, v)
        dd = min(dd, v / pk - 1)
    return "%+.0f%% a year, worst fall %.0f%%" % (((w[-1] / w[0]) ** (365 / (len(w) - 1)) - 1) * 100, dd * 100)


def main():
    s3 = boto3.client("s3", region_name="us-east-1")
    with report("ops_19913_crypto_fees_study") as r:
        ls = json.loads(gzip.decompress(s3.get_object(Bucket=B_, Key="crypto-lab-bank/v1/binance.json.gz")["Body"].read()))
        B = K.Bank(ls)
        doc = json.loads(gzip.decompress(s3.get_object(Bucket=B_, Key="data/crypto-fees.json")["Body"].read()))
        r.log("bank coins %d days %d; doc keys %s; row %s" % (len(B.c), B.n, list(doc)[:12], json.dumps(doc["apps"][0])[:300]))
        ov = ask("https://api.llama.fi/overview/fees?excludeTotalDataChart=true&excludeTotalDataChartBreakdown=true&dataType=dailyFees")
        pr = ask("https://api.llama.fi/protocols")
        sym = {}
        for q in pr:
            if q.get("symbol") and q["symbol"] != "-":
                sym[q["slug"]] = q["symbol"].upper()
        want = {x["id"]: x["s"] for x in doc["apps"] + doc["chains"] if x["s"]}
        par, jobs = {}, []
        for x in ov["protocols"]:
            pa = x.get("parentProtocol")
            s = want.get(pa) or want.get(pa or x.get("defillamaId")) or want.get(str(x.get("defillamaId"))) or want.get(x.get("slug")) or want.get(x.get("name")) or sym.get(x.get("slug"))
            if s and any(k.split("#")[0] == s for k in B.c):
                jobs.append((x["slug"], s, bool(x.get("protocolType") == "chain" or x.get("category") == "Chain")))
        r.log("protocols %d with a coin in the bank %d, coins %d" % (len(ov["protocols"]), len(jobs), len({j[1] for j in jobs})))
        with ThreadPoolExecutor(8) as ex:
            got = list(ex.map(lambda j: ask("https://api.llama.fi/summary/fees/%s?dataType=dailyFees" % j[0]), jobs))
        fee, bad = {}, []
        for (slug, s, chain), g in zip(jobs, got):
            ch = g.get("totalDataChart") or []
            if not ch:
                bad.append(slug)
                continue
            t = fee.setdefault(s, {})
            for ts, v in ch:
                d = datetime.fromtimestamp(ts, timezone.utc).date().isoformat()
                if v and v > 0:
                    t[d] = t.get(d, 0) + v
        r.log("read %d, no chart %s" % (len(jobs) - len(bad), bad[:12]))
        key = {}
        for k in B.c:
            key.setdefault(k.split("#")[0], []).append(k)
        days = [B.day(i) for i in range(B.n)]
        F = {}
        for s, t in fee.items():
            ks = key[s]
            k = max(ks, key=lambda q: B.c[q]["s"])   # the coin that trades today under the name
            a, cum, z = [], 0.0, 0
            for d in days:
                cum += t.get(d, 0.0)
                z += d in t
                a.append((cum, z))
            F[k] = a

        def m30(k, i):
            a, n = F[k][i][0] - F[k][i - 30][0], F[k][i][1] - F[k][i - 30][1]
            return a / n * 30 if n >= 20 else None
        names = ["field", "growing", "shrinking", "cheap", "dear", "strong"]

        def field(i):
            o = {}
            for k in F:
                x = B.c[k]
                j = i - x["s"]
                if j < 200 or j >= len(x["c"]) or not x["v"][j] or K.med(x["v"][j - 29:j + 1]) < 300:
                    continue
                n, p = m30(k, i), m30(k, i - 91)
                h = [m30(k, i - q) for q in range(0, 181, 30)]
                if not n or not p or n < 30000 or any(v is None for v in h):
                    continue
                pf = [B.px(k, i - q) / v for q, v in zip(range(0, 181, 30), h)]
                o[k] = {"g": n / p, "own": pf[0] / (sum(pf) / len(pf)), "m": B.px(k, i) / B.px(k, i - 91)}
            return o
        i0 = days.index("2021-07-01")
        r.log("field size by year: %s" % {d[:4]: len(field(days.index(d))) for d in ("2021-07-01", "2022-01-01", "2023-01-01", "2024-01-01", "2025-01-01", "2026-01-01", "2026-12-01")})
        legs = {n: [] for n in names}
        for off in (0, 7, 14, 21):
            g, prev = {n: [1.0] * (off + 1) for n in names}, {n: {} for n in names}
            i = i0 + off
            while i < B.n - 1:
                j = min(B.n - 1, i + 28)
                f = field(i)
                m = max(5, len(f) // 5)
                by = lambda q, rev: sorted(f, key=lambda k: f[k][q], reverse=rev)[:m]  # noqa: E731
                p = {"field": list(f), "growing": by("g", True), "shrinking": by("g", False), "cheap": by("own", False), "dear": by("own", True), "strong": by("m", True)}
                for n in names:
                    w = {k: 1 / len(p[n]) for k in p[n]} if len(f) >= 15 else {}
                    v = g[n][-1] * (1 - K.SIDE * sum(abs(w.get(k, 0) - prev[n].get(k, 0)) for k in set(w) | set(prev[n])))
                    paths = []
                    for k in w:
                        a, last, row = B.px(k, i), 1.0, []
                        for q in range(i + 1, j + 1):
                            x = B.px(k, q)
                            last = x / a if x is not None else last
                            row.append(last)
                        paths.append(row)
                    for q in range(j - i):
                        g[n].append(v * sum(x[q] for x in paths) / len(paths) if paths else v)
                    prev[n] = {k: x[-1] / sum(y[-1] for y in paths) for k, x in zip(w, paths)} if paths else {}
                i = j
            for n in names:
                legs[n].append(g[n])
        L = {n: [sum(q) / 4 for q in zip(*legs[n])] for n in names}
        btc = next(k for k in B.c if k == "BTC" or k.startswith("BTC#"))
        L["bitcoin"] = [B.px(btc, i) for i in range(i0, B.n)]
        cut = days.index("2024-04-01") - i0
        for n in L:
            r.log("%-10s early %s | late %s" % (n, stats(L[n], 21, cut + 1), stats(L[n], cut, len(L[n]))))
        now = field(B.n - 1)
        r.log("today growing %s cheap %s" % (sorted(now, key=lambda k: -now[k]["g"])[:8], sorted(now, key=lambda k: now[k]["own"])[:8]))


if __name__ == "__main__":
    main()
