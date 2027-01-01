"""What happened after each signal of fallen-giants.html, since 1998, counted over the S&P 500 members OF EACH DAY: companies that later
failed, were bought or left the index are counted while they were in. Publishes counts and averages only (data/fallen-giants/record.json);
no licensed price leaves the private bank. Once a month, workflow fallen-giants-record.yml.

Khalid, 2027-01-01: "when i see history always they must have sustained 1998 crisis, 2008, 2019 crisis these are the most important to me
when i say test it against history": those three are counted on their own beside the whole record.

Reads   explosive-bank/v1/px-sep-*.npz, px-sfp-* (SPY), meta.json    every US stock's daily closes since December 31, 1997, dead names in (private)
        sharadar-bank/sp500.json                                     who was a member when (private)
        sharadar-bank/m/mcap.json.gz                                 market values by month (private)
        Yahoo daily closes before 1998 of companies that still trade: only for the 1998 table, where a signal needs years of closes before it

Every signal comes from fg_core, the same functions the page's engine runs. Bought at the close of the session after the signal, dividends
in. A name that stops trading keeps its last price. Compared with the S&P 500 (SPY) and with the average member bought the same day."""
import gzip
import io
import json
import math
import multiprocessing as mp
import os
import sys
import time
import zlib
from concurrent.futures import ThreadPoolExecutor
from datetime import date

import numpy as np

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.environ.get("FG_SRC") or os.path.join(HERE, "..", "..", "aws", "lambdas", "justhodl-fallen-giants", "source"))
import fg_core as C  # noqa: E402

BUCKET, BANK, OUT = "justhodl-dashboard-live", "explosive-bank/v1/", "data/fallen-giants/record.json"
H = {"m1": 21, "m3": 63, "m6": 126, "y1": 252}
ERAS = (("early", "1998-01-01", "2010-12-31"), ("late", "2011-01-01", "2099-01-01"))
CRISES = (("1998", "1998: Russia's default and the LTCM hedge fund", "1998-07-17", "1998-10-31"),
          ("2008", "2008: the financial crisis", "2007-10-09", "2009-03-09"),
          ("2019", "2019 and 2020: the repo market squeeze, then Covid", "2019-09-16", "2020-04-30"))
BIG = 200
SIGNALS = (("fall30", "Falls 30% from its highest price"), ("fall40", "Falls 40% from its highest price"), ("fall50", "Falls 50% from its highest price"), ("fall60", "Falls 60% from its highest price"),
           ("low5", "New five-year low, the first in six months"),
           ("ma_dn", "Falls under its 250-week average"), ("ma_deep", "Stands 25% under its 250-week average for the first time"), ("ma_up", "Gets back over its 250-week average"),
           ("sq_on", "Weekly Bollinger squeeze starts"), ("sq_up", "Weekly squeeze breaks upward"), ("sq_dn", "Weekly squeeze breaks downward"),
           ("dq_on", "Daily Bollinger squeeze starts"), ("dq_up", "Daily squeeze breaks upward"), ("dq_dn", "Daily squeeze breaks downward"),
           ("db_form", "Weekly double bottom is forming (second low made)"), ("db_done", "Weekly double bottom is finished (closes over the middle high)"),
           ("db_fall", "Weekly double bottom finished in a company 30% or more under its high"), ("sq_fall", "Weekly squeeze breaks upward in a company 30% or more under its high"),
           ("db_ma", "Weekly double bottom finished under the 250-week average"))


def s3():
    import boto3
    from botocore.config import Config
    return boto3.client("s3", region_name="us-east-1", config=Config(max_pool_connections=32, retries={"max_attempts": 8}))


def raw(c, k):
    b = c.get_object(Bucket=BUCKET, Key=k)["Body"].read()
    return gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b


def spinless(c, a):
    """closes with the price drop of a spin-off taken out, as a holder saw it: where dividends-in moves 6% or more above the plain close in
    one day, something other than an ordinary dividend was handed out"""
    g = a / c
    f = np.ones(len(c))
    f[1:] = g[1:] / g[:-1]
    f = np.where((f > 1.06) | (f < 0.94), f, 1.0)
    k = np.cumprod(f)
    return c * k / k[-1]


def signals(days, p, older=None):
    """{signal: [day number]} on the sessions `days` (ISO) with closes p; `older` = [(day, close)] before them, on the same share count"""
    pre = older or []
    D_, P_ = [d for d, _ in pre] + list(days), [x for _, x in pre] + [float(x) for x in p]
    k = len(pre)
    W = C.weekly(D_, P_)
    at = {d: i for i, d in enumerate(D_)}
    c, end = [w[2] for w in W], [at[w[1]] - k for w in W]
    out = {}

    def put(name, bars):
        out[name] = sorted({end[i] for i in bars if end[i] >= 0})
    top, high = 0.0, []
    for x in c:
        top = max(top, x)
        high.append(top)
    under = [x / h - 1 for x, h in zip(c, high)]
    F = C.fall_marks(c)
    for v, n in ((.3, "fall30"), (.4, "fall40"), (.5, "fall50"), (.6, "fall60")):
        put(n, F[v])
    put("low5", C.new_lows(c))
    m = C.sma(c, C.LONG_N)
    dn, up = C.crossings(c, m)
    put("ma_dn", dn), put("ma_up", up)
    put("ma_deep", [next(i for i in range(a, b + 1) if c[i] < .75 * m[i]) for a, b in C.below_runs(c, m) if min(c[i] / m[i] for i in range(a, b + 1)) < .75])
    Q = C.squeezes(c)
    put("sq_on", [q["on"] for q in Q]), put("sq_up", [q["break"] for q in Q if q["way"] == 1]), put("sq_dn", [q["break"] for q in Q if q["way"] == -1])
    put("sq_fall", [q["break"] for q in Q if q["way"] == 1 and under[q["break"]] <= -.3])
    B = C.double_bottoms(c)
    put("db_form", [b["form"] for b in B]), put("db_done", [b["done"] for b in B if b["done"] is not None])
    put("db_fall", [b["done"] for b in B if b["done"] is not None and under[b["done"]] <= -.3])
    put("db_ma", [b["done"] for b in B if b["done"] is not None and m[b["done"]] and c[b["done"]] < m[b["done"]]])
    q = C.squeezes(P_)
    for n, v in (("dq_on", [x["on"] for x in q]), ("dq_up", [x["break"] for x in q if x["way"] == 1]), ("dq_dn", [x["break"] for x in q if x["way"] == -1])):
        out[n] = sorted({i - k for i in v if i - k >= 0})
    return out


def shard(a):
    """one file of the packed closes -> {name: (first session, closes, closes with dividends, signals)} for the wanted names"""
    body, want, days, older = a
    z = np.load(io.BytesIO(body), allow_pickle=False)
    names, i0, n = z["names"], z["i0"], z["n"]
    off = np.concatenate([[0], np.cumsum(n)])
    Cc, Aa, out = z["c"], z["a"], {}
    for j, t in enumerate(names):
        t = str(t)
        if t not in want:
            continue
        c, ad = Cc[off[j]:off[j + 1]].astype(float), Aa[off[j]:off[j + 1]].astype(float)
        p = spinless(c, ad)
        ds = days[int(i0[j]):int(i0[j]) + len(c)]
        old = older.get(t)
        late = None
        if old:
            by = dict(old)
            r = sorted(p[i] / by[d] for i, d in enumerate(ds[:60]) if d in by)
            if len(r) > 30 and r[-1] / r[0] < 1.06:                                       # the two records agree on the days they share
                f = r[len(r) // 2]
                late = signals(ds, p, [(d, x * f) for d, x in old if d < ds[0]])
        out[t] = (int(i0[j]), ad, signals(ds, p), late)
    return out


def yahoo(t, tries=3):
    import urllib.request
    u = "https://query1.finance.yahoo.com/v8/finance/chart/%s?period1=-2208988800&period2=899000000&interval=1d" % t.replace(".", "-")
    for k in range(tries):
        try:
            with urllib.request.urlopen(urllib.request.Request(u, headers={"User-Agent": "Mozilla/5.0"}), timeout=30) as r:
                x = json.load(r)["chart"]["result"][0]
            return t, [(date.fromtimestamp(s).isoformat(), c) for s, c in zip(x["timestamp"], x["indicators"]["quote"][0]["close"]) if c and s > 0]
        except Exception:  # noqa: BLE001 a name Yahoo doesn't hold: the 1998 table goes without it
            time.sleep(1 + k)
    return t, None


def mean(v):
    return float(np.mean(v)) if len(v) else None


def rnd(x, n=1):
    return None if x is None or not math.isfinite(x) else round(float(x) * 100, n)


def line(ev, F, MKT, AVG, LOW, months):
    """one signal over a set of events [(session bought, name number)]: for each horizon how many, what they made, against the S&P and the average member"""
    out = {"n": len(ev), "names": len({j for _, j in ev})}
    for h in H:
        v = [(i, F[h][i, j], MKT[h][i], AVG[h][i]) for i, j in ev if np.isfinite(F[h][i, j]) and np.isfinite(MKT[h][i])]
        if len(v) < 5:
            out[h] = {"n": len(v)}
            continue
        r, mk, av = (np.array([x[q] for x in v]) for q in (1, 2, 3))
        by = {}
        for (i, *_), d in zip(v, r - av):
            by.setdefault(months[i], []).append(d)
        g = np.array([np.mean(x) for x in by.values()])
        t = float(g.mean() / (g.std(ddof=1) / math.sqrt(len(g)))) if len(g) > 7 and g.std() > 0 else None
        out[h] = {"n": len(v), "ret": rnd(r.mean()), "mid": rnd(np.median(r)), "sp": rnd(mk.mean()), "avg": rnd(av.mean()), "vs_sp": rnd((r - mk).mean()), "vs_avg": rnd((r - av).mean()),
                  "beat": round(100 * float((r > mk).mean())), "up": round(100 * float((r > 0).mean())), "t": None if t is None else round(t, 1), "months": len(g)}
    w = [LOW[i, j] for i, j in ev if np.isfinite(LOW[i, j])]
    if len(w) >= 5:
        out["worse"] = {"mid": rnd(np.median(w)), "more20": round(100 * float((np.array(w) <= -.2).mean()))}
    return out


def verdict(e, l):
    """a signal counts only when it did better (or worse) than the average member bought the same day in both halves, on six months and on a year"""
    a = [x.get(h, {}).get("vs_avg") for x in (e, l) for h in ("m6", "y1")]
    t = [x.get(h, {}).get("t") for x in (e, l) for h in ("m6", "y1")]
    if any(x is None for x in a):
        return "thin"
    if all(x > 0 for x in a) and max(t[:2], key=lambda x: x or 0) and (t[0] or 0) + (t[1] or 0) > 3 and (t[2] or 0) + (t[3] or 0) > 3:
        return "better"
    if all(x < 0 for x in a) and (t[0] or 0) + (t[1] or 0) < -3 and (t[2] or 0) + (t[3] or 0) < -3:
        return "worse"
    return "none"


def main():
    t0 = time.time()
    c = s3()
    meta, sp = json.loads(raw(c, BANK + "meta.json")), json.loads(raw(c, "sharadar-bank/sp500.json"))
    days, n = meta["days"], len(meta["days"])
    cur, ever = set(sp["current"]), set(sp["current"])
    ch = sorted(sp["changes"], key=lambda x: x[0], reverse=True)
    mem, k = [None] * n, 0
    for i in range(n - 1, -1, -1):
        while k < len(ch) and ch[k][0] > days[i]:
            (cur.discard if ch[k][1] == "added" else cur.add)(ch[k][2])
            k += 1
        mem[i] = cur.copy() if i == n - 1 or cur != mem[i + 1] else mem[i + 1]
        ever |= cur
    with ThreadPoolExecutor(8) as ex:
        bodies = list(ex.map(lambda q: raw(c, BANK + "px-sep-%02d.npz" % q), range(meta["shards"]["sep"])))
        spy = ex.submit(raw, c, BANK + "px-sfp-%02d.npz" % (zlib.crc32(b"SPY") % meta["shards"]["sfp"]))
        caps = ex.submit(raw, c, "sharadar-bank/m/mcap.json.gz")
        old = dict(ex.map(yahoo, sorted(mem[days.index(next(d for d in days if d >= "1998-07-17"))] & set(sp["current"]))))
        z = np.load(io.BytesIO(spy.result()), allow_pickle=False)
        caps = json.loads(caps.result())
    off = np.concatenate([[0], np.cumsum(z["n"])])
    j = list(map(str, z["names"])).index("SPY")
    S = np.full(n, np.nan)
    S[int(z["i0"][j]):int(z["i0"][j]) + int(z["n"][j])] = z["a"][off[j]:off[j + 1]]
    print("sessions", n, "ever members", len(ever), "older records", sum(1 for v in old.values() if v), round(time.time() - t0), "s", flush=True)
    with mp.Pool(4) as p:
        got = {}
        for x in p.imap_unordered(shard, [(b, ever, days, old) for b in bodies]):
            got.update(x)
    names = sorted(got)
    print("names", len(names), "without a price record", len(ever - set(names)), round(time.time() - t0), "s", flush=True)
    A = np.full((n, len(names)), np.nan, np.float64)
    M = np.zeros((n, len(names)), bool)
    last = np.zeros(len(names), int)
    at = {t: j for j, t in enumerate(names)}
    for t, j in at.items():
        i0, ad = got[t][0], got[t][1]
        A[i0:i0 + len(ad), j] = ad
        last[j] = i0 + len(ad) - 1
        A[last[j] + 1:, j] = ad[-1]                                                       # a name that stopped trading keeps its last price
    for i in range(n):
        for t in mem[i]:
            if t in at and i <= last[at[t]]:
                M[i, at[t]] = True
    F, MKT, AVG = {}, {}, {}
    for h, q in H.items():
        x = np.full_like(A, np.nan)
        x[:-q] = A[q:] / A[:-q] - 1
        F[h] = x
        MKT[h] = np.full(n, np.nan)
        MKT[h][:-q] = S[q:] / S[:-q] - 1
        with np.errstate(all="ignore"):
            AVG[h] = np.nanmean(np.where(M, x, np.nan), axis=1)
    LOW = np.full_like(A, np.nan)                                                         # the deepest close of the next half year
    for i in range(n - 1):
        LOW[i] = np.nanmin(A[i:min(n, i + 127)], axis=0) / A[i] - 1 if i + 126 < n else np.nan
    months = [d[:7] for d in days]
    # the largest members of each month, by the market values of the month before
    big = {}
    cols = caps.get("months") or caps.get("m") or []
    rows = caps.get("rows") or caps.get("t") or caps.get("caps") or {}
    print("market value file", {k: (type(v).__name__, len(v) if hasattr(v, "__len__") else v) for k, v in caps.items()}, str(next(iter(rows.items())) if isinstance(rows, dict) and rows else rows)[:200], flush=True)
    return locals()


if __name__ == "__main__":
    main()
