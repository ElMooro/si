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
import warnings
import zlib
from concurrent.futures import ThreadPoolExecutor
from datetime import date

import numpy as np

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.environ.get("FG_SRC") or os.path.join(HERE, "..", "..", "aws", "lambdas", "justhodl-fallen-giants", "source"))
import fg_core as C  # noqa: E402

warnings.filterwarnings("ignore", category=RuntimeWarning)                               # means of days on which no name has a figure yet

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
    F = C.fall_marks(c, start=26)
    for v, n in ((.3, "fall30"), (.4, "fall40"), (.5, "fall50"), (.6, "fall60")):
        put(n, F[v])
    put("low5", C.new_lows(c))
    m = C.sma(c, C.LONG_N)
    out["_weeks"] = [(end[i], under[i], None if m[i] is None else c[i] < m[i]) for i in range(len(c)) if end[i] >= 0]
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
        out[t] = (int(i0[j]), ad, signals(ds, p), late, p)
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
        out[h] = {"n": len(v), "edge": rnd(g.mean()), "ret": rnd(r.mean()), "mid": rnd(np.median(r)), "sp": rnd(mk.mean()), "avg": rnd(av.mean()), "vs_sp": rnd((r - mk).mean()), "vs_avg": rnd((r - av).mean()),
                  "beat": round(100 * float((r > mk).mean())), "up": round(100 * float((r > 0).mean())), "t": None if t is None else round(t, 1), "months": len(g)}
    w = [LOW[i, j] for i, j in ev if np.isfinite(LOW[i, j])]
    if len(w) >= 5:
        out["worse"] = {"mid": rnd(np.median(w)), "more20": round(100 * float((np.array(w) <= -.2).mean()))}
    return out


TRAITS = (("sales", "Sales growing against sales shrinking", "growth of the last quarter's sales on a year"), ("ps", "High against low price to sales", "market value over a year's sales"),
          ("pe", "High against low P/E (profitable companies)", "market value over a year's profit"), ("fcf", "High against low free cash flow yield", "a year's free cash flow over market value"),
          ("debt", "More against less debt", "debt less cash over a year's EBITDA"), ("margin", "Rising against falling operating margin", "operating margin of the last quarter less a year before"),
          ("shares", "Issuing against buying back shares", "growth of the share count on a year"), ("size", "Larger against smaller", "market value"),
          ("down", "Less against more fallen", "distance under the highest price"), ("ma", "Nearer against further under the 250-week average", "price over its 250-week average"),
          ("mom", "Recovering against still falling", "the last six months' price move"))


def known(doc):
    """the quarters as first filed, by the day they became public"""
    return sorted((r["datekey"][:10], cd, r) for cd, r in ((doc or {}).get("quarters") or {}).items() if r and r.get("datekey"))


def traits(qs, day, cap):
    """the figures a buyer could have read on that day; cap in dollars"""
    have = [x for x in qs if x[0] <= day]
    if len(have) < 5 or date.fromisoformat(day).toordinal() - date.fromisoformat(have[-1][1]).toordinal() > 270:
        return {}
    by = {cd: r for _, cd, r in have}
    cds = sorted(by)
    now, year = by[cds[-1]], next((by[x] for x in reversed(cds) if 350 <= date.fromisoformat(cds[-1]).toordinal() - date.fromisoformat(x).toordinal() <= 380), None)
    four = [by[x] for x in cds[-4:]]
    tot = lambda k: sum(x[k] for x in four) if all(x.get(k) is not None for x in four) else None   # noqa: E731
    rev, ni, fcf, eb = tot("revenue"), tot("netinccmn"), tot("fcf"), tot("ebitda")
    o = {}
    if year and year.get("revenue") and now.get("revenue") is not None and year["revenue"] > 0:
        o["sales"] = now["revenue"] / year["revenue"] - 1
        if now["revenue"] > 0 and now.get("opinc") is not None and year.get("opinc") is not None:
            o["margin"] = now["opinc"] / now["revenue"] - year["opinc"] / year["revenue"]
    if year and year.get("shareswa") and now.get("shareswa") and .55 < now["shareswa"] / year["shareswa"] < 1.8:
        o["shares"] = now["shareswa"] / year["shareswa"] - 1
    if cap:
        o["size"] = cap
        if rev and rev > 0:
            o["ps"] = cap / rev
        if ni and ni > 0:
            o["pe"] = cap / ni
        if fcf is not None:
            o["fcf"] = fcf / cap
    if eb and eb > 0 and now.get("debt") is not None:
        o["debt"] = (now["debt"] - (now.get("cashneq") or 0)) / eb
    return o


def verdict(e, l):
    """a signal counts only when it did better (or worse) than the average member bought the same day in both halves, on six months and on a year"""
    a = [x.get(h, {}).get("edge") for x in (e, l) for h in ("m6", "y1")]
    t = [x.get(h, {}).get("t") for x in (e, l) for h in ("m6", "y1")]
    if any(x is None for x in a):
        return "thin"
    if all(x > 0 for x in a) and (t[0] or 0) + (t[1] or 0) > 3 and (t[2] or 0) + (t[3] or 0) > 3:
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
    np.seterr(all="ignore")
    LOW = np.full_like(A, np.nan)                                                         # the deepest close of the next half year
    for i in range(n - 1):
        LOW[i] = np.nanmin(A[i:min(n, i + 127)], axis=0) / A[i] - 1 if i + 126 < n else np.nan
    months = [d[:7] for d in days]
    # the largest members of each month, by market value at the end of the month before (the record of values starts in December 1998)
    cap, big = {t: {m: v[1] for m, v in (caps["t"].get(t) or {}).items()} for t in names}, {}
    for m in sorted(set(months)):
        y, q = int(m[:4]), int(m[5:])
        b4 = max("1998-12", "%d-%02d" % ((y - 1, 12) if q == 1 else (y, q - 1)))
        i = months.index(m)
        big[m] = {at[t] for t in sorted((t for t in mem[i] if t in at and cap[t].get(b4)), key=lambda t: -cap[t][b4])[:BIG]}
    ev, late = {k: [] for k, _ in SIGNALS}, {k: [] for k, _ in SIGNALS}
    for t, j in at.items():
        i0 = got[t][0]
        for book, sig in ((ev, got[t][2]), (late, got[t][3] or {})):
            for k in book:
                book[k] += [(i0 + i + 1, j) for i in sig.get(k, ()) if i0 + i + 1 <= last[j] and M[i0 + i, j]]
    # how many members stood how far under their highest close, week by week (their highs are known from December 31, 1997 on)
    ends, B_ = {}, {}
    for i, d in enumerate(days):
        ends[C.week(d)] = i
    for t, j in at.items():
        for q, u, b in got[t][2]["_weeks"]:
            i = got[t][0] + q
            e = ends[C.week(days[i])]
            if M[i, j] and e - i < 5:
                x = B_.setdefault(e, [0, 0, 0, 0, 0, 0])
                x[0] += 1
                for z, v in ((1, .2), (2, .3), (3, .5)):
                    x[z] += u <= -v
                if b is not None:
                    x[4] += 1
                    x[5] += b
    share = lambda a, b: round(100 * a / b, 1) if b else None   # noqa: E731
    W_ = [(days[e], x) for e, x in sorted(B_.items()) if x[0] >= 400][:-1]                # the last week may still be running
    breadth = {"w": [d for d, _ in W_], "d20": [share(x[1], x[0]) for _, x in W_], "d30": [share(x[2], x[0]) for _, x in W_], "d50": [share(x[3], x[0]) for _, x in W_], "b": [share(x[5], x[4]) if x[4] >= 250 else None for _, x in W_]}
    within = lambda v, a, b: [(i, j) for i, j in v if a <= days[i] <= b]   # noqa: E731
    doc = {"engine": "fallen-giants-record", "generated_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "first": days[0], "last": days[-1], "members": len(names),
           "gone": int(sum(1 for t in names if last[at[t]] < n - 5)), "signals": [], "crises": [], "recovery": [], "big": BIG, "horizons": H, "breadth": breadth}
    for k, label in SIGNALS:
        v = ev[k]
        r = {"id": k, "label": label, "all": line(v, F, MKT, AVG, LOW, months), "big": line([(i, j) for i, j in v if j in big[months[i]]], F, MKT, AVG, LOW, months)}
        for e, a_, b_ in ERAS:
            r[e] = line(within(v, a_, b_), F, MKT, AVG, LOW, months)
        r["verdict"] = verdict(r["early"], r["late"])
        doc["signals"].append(r)
    base = [(i, j) for i in range(5, n, 21) for j in np.nonzero(M[i])[0] if i <= last[j]]
    doc["any"] = {"all": line(base, F, MKT, AVG, LOW, months), **{e: line(within(base, a_, b_), F, MKT, AVG, LOW, months) for e, a_, b_ in ERAS}}
    for cid, label, a_, b_ in CRISES:
        ia, ib = next(i for i, d in enumerate(days) if d >= a_), max(i for i, d in enumerate(days) if d <= b_)
        lo = ia + int(np.nanargmin(S[ia:ib + 1]))
        hi = ia + int(np.nanargmax(S[ia:lo + 1]))
        c_ = {"id": cid, "label": label, "from": a_, "to": b_, "sp_fall": rnd(S[lo] / S[hi] - 1), "high": days[hi], "low": days[lo], "any": line(within(base, a_, b_), F, MKT, AVG, LOW, months), "rows": []}
        for k, label_ in SIGNALS:
            v, use = within(ev[k], a_, b_), "all"
            if cid == "1998" and k in ("ma_dn", "ma_deep", "ma_up", "sq_on", "sq_up", "sq_dn", "sq_fall", "db_ma", "low5"):
                v, use = within(late[k], a_, b_), "alive"                      # these need years of closes before 1998: only companies that still trade have them for free
            c_["rows"].append({"id": k, "who": use, **line(v, F, MKT, AVG, LOW, months)})
        doc["crises"].append(c_)
    for k, lev in (("fall30", 30), ("fall40", 40), ("fall50", 50), ("fall60", 60)):
        r = {"fall": lev}
        for y in (1, 3, 5, 10):
            back = seen = 0
            for i, j in ev[k]:
                i0, p_ = got[names[j]][0], got[names[j]][4]
                q = i - i0
                top, end = p_[:q].max(), min(len(p_), q + 252 * y)
                hit = p_[q:end].max() >= top
                if hit or i + 252 * y < n:
                    seen += i + 252 * y < n
                    back += hit and i + 252 * y < n
            r["y%d" % y] = {"n": int(seen), "back": round(100 * back / seen) if seen else None}
        f = [(i, j) for i, j in ev[k] if i + 1260 < n]
        r["lost90"] = round(100 * sum(1 for i, j in f if A[min(n - 1, i + 1260), j] / A[i, j] <= .1) / len(f)) if f else None
        r["beat5"] = round(100 * sum(1 for i, j in f if A[i + 1260, j] / A[i, j] > S[i + 1260] / S[i]) / len(f)) if f else None
        r["mid5"], r["sp5"] = (rnd(np.median([A[i + 1260, j] / A[i, j] - 1 for i, j in f])), rnd(np.mean([S[i + 1260] / S[i] - 1 for i, j in f]))) if f else (None, None)
        doc["recovery"].append(r)
    # among the members 30% or more under their highest price: did anything a buyer could have read separate the winners?
    def sf1(t):
        try:
            return t, known(json.loads(raw(c, "sharadar-bank/sf1/t/%s.json.gz" % t.replace("/", "_"))))
        except Exception:  # noqa: BLE001 no filings kept for this name
            return t, []
    with ThreadPoolExecutor(24) as ex:
        books = dict(ex.map(sf1, names))
    highs, avg = {}, {}
    for t in names:
        p_ = got[t][4]
        highs[t] = np.maximum.accumulate(p_)
        x = np.cumsum(np.concatenate([[0], p_]))
        avg[t] = x
    res = {k: [] for k, *_ in TRAITS}
    for i in range(252, n - 252, 63):
        rows_ = []
        for j in np.nonzero(M[i])[0]:
            t = names[j]
            q = i - got[t][0]
            p_ = got[t][4]
            if q < 126 or p_[q] > .7 * highs[t][q] or i + 1 > last[j]:
                continue
            m = months[i]
            y, mm = int(m[:4]), int(m[5:])
            cp = cap[t].get(max("1998-12", "%d-%02d" % ((y - 1, 12) if mm == 1 else (y, mm - 1))))
            o = traits(books[t], days[i], cp * 1e6 if cp else None)
            o["down"], o["mom"] = p_[q] / highs[t][q], p_[q] / p_[q - 126] - 1
            if q >= 1250:
                o["ma"] = p_[q] / ((avg[t][q + 1] - avg[t][q - 1249]) / 1250)
            rows_.append((o, A[i + 252, j] / A[i + 1, j] - 1))
        for k in res:
            v = sorted((o[k], r) for o, r in rows_ if k in o)
            if len(v) >= 24:
                w = len(v) // 3
                res[k].append((days[i], len(v), float(np.mean([r for _, r in v[-w:]])), float(np.mean([r for _, r in v[:w]])), float(np.mean([r for _, r in v])), MKT["y1"][i]))
    doc["traits"] = []
    for k, label, what in TRAITS:
        r = {"id": k, "label": label, "what": what}
        for e, a_, b_ in ERAS + (("all", "1998-01-01", "2099-01-01"),):
            v = [x for x in res[k] if a_ <= x[0] <= b_]
            if len(v) < 12:
                continue
            g = np.array([x[2] - x[3] for x in v])
            # a year's returns measured every quarter overlap: four of them count as one
            tt = float(g.mean() / (g.std(ddof=1) / math.sqrt(len(g) / 4)))
            r[e] = {"dates": len(v), "n": round(mean([x[1] for x in v])), "top": rnd(mean([x[2] for x in v])), "low": rnd(mean([x[3] for x in v])), "gap": rnd(g.mean()), "t": round(tt, 1), "won": round(100 * float((g > 0).mean())),
                      "group": rnd(mean([x[4] for x in v])), "sp": rnd(mean([x[5] for x in v]))}
        a_ = [r.get(e, {}).get("gap") for e in ("early", "late")]
        t_ = [r.get(e, {}).get("t") or 0 for e in ("early", "late")]
        r["verdict"] = "thin" if None in a_ else "held" if a_[0] * a_[1] > 0 and min(abs(x) for x in t_) >= 1 and abs(sum(t_)) >= 3 else "none"
        doc["traits"].append(r)
    doc["seconds"] = round(time.time() - t0)
    body = json.dumps(doc, separators=(",", ":"), allow_nan=False).encode()
    if os.environ.get("FG_KEEP"):
        open(os.environ["FG_KEEP"], "wb").write(body)
    else:
        c.put_object(Bucket=BUCKET, Key=OUT, Body=body, ContentType="application/json", CacheControl="public, max-age=300")
    print("events", sum(len(v) for v in ev.values()), "signals", len(doc["signals"]), "seconds", doc["seconds"], flush=True)


if __name__ == "__main__":
    main()
