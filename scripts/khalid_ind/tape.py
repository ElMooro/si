"""tape - daily opens, highs, lows, closes and volume of every well traded US stock, the ones that are gone included, for the lessons of
Khalid's videos (lessons.py, crowd.py). One pass over the private Sharadar day files; nothing but counts is printed, and no row of them
leaves the private bank. The bank behind it is loaded whole once a month, and only its last ten days are written again each day, so older
days don't know a split or a dividend that came after the reload: from fifteen sessions before it on, the close is rebuilt from the price as
traded, the splits and the dividends (the same way as scripts/explosive/bank.py, which has closes only)."""
from __future__ import annotations

import gzip
import json
import math
import multiprocessing as mp
import os
from array import array
from concurrent.futures import ThreadPoolExecutor

import numpy as np

BUCKET, FLOOR = "justhodl-dashboard-live", 5e6            # five million dollars a day in today's money, less in the past
_S = {}


def s3():
    if os.getpid() not in _S:
        import boto3
        from botocore.config import Config
        _S[os.getpid()] = boto3.client("s3", region_name="us-east-1", config=Config(max_pool_connections=32, retries={"max_attempts": 8}))
    return _S[os.getpid()]


def raw(k):
    b = s3().get_object(Bucket=BUCKET, Key=k)["Body"].read()
    return gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b


def day_keys(kind="sep", first=1997):
    import time
    out = []
    for y in range(first, time.gmtime().tm_year + 1):
        for pg in s3().get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix="sharadar-bank/%s/d/%d/" % (kind, y)):
            out += [o["Key"] for o in pg.get("Contents") or []]
    return sorted(k for k in out if k.endswith(".json.gz"))


def read(ks):
    """some day files -> {ticker: (day index, open, high, low, close, close with dividends, shares, close as traded)}"""
    out = {}
    with ThreadPoolExecutor(12) as ex:
        for (i, _), b in zip(ks, ex.map(lambda x: raw(x[1]), ks)):
            for t, r in json.loads(b).items():
                c = r[3]
                if c is None or not c > 0:
                    continue
                x = out.get(t)
                if x is None:
                    x = out[t] = (array("i"),) + tuple(array("d") for _ in range(7))
                for col, v in zip(x, (i, r[0] or c, r[1] or c, r[2] or c, c, (r[5] if len(r) > 5 and r[5] else c), r[4] or 0, (r[6] if len(r) > 6 and r[6] else c))):
                    col.append(v)
    return {t: tuple(np.frombuffer(y, dtype=np.int32 if j == 0 else np.float64) for j, y in enumerate(x)) for t, x in out.items()}


def one_share_count(d, c, traded, seam, splits, days):
    """closes in the share count of the last day; splits = [(date, new shares for one old)] from the seam on"""
    c = c.astype(np.float64)
    if not splits:
        return c
    out, s = c.copy(), int(np.searchsorted(d, seam))
    for q in range(s, len(d)):
        out[q] = traded[q]
        for day, v in splits:
            if day > days[d[q]]:
                out[q] /= v
    if s:
        f = float(np.prod([v for day, v in splits if day > days[d[s - 1]]]))
        known = float(traded[s - 1]) / c[s - 1]
        out[:s] = c[:s] * (1.0 if abs(math.log(known / f)) < abs(math.log(known)) else 1.0 / f)
    return out


def columns(rows, seam, splits, divs, days):
    """one name's columns on every session between its first and its last: a missing session repeats the close, no dollars"""
    d, o, hi, lo, was, ad, sh, traded = (np.concatenate([p[j] for p in rows]) for j in range(8))
    c = one_share_count(d, was, traded, seam, splits, days)
    f = c / was
    o, hi, lo = o * f, hi * f, lo * f
    hi, lo = np.maximum.reduce([hi, o, c]), np.minimum.reduce([lo, o, c])
    g, s = ad / was, int(np.searchsorted(d, seam))
    if 0 < s < len(d):
        for q in range(s, len(d)):
            v = divs.get(days[d[q]], 0.0)
            g[q] = g[q - 1] / (1 - v / c[q - 1]) if 0 < v < 0.9 * c[q - 1] else g[q - 1]
    m, pos = int(d[-1] - d[0] + 1), d - d[0]
    idx = np.zeros(m, dtype=np.int64)
    idx[pos] = np.arange(len(d))
    idx = np.maximum.accumulate(idx)
    z = {"c": c[idx], "a": (c * g)[idx]}
    for k, v in (("o", o), ("h", hi), ("l", lo)):
        z[k] = z["c"].copy()
        z[k][pos] = v
    z["d"] = np.zeros(m)
    z["d"][pos] = was * sh
    return int(d[0]), z


def load(sessions=None, kind="sep", procs=4):
    """-> days, {ticker: (place of its first day, {o h l c a d})}. sessions: only the last so many."""
    import time
    ks = day_keys(kind, 1997 if not sessions else time.gmtime().tm_year - 1 - sessions // 250)
    ks = ks[-sessions:] if sessions else ks
    days = [k[-18:-8] for k in ks]
    st = json.loads(raw("sharadar-bank/_state.json"))
    reload_day = st["history"][kind]["at"][:10]
    seam = max(0, next((i for i, d in enumerate(days) if d >= reload_day), len(days)) - 15)
    splits, divs = {}, {}
    for d, a, t, _, v, *_x in json.loads(raw("sharadar-bank/actions.json.gz"))["rows"]:
        if days[seam] <= d <= days[-1] and v:
            if a in ("split", "adrratiosplit"):
                splits.setdefault(t, []).append((d, float(v)))
            elif a in ("dividend", "spinoffdividend"):
                divs.setdefault(t, {})
                divs[t][d] = divs[t].get(d, 0.0) + float(v)
    n = list(enumerate(ks))
    with mp.Pool(procs) as p:
        parts = p.map(read, [n[i:i + 60] for i in range(0, len(n), 60)], chunksize=1)
    rows = {}
    for got in parts:
        for t, r in got.items():
            rows.setdefault(t, []).append(r)
    return days, {t: columns(r, seam, splits.get(t, ()), divs.get(t, {}), days) for t, r in rows.items()}


# ---- arithmetic on one name's columns, nothing later than the day it is for -------------------------------------------------------
def mean(x, n):
    c = np.cumsum(np.insert(np.nan_to_num(x), 0, 0.0))
    o = np.full(len(x), np.nan)
    o[n - 1:] = (c[n:] - c[:-n]) / n
    return o


def top(x, n):
    o = np.full(len(x), np.nan)
    if len(x) >= n:
        o[n - 1:] = np.lib.stride_tricks.sliding_window_view(x, n).max(1)
    return o


def low(x, n):
    return -top(-x, n)


def spread(x, n):
    m, q = mean(x, n), mean(x * x, n)
    return np.sqrt(np.maximum(q - m * m, 0))


def lag(x, n):
    o = np.full(len(x), np.nan)
    if n < len(x):
        o[n:] = x[:-n]
    return o


def faults(a):
    """a one-day jump that turns back the next day, or one over 400 percent, is a fault of the data: the days around it don't count"""
    r = np.zeros(len(a))
    r[1:] = a[1:] / a[:-1] - 1
    bad = np.zeros(len(a), bool)
    for i in np.nonzero(np.abs(r) > .6)[0]:
        if r[i] > 4 or (i + 1 < len(a) and abs((1 + r[i]) * (1 + r[i + 1]) - 1) < .1):
            bad[max(0, i - 5):i + 6] = True
    return bad


def base(P):
    a, c = P["a"], P["c"]
    f, n = a / c, len(a)
    r = np.zeros(n)
    r[1:] = np.log(a[1:] / a[:-1])
    return {"o": P["o"] * f, "h": P["h"] * f, "l": P["l"] * f, "c": a, "v": P["d"] / c, "r": r, "vol": spread(r, 63), "adv": mean(P["d"], 63), "bad": faults(a), "raw": c}


def floors(days, usd=FLOOR):
    return np.array([usd * 1.06 ** (int(d[:4]) - 2026) for d in days])
