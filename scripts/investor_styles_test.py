#!/usr/bin/env python3
"""The investor styles' record since 1999 on companies as they were (engine justhodl-investor-styles, Khalid Dec 24 2026).

Reads the private test bank (scripts/investor_styles_bank.py), the system's own banks of fund, gold, currency and coin closes and FRED,
runs the engine's own code day by day and keeps AGGREGATES ONLY: value lines, yearly results, counts of how positions ended.  No name
picked from the licensed bank is written or printed.  Writes data/investor-styles/record.json (public)."""
import gzip
import json
import multiprocessing as mp
import os
import pathlib
import sys
import time
import urllib.parse
import urllib.request

ROOT = pathlib.Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT / "scripts"), str(ROOT / "aws" / "lambdas" / "justhodl-investor-styles" / "source")]
import investor_styles_bank as K  # noqa: E402
import is_facts as X  # noqa: E402
import is_lines as L  # noqa: E402
import is_sim as M  # noqa: E402
import is_styles as Z  # noqa: E402
import is_test as T  # noqa: E402
import is_world as W  # noqa: E402
from is_series import Series  # noqa: E402

START = "1999-12-31"
G = {}


def read(key):
    b = K.raw(key)
    return json.loads(b)


def shard_job(k):
    """one shard of companies: download, digest"""
    meta, bench, ends, end_days, first, caps = (G[n] for n in ("meta", "bench", "ends", "end_days", "first", "caps"))
    px, fs = K.unpack(K.raw(K.ROOT + "px-%02d.gz" % k)), read(K.ROOT + "fs-%02d.gz" % k)
    out = []
    for t, r in px.items():
        i0, h, l, c, v, a = r
        s = Series(t, i0, h, l, c, v, a)
        Y, Q = X.rows_sf1(fs["t"].get(t), fs["fields"])
        rows, ev = W.digest(t, s, Y, Q, meta["info"][t][1], ends, end_days, caps.get(t, {}), bench, first)
        s.h = s.l = None                                     # the range is already in atr
        out.append((t, [s.i0, s.c, s.v, s.a, s.atr, s.m50, s.m200, s.hi, s.lo, s.v50], rows, ev))
    return out


def style_job(j):
    b = M.run(G["w"], [Z.STYLES[j]()], G["i0"], G["i1"], keep=False)[0]
    b.style = None
    return j, b


def make(log):
    t0 = time.time()
    meta = read(K.ROOT + "meta.gz")
    days = meta["days"]
    ends = W.month_ends(days)
    key = os.environ.get("FRED_KEY") or L.fred_key()
    lines, assets, bench = L.load(days, lambda k: L.get_json(K.s3(), k), key, log)
    num = {days[i][:7]: m for m, i in enumerate(ends)}
    member = {m: set(v) for m, v in meta["months"].items()}
    caps = {}
    for t, x in meta["mcap"].items():
        caps[t] = {num[m]: v * 1e6 for m, v in x.items() if m in num and t in member.get(m, ())}
    G.update(meta=meta, bench=bench, ends=ends, end_days=[days[i] for i in ends], first=next(i for i, d in enumerate(days) if d >= "1999-06-01"), caps=caps)
    log("inputs %.0f s: %d days, %d months, %d funds and lines" % (time.time() - t0, len(days), len(ends), len(assets)))
    stocks, rows, events = {}, {}, {}
    with mp.Pool(4, maxtasksperchild=2) as pool:
        for got in pool.imap_unordered(shard_job, range(K.SHARDS)):
            for t, q, r, ev in got:
                s = Series(t, q[0], None, None, q[1], q[2], q[3])
                s.atr, s.m50, s.m200, s.hi, s.lo, s.v50 = q[4:]
                stocks[t], rows[t], events[t] = s, r, ev
    log("companies read and digested %.0f s: %d; events %s" % (time.time() - t0, len(stocks), {n: sum(len(e[n]) for e in events.values()) for n in ("pivot", "breakout", "strength")}))
    w = W.assemble(days, ends, stocks, rows, events, meta["info"], assets, bench, lines)
    log("ranked %.0f s; companies a month %d to %d" % (time.time() - t0, min(len(r) for r in w.rows[12:]), max(len(r) for r in w.rows)))
    return w


def books(w, log):
    t0 = time.time()
    i0 = next(i for i, d in enumerate(w.days) if d >= START)
    G.update(w=w, i0=i0, i1=len(w.days) - 1)
    out = [None] * len(Z.STYLES)
    ctx = mp.get_context("fork")
    with ctx.Pool(4, maxtasksperchild=1) as pool:
        for j, b in pool.imap_unordered(style_job, range(len(Z.STYLES))):
            out[j] = b
            log("  %s run %.0f s: %d finished positions, %d open, value %.2f" % (b.id, time.time() - t0, len(b.trades), len(b.pos), b.nav))
    return out, i0


if __name__ == "__main__":
    log = lambda x: print(x, flush=True)  # noqa: E731
    world = make(log)
    bs, i0 = books(world, log)
    for line in L.table(world, bs, i0):
        log(line)
