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
from datetime import datetime, timezone

ROOT = pathlib.Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT / "scripts"), str(ROOT / "aws" / "shared"), str(ROOT / "aws" / "lambdas" / "justhodl-investor-styles" / "source")]
import investor_styles_bank as K  # noqa: E402
import is_facts as X  # noqa: E402
import is_lines as L  # noqa: E402
import is_record as R  # noqa: E402
import is_sim as M  # noqa: E402
import is_styles as Z  # noqa: E402
import is_test as T  # noqa: E402
import is_world as W  # noqa: E402
from is_series import Series  # noqa: E402

START, VERSION = "1999-12-31", "1.0.0"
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


def style_job(a):
    j, i0 = a
    b = M.run(G["w"], [Z.STYLES[j]()], i0, G["i1"], keep=False)[0]
    b.style = None
    if i0 != G["i0"]:                                         # another start: only its value line is wanted
        return j, i0, b.navs
    return j, i0, b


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


def books(w, log, tries=6):
    """every style from the first day, and again from five later quarters: a style that owns five names can be lucky in its first day"""
    t0 = time.time()
    i0 = next(i for i, d in enumerate(w.days) if d >= START)
    G.update(w=w, i0=i0, i1=len(w.days) - 1)
    out, other = [None] * len(Z.STYLES), {}
    todo = [(j, i0 + 63 * k) for k in range(tries) for j in range(len(Z.STYLES))]
    with mp.get_context("fork").Pool(4, maxtasksperchild=6) as pool:
        for j, i, b in pool.imap_unordered(style_job, todo):
            if i == i0:
                out[j] = b
            other.setdefault(Z.STYLES[j].id, {})[i] = b.navs if i == i0 else b
    common, starts = i0 + 63 * (tries - 1), {}
    for n, d in other.items():
        r = []
        for i, navs in sorted(d.items()):
            r.append(T.ann([x for _, x in T.monthly(navs[common - i:], common, w.months)]))
        starts[n] = {"from": w.days[common], "low": T.rd(min(r)), "high": T.rd(max(r)), "runs": len(r)}
    sp = [w.bench.a[w.bench.at(i)] for i in range(common, len(w.days))]
    starts["sp"] = T.rd(T.ann([x for _, x in T.monthly(sp, common, w.months)]))
    log("styles run %.0f s" % (time.time() - t0))
    return out, i0, starts


def record(log=print):
    w = make(log)
    bs, i0, starts = books(w, log)
    ev = L.get_json(K.s3(), "data/market-events.json") or {}
    tops = [e for e in ev.get("events") or [] if e.get("kind") == "top" and e.get("low")]
    return R.build(w, bs, i0, tops, starts, VERSION, datetime.now(timezone.utc).isoformat(timespec="seconds")), w, bs


def words(d):
    """the record in a few lines of a report"""
    out = ["S&P 500 %.1f%% worst %.0f%% | 60/40 %.1f%% worst %.0f%% | average company %.1f%% (since 2011 %.1f%%)" % tuple(100 * x for x in (d["bench"]["sp"]["whole"]["ann"], d["bench"]["sp"]["fall"], d["bench"]["mix"]["whole"]["ann"], d["bench"]["mix"]["fall"], d["bench"]["field"]["ann"], d["bench"]["field"]["late"]))]
    for n, x in list(d["styles"].items()) + [("together", d["together"])]:
        a, z = x["whole"], x["late"]
        out.append("%-13s %-6s %5.1f%% (S&P %.1f) worst %4.0f%% sharpe %.2f v %.2f t %s | since 2011 %5.1f%% (S&P %.1f) sh %.2f | starts %s | suits %s | crises %s" % (n, x["verdict"], 100 * a["ann"], 100 * a["sp_ann"], 100 * x["fall"], a["sharpe"], a["sp_sharpe"], a["t"], 100 * z["ann"], 100 * z["sp_ann"], z["sharpe"],
                   x.get("starts") and "%.1f to %.1f" % (100 * x["starts"]["low"], 100 * x["starts"]["high"]), x.get("suits"), x["crises"]))
    out.append("S&P crises %s: %s" % ([c["name"] for c in d["crises"]], d["bench"]["sp"]["crises"]))
    return out


def publish(d):
    b = gzip.compress(json.dumps(d, separators=(",", ":"), allow_nan=False).encode(), 6)
    K.s3().put_object(Bucket=K.BUCKET, Key="data/investor-styles/record.json", Body=b, ContentType="application/json", ContentEncoding="gzip", CacheControl="max-age=3600")
    return len(b)


if __name__ == "__main__":
    log = lambda x: print(x, flush=True)  # noqa: E731
    if "--bank" in sys.argv:
        got = K.build(log)
        if got["stocks"] < 4000:
            sys.exit("too little packed: %s" % got)
    doc, _, _ = record(log)
    for line in words(doc):
        log(line)
    if len(doc["styles"]) != len(Z.STYLES) or any(not x["late"] for x in doc["styles"].values()):
        sys.exit("a style has no record")
    if "--dry" not in sys.argv:
        log("written: %d bytes" % publish(doc))
