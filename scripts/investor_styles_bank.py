#!/usr/bin/env python3
"""The packed private price and statement bank the investor styles are tested on (engine justhodl-investor-styles).

Khalid, 2026-12-24: "build an engine that would pick stocks and etfs and different assets classes and allocations based on different
famous investors style".  A style is only worth showing beside its record on companies as they were, dead ones included, so this packs
from his private Sharadar bank (sharadar-bank/, his personal licence) every US common stock that was ever among the 1,500 largest at a
month end since December 1998: daily high, low, close and volume, the close with dividends, and the statements as first reported.

  python3 scripts/investor_styles_bank.py            build and upload      investor-styles-bank/v1/{meta,px-NN,fs-NN}.gz  (private)

Prints counts only, never a figure.  Runs on a GitHub runner inside the Investor styles test workflow (monthly, after the Sharadar
reload) because one pass reads about 7,300 day files."""
import gzip
import json
import multiprocessing as mp
import os
import struct
import sys
import time
import zlib
from array import array
from concurrent.futures import ThreadPoolExecutor

BUCKET, ROOT = "justhodl-dashboard-live", "investor-styles-bank/v1/"
LARGEST, FIRST_MONTH, FIRST_DAY, SHARDS = 1500, "1998-12", "1997-12-01", 16
KEEP = ("Domestic Common Stock", "Domestic Common Stock Primary Class")
FS = ("datekey", "reportperiod", "revenue", "ebit", "ebitda", "netinc", "netinccmn", "epsdil", "eps", "shareswadil", "dps", "ncfo", "capex", "assets", "assetsc", "liabilities",
      "liabilitiesc", "equity", "debt", "cashneq", "intangibles", "inventory", "receivables", "gp", "ncfdiv", "ncfcommon")
_S3 = {}


def s3():
    """one client a process: a connection must not be shared with a forked worker"""
    if os.getpid() not in _S3:
        import boto3
        from botocore.config import Config
        _S3[os.getpid()] = boto3.client("s3", region_name="us-east-1", config=Config(max_pool_connections=48, retries={"max_attempts": 8}))
    return _S3[os.getpid()]


def raw(key):
    b = s3().get_object(Bucket=BUCKET, Key=key)["Body"].read()
    return gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b


def obj(key, default=None):
    try:
        return json.loads(raw(key))
    except Exception:  # noqa: BLE001
        return default


def shard(t):
    return zlib.crc32(t.encode()) % SHARDS


def universe(mcap, info):
    """{month: [the 1,500 largest common stocks that month, largest first]}"""
    by = {}
    for t, m in mcap.items():
        if t not in info:
            continue
        for k, v in m.items():
            if k >= FIRST_MONTH and v[1]:
                by.setdefault(k, []).append((v[1], t))
    return {k: [t for _, t in sorted(v, reverse=True)[:LARGEST]] for k, v in sorted(by.items())}


def year_job(a):
    """one year's day files -> {ticker: (day numbers, h, l, c, v, a)}"""
    keys, want = a
    out = {}
    with ThreadPoolExecutor(12) as ex:
        for (i, _), b in zip(keys, ex.map(lambda x: raw(x[1]), keys)):
            for t, r in json.loads(b).items():
                if t not in want or r[3] is None or not r[3] > 0:
                    continue
                x = out.get(t)
                if x is None:
                    x = out[t] = (array("i"), array("f"), array("f"), array("f"), array("f"), array("f"))
                c = r[3]
                x[0].append(i)
                x[1].append(r[1] or c)
                x[2].append(r[2] or c)
                x[3].append(c)
                x[4].append(r[4] or 0)
                x[5].append(r[5] if len(r) > 5 and r[5] else c)
    return out


def fill(parts):
    """the years of one stock put end to end on the market's own days; a day it did not trade repeats the last close"""
    d, h, l, c, v, a = (array(x) for x in ("i", "f", "f", "f", "f", "f"))
    for p in parts:
        for i, hh, ll, cc, vv, aa in zip(*p):
            while d and d[-1] + 1 < i:
                d.append(d[-1] + 1)
                h.append(c[-1]), l.append(c[-1]), v.append(0), a.append(a[-1]), c.append(c[-1])
            d.append(i), h.append(hh), l.append(ll), c.append(cc), v.append(vv), a.append(aa)
    return d[0], h, l, c, v, a


def pack(rows):
    """{ticker: (first day number, h, l, c, v, a)} -> bytes: a length, a JSON header, the float columns one after the other"""
    head, body = {}, []
    for t, r in sorted(rows.items()):
        head[t] = [r[0], len(r[1])]
        body += [x.tobytes() for x in r[1:]]
    h = json.dumps(head).encode()
    return struct.pack("<I", len(h)) + h + b"".join(body)


def unpack(b):
    n = struct.unpack("<I", b[:4])[0]
    head, at, out = json.loads(b[4:4 + n]), 4 + n, {}
    for t in sorted(head):
        i0, k = head[t]
        cols = []
        for _ in range(5):
            x = array("f")
            x.frombytes(b[at:at + 4 * k])
            at += 4 * k
            cols.append(x)
        out[t] = (i0, *cols)
    return out


def put(key, b):
    s3().put_object(Bucket=BUCKET, Key=ROOT + key, Body=b, ContentType="application/octet-stream", CacheControl="no-store")
    return len(b)


def statements(ts):
    def one(t):
        d = obj("sharadar-bank/sf1/t/%s.json.gz" % t.replace("/", "_"), {}) or {}
        return t, {ax: [[(r or {}).get(k) for k in FS] for _, r in sorted((d.get(ax) or {}).items())] for ax in ("quarters", "years")}
    with ThreadPoolExecutor(12) as ex:
        return {t: d for t, d in ex.map(one, ts) if d["quarters"] or d["years"]}


def finish(a):
    k, rows, ts = a
    n = put("px-%02d.gz" % k, gzip.compress(pack({t: fill(p) for t, p in rows.items()}), 4))
    fs = statements(ts)
    return n + put("fs-%02d.gz" % k, gzip.compress(json.dumps({"fields": FS, "t": fs}, separators=(",", ":")).encode(), 6)), len(fs)


def build(log=print):
    t0 = time.time()
    ti = obj("sharadar-bank/tickers.json.gz")
    c = {n: i for i, n in enumerate(ti["columns"])}
    info = {}
    for r in ti["rows"]:
        if r[c["table"]] == "SEP" and r[c["category"]] in KEEP and r[c["ticker"]]:
            info[r[c["ticker"]]] = [r[c["name"]], r[c["sector"]], r[c["industry"]]]
    mcap = obj("sharadar-bank/m/mcap.json.gz")["t"]
    months = universe(mcap, info)
    want = {t for v in months.values() for t in v}
    keys = []
    for y in range(int(FIRST_DAY[:4]), time.gmtime().tm_year + 1):
        for pg in s3().get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix="sharadar-bank/sep/d/%d/" % y):
            keys += [o["Key"] for o in pg.get("Contents") or []]
    keys = sorted(k for k in keys if k[-18:-8] >= FIRST_DAY)
    days = [k[-18:-8] for k in keys]
    log("universe: %d months, %d stocks ever; %d days %s to %s (%.0f s)" % (len(months), len(want), len(days), days[0], days[-1], time.time() - t0))
    num = list(enumerate(keys))
    by_year = {}
    for i, k in num:
        by_year.setdefault(k[-18:-14], []).append((i, k))
    rows = [{} for _ in range(SHARDS)]
    with mp.Pool(4, maxtasksperchild=2) as pool:
        for got in pool.imap(year_job, [(v, want) for _, v in sorted(by_year.items())]):
            for t, r in got.items():
                rows[shard(t)].setdefault(t, []).append(r)
        log("day files read (%.0f s)" % (time.time() - t0))
        size = comp = 0
        for n, k in pool.imap_unordered(finish, [(i, rows[i], sorted(rows[i])) for i in range(SHARDS)]):
            size, comp = size + n, comp + k
    meta = {"days": days, "months": months, "info": {t: info[t] for t in want}, "mcap": {t: {k: v[1] for k, v in mcap[t].items() if k >= FIRST_MONTH and v[1]} for t in want},
            "largest": LARGEST, "shards": SHARDS, "source": "Sharadar (sharadar.com), Khalid's personal licence: private, aggregates only may be published"}
    size += put("meta.gz", gzip.compress(json.dumps(meta, separators=(",", ":")).encode(), 6))
    log("packed %d stocks, %d with statements, %.0f MB in %.0f s" % (sum(len(x) for x in rows), comp, size / 1e6, time.time() - t0))
    return {"stocks": sum(len(x) for x in rows), "statements": comp, "days": len(days), "last": days[-1], "mb": round(size / 1e6)}


if __name__ == "__main__":
    got = build(lambda x: print(x, flush=True))
    if got["stocks"] < 4000 or got["statements"] < 0.8 * got["stocks"]:
        sys.exit("too little packed: %s" % got)
