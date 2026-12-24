#!/usr/bin/env python3
"""Load (and each month reload) the whole Sharadar history into the private bank, from Sharadar's own bulk files.

Runs on a GitHub runner with the AWS credentials (workflow sharadar-history.yml, or an op).  A reload every month is
needed, not only the first load: a split or dividend changes a stock's whole past of adjusted prices.

  python3 scripts/sharadar_history.py [TABLE ...]      default: every table

One file at a time from Sharadar (sharadar_api spaces the calls and stops at the first refusal); big tables are split
by year on disk and written by a few processes.  Prints and returns counts only, never a figure."""
from __future__ import annotations

import csv
import gzip
import io

import json
import multiprocessing as mp
import os
import pathlib
import shutil
import sys
import tempfile
import time
import zipfile
import zlib
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone

ROOT = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "aws" / "shared"))
import sharadar_api as SA  # noqa: E402
import sharadar_bank as B  # noqa: E402
import sharadar_cover as C  # noqa: E402

ORDER = ("TICKERS", "SP500", "ACTIONS", "EVENTS", "SF3A", "SF3B", "SF2", "SF1", "DAILY", "SFP", "SEP", "SF3", "HOLDERS", "COVER")   # HOLDERS and COVER are worked out from the bank, nothing is asked
FIRST_PRICE_YEAR = "1997"
DEAD_SHARDS = 48
WORK = pathlib.Path(tempfile.gettempdir()) / "sharadar-history"


def s3():
    import boto3
    from botocore.config import Config
    return boto3.client("s3", region_name="us-east-1", config=Config(max_pool_connections=48, retries={"max_attempts": 8}))


def split(zip_path, folder, key_of, header_needed):
    """Stream the one CSV in the zip into <folder>/<key>.csv (each with the header). Returns {key: rows}."""
    folder.mkdir(parents=True, exist_ok=True)
    out, n = {}, {}
    with zipfile.ZipFile(zip_path) as z:
        name = [x for x in z.namelist() if x.lower().endswith(".csv")][0]
        with z.open(name) as h:
            head = h.readline()
            cols = head.decode("utf-8-sig").strip().split(",")
            for c in header_needed:
                assert c in cols, (c, cols)
            pick = key_of(cols)
            for line in h:
                k = pick(line)
                if k is None:
                    continue
                f = out.get(k)
                if f is None:
                    f = out[k] = open(folder / (k + ".csv"), "wb", buffering=1 << 20)
                    f.write(head)
                f.write(line)
                n[k] = n.get(k, 0) + 1
    for f in out.values():
        f.close()
    return n


def by_date(width):
    """The first `width` characters of the date column; safe where no quoted text stands before it."""
    def make(cols):
        i = cols.index("date")

        def pick(line):
            p = line.split(b",", i + 1)
            d = p[i][:10].decode("ascii", "replace") if len(p) > i else ""
            return d[:width] if len(d) == 10 and d[4] == "-" else None
        return pick
    return make


def rows_of(path, table):
    with open(path, encoding="utf-8", newline="") as h:
        for r in csv.DictReader(h):
            yield SA.old_names(table, r)


# ---------------------------------------------------------------- one year of prices or valuations (own process)
def year_job(a):
    table, year, path, dead = a
    cols = B.DAILY_COLS if table == "DAILY" else B.SEP_COLS
    kind = {"SEP": "sep", "SFP": "sfp", "DAILY": "daily"}[table]
    client = s3()
    days, spool, month = {}, {}, {}
    with open(path, encoding="utf-8", newline="") as h:
        rd = csv.reader(h)
        head = next(rd)
        ti, di, ix = head.index("ticker"), head.index("date"), [head.index(c) for c in cols]
        lead = cols.index("marketcap") if table == "DAILY" else cols.index("closeadj")
        for r in rd:
            t, d = r[ti], r[di][:10]
            v = [B.num(r[i]) for i in ix]
            days.setdefault(d, {})[t] = v
            if v[lead] is not None:
                mk = (t, d[:7])
                if mk not in month or month[mk][0] < d:
                    month[mk] = (d, v[lead], (v[3] or 0) * (v[4] or 0) if table != "DAILY" else 0)
            if table == "SEP" and t in dead:
                k = zlib.crc32(t.encode()) % DEAD_SHARDS
                if k not in spool:
                    spool[k] = open(pathlib.Path(path).with_name("dead-%02d-%s.jsonl" % (k, year)), "w", encoding="utf-8")
                spool[k].write(json.dumps([t, d] + v[:6]) + "\n")
    for f in spool.values():
        f.close()
    with ThreadPoolExecutor(24) as ex:
        list(ex.map(lambda x: B.put_json(client, B.day_key(kind, x[0]), x[1]), days.items()))
    return {"year": year, "days": len(days), "rows": sum(len(m) for m in days.values()), "last": max(days) if days else None,
            "month": [[t, m, d, c, round(dv)] for (t, m), (d, c, dv) in month.items()]}


def dead_job(paths):
    """the whole life of one shard of dead stocks, from the pieces each year left on disk (all of them at once would not fit)"""
    client, by = s3(), {}
    for p in paths:
        with open(p, encoding="utf-8") as h:
            for line in h:
                x = json.loads(line)
                by.setdefault(x[0], []).append(x[1:])

    def one(kv):
        t, bars = kv
        B.put_json(client, "sharadar-bank/dead/%s.json.gz" % t.replace("/", "_"),
                   {"ticker": t, "columns": ["day", "open", "high", "low", "close", "volume", "closeadj"],
                    "bars": sorted(bars), "source": "Sharadar SEP (sharadar.com)"})
    with ThreadPoolExecutor(16) as ex:
        list(ex.map(one, by.items()))
    return sorted(by)


def load_days(table, client, st):
    path = WORK / (table + ".zip")
    size = SA.bulk_to(table, str(path))
    folder = WORK / table
    split(path, folder, by_date(4), ("ticker", "date"))
    path.unlink()
    dead = set(B.dead_tickers(client)) if table == "SEP" else set()
    jobs = [(table, y, str(folder / (y + ".csv")), dead) for y in sorted(x.stem for x in folder.glob("*.csv"))
            if y >= FIRST_PRICE_YEAR]
    months, deads, rows, days, last = {}, [], 0, 0, ""
    with mp.Pool(min(3, os.cpu_count() or 2), maxtasksperchild=1) as pool:
        for r in pool.imap_unordered(year_job, jobs):
            rows, days, last = rows + r["rows"], days + r["days"], max(last, r["last"] or "")
            for t, m, d, c, dv in r["month"]:
                months.setdefault(t, {})[m] = [d, c, dv] if table != "DAILY" else [d, c]
            print("  %s %s: %d days" % (table, r["year"], r["days"]), flush=True)
            (folder / (r["year"] + ".csv")).unlink()
        shards = {}
        for p in sorted(folder.glob("dead-*.jsonl")):
            shards.setdefault(p.name[:7], []).append(str(p))
        for got in pool.imap_unordered(dead_job, shards.values()):
            deads.extend(got)
    shutil.rmtree(folder)
    B.put_json(client, "sharadar-bank/m/%s.json.gz" % {"SEP": "sep", "SFP": "sfp", "DAILY": "mcap"}[table],
               {"as_of": last, "fields": ["last day", "market value ($M)"] if table == "DAILY" else
                ["last day", "close adjusted for splits and dividends", "dollar volume that day"],
                "source": "Sharadar %s (sharadar.com)" % table, "t": months})
    if deads:
        st["dead_banked"] = sorted(deads)[-20000:]
    k = "%s_last_day" % table.lower()
    st[k] = max(last, st.get(k) or "")
    return {"rows": rows, "days": days, "last_day": last, "names": len(months), "dead_names": len(deads), "zip_mb": round(size / 1e6)}


# ---------------------------------------------------------------- the others
def sf1_job(a):
    path, shard = a
    client = s3()
    n = 0
    by = {}
    for r in rows_of(path, "SF1"):
        by.setdefault(r["ticker"], []).append(r)
    with ThreadPoolExecutor(16) as ex:
        n = sum(ex.map(lambda x: B.bank_sf1(client, x), by.values()))
    return n


def load_sf1(client, st):
    path, folder = WORK / "SF1.zip", WORK / "SF1"
    SA.bulk_to("SF1", str(path))

    def key_of(cols):
        t, d = cols.index("ticker"), cols.index("dimension")

        def pick(line):
            p = line.split(b",", max(t, d) + 1)
            return "%02d" % (sum(p[t]) % 40) if p[d] in (b"ARQ", b"ARY") else None
        return pick
    n = split(path, folder, key_of, ("ticker", "dimension", "calendardate"))
    path.unlink()
    with mp.Pool(4, maxtasksperchild=4) as pool:
        t = sum(pool.imap_unordered(sf1_job, [(str(x), x.stem) for x in sorted(folder.glob("*.csv"))]))
    shutil.rmtree(folder)
    return {"rows": sum(n.values()), "companies": t}


def sf2_job(path):
    return B.bank_insiders(s3(), rows_of(path, "SF2"), merge=False)


def load_sf2(client, st):
    path, folder = WORK / "SF2.zip", WORK / "SF2"
    SA.bulk_to("SF2", str(path))
    n = split(path, folder, by_date(7), ("ticker", "date", "ownername"))
    path.unlink()
    with mp.Pool(4) as pool:
        got = {}
        for x in pool.imap_unordered(sf2_job, [str(p) for p in sorted(folder.glob("*.csv"))]):
            got.update(x)
    shutil.rmtree(folder)
    return {"rows": sum(n.values()), "months": len(got), "first": min(got), "last": max(got)}


def load_sf3(client, st):
    path, folder = WORK / "SF3.zip", WORK / "SF3"
    size = SA.bulk_to("SF3", str(path))
    n = split(path, folder, by_date(10), ("ticker", "investorid", "date"))
    path.unlink()

    def one(p):
        client.put_object(Bucket=B.BUCKET, Key="sharadar-bank/sf3/%s.csv.gz" % p.stem, Body=gzip.compress(p.read_bytes(), 6),
                          ContentType="text/csv", CacheControl="no-store")
    with ThreadPoolExecutor(3) as ex:
        list(ex.map(one, sorted(folder.glob("*.csv"))))
    shutil.rmtree(folder)
    return {"rows": sum(n.values()), "quarters": len(n), "first": min(n), "last": max(n), "zip_mb": round(size / 1e6)}


HOLDER_COLS = ("held before", "held now", "started", "sold out", "added", "trimmed", "held a year before", "held now of those a year before")


def positions(text):
    """{investor: {ticker: units}} of shares and fund units (no options, no debt)"""
    rd = csv.reader(io.StringIO(text))
    head = next(rd)
    t, i, k, u = (head.index(c) for c in ("ticker", "investorid", "securitytype", "units"))
    out = {}
    for r in rd:
        if r[k] in ("SHR", "FND") and r[t]:
            x = out.setdefault(r[i], {})
            x[r[t]] = x.get(r[t], 0.0) + float(r[u] or 0)
    return out


def holder_moves(now, before, year=None):
    """{ticker: HOLDER_COLS} counting only funds that filed in both quarters: a manager who has just begun to file did not
    buy everything it holds that day (Chen, Hong and Stein 2002).  A split moves every fund's units by the same factor, so a
    fund added or trimmed only against the middle fund's change."""
    both = [f for f in now if f in before]
    ratio = {}
    for f in both:
        a = before[f]
        for t, u in now[f].items():
            if a.get(t) and u:
                ratio.setdefault(t, []).append(u / a[t])
    split_of = {}
    for t, r in ratio.items():
        r.sort()
        m = r[len(r) // 2]
        split_of[t] = m if len(r) >= 5 and (m >= 1.3 or m <= 0.77) else 1.0
    out = {}
    row = lambda t: out.setdefault(t, [0] * 8)  # noqa: E731
    for f in both:
        a, b = before[f], now[f]
        for t in a:
            row(t)[0] += 1
            if t not in b:
                row(t)[3] += 1
        for t, u in b.items():
            x = row(t)
            x[1] += 1
            if t not in a:
                x[2] += 1
            elif a[t]:
                c = u / (a[t] * split_of.get(t, 1.0))
                x[4] += c > 1.01
                x[5] += c < 0.99
    for f in (now if year else ()):
        if f in year:
            for t in year[f]:
                row(t)[6] += 1
            for t in now[f]:
                row(t)[7] += 1
    return out


def load_holders(client, st):
    keys = []
    for p in client.get_paginator("list_objects_v2").paginate(Bucket=B.BUCKET, Prefix="sharadar-bank/sf3/"):
        keys += [o["Key"] for o in p.get("Contents") or []]
    keys = sorted(k for k in keys if k.endswith(".csv.gz"))
    kept, last, n = {}, None, {}
    for i, k in enumerate(keys):
        q = k.split("/")[-1][:10]
        kept[i] = positions(gzip.decompress(client.get_object(Bucket=B.BUCKET, Key=k)["Body"].read()).decode("utf-8", "replace"))
        kept.pop(i - 5, None)
        if i and len(kept[i]) >= 0.8 * len(kept[i - 1]):          # not a quarter still being filed
            t = holder_moves(kept[i], kept[i - 1], kept.get(i - 4))
            B.put_json(client, "sharadar-bank/holders/%s.json.gz" % q,
                       {"quarter": q, "columns": list(HOLDER_COLS), "filers": len(kept[i]), "filed_both": sum(1 for f in kept[i] if f in kept[i - 1]),
                        "source": "counted from Sharadar SF3 (sharadar.com)", "t": t})
            last, n[q] = q, len(t)
        print("  HOLDERS %s: %d filers" % (q, len(kept[i])), flush=True)
    return {"quarters": len(n), "last": last, "names_last": n.get(last)}


def load(table, client, st):
    if table == "HOLDERS":
        return load_holders(client, st)
    if table == "COVER":
        C.heavy(client)
        return {"tables": sum(1 for x in C.light(client, B.state(client))["tables"] if x.get("rows"))}
    if table in ("SEP", "SFP", "DAILY"):
        return load_days(table, client, st)
    if table in ("SF1", "SF2", "SF3"):
        return {"SF1": load_sf1, "SF2": load_sf2, "SF3": load_sf3}[table](client, st)
    rows = SA.bulk_rows(table)
    if table == "TICKERS":
        return B.bank_tickers(client, rows)
    if table == "SP500":
        return B.bank_sp500(client, rows)
    if table == "ACTIONS":
        return B.bank_actions(client, rows)
    if table == "EVENTS":
        return B.bank_events(client, rows)
    got = B.bank_13f(client, table, rows)
    return {"quarters": len(got), "first": min(got), "last": max(got), "rows_last": got[max(got)]}


def run(tables=ORDER, log=print):
    client = s3()
    WORK.mkdir(parents=True, exist_ok=True)
    out = {}
    for table in [t for t in ORDER if t in tables]:
        t0 = time.time()
        marks = {}
        try:
            out[table] = dict(load(table, client, marks), seconds=round(time.time() - t0))
        except SA.Blocked as e:
            out[table] = {"error": str(e)}
            log("%s: %s" % (table, out[table]))
            break
        except Exception as e:  # noqa: BLE001
            out[table] = {"error": "%s: %s" % (type(e).__name__, str(e)[:200])}
        log("%s: %s" % (table, json.dumps(out[table], default=str)))
        st = B.state(client)                          # read again just before writing: the daily engine writes it too
        for k, v in marks.items():
            st[k] = sorted(set(st.get(k) or []) | set(v))[-20000:] if k == "dead_banked" else max(v, st.get(k) or "")
        if "error" not in out[table]:
            st.setdefault("history", {})[table.lower()] = dict({k: v for k, v in out[table].items() if not isinstance(v, dict)},
                                                               at=datetime.now(timezone.utc).isoformat(timespec="seconds"))
        st.pop("backfill", None)
        B.save_state(client, st)
    return out


if __name__ == "__main__":
    res = run(tuple(x.upper() for x in sys.argv[1:]) or ORDER)
    sys.exit(1 if any("error" in v for v in res.values()) or not res else 0)
