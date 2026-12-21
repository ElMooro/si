"""Nasdaq Retail Trading Activity Tracker (NDAQ/RTAT) bank.

Khalid subscribed to the premium tracker on 2026-12-15 (Nasdaq Data Link, same key as Sharadar:
Parameter Store /justhodl/nasdaq-datalink/api-key). Licensed data: the raw rows stay PRIVATE.

  rtat-bank/d/<YYYY-MM-DD>.json.gz   one trading day  {"date", "t": [tickers], "a": [activity], "s": [sentiment]}
  rtat-bank/y/<YYYY>.jsonl.gz        a finished year, one day document per line (compacted from the day files)
  rtat-bank/_state.json.gz           what is loaded

Keys end in .gz and sit outside data/, so none of them is public by name. Public documents carry derived
reads only (shares, ranks, averages, states), never the raw table.

Columns (Nasdaq's overview): date, ticker, activity = the ticker's share of all retail dollar volume that
day (0..1), sentiment = net retail flow (buy minus sell) over the latest 10 trading days, -100..+100.
History from 2016-01; each day arrives the next morning before 6 a.m. ET.
"""
from __future__ import annotations

import gzip
import json
import os
import urllib.parse
from datetime import date

import sharadar_bank as SB   # key() from Parameter Store, _get() with retries, export streaming helpers

SB.CALLER["v"] = "rtat"      # ndl_limit daily cap for the retail engine

BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
API = "https://data.nasdaq.com/api/v3/datatables/NDAQ/"
PREFIX = "rtat-bank/"
STATE = PREFIX + "_state.json.gz"
FIRST_DAY = "2016-01-01"


# ---------------------------------------------------------------- API
def _url(table, q):
    return API + table + ".json?" + urllib.parse.urlencode(q)


def query(table, params, per_page=10000, max_pages=400):
    """Paged read of NDAQ/<table>: yields dict rows. PermissionError when the table is not open to the key."""
    q = dict(params or {})
    q.update({"qopts.per_page": per_page, "api_key": SB.key()})
    cursor = None
    for _ in range(max_pages):
        if cursor:
            q["qopts.cursor_id"] = cursor
        st, raw = SB._get(_url(table, q))
        if st == 403:
            raise PermissionError(table)
        if st != 200:
            raise RuntimeError("NDAQ/%s HTTP %s %s" % (table, st, _err(raw)))
        d = json.loads(raw)
        dt = d.get("datatable") or {}
        cols = [c["name"] for c in dt.get("columns") or []]
        for row in dt.get("data") or []:
            yield dict(zip(cols, row))
        cursor = (d.get("meta") or {}).get("next_cursor_id")
        if not cursor:
            return
    raise RuntimeError("NDAQ/%s: more than %d pages" % (table, max_pages))


def _err(raw):
    """The API's own error code and message, never the request (which carries the key)."""
    try:
        e = json.loads(raw)
        e = e.get("quandl_error") or e.get("error") or {}
        return "%s %s" % (e.get("code", ""), str(e.get("message", ""))[:120])
    except Exception:  # noqa: BLE001
        return ""


def access():
    """('paid', '') when RTAT rows come back, ('free', why) when only the daily top ten does, ('none', why)."""
    if not SB.key():
        return "none", "no key"
    why = ""
    try:
        if next(query("RTAT", {}, per_page=1, max_pages=1), None):
            return "paid", ""
    except PermissionError:
        why = "RTAT 403"
    except Exception as e:  # noqa: BLE001
        why = str(e)[:160]
    try:
        if next(query("RTAT10", {}, per_page=1, max_pages=1), None):
            return "free", why
    except Exception as e:  # noqa: BLE001
        why += "; RTAT10 " + str(e)[:120]
    return "none", why


def export_rows(params, wait_s=900):
    """Bulk export of NDAQ/RTAT filtered by params (zipped CSV, streamed): yields dict rows."""
    old = SB.API
    SB.API = API
    try:
        for row in SB.export_rows("RTAT", params, wait_s=wait_s):
            yield row
    finally:
        SB.API = old


# ---------------------------------------------------------------- rows -> day documents
def num(x):
    try:
        v = float(x)
    except (TypeError, ValueError):
        return None
    return v if v == v and abs(v) != float("inf") else None


def group_days(rows):
    """dict rows -> {day: {ticker: (activity, sentiment)}} (later rows of a ticker replace earlier ones)."""
    out = {}
    for r in rows:
        d = str(r.get("date") or "")[:10]
        t = str(r.get("ticker") or "").strip().upper()
        if len(d) != 10 or not t:
            continue
        a, s = num(r.get("activity")), num(r.get("sentiment"))
        if a is None and s is None:
            continue
        out.setdefault(d, {})[t] = (a, s)
    return out


def day_doc(day, by_ticker):
    ts = sorted(by_ticker)
    return {"date": day, "t": ts,
            "a": [None if by_ticker[t][0] is None else round(by_ticker[t][0], 9) for t in ts],
            "s": [None if by_ticker[t][1] is None else round(by_ticker[t][1], 4) for t in ts]}


# ---------------------------------------------------------------- storage (private)
def s3c():
    import boto3
    return boto3.client("s3", region_name="us-east-1")


def _put_gz(s3, k, body: bytes):
    assert k.startswith(PREFIX) and k.endswith(".gz"), k
    s3.put_object(Bucket=BUCKET, Key=k, Body=gzip.compress(body, 6), ContentType="application/gzip",
                  CacheControl="no-store")


def _get_gz(s3, k):
    try:
        return gzip.decompress(s3.get_object(Bucket=BUCKET, Key=k)["Body"].read())
    except Exception:  # noqa: BLE001
        return None


def day_key(day):
    return "%sd/%s.json.gz" % (PREFIX, day)


def year_key(year):
    return "%sy/%d.jsonl.gz" % (PREFIX, int(year))


def put_day(s3, doc):
    _put_gz(s3, day_key(doc["date"]), json.dumps(doc, separators=(",", ":")).encode())


def put_year(s3, year, docs):
    docs = sorted(docs, key=lambda d: d["date"])
    body = "\n".join(json.dumps(d, separators=(",", ":")) for d in docs).encode()
    _put_gz(s3, year_key(year), body)


def read_year(s3, year):
    raw = _get_gz(s3, year_key(year))
    if not raw:
        return []
    return [json.loads(line) for line in raw.decode().splitlines() if line.strip()]


def iter_year(s3, year):
    """Day documents of a compacted year, one at a time (keeps memory flat)."""
    raw = _get_gz(s3, year_key(year))
    if not raw:
        return
    start = 0
    n = len(raw)
    while start < n:
        end = raw.find(b"\n", start)
        if end < 0:
            end = n
        line = raw[start:end].strip()
        if line:
            yield json.loads(line)
        start = end + 1


def list_day_files(s3, year=None):
    """Sorted days with a day file (optionally one year)."""
    pre = PREFIX + "d/" + (str(year) if year else "")
    out = []
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=pre):
        for o in page.get("Contents") or []:
            k = o["Key"].rsplit("/", 1)[-1]
            if k.endswith(".json.gz") and len(k) == 18:
                out.append(k[:10])
    return sorted(out)


def read_day(s3, day):
    raw = _get_gz(s3, day_key(day))
    return json.loads(raw) if raw else None


def state(s3):
    raw = _get_gz(s3, STATE)
    return json.loads(raw) if raw else {}


def save_state(s3, st):
    _put_gz(s3, STATE, json.dumps(st, separators=(",", ":"), sort_keys=True).encode())


def iter_all_days(s3, st=None, log=print):
    """Every loaded day, oldest first: compacted years, then day files not in a compacted year."""
    st = state(s3) if st is None else st
    years = sorted(int(y) for y in (st.get("years") or {}))
    seen = set()
    for y in years:
        for d in iter_year(s3, y):
            seen.add(d["date"])
            yield d
    for day in list_day_files(s3):
        if day in seen or int(day[:4]) in years:
            continue
        d = read_day(s3, day)
        if d:
            yield d


def this_year():
    return date.today().year
