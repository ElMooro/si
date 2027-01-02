"""justhodl-futures-curves - every commodity's futures prices by delivery month (the curve), the yearly roll a holder earns
or pays, and a tested rule on energy (Bloomberg's CTM / FWCV / CCRV screens, which JustHodl did not have).

Khalid, 2026-12-23 16:53 UTC: "Also keep adding features and tools and data from bloomberg that my system don't have".

Reads
  * Yahoo Finance's daily closes of each listed futures contract (CLG27.NYM, GCJ27.CMX, ZCH27.CBT ...) for 24 commodities,
    about twenty months ahead: today's curve and the curve a month ago from the same contracts.
  * The U.S. Energy Information Administration's daily prices of futures contracts 1 to 4 for crude oil, heating oil, gasoline
    and natural gas (1983-2024; EIA stopped publishing them in April 2024) through its API, kept once in the engine's private
    bank and asked again only once a month: the test of the rule (fc_build).
Writes
  data/futures-curves.json            today's board, curves, the tested record
  data/futures-curves/history.json    the energy curves month by month since the 1980s and this engine's own daily readings
  futures-curves-bank/v1/             private: EIA closes and the daily readings (never a public .json key)
Starts nothing and logs no signal."""
from __future__ import annotations
try:  # the site's sign-in door (aws/shared/jh_pass)
    import jh_pass  # noqa: F401
except Exception:  # noqa: BLE001
    pass

from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
import gzip
import json
import os
import time
import urllib.parse
import urllib.request
import urllib.error

import fc_build as B
import strict_test as S

ENGINE = "justhodl-futures-curves"
VERSION = "1.1.0"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
DOC = "data/futures-curves.json"
HIST = "data/futures-curves/history.json"
BANK_EIA = "futures-curves-bank/v1/eia.json.gz"
BANK_SNAP = "futures-curves-bank/v1/snaps.json.gz"
YAHOO = "https://query1.finance.yahoo.com/v8/finance/chart/"
EIA_API = "https://api.eia.gov/v2/"
UA = "Mozilla/5.0 (JustHodl futures-curves)"
SOURCE = [
    {"name": "Yahoo Finance (exchange futures closes)", "url": "https://finance.yahoo.com/",
     "note": "Daily closes of each listed contract on NYMEX, COMEX, CBOT, ICE US and CME, about twenty months ahead."},
    {"name": "U.S. Energy Information Administration", "url": "https://www.eia.gov/dnav/pet/pet_pri_fut_s1_d.htm",
     "note": "Daily prices of futures contracts 1-4 for crude oil, heating oil, gasoline (1983-2024) and natural gas (1994-2024); the test."},
]


def s3():
    import boto3
    return boto3.client("s3")


def get_json(url, timeout=20, ua=True):
    # EIA's gateway refuses a browser-style User-Agent with a 403 page (ops 15021); its API is asked with urllib's own
    req = urllib.request.Request(url, headers={"User-Agent": UA} if ua else {})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return json.loads(r.read())


def load(client, key, default=None):
    try:
        raw = client.get_object(Bucket=BUCKET, Key=key)["Body"].read()
    except Exception:  # noqa: BLE001
        return default
    try:
        raw = gzip.decompress(raw)
    except OSError:
        pass
    return json.loads(raw)


def put(client, key, obj, gz=False):
    body = json.dumps(obj, separators=(",", ":"), allow_nan=False).encode()
    kw = {"ContentType": "application/json", "CacheControl": "no-cache"}
    if gz:
        body = gzip.compress(body, 6)
        kw["ContentEncoding"] = "gzip"
    client.put_object(Bucket=BUCKET, Key=key, Body=body, **kw)


def yahoo_bars(code, ex):
    """one contract's daily closes for the last three months -> [[date, close, volume]]"""
    t = "%s.%s" % (code, ex)
    for attempt in range(2):
        try:
            d = get_json(YAHOO + urllib.parse.quote(t) + "?range=3mo&interval=1d", timeout=12)
            res = ((d.get("chart") or {}).get("result") or [None])[0]
            if not res:
                return []
            off = (res.get("meta") or {}).get("gmtoffset") or 0
            q = res["indicators"]["quote"][0]
            out = []
            for ts, c, v in zip(res.get("timestamp") or [], q.get("close") or [], q.get("volume") or []):
                if c is None:
                    continue
                day = datetime.fromtimestamp(ts + off, tz=timezone.utc).strftime("%Y-%m-%d")
                out.append([day, round(float(c), 6), int(v or 0)])
            return out
        except urllib.error.HTTPError as e:
            if e.code == 404:
                return []
            time.sleep(1.5)
        except Exception:  # noqa: BLE001
            time.sleep(1.5)
    return None


def eia_series(key, route, sid):
    """every daily value of one EIA series -> {date: value}"""
    out, offset = {}, 0
    while True:
        q = [("api_key", key), ("frequency", "daily"), ("data[0]", "value"), ("facets[series][]", sid),
             ("sort[0][column]", "period"), ("sort[0][direction]", "asc"), ("offset", str(offset)), ("length", "5000")]
        d = get_json(EIA_API + route + "/data/?" + urllib.parse.urlencode(q), timeout=40, ua=False)
        rows = ((d.get("response") or {}).get("data")) or []
        for x in rows:
            try:
                v = float(x.get("value"))
            except (TypeError, ValueError):
                continue
            if v > 0:
                out[x["period"]] = v
        offset += len(rows)
        if len(rows) < 5000:
            return out


def eia_closes(client, now):
    bank = load(client, BANK_EIA) or {}
    fresh = bank.get("checked") and (now - datetime.fromisoformat(bank["checked"])).days < 30
    if fresh and bank.get("closes") and len(bank["closes"]) >= 12:
        return bank["closes"], bank.get("checked"), []
    from managed_secret import managed_secret
    key = managed_secret(("EIA_API_KEY",), ("/justhodl/eia/api-key",))   # the key comes in the environment (config inherit_env)
    if not key:
        return dict(bank.get("closes") or {}), bank.get("checked"), ["no EIA key in the environment"]
    closes, errs = dict(bank.get("closes") or {}), []
    for mk, spec in B.EIA.items():
        for sid in tuple(spec["c"]) + tuple(spec.get("old") or ()):
            try:
                got = eia_series(key, spec["route"], sid)
                if got:
                    closes[sid] = got
            except Exception as e:  # noqa: BLE001
                errs.append("%s: %s" % (sid, str(e)[:80]))
    if closes:
        put(client, BANK_EIA, {"checked": now.isoformat(), "closes": closes}, gz=True)
    return closes, now.isoformat(), errs


STOCK_ROUTES = {"petroleum_stoc_wstk": ("WCESTUS1", "WGTSTUS1", "WDISTUS1"), "natural-gas_stor_wkly": ("NW2_EPG0_SWO_R48_BCF",)}


def bank_series(client, route, ids):
    """weekly values of a few series from the EIA bank's pages and its newest-rows file -> {series: {date: value}}"""
    out = {i: {} for i in ids}
    pre = "data/warm/eia-bank/%s/weekly/" % route
    keys, tok = [], None
    while True:
        kw = {"Bucket": BUCKET, "Prefix": pre}
        if tok:
            kw["ContinuationToken"] = tok
        p = client.list_objects_v2(**kw)
        keys += [o["Key"] for o in p.get("Contents") or []]
        if not p.get("IsTruncated"):
            break
        tok = p["NextContinuationToken"]
    pages = sorted(k for k in keys if "/pages/" in k)
    latest = sorted(k for k in keys if "/latest/" in k)[-1:]

    def one(k):
        d = load(client, k) or {}
        return d.get("data") or ((d.get("response") or {}).get("data")) or []
    with ThreadPoolExecutor(8) as pool:
        for rows in pool.map(one, pages + latest):
            for x in rows:
                sid = x.get("series")
                if sid in out:
                    try:
                        v = float(x.get("value"))
                    except (TypeError, ValueError):
                        continue
                    out[sid][x["period"]] = v
    return out


def lambda_handler(event=None, context=None):
    t0 = time.time()
    now = datetime.now(timezone.utc)
    client = s3()
    # ---- today's curves ----
    jobs = []
    for root, ex, name, group, unit, months in B.ROOTS:
        for code in B.candidates(root, months, now.year, now.month):
            jobs.append((root, ex, code))
    with ThreadPoolExecutor(6) as pool:
        got = list(pool.map(lambda j: (j, yahoo_bars(j[2], j[1])), jobs))
    bars, failed = {}, 0
    for (root, ex, code), rows in got:
        if rows is None:
            failed += 1
            continue
        if rows:
            bars.setdefault(root, {})[code] = rows
    board = []
    snaps = load(client, BANK_SNAP) or {"days": {}}
    for root, ex, name, group, unit, months in B.ROOTS:
        b = bars.get(root) or {}
        newest = max((r[-1][0] for r in b.values() if r), default=None)
        live = B.live_contracts(b, newest)
        if len(live) < 2:
            continue
        today = B.curve_metrics(live, {c: B.close_on(b[c], newest) for c in live})
        ago_day = (datetime.fromisoformat(newest) - timedelta(days=30)).strftime("%Y-%m-%d")
        ago = B.curve_metrics(live, {c: B.close_on(b[c], ago_day) for c in live})
        wk_day = (datetime.fromisoformat(newest) - timedelta(days=7)).strftime("%Y-%m-%d")
        wk = B.curve_metrics(live, {c: B.close_on(b[c], wk_day) for c in live})
        if not today:
            continue
        vol = sum((b[c][-1][2] if b[c][-1][0] == newest else 0) for c in live)
        row = {"root": root, "name": name, "group": group, "unit": unit, "as_of": newest, "today": today,
               "month_ago": ago and {k: ago[k] for k in ("f1", "roll_yield", "carry_1y", "shape", "points")}, "month_ago_day": ago_day,
               "week_ago": wk and {k: wk[k] for k in ("f1", "roll_yield", "carry_1y", "shape")},
               "volume": vol, "contracts": len(live), "seasonal": B.SEASONAL.get(root),
               "tested": root in B.TEST, "signal": B.signal_today(today) if root in B.TEST else None}
        board.append(row)
        snaps["days"].setdefault(newest, {})[root] = [B.r5(today["roll_yield"]), B.r5(today["carry_1y"]), B.r5(today["f1"]), today["shape"]]
    # most backwardated first by the one-year carry (nearest contract against the one a year out: free of the seasons); the
    # next-contract roll is shown beside it
    board.sort(key=lambda r: -(r["today"]["carry_1y"] if r["today"]["carry_1y"] is not None else
                               (r["today"]["roll_yield"] if r["today"]["roll_yield"] is not None else -9)))
    # ---- the test ----
    closes, checked, eia_errs = eia_closes(client, now)
    mons = {mk: B.monthly(mk, closes) for mk in B.TEST}
    record = {"markets": {}, "rule": B.RULE}
    for mk, mon in mons.items():
        if len(mon) < 36:
            continue
        rec = S.strict_record(B.timing_rows(mon), kind=B.RULE["kind"], survivor="free", set_from="1986-01",
                              note="hold while contract 1 is above contract 2; cash otherwise; against always holding")
        rec["hits"] = B.hit_rates(mon)
        rec["months"] = len(mon)
        rec["from"], rec["to"] = mon[0][0], mon[-1][0]
        rec["label"] = S.LABEL.get(rec["verdict"])
        record["markets"][mk] = rec
    if len(record["markets"]) >= 3:
        for key, rows, note in (("equal", B.equal_rows(mons), "all four timed by the rule in equal parts, against all four always held"),
                                ("pick", B.pick_rows(mons), "each month the one market whose contract 1 stands furthest above contract 2, against all four held")):
            rec = S.strict_record(rows, kind=B.RULE["kind"], survivor="free", set_from="1986-01", note=note)
            rec["label"] = S.LABEL.get(rec["verdict"])
            record[key] = rec
    # ---- energy stocks against their 5-year range (round 3) and the two stock rules ----
    raw = {}
    for route, ids in STOCK_ROUTES.items():
        try:
            raw.update(bank_series(client, route, ids))
        except Exception as e:  # noqa: BLE001
            eia_errs.append("stocks %s: %s" % (route, str(e)[:80]))
    stocks, s_rows, sb_rows = {}, {}, {}
    record["stocks"], record["stocks_back"] = {}, {}
    for mk, (sid, nm, unit, div) in B.STOCKS.items():
        ser = raw.get(sid) or {}
        if len(ser) < 300:
            continue
        today = B.stock_today(ser)
        if today:
            stocks[mk] = {"series": sid, "name": nm, "unit": unit, "div": div, "week": today["week"], "value": today["value"],
                          "avg5": today["avg5"], "lo5": today["lo5"], "hi5": today["hi5"], "surplus": B.r5(today["surplus"]), "band": today["band"],
                          "from": min(ser)}
        fy = B.five_year(ser)
        mon = mons.get(mk) or []
        if len(mon) >= 36 and fy:
            s_rows[mk] = B.stock_rows(mon, fy)
            sb_rows[mk] = B.stock_rows(mon, fy, need_back=True)
            for key, rows, note in (("stocks", s_rows[mk], "hold while stocks are below their 5-year average for the week; cash otherwise"),
                                    ("stocks_back", sb_rows[mk], "hold while stocks are below their 5-year average and contract 1 is above contract 2")):
                if len(rows) >= 36:
                    rec = S.strict_record(rows, kind=B.RULE["kind"], survivor="free", set_from="1986-01", note=note)
                    rec["label"] = S.LABEL.get(rec["verdict"])
                    rec["from"], rec["to"] = rows[0][0], rows[-1][0]
                    if key == "stocks":
                        rec["hits"] = B.stock_hits(mon, fy)
                    record[key][mk] = rec
    for key, src in (("stocks_equal", s_rows), ("stocks_back_equal", sb_rows)):
        rows = B.combine(src)
        if len(rows) >= 36:
            rec = S.strict_record(rows, kind=B.RULE["kind"], survivor="free", set_from="1986-01",
                                  note="the markets with stock figures, each timed by the rule, in equal parts")
            rec["label"] = S.LABEL.get(rec["verdict"])
            record[key] = rec
    for row in board:
        if row["root"] in stocks:
            x = stocks[row["root"]]
            row["stocks"] = {k: x[k] for k in ("name", "unit", "week", "value", "avg5", "surplus", "div")}
    hist = {mk: B.slope_history(mk, closes) for mk in B.TEST}
    days = sorted(snaps["days"])[-800:]
    snaps["days"] = {d: snaps["days"][d] for d in days}
    put(client, BANK_SNAP, snaps, gz=True)
    counts = {"commodities": len(board), "backwardation": sum(1 for r in board if r["today"]["shape"] == "backwardation"),
              "contango": sum(1 for r in board if r["today"]["shape"] == "contango"),
              "mixed": sum(1 for r in board if r["today"]["shape"] == "mixed"), "contracts": sum(r["contracts"] for r in board),
              "contracts_asked": len(jobs), "contracts_failed": failed}
    doc = {"schema": "futures-curves.v1", "engine": ENGINE, "version": VERSION, "generated_at": now.isoformat(timespec="seconds"),
           "as_of": max((r["as_of"] for r in board), default=None), "ok": len(board) >= 10,
           "what": "Each commodity's futures prices by delivery month, the yearly roll a holder earns (backwardation) or pays "
                   "(contango), and a rule tested on energy since the 1980s: hold while the nearest contract is above the next.",
           "source": SOURCE, "counts": counts, "groups": list(B.GROUPS), "board": board, "record": record,
           "eia": {"checked": checked, "errors": eia_errs[:10],
                   "ends": max((m[-1][0] for m in mons.values() if m), default=None)},
           "page": "/futures-curves.html", "seconds": round(time.time() - t0, 1)}
    put(client, HIST, {"engine": ENGINE, "version": VERSION, "generated_at": doc["generated_at"],
                       "fields": ["month", "slope c1/c2-1", "slope c1/c4-1", "contract 1", "slope change on a year"],
                       "energy": hist, "stocks": stocks, "daily": {d: snaps["days"][d] for d in days[-400:]}})
    put(client, DOC, doc)
    return {"statusCode": 200, "body": json.dumps({"ok": doc["ok"], "commodities": counts["commodities"], "seconds": doc["seconds"],
                                                    "tested": list(record["markets"]), "eia_errors": len(eia_errs)})}
