"""justhodl-retail-flow 1.0.0 - what retail traders buy, sell and capitulate on, from Nasdaq's Retail Trading Activity
Tracker (NDAQ/RTAT: every US stock and fund, daily since January 2016, subscribed by Khalid on 2026-12-15).

Daily (EventBridge Scheduler justhodl-retail-flow-daily, after Nasdaq's ~6 a.m. ET delivery):
  1. Access check with the Nasdaq Data Link key (Parameter Store /justhodl/nasdaq-datalink/api-key, never printed).
     While Nasdaq has the account locked, the page says so and nothing else changes.
  2. Load: new days by paging; missing years by bulk export, newest year first, as many as fit in this run (the rest
     follow on later daily runs). Raw rows go to the PRIVATE bank rtat-bank/ (rtat_bank.py); never public.
  3. Read every loaded day: retail's share and net buying by asset class (stocks, S&P 500, funds by kind, crypto,
     metals, leveraged, inverse), concentration (top 10 / top 50 share, effective names), weekly since 2016 with the
     change from a year earlier; per ticker: activity, surge, sentiment against its own year (z), state
     (capitulating, buying the dip, chasing, selling into strength, buying, selling), price moves from the Polygon day
     files, retail against smart money (footprint score).
  4. Research: what the S&P 500 / bitcoin / gold did after weeks of heavy retail selling or buying (since 2016), and
     what stocks did after retail capitulated / chased (since August 2021, prices from the Polygon day files).

Public outputs (derived reads only): data/retail-flow.json, data/retail-flow/history.json, data/retail-flow/t/<T>.json.
"""
from __future__ import annotations

import gzip
import hashlib
import json
import math
import os
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timezone

import boto3
from botocore.config import Config

import rf_core as C
import rtat_bank as RB

VERSION = "1.0.1"   # 1.0.1: every Nasdaq call goes through ndl_limit (Dec 21 2026)
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
OUT = "data/retail-flow.json"
HIST = "data/retail-flow/history.json"
TDIR = "data/retail-flow/t/"
TSTATE = "rtat-bank/_tdocs.json.gz"          # md5 of each ticker document (write on change), private
RESEARCH = "rtat-bank/_research.json.gz"     # last event research (weekly), private copy
GROUPED = "data/warm/polygon-full/grouped/"
SPLITS = "data/warm/polygon-bank/splits/"
AR_BANK = "asset-returns-bank/"
SOURCE = {"name": "Nasdaq Retail Trading Activity Tracker (RTAT)", "link": "https://data.nasdaq.com/databases/RTAT",
          "publisher": "Nasdaq Data Link",
          "note": "Licensed data (Khalid's subscription). The raw daily rows stay private; this page shows reads made "
                  "from them: shares, net buying, ranks, states and averages."}
MAX_TDOCS = 2500
PRICE_DAYS = 300
s3 = boto3.client("s3", region_name="us-east-1", config=Config(max_pool_connections=48,
                                                               retries={"max_attempts": 3, "mode": "standard"}))


def raw(key):
    b = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
    return gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b


def get_json(key, default=None):
    try:
        return json.loads(raw(key))
    except Exception:  # noqa: BLE001
        return default


def put_json(key, doc, cache="max-age=600"):
    assert key.startswith("data/retail-flow"), key
    body = json.dumps(doc, separators=(",", ":"), allow_nan=False).encode("utf-8")
    s3.put_object(Bucket=BUCKET, Key=key, Body=body, ContentType="application/json", CacheControl=cache)
    return len(body)


def put_private(key, doc):
    assert key.startswith("rtat-bank/") and key.endswith(".gz"), key
    s3.put_object(Bucket=BUCKET, Key=key, Body=gzip.compress(json.dumps(doc, separators=(",", ":")).encode(), 6),
                  ContentType="application/gzip", CacheControl="no-store")


def table(doc):
    cols = (doc or {}).get("columns") or []
    return [dict(zip(cols, r)) for r in (doc or {}).get("rows") or []]


def clean(o):
    """Round floats and turn NaN/inf into None so the documents always parse."""
    if isinstance(o, float):
        return round(o, 6) if (o == o and abs(o) != float("inf")) else None
    if isinstance(o, dict):
        return {k: clean(v) for k, v in o.items()}
    if isinstance(o, (list, tuple)):
        return [clean(v) for v in o]
    return o


# ---------------------------------------------------------------- load the bank
def load(st, deadline, log):
    """Bring the private bank up to date. Returns (state, days added)."""
    added = 0
    today = date.today()
    years = st.setdefault("years", {})
    # 1. compact finished years that still sit as day files
    for y in sorted({int(d[:4]) for d in RB.list_day_files(s3)}):
        if y < today.year and str(y) not in years and time.time() < deadline - 120:
            docs = [RB.read_day(s3, d) for d in RB.list_day_files(s3, y)]
            docs = [d for d in docs if d]
            if docs:
                RB.put_year(s3, y, docs)
                years[str(y)] = {"days": len(docs), "first": docs[0]["date"], "last": docs[-1]["date"],
                                 "via": "compacted"}
                log("[bank] compacted %d: %d days" % (y, len(docs)))
    # 2. new days since the newest loaded day (paging, cheap)
    last = st.get("last_day")
    if last:
        rows = list(RB.query("RTAT", {"date.gt": last}))
        by_day = RB.group_days(rows)
        for d in sorted(by_day):
            RB.put_day(s3, RB.day_doc(d, by_day[d]))
            added += 1
            st["last_day"] = max(st.get("last_day") or d, d)
        log("[bank] %d new day(s) after %s (%d rows)" % (len(by_day), last, len(rows)))
    # 3. missing years by bulk export, newest first, as time allows
    for y in range(today.year, 2015, -1):
        if str(y) in years and years[str(y)].get("complete"):
            continue
        if y == today.year and st.get("current_year_loaded") == y:
            continue
        if time.time() > deadline - 330:
            log("[bank] out of time before %d; next run goes on" % y)
            break
        t0 = time.time()
        by_day = RB.group_days(RB.export_rows({"date.gte": "%d-01-01" % y, "date.lte": "%d-12-31" % y},
                                              wait_s=max(60, int(deadline - time.time() - 240))))
        days = sorted(by_day)
        if y < today.year:
            if days:
                RB.put_year(s3, y, [RB.day_doc(d, by_day[d]) for d in days])
            years[str(y)] = {"days": len(days), "first": days[0] if days else None,
                             "last": days[-1] if days else None, "via": "export", "complete": True}
        else:
            for d in days:
                RB.put_day(s3, RB.day_doc(d, by_day[d]))
            st["current_year_loaded"] = y
        if days:
            st["last_day"] = max(st.get("last_day") or days[-1], days[-1])
            st["first_day"] = min(st.get("first_day") or days[0], days[0])
        added += len(days)
        log("[bank] %d: %d days by export in %.0f s" % (y, len(days), time.time() - t0))
    st["complete"] = all(str(y) in years and years[str(y)].get("complete") for y in range(2016, today.year)) and \
        st.get("current_year_loaded") == today.year
    return st, added


# ---------------------------------------------------------------- inputs already in the system
def reference(log):
    etfs = {C.norm(r.get("t")): r for r in table(get_json("data/smart-money-footprints/etfs.json", {}))}
    stocks = {C.norm(r.get("t")): r for r in table(get_json("data/smart-money-footprints/stocks.json", {}))}
    sp_doc = get_json("data/sp500.json", {}) or {}
    mem = sp_doc.get("members") or {}
    sp = {C.norm(t) for t in (mem.keys() if isinstance(mem, dict) else [m.get("ticker") if isinstance(m, dict) else m
                                                                        for m in mem])}
    so = get_json("data/stock-order.json", {}) or {}
    leaders = {C.norm(t): i for i, t in enumerate(so.get("leaders") or [])}
    log("[ref] funds %d, stocks %d, S&P 500 %d, leaders %d" % (len(etfs), len(stocks), len(sp), len(leaders)))
    return etfs, stocks, sp, leaders


def grouped_days():
    out = []
    for y in range(2021, date.today().year + 1):
        for page in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix="%s%d/" % (GROUPED, y)):
            for o in page.get("Contents") or []:
                name = o["Key"].rsplit("/", 1)[-1]
                if name.endswith(".json.gz") and len(name) >= 10 and name[:4].isdigit():
                    out.append((name[:10], o["Key"]))
    return sorted(out)


def read_prices(items, want, log):
    """{ticker: {day: close}} for the wanted tickers + {day: total dollar volume} from the Polygon day files."""
    def one(item):
        d, key = item
        try:
            res = json.loads(raw(key)).get("results") or []
        except Exception:  # noqa: BLE001
            return d, None, 0.0
        px, tot = {}, 0.0
        for row in res:
            try:
                c, v = float(row.get("c") or 0), float(row.get("v") or 0)
            except (TypeError, ValueError):
                continue
            if c <= 0:
                continue
            tot += c * v
            t = C.norm(row.get("T"))
            if t in want:
                px[t] = (c, c * v)
        return d, px, tot
    closes, dollars, totals = {}, {}, {}
    with ThreadPoolExecutor(32) as ex:
        for d, px, tot in ex.map(one, items):
            if px is None or len(px) < 50:
                continue
            totals[d] = tot
            for t, (c, dv) in px.items():
                closes.setdefault(t, {})[d] = c
                dollars.setdefault(t, {})[d] = dv
    log("[px] %d day files, %d tickers priced" % (len(totals), len(closes)))
    return closes, dollars, totals


def recorded_splits(first, last):
    out = {}
    y, m = int(first[:4]), int(first[5:7])
    months = []
    while (y, m) <= (int(last[:4]), int(last[5:7])):
        months.append("%04d-%02d" % (y, m))
        y, m = (y + 1, 1) if m == 12 else (y, m + 1)

    def one(month):
        doc = get_json(SPLITS + month + ".json.gz")
        return doc if isinstance(doc, list) else ((doc or {}).get("results") or [])
    with ThreadPoolExecutor(8) as ex:
        for rows in ex.map(one, months):
            for r in rows or []:
                try:
                    f = float(r["split_from"]) / float(r["split_to"])
                    if f > 0 and abs(math.log(f)) >= math.log(1.25):
                        out.setdefault(C.norm(r["ticker"]), []).append([str(r["execution_date"])[:10], f])
                except (KeyError, TypeError, ValueError, ZeroDivisionError):
                    continue
    return out


def bank_weekly(sym):
    """Friday-week closes of a symbol from the asset returns bank (private), {week: close}."""
    doc = get_json(AR_BANK + sym + ".json.gz", {}) or {}
    out = {}
    for row in doc.get("rows") or []:
        try:
            out[C.week_of(str(row[0])[:10])] = float(row[1])
        except (TypeError, ValueError, IndexError):
            continue
    return out


# ---------------------------------------------------------------- outputs
ROW_COLS = ["t", "n", "g", "sub", "act", "act20", "surge", "sen", "chg5", "z", "pct", "streak", "state", "flow", "r1d",
            "r5d", "r1m", "r3m", "off3m", "intensity", "sm", "sm_verdict", "rank", "lead", "sp"]


def row_of(rd):
    return [rd.get(c) for c in ROW_COLS]


def waiting_doc(prev, status, note, log):
    doc = dict(prev or {})
    doc.update({"schema": "retail-flow.v1", "engine": "justhodl-retail-flow", "version": VERSION,
                "generated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"), "status": status,
                "status_note": note, "source": SOURCE})
    put_json(OUT, clean(doc), cache="max-age=300")
    log("[out] %s: %s" % (status, note))
    return doc


def lambda_handler(event=None, context=None):
    try:
        return _handler(event, context)
    finally:
        RB.SB.release()


def _handler(event=None, context=None):
    t_start = time.time()
    event = event or {}
    budget = float(event.get("budget_s") or 840)
    deadline = t_start + budget
    logs = []

    def log(msg):
        print(msg)
        logs.append(msg)

    prev = get_json(OUT, {}) or {}
    st = RB.state(s3)
    level, why = RB.access()
    st["access"] = {"level": level, "checked": datetime.now(timezone.utc).isoformat(timespec="seconds"),
                    "why": why[:200]}
    log("[access] %s %s" % (level, why))
    if level != "paid" and not st.get("last_day"):
        RB.save_state(s3, st)
        note = ("Nasdaq has your Data Link account locked (it answers 'account temporarily disabled'), so the tracker "
                "can't be read yet. The history since 2016 loads on the first daily run after Nasdaq lifts the lock."
                if "QELx06" in why or "429" in why else
                "The Retail Trading Activity Tracker isn't open to the key yet (%s). It loads on the first daily run "
                "after access works." % (why or level))
        waiting_doc(prev, "waiting", note, log)
        return {"status": "waiting", "why": why}
    if level == "paid" and not event.get("skip_load"):
        try:
            st, added = load(st, deadline - 420, log)
        except Exception as e:  # noqa: BLE001
            log("[bank] load stopped: %s" % str(e)[:200])
            added = 0
        RB.save_state(s3, st)
    else:
        added = 0
        log("[bank] no new load (%s); building from the bank" % level)
    if not st.get("last_day"):
        waiting_doc(prev, "loading", "The tracker's history is loading; the first reads appear after the load.", log)
        return {"status": "loading"}

    # ---- reference data and the panel
    etfs, stocks, sp, leaders = reference(log)
    cls_cache = {}

    def cls(t):
        c = cls_cache.get(t)
        if c is None:
            c = cls_cache[t] = C.classify(t, etfs.get(t), stocks.get(t), sp)
        return c

    def groups_of(t):
        return cls(t)[1]
    panel = C.Panel()
    agg_days, agg_rows, conc_rows = [], [], []
    t0 = time.time()
    for doc in RB.iter_all_days(s3, st, log):
        panel.add(doc)
        g, conc = C.day_aggregate(doc, groups_of)
        agg_days.append(doc["date"])
        row = []
        for k in C.AGG:
            x = g.get(k) or [None, None, None, 0]
            row += [x[0], x[1], x[2], x[3]]
        agg_rows.append(row)
        conc_rows.append([conc["top10"], conc["top50"], conc["eff"], conc["n"]])
    panel.finish()
    days = panel.days
    log("[read] %d days, %d tickers in %.0f s (%s .. %s)" % (len(days), len(panel.act), time.time() - t0,
                                                            days[0] if days else "-", days[-1] if days else "-"))
    if not days:
        waiting_doc(prev, "loading", "No tracker days are in the bank yet.", log)
        return {"status": "loading"}
    as_of = days[-1]

    # ---- universe to profile: meaningful 20-day activity
    uni = []
    for t, A in panel.act.items():
        a20 = C.mean(C.tail_vals(A, 20))
        if a20 and a20 >= C.MIN_ACT and A[-1] == A[-1]:
            uni.append((a20, t))
    uni.sort(reverse=True)
    uni_t = [t for _, t in uni]
    want = set(uni_t) | {"SPY"}
    log("[uni] %d tickers profiled" % len(uni_t))

    # ---- prices (recent; all since 2021 on research days)
    gd = grouped_days()
    research_due = (time.time() < deadline - 330) and (
        not st.get("research_at") or (datetime.now(timezone.utc) - datetime.fromisoformat(st["research_at"])).days >= 6)
    items = gd if research_due else gd[-PRICE_DAYS:]
    closes, dollars, totals = read_prices(items, want, log)
    splits = recorded_splits(items[0][0], items[-1][0]) if items else {}

    def series(t, upto=None):
        c = closes.get(t) or {}
        rows = sorted(c.items())
        if upto:
            rows = rows[-upto:]
        return C.clean_jumps(C.adjust_splits(rows, splits.get(t) or []))

    # ---- per ticker reads
    fp_stock = {t: r for t, r in stocks.items()}
    fp_etf = {t: r for t, r in etfs.items()}
    reads = {}
    day_idx = {d: i for i, d in enumerate(days)}
    recent_px_days = [d for d in sorted(totals)][-20:]
    for rank, t in enumerate(uni_t, 1):
        px = C.price_reads(series(t, 260))
        rd = C.ticker_read(t, panel.act[t], panel.sen[t], days, px)
        g, aggs, sub = cls(t)
        ref = fp_etf.get(t) or fp_stock.get(t) or {}
        rd.update({"n": ref.get("n"), "g": g, "sub": sub, "rank": rank, "lead": leaders.get(t), "sp": t in sp,
                   "sm": ref.get("score"), "sm_verdict": ref.get("verdict"), "aggs": aggs})
        # retail intensity: retail share of retail dollars against the ticker's share of all dollars traded
        num = den = 0.0
        for d in recent_px_days:
            i = day_idx.get(d)
            dv = (dollars.get(t) or {}).get(d)
            if i is None or not dv or not totals.get(d):
                continue
            a = panel.act[t][i]
            if a == a:
                num += a
                den += dv / totals[d]
        rd["intensity"] = (num / den) if den > 0 else None
        reads[t] = rd
    log("[reads] %d tickers" % len(reads))

    # ---- groups now (latest day) and weekly history
    gi = {k: i for i, k in enumerate(C.AGG)}
    weeks, wrows = C.weekly(agg_days, agg_rows)
    _, wconc = C.weekly(agg_days, conc_rows)
    hist_groups = {}
    for k in C.AGG:
        j = gi[k] * 4
        share = [w[j] for w in wrows]
        sen = [w[j + 1] for w in wrows]
        buy = [w[j + 2] for w in wrows]
        hist_groups[k] = {"name": C.AGG_NAME[k], "share": share, "sen": sen, "buy": buy, "z": C.zscores(sen),
                          "share_yoy": C.yoy(weeks, share, diff=False), "sen_yoy": C.yoy(weeks, sen)}
    conc_hist = {"top10": [w[0] for w in wconc], "top50": [w[1] for w in wconc], "eff": [w[2] for w in wconc],
                 "n": [w[3] for w in wconc]}
    conc_hist["top10_yoy"] = C.yoy(weeks, conc_hist["top10"])
    # day level for the board
    groups_now = []
    for k in C.AGG:
        j = gi[k] * 4
        sens = [r[j + 1] for r in agg_rows]
        last = agg_rows[-1]
        prev5 = agg_rows[-6] if len(agg_rows) > 5 else None
        sh = [r[j] for r in agg_rows]
        z = None
        prev = [x for x in sens[-253:-1] if C.isnum(x)]
        if C.isnum(last[j + 1]) and len(prev) >= 60:
            m = sum(prev) / len(prev)
            sd = math.sqrt(sum((x - m) ** 2 for x in prev) / (len(prev) - 1))
            z = (last[j + 1] - m) / sd if sd else None
        sh_y = sh[-253] if len(sh) > 252 else None
        groups_now.append({"key": k, "name": C.AGG_NAME[k], "share": last[j], "sen": last[j + 1], "buy": last[j + 2],
                           "names": last[j + 3], "z": z,
                           "sen_chg5": (last[j + 1] - prev5[j + 1]) if prev5 and C.isnum(last[j + 1]) and
                           C.isnum(prev5[j + 1]) else None,
                           "share_yoy": (last[j] / sh_y - 1.0) if C.isnum(sh_y) and sh_y and C.isnum(last[j]) else None,
                           "sen_avg_1y": C.mean([x for x in sens[-252:] if C.isnum(x)])})
    conc_now = {"top10": conc_rows[-1][0], "top50": conc_rows[-1][1], "eff": conc_rows[-1][2], "n": conc_rows[-1][3],
                "top10_1y_ago": conc_rows[-253][0] if len(conc_rows) > 252 else None,
                "top_names": [[t, reads[t]["act"]] for t in uni_t[:10] if t in reads]}

    # ---- sectors of stocks (S&P 500 row first)
    sec_acc = {}
    for t, rd in reads.items():
        if "stocks" not in rd["aggs"]:
            continue
        keys = [rd["sub"] or "Other"]
        for k in keys:
            x = sec_acc.setdefault(k, [0.0, 0.0, 0.0, 0.0, 0, 0.0, 0.0])
            a = rd.get("act20") or 0
            x[0] += a
            x[4] += 1
            if C.isnum(rd.get("sen")):
                x[1] += a * rd["sen"]
                x[2] += a
                if rd["sen"] > 0:
                    x[3] += a
            if C.isnum(rd.get("z")):
                x[5] += a * rd["z"]
                x[6] += a
    sectors = [{"sec": k, "share": x[0], "sen": (x[1] / x[2]) if x[2] else None, "buy": (x[3] / x[2]) if x[2] else None,
                "z": (x[5] / x[6]) if x[6] else None, "names": x[4]} for k, x in sec_acc.items()]
    sectors.sort(key=lambda s: -(s["share"] or 0))

    # ---- lists
    def pick(f, key, rev=True, n=40):
        rows = [rd for rd in reads.values() if f(rd)]
        rows.sort(key=lambda rd: (rd.get(key) if C.isnum(rd.get(key)) else -1e18 if rev else 1e18), reverse=rev)
        return [row_of(rd) for rd in rows[:n]]
    big = lambda rd: (rd.get("act20") or 0) >= 0.0002          # noqa: E731
    lists = {
        "buying": pick(lambda rd: big(rd) and (rd.get("sen") or 0) > 0, "flow"),
        "selling": pick(lambda rd: big(rd) and (rd.get("sen") or 0) < 0, "flow", rev=False),
        "capitulating": pick(lambda rd: rd["state"] == "CAPITULATING", "act20"),
        "buying_dip": pick(lambda rd: rd["state"] == "BUYING_DIP", "act20"),
        "chasing": pick(lambda rd: rd["state"] == "CHASING", "act20"),
        "selling_rip": pick(lambda rd: rd["state"] == "SELLING_RIP", "act20"),
        "turning_up": pick(lambda rd: big(rd) and C.isnum(rd.get("chg5")), "chg5"),
        "turning_down": pick(lambda rd: big(rd) and C.isnum(rd.get("chg5")), "chg5", rev=False),
        "surges": pick(lambda rd: (rd.get("act20") or 0) >= 0.0001 and C.isnum(rd.get("surge")), "surge"),
        "most_traded": [row_of(reads[t]) for t in uni_t[:40]],
        "retail_heavy": pick(lambda rd: big(rd) and C.isnum(rd.get("intensity")), "intensity"),
        "retail_buys_sm_sells": pick(lambda rd: big(rd) and (rd.get("z") or 0) >= 0.5 and (rd.get("sen") or 0) > 0
                                     and C.isnum(rd.get("sm")) and rd["sm"] <= -20, "flow"),
        "retail_sells_sm_buys": pick(lambda rd: big(rd) and (rd.get("z") or 0) <= -0.5 and (rd.get("sen") or 0) < 0
                                     and C.isnum(rd.get("sm")) and rd["sm"] >= 20, "flow", rev=False),
    }
    state_counts = {}
    for rd in reads.values():
        state_counts[rd["state"]] = state_counts.get(rd["state"], 0) + 1

    # ---- heat map tiles: the 320 most traded, each in its group
    tiles = [row_of(reads[t]) for t in uni_t[:320]]
    spy = reads.get("SPY")

    # ---- research: market after weeks of heavy retail selling / buying since 2016
    research = {}
    try:
        research["market"] = {}
        for k, sym, label in (("stocks", "SPY", "S&P 500 (SPY)"), ("crypto", "BTCUSD", "Bitcoin"),
                              ("metals", "GLD", "Gold (GLD)")):
            pw = bank_weekly(sym)
            res = C.market_research(weeks, hist_groups[k]["z"], pw)
            res["against"] = label
            res["group"] = C.AGG_NAME[k]
            research["market"][k] = res
    except Exception as e:  # noqa: BLE001
        log("[research] market stopped: %s" % str(e)[:160])
    prior = {}
    try:
        prior = json.loads(gzip.decompress(s3.get_object(Bucket=BUCKET, Key=RESEARCH)["Body"].read()))
    except Exception:  # noqa: BLE001
        prior = {}
    research["events"] = prior.get("events")
    if research_due:
        try:
            research["events"] = event_research(days, panel, uni_t[:1500], series, log, deadline)
            put_private(RESEARCH, {"events": research["events"], "at": datetime.now(timezone.utc).isoformat()})
            st["research_at"] = datetime.now(timezone.utc).isoformat(timespec="seconds")
        except Exception as e:  # noqa: BLE001
            log("[research] events stopped: %s" % str(e)[:160])

    # ---- headline
    gnow = {g["key"]: g for g in groups_now}
    stk = gnow.get("stocks") or {}
    cap_n = state_counts.get("CAPITULATING", 0)
    chase_n = state_counts.get("CHASING", 0)
    z = stk.get("z")
    if C.isnum(z) and z <= -1.5:
        mstate = "Retail selling hard"
    elif C.isnum(z) and z <= -0.5:
        mstate = "Retail selling"
    elif C.isnum(z) and z >= 1.5:
        mstate = "Retail buying hard"
    elif C.isnum(z) and z >= 0.5:
        mstate = "Retail buying"
    else:
        mstate = "Retail about normal"
    headline = {"state": mstate, "stocks_sen": stk.get("sen"), "stocks_z": z, "stocks_chg5": stk.get("sen_chg5"),
                "stocks_buy_share": stk.get("buy"), "sp500": gnow.get("sp500"), "capitulating": cap_n,
                "chasing": chase_n, "buying_dip": state_counts.get("BUYING_DIP", 0),
                "selling_rip": state_counts.get("SELLING_RIP", 0), "top10_share": conc_now["top10"],
                "spy": row_of(spy) if spy else None}

    # ---- ticker documents (weekly since 2016), write on change
    tstate = {}
    try:
        tstate = json.loads(gzip.decompress(s3.get_object(Bucket=BUCKET, Key=TSTATE)["Body"].read()))
    except Exception:  # noqa: BLE001
        tstate = {}
    wk_idx = []
    cur = None
    for i, d in enumerate(days):
        w = C.week_of(d)
        if w != cur:
            wk_idx.append((w, i))
            cur = w
    bounds = [(w, i, (wk_idx[j + 1][1] if j + 1 < len(wk_idx) else len(days))) for j, (w, i) in enumerate(wk_idx)]
    jobs = []
    for t in (["SPY"] if "SPY" in reads else []) + [t for t in uni_t[:MAX_TDOCS] if t != "SPY"]:
        A, S = panel.act[t], panel.sen[t]
        wa, ws, ww = [], [], []
        for w, i, j in bounds:
            av = [x for x in A[i:j] if x == x]
            sv = [x for x in S[i:j] if x == x]
            if not av and not sv:
                continue
            ww.append(w)
            wa.append(round(sum(av) / len(av) * 100, 5) if av else None)
            ws.append(round(sum(sv) / len(sv), 2) if sv else None)
        rd = {k: v for k, v in reads[t].items() if k != "aggs"}
        doc = clean({"t": t, "as_of": as_of, "read": rd, "state_label": C.STATE_LABEL.get(rd["state"]),
                     "weeks": ww, "act_pct": wa, "sen": ws, "sen_yoy": C.yoy(ww, ws),
                     "note": "Weekly averages of Nasdaq's retail tracker: act_pct = share of all retail dollars (%), "
                             "sen = net retail buying over 10 days (-100..+100)."})
        body = json.dumps(doc, separators=(",", ":"), allow_nan=False).encode()
        h = hashlib.md5(body).hexdigest()
        if tstate.get(t) != h:
            jobs.append((t, body, h))
    if time.time() < deadline - 30:
        def wr(job):
            t, body, h = job
            s3.put_object(Bucket=BUCKET, Key=TDIR + t + ".json", Body=body, ContentType="application/json",
                          CacheControl="max-age=1800")
            return t, h
        with ThreadPoolExecutor(32) as ex:
            for t, h in ex.map(wr, jobs):
                tstate[t] = h
        put_private(TSTATE, tstate)
    log("[tdocs] %d written, %d unchanged" % (len(jobs), len(tstate) - len(jobs)))

    hist = clean({"schema": "retail-flow-history.v1", "as_of": as_of, "weeks": weeks, "groups": hist_groups,
                  "conc": conc_hist, "spy": [bank_weekly("SPY").get(w) for w in weeks]})
    put_json(HIST, hist, cache="max-age=1800")
    out = clean({
        "schema": "retail-flow.v1", "engine": "justhodl-retail-flow", "version": VERSION,
        "generated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"), "as_of": as_of,
        "status": "live" if st.get("complete") else "partial",
        "status_note": None if st.get("complete") else
        "History is still loading year by year (newest first); long-run views fill in over the next daily runs.",
        "source": SOURCE,
        "coverage": {"first_day": days[0], "last_day": as_of, "days": len(days), "tickers_today": conc_now["n"],
                     "profiled": len(uni_t), "years": sorted(y for y, v in (st.get("years") or {}).items() if (v or {}).get("days")),
                     "prices_through": max(totals) if totals else None},
        "headline": headline, "groups": groups_now, "concentration": conc_now, "sectors": sectors,
        "state_counts": state_counts, "state_label": C.STATE_LABEL, "row_cols": ROW_COLS, "tiles": tiles,
        "tile_groups": C.TILE_GROUPS, "lists": lists, "research": research,
        "rules": {"states": C.__doc__.split("States:")[1].strip(),
                  "retail_share": "Share of all retail dollar volume that day.",
                  "net_buying": "Net retail buying minus selling over the latest 10 trading days, -100 to +100.",
                  "z": "Today's sentiment against the ticker's own last year (standard deviations).",
                  "surge": "5-day average activity divided by the 60-day average.",
                  "intensity": "Retail share of retail dollars divided by the ticker's share of all dollars traded "
                               "(20 days, Polygon day files): above 1 means retail is a bigger part of its trading "
                               "than of the market's.",
                  "groups": "Groups use today's lists (S&P 500 members, fund kinds), applied back in time."},
        "run": {"seconds": round(time.time() - t_start, 1), "added_days": added, "logs": logs[-40:]},
    })
    put_json(OUT, out, cache="max-age=600")
    RB.save_state(s3, st)
    log("[out] as_of %s, %d tiles, %.0f s" % (as_of, len(tiles), time.time() - t_start))
    return {"status": out["status"], "as_of": as_of, "days": len(days), "profiled": len(uni_t),
            "states": state_counts, "seconds": round(time.time() - t_start, 1)}


def event_research(days, panel, tickers, series, log, deadline):
    """What a stock did 5 / 20 / 60 trading days after retail first capitulated, chased, bought the dip or sold into
    strength (first day of the state in 20 days), against SPY, since prices start (August 2021)."""
    spy = dict(series("SPY"))
    first_px = min(spy) if spy else None
    if not first_px:
        return None
    start = next((i for i, d in enumerate(days) if d >= first_px), len(days))
    hz = (5, 20, 60)
    out = {k: {h: [] for h in hz} for k in ("CAPITULATING", "CHASING", "BUYING_DIP", "SELLING_RIP")}
    base = {h: [] for h in hz}
    spy_days = sorted(spy)
    pos = {d: i for i, d in enumerate(spy_days)}
    done = 0
    for t in tickers:
        if time.time() > deadline - 90:
            log("[research] stopped for time after %d tickers" % done)
            break
        c = dict(series(t))
        if len(c) < 200 or t == "SPY":
            continue
        sts = C.daily_states(panel.act[t], panel.sen[t], c, days, start)
        last_seen = {}
        for k, s in enumerate(sts):
            i = start + k
            d = days[i]
            if d not in pos or d not in c:
                continue
            p = pos[d]
            for h in hz:
                if p + h < len(spy_days):
                    d2 = spy_days[p + h]
                    if d2 in c and k % 10 == 0:
                        base[h].append((c[d2] / c[d] - 1) - (spy[d2] / spy[d] - 1))
            if s in out and i - last_seen.get(s, -999) > 20:
                for h in hz:
                    if p + h < len(spy_days):
                        d2 = spy_days[p + h]
                        if d2 in c:
                            out[s][h].append((c[d2] / c[d] - 1) - (spy[d2] / spy[d] - 1))
            if s in out:
                last_seen[s] = i
        done += 1
    res = {"from": days[start] if start < len(days) else None, "tickers": done,
           "note": "Returns after the first day of each state in 20 days, minus SPY over the same days. 'All days' "
                   "samples every 10th day of the same stocks.",
           "states": {k: {"%dd" % h: C.forward_stats(v[h]) for h in hz} for k, v in out.items()},
           "all_days": {"%dd" % h: C.forward_stats(base[h]) for h in hz}}
    log("[research] events over %d tickers" % done)
    return res
