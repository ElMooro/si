"""justhodl-best-trades - one short list of today's best trades across stocks, funds and other asset classes, picked only by
the methods that kept working after 2010, with the reason, the risk against the reward and the sell plan of each, and the
list itself tested since 1996 against simply holding the S&P 500.

Khalid, 2026-12-21 22:02 UTC: "Build all three" (idea 1: "Best trades page: only methods that held up after 2010 get to pick,
like the combined score, the value, momentum and quality blend, and the regime board for ETFs. Each pick shows why, its risk
against reward and when to sell.").

Five lists from four engines may pick (each one's first five names beat its own field from 2011 on, on one shared yardstick):
the value + momentum + quality stocks (pick models), the regime board's funds and asset classes, the hottest themes and the
combined score's markets. Two names from each, equal weight, bills when the market regime reads risk off; that rule was
chosen on 1996-2010 from 36 rules and is judged on 2011 onward. The page says plainly whether it beats the S&P 500.

Reads only what the system already publishes or keeps (no paid source is added):
  * data/pick-models.json + /monthly-top.json, data/regime-board/{history,picks}.json, data/theme-heat.json + /history.json,
    data/combined-score.json + /history.json, data/regime-verdict.json + /history.json, data/decision-desk.json,
    data/buy-check.json + /screener.json, data/sell-signals.json, data/earnings.json
  * data/boom-signs/stocks.json (industry booms and busts): a caution beside a pick whose industry has some of the worst signs
  * private banks, read only: risk-engine-bank/v1, asset-picker-bank/pm, asset-performance-bank/v2 (dividend-adjusted closes)
  * the picks' own daily closes through the site's data proxy (the bars chart.html draws); the 3-month bill from FRED

Writes data/best-trades.json, data/best-trades/history.json, data/best-trades/picks/<YYYY-MM-DD>.json (the day's picks, written
once and never rewritten), data/best-trades/picks/index.json and data/best-trades/_state.json. Starts nothing, sends nothing.
Events: {} | {"dry": true} | {"rewrite": true} (replace today's own dated picks after a fix)
"""
from __future__ import annotations
try:  # no stock or fund goes out as a buy while Copp says no (Khalid, 2027-01-02; aws/shared/copp_gate_docs.py)
    import copp_gate_docs
    copp_gate_docs.install()
except ImportError:
    pass
try:  # FRED first, the publisher's own number when FRED is missing or late (aws/shared/direct_stand_in)
    import direct_stand_in  # noqa: F401
except Exception:  # noqa: BLE001 - it never blocks the engine
    pass
try:  # the site's sign-in door (aws/shared/jh_pass): our own addresses are told who is asking
    import jh_pass  # noqa: F401
except Exception:  # noqa: BLE001 - never blocks the engine
    pass

from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import gzip
import json
import os
import time
import urllib.parse
import urllib.request

import boom_signs_read
import bt_build as B
import bt_core as C

ENGINE = "justhodl-best-trades"
VERSION = "1.4.0"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
DOC = "data/best-trades.json"
HIST = "data/best-trades/history.json"
PICKS = "data/best-trades/picks/%s.json"
INDEX = "data/best-trades/picks/index.json"
STATE = "data/best-trades/_state.json"
BANKS = ("risk-engine-bank/v1/%s.json.gz", "asset-picker-bank/pm/%s.json.gz", "asset-performance-bank/v2/%s.json.gz")   # first that has it wins
INPUTS = {"pm": "data/pick-models.json", "monthly_top": "data/pick-models/monthly-top.json", "rb_hist": "data/regime-board/history.json",
          "rb_picks": "data/regime-board/picks.json", "th": "data/theme-heat.json", "th_hist": "data/theme-heat/history.json",
          "cs": "data/combined-score.json", "cs_hist": "data/combined-score/history.json", "rv": "data/regime-verdict.json",
          "rv_hist": "data/regime-verdict/history.json"}
EXTRA = {"dd": "data/decision-desk.json", "bc": "data/buy-check.json", "screener": "data/buy-check/screener.json",
         "sell": "data/sell-signals.json", "earn": "data/earnings.json", "th_etfs": "data/theme-heat/etfs.json"}
PROXY = "https://justhodl-data-proxy.raafouis.workers.dev"
UA = "JustHodl-BestTrades/1.0"
SOURCE = [
    {"name": "JustHodl engines: pick models, regime board, hottest themes, combined score, market regime verdict, final decisions, buy checklist, sell rules", "url": "https://justhodl.ai/"},
    {"name": "Financial Modeling Prep: dividend-adjusted closes (through the system's price banks)", "url": "https://site.financialmodelingprep.com/"},
    {"name": "FRED: 3-month Treasury bill", "url": "https://fred.stlouisfed.org/series/TB3MS"},
]
CAVEATS = [
    "The combined score and the market regime verdict were themselves set on 1996-2010, so the early record looks better than it could have been.",
    "The regime board's history starts in 2001 and uses the funds that are large today.",
    "Themes were named with hindsight, and before a theme's fund existed its stocks stand in for it.",
    "Early years miss about half of the S&P 500 companies that later left the index.",
    "Every buy and sell is charged 0.10%. Taxes are not counted.",
]


def secret(names, params):
    try:
        from managed_secret import managed_secret
        return managed_secret(names, params) or ""
    except Exception:  # noqa: BLE001
        return ""


def s3():
    import boto3
    from botocore.config import Config
    return boto3.client("s3", config=Config(max_pool_connections=64))


def get_json(client, key):
    try:
        raw = client.get_object(Bucket=BUCKET, Key=key)["Body"].read()
        if raw[:2] == b"\x1f\x8b":
            raw = gzip.decompress(raw)
        return json.loads(raw)
    except Exception:  # noqa: BLE001
        return None


def put_json(client, key, obj, max_age=600):
    body = gzip.compress(json.dumps(obj, separators=(",", ":"), allow_nan=False).encode(), 6)
    client.put_object(Bucket=BUCKET, Key=key, Body=body, ContentType="application/json", ContentEncoding="gzip",
                      CacheControl="max-age=%d" % max_age)
    return len(body)


def http_json(url, timeout=45, tries=3):
    last = None
    for k in range(tries):
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": UA, "Accept": "application/json"}), timeout=timeout) as r:
                return json.loads(r.read())
        except Exception as e:  # noqa: BLE001
            last = e
            time.sleep(1.5 * (k + 1))
    raise last


def month_closes(doc):
    """a bank file's rows ({"rows": [[date, close]]} or {"m": [[date, close, ...]]}) -> {month: last close of the month}"""
    out = {}
    for r in (doc or {}).get("rows") or (doc or {}).get("m") or []:
        try:
            if isinstance(r[0], str) and float(r[1]) > 0:
                out[r[0][:7]] = float(r[1])
        except (TypeError, ValueError, IndexError):
            continue
    return out


def read_closes(client, syms):
    def one(s):
        q = urllib.parse.quote(s, safe="")
        for b in BANKS:
            d = month_closes(get_json(client, b % q))
            if len(d) >= 2:
                return s, d
        return s, {}
    with ThreadPoolExecutor(48) as ex:
        return {s: d for s, d in ex.map(one, sorted(syms)) if d}


def daily(sym):
    """the last year of daily closes from the site's data proxy: [[date, close], ...]"""
    try:
        js = http_json("%s/yf-ohlc?symbol=%s&range=2y&interval=1d" % (PROXY, urllib.parse.quote(sym)))
    except Exception:  # noqa: BLE001
        return sym, []
    out = []
    for b in js.get("bars") or js.get("data") or []:
        t, c = (b.get("time") or b.get("t"), b.get("close") or b.get("c")) if isinstance(b, dict) else (b[0], b[4] if len(b) > 4 else b[-1])
        if t is None or not C.finite(c) or c <= 0:
            continue
        d = datetime.fromtimestamp(t / 1000 if t > 1e11 else t, tz=timezone.utc).strftime("%Y-%m-%d") if isinstance(t, (int, float)) else str(t)[:10]
        out.append([d, round(c, 4)])
    return sym, out[-252:]


def bills(key):
    d = http_json("https://api.stlouisfed.org/fred/series/observations?" + urllib.parse.urlencode(
        {"series_id": "TB3MS", "api_key": key, "file_type": "json", "observation_start": "1995-01-01"}))
    out = {}
    for o in d.get("observations") or []:
        try:
            out[o["date"][:7]] = float(o["value"])
        except (KeyError, TypeError, ValueError):
            continue
    return out


def held_now(client, book, last, index):
    """what the tested rule holds this month: bills when the last month end read risk off, else the names published then."""
    since, m = last, last
    if book.risk_off(last):
        while book.risk_off(C.nxt(m, -1)):
            m = C.nxt(m, -1)
        return {"position": "cash", "since": m}
    while not book.risk_off(C.nxt(m, -1)) and m > C.START:
        m = C.nxt(m, -1)
    since = m
    ds = [x["date"] for x in index.get("days") or [] if x["date"][:7] == last]
    d = get_json(client, PICKS % max(ds)) if ds else None
    if d:
        return {"position": "long", "since": since, "from": d["date"], "names": [[p["t"], p["list"], p["px"]] for p in d["picks"]]}
    return {"position": "long", "since": since, "from": last, "names": [[book.ticker(s), k, None] for s, k, _, _ in C.take(book, last, 2, need_fwd=False)]}


def run(event=None, context=None, log=print):
    event = event or {}
    t0 = time.time()
    client = s3()
    now = datetime.now(timezone.utc)
    generated = now.isoformat(timespec="seconds")
    with ThreadPoolExecutor(16) as ex:
        got = dict(zip(list(INPUTS) + list(EXTRA), ex.map(lambda k: get_json(client, k), list(INPUTS.values()) + list(EXTRA.values()))))
    missing = [INPUTS[k] for k in INPUTS if not got.get(k)]
    if missing:
        raise RuntimeError("cannot build without: %s" % ", ".join(missing))
    inp = {k: got[k] for k in INPUTS}
    inp["dd"], inp["bc"] = got.get("dd"), got.get("bc")
    inp["th_funds"] = {r["t"]: r for r in (got.get("th_etfs") or {}).get("etfs") or [] if isinstance(r, dict) and r.get("t")}
    day = lambda d: d[:10] if isinstance(d, str) and len(d) >= 10 else None  # noqa: E731
    ranked = {"vmq": day(inp["pm"].get("as_of")), "etf": day(inp["rb_picks"].get("as_of")), "asset": day(inp["rb_picks"].get("as_of")),
                        "theme": day(inp["th"].get("as_of")), "score": day(inp["cs"].get("as_of"))}
    first = now.strftime("%Y-%m")
    last = min(C.nxt(first, -1), inp["rv_hist"]["months"][-1], inp["monthly_top"]["rows"][-1][0][:7])      # last finished month
    inp["last"] = last
    inp["theme_line"] = {t["id"]: t["line"] for t in inp["th"]["themes"] if t.get("line")}
    key = secret(("FRED_API_KEY", "FRED_KEY"), ("/justhodl/fred/api-key",))
    inp["tb3"] = bills(key)
    # ---- monthly closes of everything the lists ever named
    need = {"SPY"} | set(B.TRADE.values()) | {s for s in inp["cs_hist"]["assets"] if not s.startswith("FX:")}
    need |= {x[0] for r in inp["monthly_top"]["rows"] for x in r[1]} | {r["t"] for r in inp["pm"]["stocks"][:10]}
    for x in inp["rb_hist"]["top"]:
        need |= set(x["top"].get("etfs") or []) | set(x["top"].get("assets") or [])
    need |= {r["s"] for r in inp["rb_picks"]["rows"] if r.get("g") in ("etfs", "assets")} | set(inp["theme_line"].values())
    inp["closes"] = read_closes(client, need)
    log("closes: %d of %d names; last finished month %s" % (len(inp["closes"]), len(need), last))
    if "SPY" not in inp["closes"] or len(inp["closes"]) < 0.7 * len(need):
        raise RuntimeError("price banks answered for %d of %d names" % (len(inp["closes"]), len(need)))
    book = B.make_book(inp)
    rec, methods, hist = B.record(book, inp)
    log("record 2011 on: %s against the S&P 500 %s" % (rec["late"]["rule"], rec["late"]["spx"]))
    # ---- today
    mk = B.market(inp)
    inp["px"] = {}
    rows, full = B.picks_today(book, inp, rec["outcomes"], inp["tb3"][max(inp["tb3"])])
    with ThreadPoolExecutor(8) as ex:
        bars = dict(ex.map(daily, ["SPY"] + [r["t"] for r in rows]))
    inp["px"] = {t: b[-1] for t, b in bars.items() if b}
    inp["spark"] = {t: [c for _, c in b[::3]] + [b[-1][1]] for t, b in bars.items() if b}
    if "SPY" not in inp["px"] or sum(1 for r in rows if r["t"] in inp["px"]) < len(rows) - 2:
        raise RuntimeError("no price today for: %s" % [t for t, b in bars.items() if not b])
    rows, full = B.picks_today(book, inp, rec["outcomes"], inp["tb3"][max(inp["tb3"])])
    inp["sell"] = {r["t"]: r for r in (got.get("sell") or {}).get("rows") or [] if isinstance(r, dict) and r.get("t")}
    inp["bc_rows"] = {r["sym"]: {"pass": sum(1 for v in r["ok"].values() if v), "of": sum(1 for v in r["ok"].values() if v is not None)}
                      for r in (got.get("screener") or {}).get("rows") or [] if isinstance(r.get("ok"), dict)}
    signs = boom_signs_read.load(client, BUCKET)
    inp["signs"] = {r["t"]: {"read": boom_signs_read.of(signs, r["t"]), "against": boom_signs_read.warning(signs, r["t"])} for r in rows if boom_signs_read.of(signs, r["t"])}
    log("industry signs: %s" % ("read for %d of %d picks" % (len(inp["signs"]), len(rows)) if signs else "not there or too old"))
    inp["earn"] = {}
    for r in (got.get("earn") or {}).get("upcoming") or []:
        inp["earn"].setdefault(r.get("t"), r.get("date"))
    spy = inp["px"]["SPY"]
    behind = lambda d: (datetime.fromisoformat(spy[0]) - datetime.fromisoformat(d)).days > 6  # noqa: E731
    inp["ranked_late"] = {k: d for k, d in ranked.items() if d and behind(d)}      # methods whose own ranking is over a week old
    rows = B.attach(rows, inp)
    index = get_json(client, INDEX) or {"schema": "best-trades-index.v1", "days": []}
    held = held_now(client, book, last, index)
    today = now.date().isoformat()
    doc = {"engine": ENGINE, "version": VERSION, "generated_at": generated, "as_of": spy[0], "last_full_month": last, "market": mk, "held": held,
           "benchmark": {"t": "SPY", "name": "S&P 500", "px": spy[1], "px_date": spy[0], "spark": inp["spark"].get("SPY"),
                         "swing_y": round(book.vol("SPY", last) or 0, 4) or None, "sell_signal": {k: (inp["sell"].get("SPY") or {}).get(k) for k in ("v", "why")}},
           "picks": rows, "lists": full, "methods": methods, "not_picking": B.NOT_PICKING, "record": rec, "caveats": CAVEATS,
           "inputs": {k: (inp[k].get("as_of") or inp[k].get("generated_at")) for k in ("pm", "rb_picks", "th", "cs", "rv")}, "source": SOURCE,
           "files": {"history": "/" + HIST, "picks": "/" + PICKS % today, "index": "/" + INDEX}, "elapsed_seconds": round(time.time() - t0, 1)}
    # the S&P 500's own outlook on the same scale, so the benchmark row can sit first in the table
    cash3 = (1 + inp["tb3"][max(inp["tb3"])] / 1200.0) ** 3 - 1
    doc["benchmark"].update(spx_band(inp["closes"]["SPY"], book, last, cash3))
    hist.update({"engine": ENGINE, "version": VERSION, "generated_at": generated, "as_of": last})
    if event.get("dry"):
        return {"dry": True, "picks": [[r["t"], r["reward_risk"]] for r in rows], "late": rec["late"]}
    pdoc = B.picks_doc(today, generated, spy[0], mk, rows, spy)
    kept = get_json(client, PICKS % today)
    if not kept or event.get("rewrite"):
        put_json(client, PICKS % today, pdoc, max_age=3600)
        index["days"] = [x for x in index["days"] if x["date"] != today] + [
            {"date": today, "as_of": spy[0], "action": mk["action"], "t": [r["t"] for r in rows]}]
        index["days"].sort(key=lambda x: x["date"])
        index["generated_at"] = generated
        put_json(client, INDEX, index, max_age=300)
    doc["recent_days"] = index["days"][-30:]
    sizes = {"doc": put_json(client, DOC, doc), "history": put_json(client, HIST, hist, max_age=3600)}
    state = {"engine": ENGINE, "version": VERSION, "at": generated, "generated_at": generated, "as_of": spy[0], "action": mk["action"], "picks": [r["t"] for r in rows],
             "names_priced": len(inp["closes"]), "names": len(need), "bytes": sizes, "rule_is_best_early": rec["rule_is_best_early"],
             "elapsed_seconds": round(time.time() - t0, 1)}
    put_json(client, STATE, state, max_age=300)
    log("wrote %s in %.1f s" % (sizes, time.time() - t0))
    return dict(state, ok=True)


def spx_band(closes, book, last, cash3):
    """the S&P 500's average, 1 in 10 bad and 1 in 10 good 3 months, from 2011 on, over bills and put on today's bill rate"""
    r = C.rets_of(closes)
    xs = []
    for m in C.months(C.TEST_FROM, last):
        a = [r.get(C.nxt(m, -k)) for k in (0, 1, 2)]
        if all(C.finite(x) for x in a):
            g = 1.0
            for x in a:
                g *= 1 + x
            xs.append(g - 1 - ((1 + book.cash(C.nxt(m, -3))) ** 3 - 1))
    e, b, g = C.mean(xs) + cash3, C.quantile(xs, 0.10) + cash3, C.quantile(xs, 0.90) + cash3
    return {"exp_3m": round(e, 4), "bad_3m": round(b, 4), "good_3m": round(g, 4), "reward_risk": round(e / -min(b, -0.001), 2)}


def lambda_handler(event, context):
    return run(event, context)
