"""justhodl-risk-reward -- the risk versus reward meter beside every pick and holding (risk-reward.html, jh-risk-reward.js).

Khalid, 2026-12-17 05:28 UTC, on a list of ways funds weigh what they risk against what they could make (reward to risk,
expected value, Sharpe/Sortino/Calmar, excursion, Monte Carlo, capture against the S&P 500, options payoff maps):
"Build all of them". He is a small retail investor after the biggest gains for the smallest risk in every asset class.

Every day after the close, for every symbol the portfolio risk engine keeps (the S&P 500 fund first, market, sector, bond,
metal, world funds, coins, every S&P 500 member, the largest plain funds) and every pick the site's pickers publish:
  * return, volatility, Sharpe, Sortino, worst fall and Calmar over 1, 3, 5, 10 years and since 1996, each calendar year
    since 1996 and a rolling 3-year record, with upside and downside capture against the S&P 500;
  * every 1, 3, 6 and 12 month stretch since 1996: odds of a gain, typical gain and loss, expected value, Omega;
  * stop-and-target plans tested on the symbol's own history with levels set only from the days before each entry:
    win rate, target first or stop first, expected value in multiples of the risk taken, how far trades went against
    and in favour before closing (excursion);
  * a Monte Carlo of thousands of paths built from whole months of the symbol's real days (and the same scaled to its
    volatility now): the range of outcomes, odds of a loss, the worst fall along the way, odds a plan's target comes first;
  * for each pick that gives a target and a stop: its reward to risk from today's price and the odds of each.
A weekly honesty check runs the Monte Carlo at past quarter ends on the key markets with only the data before each, and
counts how often the real next three months landed inside the 5-95 band.

Reads the risk engine's private bank of dividend-adjusted daily closes (read only) and keeps its own private bank for
picks the risk engine does not cover (Financial Modeling Prep); FRED's 3-month bill rate is the cash return. Writes
data/risk-reward.json, data/risk-reward/s/<SYMBOL>.json, data/risk-reward/picks.json, data/risk-reward/calibration.json
and data/risk-reward/_state.json. Descriptive: no signal is logged and nothing is started.
"""
from __future__ import annotations
try:  # FRED first, the publisher's own number when FRED is missing or late (aws/shared/direct_stand_in)
    import direct_stand_in  # noqa: F401
except Exception:  # noqa: BLE001 - it never blocks the engine
    pass

from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta, timezone
import csv
import gzip
import io
import json
import os
import time
import urllib.error
import urllib.parse
import urllib.request

import market_symbols as MS
import rr_build as RB
import rr_chains as RC
import rr_options as O
import rr_math as M
import rr_universe as U
import steady_line as SL
import fmp_guard; fmp_guard.install()                   # every FMP request of this engine: one refusal is enough, the last good documents stay (aws/shared/fmp_guard.py)

ENGINE = "justhodl-risk-reward"
VERSION = "1.1.1"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
DOC = "data/risk-reward.json"
SYM = "data/risk-reward/s/%s.json"
PICKS = "data/risk-reward/picks.json"
CALIB = "data/risk-reward/calibration.json"
STATE = "data/risk-reward/_state.json"
OPT = "data/risk-reward/o/%s.json"
OPT_DOC = "data/risk-reward/options.json"
OPT_MAX = 90                              # symbols with a payoff map: S&P 500, key markets, then the best picks
OPT_SECONDS = 150
RE_DOC = "data/risk-engine.json"
RE_BANK = "risk-engine-bank/v1/"          # the portfolio risk engine's private bank, read only
BANK = "risk-reward-bank/v1/"             # this engine's own private bank, for picks the risk engine does not keep
UA = "JustHodl-RiskReward/1.0"
WINDOWS = [("1990-01-01", "2001-12-31"), ("2002-01-01", "2013-12-31"), ("2014-01-01", None)]
ALIAS = {"BTC-USD": "BTCUSD", "ETH-USD": "ETHUSD", "SOL-USD": "SOLUSD", "BTC": "BTCUSD", "ETH": "ETHUSD",
         "SOL": "SOLUSD", "BRK.B": "BRK-B", "BF.B": "BF-B", "XBTUSD": "BTCUSD"}
SOURCE = {"name": "Financial Modeling Prep (dividend-adjusted daily closes) and FRED (3-month Treasury bill rate)",
          "url": "https://site.financialmodelingprep.com/", "fred": "https://fred.stlouisfed.org/series/DTB3"}


def secret(names, params):
    try:
        from managed_secret import managed_secret
        return managed_secret(names, params) or ""
    except Exception:  # noqa: BLE001
        return ""


def s3():
    import boto3
    return boto3.client("s3")


def http(url, timeout=60, tries=3):
    last = None
    for k in range(tries):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": UA, "Accept": "application/json"})
            with urllib.request.urlopen(req, timeout=timeout) as r:
                return r.read()
        except urllib.error.HTTPError as e:
            last = e
            if e.code in (400, 401, 403, 404):
                break
            time.sleep(2 * (k + 1))
        except Exception as e:  # noqa: BLE001
            last = e
            time.sleep(1.5 * (k + 1))
    raise last


def get_json(client, key):
    try:
        raw = client.get_object(Bucket=BUCKET, Key=key)["Body"].read()
    except Exception:  # noqa: BLE001
        return None
    if raw[:2] == b"\x1f\x8b":
        raw = gzip.decompress(raw)
    try:
        return json.loads(raw)
    except ValueError:
        return None


def put_json(client, key, obj, gz=True, max_age=600):
    body = json.dumps(obj, separators=(",", ":"), allow_nan=False).encode()
    extra = {"ContentType": "application/json", "CacheControl": "max-age=%d" % max_age}
    if gz:
        body = gzip.compress(body, 6)
        extra["ContentEncoding"] = "gzip"
    client.put_object(Bucket=BUCKET, Key=key, Body=body, **extra)


def qsym(sym):
    return urllib.parse.quote(sym, safe="")


def fmp_rows(key, sym, since, to=None):
    q = "symbol=%s&from=%s%s&apikey=%s" % (urllib.parse.quote(sym), since, ("&to=" + to) if to else "",
                                           urllib.parse.quote(key))
    out = []
    if not MS.plain_close(sym):   # pairs, coins, futures and indexes: FMP rounds some "adjusted" closes to the cent
        try:
            data = json.loads(http("https://financialmodelingprep.com/stable/historical-price-eod/dividend-adjusted?" + q))
            for x in data if isinstance(data, list) else []:
                if isinstance(x, dict):
                    out.append((x.get("date"), x.get("adjClose"), x.get("volume")))
        except Exception:  # noqa: BLE001
            out = []
    if not out:
        try:
            data = json.loads(http("https://financialmodelingprep.com/stable/historical-price-eod/light?" + q))
        except Exception:  # noqa: BLE001
            data = []
        for x in data if isinstance(data, list) else []:
            if isinstance(x, dict):
                out.append((x.get("date"), x.get("price", x.get("close")), x.get("volume")))
    rows = {}
    for d, c, v in out:
        try:
            c = float(c)
        except (TypeError, ValueError):
            continue
        if isinstance(d, str) and c > 0:
            rows[d[:10]] = (d[:10], c, float(v) if isinstance(v, (int, float)) else 0.0)
    return sorted(rows.values())


def rebased(old, new):
    """True when the adjusted closes both banks share differ by more than 1.5% (a payout or split re-adjusted history)."""
    o = {r[0]: r[1] for r in old[-30:]}
    for d, c in [(r[0], r[1]) for r in new]:
        if d in o and o[d] and abs(c / o[d] - 1.0) > 0.015:
            return True
    return False


def own_rows(client, key, sym, today, deadline):
    """Rows for a pick the risk engine does not keep, from this engine's own bank, brought up to date."""
    held = get_json(client, BANK + qsym(sym) + ".json.gz")
    rows = [tuple(r) for r in (held or {}).get("rows") or []]
    if time.time() > deadline or not key:
        return rows
    if held and held.get("missing") and date.today().weekday() != 0:
        return []

    def whole():
        out = []
        for a, b in WINDOWS:
            out += fmp_rows(key, sym, a, b)
        return sorted({r[0]: r for r in out}.values())
    try:
        if rows and MS.plain_close(sym) and held.get("src") != "plain":
            new = whole()
            rows = [] if new else rows
        elif rows:
            new = fmp_rows(key, sym, (date.fromisoformat(rows[-1][0]) - timedelta(days=14)).isoformat())
            joined, _ = SL.join(rows, new)           # past days keep their moves; the history is read again only when nothing overlaps
            rows, new = (joined, []) if joined else ([], whole())
        else:
            new = whole()
    except Exception:  # noqa: BLE001
        return rows
    if not rows and not new:
        put_json(client, BANK + qsym(sym) + ".json.gz", {"sym": sym, "rows": [], "missing": True, "at": today})
        return []
    merged = {r[0]: r for r in rows}
    merged.update({r[0]: r for r in new})
    rows = sorted(merged.values())
    put_json(client, BANK + qsym(sym) + ".json.gz", {"sym": sym, "rows": [list(r) for r in rows], "at": today,
                                                   "src": "plain" if MS.plain_close(sym) else "adjusted"})
    return rows


def bank_rows(client, sym):
    doc = get_json(client, RE_BANK + qsym(sym) + ".json.gz") or {}
    if MS.plain_close(sym) and doc.get("src") != "plain":
        return []        # banked while FMP's rounded "adjusted" close was used: this engine reads the plain close itself
    return [tuple(r) for r in doc.get("rows") or []]


def rows_for(client, key, sym, today, deadline):
    """The risk engine's rows when it keeps the symbol, else (or when its file is missing or thin) this engine's own.
    A currency held against the dollar ("FX:JPY") is its pair, turned over when the pair counts units per dollar."""
    if MS.is_fx_id(sym):
        pair, flip = MS.fx_source(sym)
        rows, bank = rows_for(client, key, pair, today, deadline)
        return ([(r[0], 1.0 / r[1], 0.0) for r in rows if r[1]] if flip else rows), bank
    rows = bank_rows(client, sym)
    if len(rows) >= 260:
        return rows, "risk-engine"
    return own_rows(client, key, sym, today, deadline), "own"


def fred(sid, key):
    if key:
        try:
            d = json.loads(http("https://api.stlouisfed.org/fred/series/observations?" + urllib.parse.urlencode(
                {"series_id": sid, "api_key": key, "file_type": "json", "observation_start": "1990-01-01"})))
            pts = []
            for o in d.get("observations", []):
                try:
                    pts.append((o["date"], float(o["value"])))
                except (TypeError, ValueError, KeyError):
                    pass
            if pts:
                return pts
        except Exception:  # noqa: BLE001
            pass
    try:
        raw = http("https://fred.stlouisfed.org/graph/fredgraph.csv?id=%s&cosd=1990-01-01" % sid)
        pts = []
        for r in list(csv.reader(io.StringIO(raw.decode("utf-8", "replace"))))[1:]:
            try:
                pts.append((r[0], float(r[1])))
            except (IndexError, ValueError):
                pass
        return pts
    except Exception:  # noqa: BLE001
        return []


def names(key, syms):
    out = {}
    for i in range(0, len(syms), 50):
        part = syms[i:i + 50]
        try:
            data = json.loads(http("https://financialmodelingprep.com/stable/batch-quote?symbols=%s&apikey=%s" % (
                urllib.parse.quote(",".join(part)), urllib.parse.quote(key))))
        except Exception:  # noqa: BLE001
            continue
        for q in data if isinstance(data, list) else []:
            if isinstance(q, dict) and q.get("symbol"):
                out[q["symbol"]] = {"name": q.get("name"), "cap": q.get("marketCap")}
    return out


def fallback_universe(key):
    """The key markets, a set of large funds and today's S&P 500 members (FMP's list), for runs before the portfolio
    risk engine's list can be read. Prices then come from this engine's own bank."""
    uni = {}
    for s in list(U.KEY) + list(U.FALLBACK_FUNDS):
        uni[s] = {"s": s, "k": "coin" if s.endswith("USD") and len(s) <= 8 else "fund"}
    if key:
        try:
            data = json.loads(http("https://financialmodelingprep.com/stable/sp500-constituent?apikey=" + urllib.parse.quote(key)))
        except Exception:  # noqa: BLE001
            data = []
        for c in data if isinstance(data, list) else []:
            if isinstance(c, dict) and c.get("symbol"):
                sym = norm(str(c["symbol"]).replace(".", "-"))
                uni[sym] = {"s": sym, "n": c.get("name"), "sec": c.get("sector"), "k": "stock", "sp": True}
        q = names(key, [s for s in uni if not s.endswith("USD")])
        for s, m in uni.items():
            m["n"] = m.get("n") or (q.get(s) or {}).get("name")
            m["mc"] = (q.get(s) or {}).get("cap")
    return uni


def norm(sym):
    s = str(sym or "").strip().upper()
    return ALIAS.get(s, s)


def read_picks(client):
    """Every pick the site's pickers publish today, by symbol, and which sources were found."""
    by, found = {}, []
    for src in U.PICK_SOURCES:
        for key in src["keys"]:
            doc = get_json(client, key)
            if doc is None:
                continue
            rows = RB.pick_rows(doc, src["id"])
            keep = [r for r in rows if r.get("list") in (src.get("lists") or ())]
            if keep:
                rows = keep
            hz = doc.get("horizon_days") if isinstance(doc, dict) else None
            if isinstance(hz, (int, float)) and 1 <= hz <= 1000:
                for r in rows:
                    r["h"] = r.get("h") or int(hz)
            found.append({"id": src["id"], "name": src["name"], "key": key, "rows": len(rows),
                          "at": (doc.get("generated_at") or doc.get("as_of")) if isinstance(doc, dict) else None})
            for r in rows:
                if r["s"] == "CASH":     # the portfolio builder's cash line, not the bank whose ticker is CASH
                    continue
                r["s"] = norm(r["s"])
                by.setdefault(r["s"], []).append(r)
            break
    return by, found


BOARD_COLS = ["s", "n", "k", "sec", "mc", "sp", "key", "src", "px", "d", "first", "p_up3", "gain3", "loss3", "ev3",
              "omega3", "payoff3", "pw", "pev", "ptg", "pst", "pmae", "pn", "pdn", "pup", "mtg", "mst", "mev", "m3",
              "ml3", "ml10", "m12", "dd3", "r1", "r1p", "r3", "r5", "v1", "sh1", "sh1p", "sh3", "sh5", "sh10", "sha",
              "so1", "so1p", "so3", "so5", "ca3", "ca5", "cal", "dd", "dd5", "ddnow", "up5", "dn5", "up1", "dn1",
              "beta", "scale"]


def calibration(client, key, today, force, deadline):
    held = get_json(client, CALIB)
    if held and not force and held.get("as_of") and \
            (date.fromisoformat(today) - date.fromisoformat(held["as_of"])).days < U.CAL_EVERY_DAYS:
        return held, False
    out = {"engine": ENGINE, "as_of": today, "months": U.CAL_MONTHS, "paths": U.CAL_PATHS, "since": U.CAL_SINCE,
           "markets": []}
    for sym in U.CAL_KEY:
        rows = [(r[0], float(r[1])) for r in rows_for(client, key, sym, today, deadline)[0]
                if r[1] and r[0] >= "1990-01-01"]
        if len(rows) < 1500:
            continue
        dates = [r[0] for r in rows]
        closes = [r[1] for r in rows]
        B = M.month_obs(M.per_year(dates))
        c = M.calibrate(dates, closes, B, U.CAL_MONTHS, U.CAL_PATHS, U.CAL_SINCE, seed=M.fnv1a(sym), every=3)
        if c:
            c["s"] = sym
            out["markets"].append(M.rnd(c))
    return out, True


def options(client, opt_in, rf, deadline, dry=False):
    """Payoff maps from real option quotes: S&P 500 first, key markets, then picks with the best odds of a win."""
    keys = [s for s in dict.fromkeys([U.BENCH] + list(U.KEY)) if s in opt_in]
    rest = sorted((s for s in opt_in if s not in keys), key=lambda s: -(opt_in[s].get("pw") or 0))
    want = (keys + rest)[:OPT_MAX]
    if not want or time.time() > deadline - 60:
        return None
    stop = min(deadline - 30, time.time() + OPT_SECONDS)
    got, missed = RC.chains(client, BUCKET, want, stop)
    r = (rf[-1][1] / 100.0) if rf else 0.04
    now_ts = int(time.time())
    made, rows, src = [], [], {"bank": 0, "yahoo": 0}
    for s in want:
        ch = got.get(s)
        if not ch:
            continue
        try:
            m = O.payoff_map(s, ch, opt_in[s]["lr"], now_ts, r, opt_in[s]["A"])
        except Exception:  # noqa: BLE001
            m = None
        if not m:
            continue
        src[ch.get("from", "yahoo")] = src.get(ch.get("from", "yahoo"), 0) + 1
        m.update({"n": opt_in[s]["n"], "d": opt_in[s]["d"], "close": opt_in[s]["px"], "from": ch.get("from"),
                  "engine": ENGINE, "version": VERSION,
                  "source": "Option quotes: Yahoo Finance option chains (free, delayed; the dealer gamma engine's "
                            "banked copy when it has one). Odds: the symbol's own daily moves since 1996 (FMP) and "
                            "the option market's at-the-money implied volatility."})
        made.append(m)
        # the best is picked among structures priced from live quotes only; one priced from a model is never put forward
        best = max((x for x in m["strategies"] if x.get("hist") and not x.get("model")), key=lambda x: x["hist"]["ev"], default=None)
        rows.append({"s": s, "n": m["n"], "exp": m["expiry"], "days": m["cal_days"], "iv": m["iv"],
                     "best": best and {"key": best["key"], "name": best["name"], "pop": best["hist"]["pop"],
                                       "ev": best["hist"]["ev"]}})
        if not dry:
            put_json(client, OPT % qsym(s), m, True, 3600)
    idx = {"engine": ENGINE, "version": VERSION, "as_of": datetime.now(timezone.utc).isoformat(timespec="seconds"),
           "count": len(made), "missed": len([s for s in want if s not in {m["s"] for m in made}]), "from": src,
           "symbols": rows, "strategies": [{"key": k, "name": n, "view": v} for k, n, v, _ in O.STRATS]}
    if not dry and made:
        put_json(client, OPT_DOC, idx)
    return idx


def run(event=None, context=None):
    event = event or {}
    t0 = time.time()
    left = (context.get_remaining_time_in_millis() / 1000.0) if context else 880.0
    deadline = t0 + max(60.0, left - 120.0)
    client = s3()
    key = secret(("FMP_KEY", "FMP_API_KEY"), ("/justhodl/fmp/api-key",))
    fkey = secret(("FRED_API_KEY", "FRED_KEY"), ("/justhodl/fred/api-key",))
    today = date.today().isoformat()

    re_doc = get_json(client, RE_DOC) or {}
    uni = {m["s"]: m for m in re_doc.get("universe") or [] if isinstance(m, dict) and m.get("s")}
    uni_from = "risk-engine"
    if U.BENCH not in uni:
        uni, uni_from = fallback_universe(key), "fallback"
    if U.BENCH not in uni:
        raise RuntimeError("no symbol list: the risk engine's list is not readable and FMP's S&P 500 list was not read")
    picks, found = read_picks(client)
    order = [U.BENCH] + [s for s in U.KEY if s in uni and s != U.BENCH]
    rest = sorted((s for s in uni if s not in order), key=lambda s: -(uni[s].get("mc") or 0))
    order += rest
    extra = [s for s in sorted(picks) if s not in uni]  # picks the risk engine does not keep: own bank
    if event.get("only"):
        keep = set(event["only"]) | {U.BENCH}
        order = [s for s in order if s in keep]
        extra = [s for s in extra if s in keep]
    rf = fred(U.RF_SERIES, fkey)
    if len(rf) < 1000:
        raise RuntimeError("3-month bill rate not read")
    rf = [[d, v] for d, v in rf]
    spy_rows = rows_for(client, key, U.BENCH, today, deadline)[0]
    if len(spy_rows) < 5000:
        raise RuntimeError("S&P 500 fund history too short")
    oldest_ok = (date.fromisoformat(spy_rows[-1][0]) - timedelta(days=10)).isoformat()
    q = names(key, [s for s in extra if not MS.is_fx_id(s)]) if key and extra else {}
    q.update({s: {"name": MS.fx_name(s)} for s in extra if MS.is_fx_id(s)})

    loop_deadline = deadline - (0 if event.get("no_options") else OPT_SECONDS - 30)  # room for the payoff maps
    def load(sym):
        rows, bank = rows_for(client, key, sym, today, loop_deadline - 240)
        if not rows and time.time() > loop_deadline - 240:
            return sym, None, bank   # out of time before its first download: next run
        return sym, rows, bank

    rows_out, details, notes, behind, own_n = [], {}, {}, [], 0
    opt_want = set([U.BENCH] + list(U.KEY) + list(picks))
    opt_in = {}
    writes = ThreadPoolExecutor(max_workers=16)
    pending = []
    todo = order + extra
    def loaded():
        """Banks read 24 at a time, so only a few symbols' histories sit in memory at once."""
        with ThreadPoolExecutor(max_workers=8) as pool:
            for i in range(0, len(todo), 24):
                if time.time() > loop_deadline:
                    for s in todo[i:]:
                        yield s, None, None
                    return
                for item in pool.map(load, todo[i:i + 24]):
                    yield item
    for sym, rows, bank in loaded():
        if rows is None:
            behind.append(sym)
            continue
        if time.time() > loop_deadline:
            behind.append(sym)
            continue
        try:
            det, row = RB.build_symbol(sym, rows, spy_rows, rf, picks=picks.get(sym),
                                       paths=U.MC_PATHS_KEY if sym in U.KEY else U.MC_PATHS)
        except Exception as e:  # noqa: BLE001
            notes[sym] = "failed (%s)" % type(e).__name__
            continue
        if not det:
            notes[sym] = row
            continue
        if det["as_of"] < oldest_ok:
            notes[sym] = "last close %s, not a current price" % det["as_of"]
            continue
        own_n += bank == "own"
        meta = uni.get(sym) or {}
        pk = picks.get(sym) or []
        name = meta.get("n") or next((p.get("n") for p in pk if p.get("n")), None) or (q.get(sym) or {}).get("name") or sym
        det.update({"n": name, "k": meta.get("k") or {"crypto": "coin", "currency": "currency", "commodity": "commodity", "index": "index"}.get(MS.class_of(sym), "stock"),
                    "sec": meta.get("sec"), "bank": bank, "engine": ENGINE, "version": VERSION})
        row.update({"n": name, "k": det["k"], "sec": meta.get("sec"),
                    "mc": meta.get("mc") or (q.get(sym) or {}).get("cap"), "sp": bool(meta.get("sp")),
                    "key": sym in U.KEY, "src": sorted({p["src"] for p in pk}) or None})
        rows_out.append(row)
        if pk:
            mcp = ((det.get("mc") or {}).get("now") or (det.get("mc") or {}).get("hist") or {}).get("plans") or {}
            pk_odds = [dict(p, odds=mcp.get("pick%d" % i)) for i, p in enumerate(det["picks"])]
            details[sym] = {"s": sym, "n": name, "px": det["px"], "d": det["as_of"], "picks": pk_odds,
                            "pw": row.get("pw"), "p_up3": row.get("p_up3"), "omega3": row.get("omega3")}
        if sym in opt_want:
            opt_in[sym] = {"lr": det["lr"]["v"], "A": det.get("per_year") or 252, "n": name, "px": det["px"],
                           "d": det["as_of"], "pw": row.get("pw")}
        if not event.get("dry"):
            pending.append(writes.submit(put_json, client, SYM % qsym(sym), M.rnd(det), True, 3600))
    for f in pending:
        f.result()
    writes.shutdown()

    generated = datetime.now(timezone.utc).isoformat(timespec="seconds")
    as_of = max((r["d"] for r in rows_out), default=today)
    spy = next((r for r in rows_out if r["s"] == U.BENCH), None)
    doc = {"engine": ENGINE, "version": VERSION, "generated_at": generated, "as_of": as_of, "bench": U.BENCH,
           "since": U.SINCE, "months": list(U.MONTHS), "head_months": U.HEAD_MONTHS, "plans": U.PLANS,
           "head_plan": U.HEAD_PLAN, "paths": {"all": U.MC_PATHS, "key": U.MC_PATHS_KEY}, "key": U.KEY,
           "columns": BOARD_COLS, "rows": [[M.rnd(r.get(c)) for c in BOARD_COLS] for r in rows_out],
           "spx": M.rnd(spy), "picks_found": found,
           "coverage": {"symbols": len(todo), "read": len(rows_out), "behind": behind, "notes": notes, "list": uni_from,
                        "own_bank": own_n, "picks_outside_risk_engine": len(extra)},
           "source": SOURCE,
           "method": [
               "Returns use dividend-adjusted daily closes (dividends reinvested) from the last close of 1995, or "
               "from the first day a symbol traded. Coins count 365 days a year, everything else 252.",
               "Sharpe and Sortino are measured over the 3-month Treasury bill rate. Sortino counts only the falls "
               "below it. Calmar is the yearly return over the worst fall in the same window.",
               "Upside and downside capture compare the symbol with the S&P 500 fund on the months the S&P 500 rose "
               "and fell (daily moves for one year and single calendar years).",
               "Plans enter at a past close every five trading days since 1996. Stop and target come only from the "
               "days before entry (the last 63 days' volatility for vol plans) and are checked at closes. R is the "
               "distance to the stop: a trade that hits a 1:2 plan's target makes 2R.",
               "The Monte Carlo builds each path from whole months of the symbol's own real days picked at random, "
               "so calm and stormy spells keep their shape. The 'now' version scales those days to the symbol's "
               "volatility of the last 63 days. Ranges are history's ranges, not a forecast."]}
    pk_doc = {"engine": ENGINE, "version": VERSION, "generated_at": generated, "as_of": as_of, "sources": found,
              "symbols": sorted(details.values(), key=lambda x: x["s"])}
    opt_index = None
    if not event.get("no_options"):
        opt_index = options(client, opt_in, rf, deadline, bool(event.get("dry")))
        doc["options"] = {k: opt_index[k] for k in ("as_of", "count", "missed", "from")} if opt_index else None
    cal, fresh = calibration(client, key, today, bool(event.get("cal")), deadline)
    doc["calibration"] = [{"s": c["s"], "n": c["n"], "inside": c["inside"], "below": c["below"], "above": c["above"]}
                          for c in (cal or {}).get("markets") or []]
    doc["elapsed_seconds"] = round(time.time() - t0, 1)
    if event.get("dry"):
        return {"dry": True, "as_of": as_of, "read": len(rows_out), "options": doc.get("options"), "behind": len(behind), "notes": notes,
                "picks": found, "calibration": doc["calibration"], "elapsed_seconds": doc["elapsed_seconds"]}
    put_json(client, PICKS, M.rnd(pk_doc))
    if fresh and cal:
        put_json(client, CALIB, cal, max_age=3600)
    put_json(client, DOC, doc)
    state = {"engine": ENGINE, "version": VERSION, "at": generated, "as_of": as_of, "read": len(rows_out),
             "behind": len(behind), "notes": len(notes), "picks": sum(f["rows"] for f in found),
             "options": (opt_index or {}).get("count"),
             "elapsed_seconds": round(time.time() - t0, 1)}
    put_json(client, STATE, state, gz=False)
    return dict(state, ok=True)


def lambda_handler(event, context):
    return run(event, context)
