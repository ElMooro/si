"""justhodl-portfolio-builder: Black-Litterman and hierarchical risk parity portfolios across stocks, bonds, credit,
gold, commodities, bitcoin and cash, with caps, a beta limit, an index hedge, rebalancing rules and a record of what
made or lost money, backtested month by month since 1996 using only what was known at each month end.

Reads Financial Modeling Prep dividend-adjusted daily closes (the risk engine's private bank first, its own bank
otherwise) and FRED (Treasury yields, ICE BofA corporate indexes, bills, dollar, oil). Writes
data/portfolio-builder.json and data/portfolio-builder/_state.json. The page portfolio-builder.html re-optimises
in the browser with the person's own limits and holdings."""
from __future__ import annotations
try:  # graded on the engines' own words, also while Copp keeps their buys closed (aws/shared/copp_gate_docs.py)
    import copp_gate_docs
    copp_gate_docs.install()
except ImportError:
    pass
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

import chain_guard          # the fleet-wide trigger cap: every engine start is admitted, counted and stamped
import fmp_guard; fmp_guard.install()                   # every FMP request of this engine: one refusal is enough, the last good documents stay (aws/shared/fmp_guard.py)
import pb_build as B
import pb_math as M
import pb_universe as U
import steady_line as SL

ENGINE = "justhodl-portfolio-builder"
VERSION = "1.1.1"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
DOC = "data/portfolio-builder.json"
STATE = "data/portfolio-builder/_state.json"
RISK_BANK = "risk-engine-bank/v1/"
BANK = "portfolio-builder-bank/v1/"
SCORE_DOC = "data/combined-score/history.json"
PICKER_DOCS = ("data/asset-picker.json", "data/picker.json", "data/asset-picker/latest.json")
UA = "JustHodl-PortfolioBuilder/1.0"
WINDOWS = [("1990-01-01", "2001-12-31"), ("2002-01-01", "2013-12-31"), ("2014-01-01", None)]
FRED_START = "1989-12-01"
SOURCE = {"name": "Financial Modeling Prep (dividend-adjusted daily closes) and FRED (Treasury yields, ICE BofA "
                  "corporate bond indexes, 3-month bills, dollar, oil)",
          "url": "https://site.financialmodelingprep.com/", "fred": "https://fred.stlouisfed.org/"}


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
    return json.loads(raw)


def put_json(client, key, obj, gz=True, max_age=600):
    body = json.dumps(obj, separators=(",", ":"), allow_nan=False).encode()
    extra = {"ContentType": "application/json", "CacheControl": "max-age=%d" % max_age}
    if gz:
        body = gzip.compress(body, 6)
        extra["ContentEncoding"] = "gzip"
    client.put_object(Bucket=BUCKET, Key=key, Body=body, **extra)


def fmp_rows(key, sym, since, to=None):
    q = "symbol=%s&from=%s%s&apikey=%s" % (urllib.parse.quote(sym), since, ("&to=" + to) if to else "",
                                           urllib.parse.quote(key))
    out = []
    try:
        data = json.loads(http("https://financialmodelingprep.com/stable/historical-price-eod/dividend-adjusted?" + q))
        for x in data if isinstance(data, list) else []:
            if isinstance(x, dict):
                out.append((x.get("date"), x.get("adjClose")))
    except Exception:  # noqa: BLE001
        out = []
    if not out:
        data = json.loads(http("https://financialmodelingprep.com/stable/historical-price-eod/light?" + q))
        for x in data if isinstance(data, list) else []:
            if isinstance(x, dict):
                out.append((x.get("date"), x.get("price", x.get("close"))))
    rows = {}
    for d, c in out:
        try:
            c = float(c)
        except (TypeError, ValueError):
            continue
        if isinstance(d, str) and c > 0:
            rows[d[:10]] = (d[:10], c)
    return sorted(rows.values())


def rebased(old, new, tol=SL.SAME):
    """True when the provider's adjusted closes for days already held have moved (a payout or split)."""
    held = dict(old)
    for d, c in new:
        if d in held and held[d] > 0 and abs(c / held[d] - 1) > tol:
            return True
    return False


def bank_rows(client, key, sym, today, deadline):
    """(sym, [(date, close)], where from). The risk engine's private bank is read first when it is fresh (it keeps
    the same dividend-adjusted closes); otherwise this engine keeps its own."""
    rk = get_json(client, RISK_BANK + urllib.parse.quote(sym, safe="") + ".json.gz")
    if rk and rk.get("rows"):
        rows = [(r[0], r[1]) for r in rk["rows"] if r and r[1]]
        if rows and rows[-1][0] >= (date.today() - timedelta(days=6)).isoformat():
            return sym, rows, "risk engine bank"
    k = BANK + urllib.parse.quote(sym, safe="") + ".json.gz"
    held = get_json(client, k)
    rows = [tuple(r) for r in (held or {}).get("rows") or []]
    if time.time() > deadline:
        return sym, rows, "kept (time)"

    def whole():
        out = []
        for a, b in WINDOWS:
            out += fmp_rows(key, sym, a, b)
        return sorted(dict(out).items())
    try:
        if rows:
            new = fmp_rows(key, sym, (date.fromisoformat(rows[-1][0]) - timedelta(days=14)).isoformat())
            if rebased(rows, new):
                joined, _ = SL.join(rows, new)       # past days keep their moves; the history is read again only when nothing overlaps
                rows, new = (joined, []) if joined else ([], whole())
        else:
            new = whole()
    except Exception as e:  # noqa: BLE001
        return sym, rows, "kept (%s)" % type(e).__name__
    merged = dict(rows)
    merged.update(dict(new))
    rows = sorted(merged.items())
    if rows:
        put_json(client, k, {"sym": sym, "rows": [list(r) for r in rows], "at": today})
    return sym, rows, "fmp"


def fred(sid, key):
    if key:
        try:
            d = json.loads(http("https://api.stlouisfed.org/fred/series/observations?" + urllib.parse.urlencode(
                {"series_id": sid, "api_key": key, "file_type": "json", "observation_start": FRED_START})))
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
        raw = http("https://fred.stlouisfed.org/graph/fredgraph.csv?id=%s&cosd=%s" % (sid, FRED_START))
        pts = []
        for r in list(csv.reader(io.StringIO(raw.decode("utf-8", "replace"))))[1:]:
            try:
                pts.append((r[0], float(r[1])))
            except (IndexError, ValueError):
                pass
        return pts
    except Exception:  # noqa: BLE001
        return []


PICKER_MIN_MONTHS = 24        # the picker's own rule for a view it stands behind (its "ideas_rule")
PICKER_LOW_CONF = 4.0         # picker views carry a quarter of the trust the prior gets while no method of the picker
                              # has beaten its plain basket out of sample ("backed" false); full trust once backed


def picker_views(client):
    """yearly EXCESS returns (over bills) the asset picker publishes for funds in this universe, if it publishes them.

    The picker's board rows give exp_12m already over cash, with same_months = how many earlier months looked like
    today; rows under PICKER_MIN_MONTHS are left out, as the picker leaves them off its own ideas list. Its ideas
    rows give exp_12m as a TOTAL return, so cash comes off those. Returns {doc, as_of, views:{sym:{q, n, backed,
    basis}}} or None."""
    for k in PICKER_DOCS:
        doc = get_json(client, k)
        if not doc:
            continue
        rows = []
        assets = doc.get("assets")
        if isinstance(assets, dict) and isinstance(assets.get("board"), list):
            rows += [("excess", r) for r in assets["board"]]
        elif isinstance(assets, list):
            rows += [("excess", r) for r in assets]
        rows += [("total", r) for r in (doc.get("ideas") or doc.get("rows") or doc.get("ranked") or [])]
        out = {}
        for basis, r in rows:
            if not isinstance(r, dict):
                continue
            s = str(r.get("s") or r.get("sym") or r.get("symbol") or r.get("t") or "").upper()
            if s in out or s not in U.BY:
                continue
            er = None
            for f in ("exp_12m", "exp_return", "expected_return", "er", "mu"):
                if isinstance(r.get(f), (int, float)):
                    er = float(r[f])
                    break
            n = r.get("same_months")
            if basis == "excess" and isinstance(n, (int, float)) and n < PICKER_MIN_MONTHS:
                out[s] = None                      # on the board but too few look-alike months: no view
                continue
            if er is None or not -1 < er < 3:
                continue
            out[s] = {"q": er, "n": n, "backed": bool(r.get("backed")), "basis": basis}
        out = {s: v for s, v in out.items() if v}
        if out:
            return {"doc": k, "as_of": doc.get("as_of"), "views": out}
    return None


def run(event=None, context=None):
    event = event or {}
    t0 = time.time()
    left = (context.get_remaining_time_in_millis() / 1000.0) if context else 880.0
    deadline = t0 + max(60.0, left - 600.0)
    client = s3()
    key = secret(("FMP_KEY", "FMP_API_KEY"), ("/justhodl/fmp/api-key",))
    if not key:
        raise RuntimeError("no FMP key")
    fkey = secret(("FRED_API_KEY", "FRED_KEY"), ("/justhodl/fred/api-key",))
    today = date.today().isoformat()
    this_month = today[:7]

    funds = [a["s"] for a in U.ASSETS if a["s"] != "CASH"]
    fmp_extra = sorted({a["pre"]["sym"] for a in U.ASSETS if a["pre"] and a["pre"]["kind"] == "fmp"})
    notes = {}
    daily = {}
    with ThreadPoolExecutor(max_workers=6) as pool:
        for sym, rows, note in pool.map(lambda s: bank_rows(client, key, s, today, deadline), funds + fmp_extra):
            daily[sym] = rows
            notes[sym] = note
    fred_ids = sorted({f for a in U.ASSETS if a["pre"] for f in a["pre"].get("fred", [])} |
                      {f["sym"] for f in U.FACTORS if f["src"] == "fred"})
    with ThreadPoolExecutor(max_workers=5) as pool:
        fr = dict(zip(fred_ids, pool.map(lambda s: fred(s, fkey), fred_ids)))

    # month-end levels, complete months only
    def me(points):
        return {k: v for k, v in B.month_ends(points).items() if k < this_month}

    cash = B.bill_returns(me(fr.get("DTB3") or []))
    rets, built, real_first, checks = {}, {}, {}, {}
    for a in U.ASSETS:
        s = a["s"]
        if s == "CASH":
            continue
        real = B.returns_from_levels(me(daily.get(s) or []))
        pre = a["pre"]
        b = {}
        if pre and pre["kind"] == "treasury":
            ys = [me(fr.get(f) or []) for f in pre["fred"]]
            avg = {k: sum(y[k] for y in ys) / len(ys) for k in ys[0] if all(k in y for y in ys)}
            b = B.treasury_returns(avg, pre["years"], pre["fee"])
        elif pre and pre["kind"] == "index":
            b = {k: v - pre["fee"] / 12 for k, v in B.returns_from_levels(me(fr.get(pre["fred"][0]) or [])).items()}
        elif pre and pre["kind"] == "fmp":
            b = {k: v - pre["fee"] / 12 for k, v in B.returns_from_levels(me(daily.get(pre["sym"]) or [])).items()}
        if b:
            checks[s] = B.built_check(real, b)
        spliced, first = B.splice(real, b)
        rets[s] = spliced
        built[s] = sorted(k for k in spliced if first is None or k < first)
        real_first[s] = first
    if not rets.get("SPY"):
        raise RuntimeError("no S&P 500 fund history")
    first_m = min(min(r) for r in rets.values() if r)
    last_m = max(rets["SPY"])
    months = B.months_between(B.prev_month(first_m), last_m)
    for k in months:
        cash.setdefault(k, cash.get(B.prev_month(k), 0.0))

    # factor month moves for exposure tables
    fac = {}
    for f in U.FACTORS:
        if f["src"] == "fund":
            fac[f["id"]] = rets.get(f["sym"]) or {}
        else:
            lv = me(fr.get(f["sym"]) or [])
            if f["kind"] == "chg":
                fac[f["id"]] = {k: lv[k] - lv[B.prev_month(k)] for k in lv if B.prev_month(k) in lv}
            else:
                fac[f["id"]] = B.returns_from_levels(lv)

    # the combined score's monthly history per fund (justhodl-combined-score); the gold fund takes gold's before it listed
    scores = None
    sh = get_json(client, SCORE_DOC)
    if isinstance(sh, dict) and isinstance(sh.get("assets"), dict):
        scores = {}
        for s in funds:
            rows = sh["assets"].get(s) or (sh["assets"].get("GCUSD") if s == "GLD" else None) or []
            d = {r[0]: r[1] for r in rows if isinstance(r, list) and len(r) == 2 and isinstance(r[1], (int, float))}
            if s == "GLD" and sh["assets"].get("GLD"):
                for r in sh["assets"].get("GCUSD") or []:
                    d.setdefault(r[0], r[1])
            if d:
                scores[s] = d
        scores = scores or None
    res = B.backtest(rets, cash, months, scores=scores)
    t_last, rb = res["last"]
    syms = rb["syms"]
    info = rb["info"]
    fb = B.factor_betas(rets, fac, months, t_last, syms)

    # today's views: the picker's expected returns where it publishes them, else the momentum and trend rule
    pv = picker_views(client)
    today_info = info
    if pv:
        rf_now = cash.get(months[t_last], 0.0) * 12
        idx = {s: i for i, s in enumerate(syms)}
        # the model's own trend and momentum views stay; the picker's are added beside them at lower trust
        views = [(idx[v["s"]], v["q"], v["omega"]) for v in info.get("views") or [] if v["s"] in idx]
        used = {}
        for s, v in pv["views"].items():
            if s not in idx:
                continue
            q = v["q"] - (rf_now if v["basis"] == "total" else 0.0)
            i = idx[s]
            omega = U.TAU * info["sigma"][i][i] * (1.0 if v["backed"] else PICKER_LOW_CONF)
            views.append((i, q, omega))
            used[s] = {"q": B.r4(q), "n": v["n"], "trust": 1.0 if v["backed"] else round(1 / PICKER_LOW_CONF, 2)}
        if used:
            mu, _ = M.bl_posterior(info["sigma"], info["pi"], views, U.TAU)
            today_info = dict(info, mu=mu, picker=True)
        pv = dict(pv, views=used) if used else None

    rf_y = (cash[max(cash)] if cash else 0.0) * 12       # today's bill rate, not the one two months back
    cons = B.constraint_rows(syms, info["betas"], info["caps"])
    now = {}
    prev_targets = {mid: tg[max(tg)] for mid, tg in res["targets"].items() if tg}
    for lv in U.LEVELS:
        mid = "bl_" + lv["id"]
        w = rb["w"][mid]
        if today_info is not info:
            held = [prev_targets.get(mid, {}).get(s, 0.0) for s in syms]
            w, _ = M.target_vol(today_info["mu"], info["sigma"], cons, info["caps"], lv["vol"], prev=held, kappa=U.KAPPA)
        now[mid] = B.portfolio_view(syms, w, today_info, fb)
    for mid in ("bl_score", "erc", "hrp", "invvol", "equal", "equilibrium"):
        if mid in rb["w"]:
            now[mid] = B.portfolio_view(syms, rb["w"][mid], dict(info, mu=info.get("mu_score") or info["mu"])
                                        if mid == "bl_score" else today_info, fb)
    for v in now.values():
        v["exp_return"] = B.r4((v["excess_return"] or 0) + rf_y)
    spy_down = B.spy_below_trend(rets, months, t_last)

    # reports
    methods = []
    for m in U.METHODS:
        rows = res["sims"].get(m["id"]) or []
        if not rows:
            continue
        st = B.clean_stats(B.summarize(rows, cash))
        methods.append({"id": m["id"], "n": m["n"], "bench": bool(m.get("bench")), "from": rows[0]["m"],
                        "to": rows[-1]["m"], "stats": st,
                        "years": {y: B.r4(v) for y, v in B.years(rows).items()},
                        "curve": B.curve(rows),
                        "drawdowns": [dict(d, depth=B.r4(d["depth"])) for d in B.drawdowns(rows)],
                        "attribution": {y: {g: B.r4(v) for g, v in d.items()}
                                        for y, d in B.attribution(rows, B.group_of).items()}})
    curve_months = [x["m"] for x in res["sims"]["spx"]]
    rebal = []
    for r in U.REBAL:
        rows = res["rebal"].get(r["id"]) or []
        if rows:
            st = B.clean_stats(B.summarize(rows, cash))
            rebal.append({"id": r["id"], "n": r["n"], "stats": st,
                          "trades_per_year": round(sum(1 for x in rows if x["turn"] > 1e-6) / (len(rows) / 12), 2)})
    hist = {}
    for mid in ("bl_balanced", "bl_growth", "bl_score", "erc", "hrp"):
        tg = res["targets"].get(mid) or {}
        hist[mid] = {"months": sorted(tg), "syms": U.SYMS + ["SH"],
                     "w": [[round(tg[k].get(s, 0.0), 4) for s in U.SYMS + ["SH"]] for k in sorted(tg)]}

    assets = []
    for a in U.ASSETS:
        s = a["s"]
        r = rets.get(s) or {}
        assets.append({"s": s, "n": a["n"], "c": a["c"], "cap": a["cap"], "eq": a["eq"],
                       "from": min(r) if r else (min(cash) if s == "CASH" else None),
                       "real_from": real_first.get(s), "built_months": len(built.get(s) or []),
                       "built": ({"how": a["pre"]["kind"], "src": a["pre"].get("fred") or a["pre"].get("sym"),
                                  "fee": a["pre"].get("fee"), "check": checks.get(s)} if a["pre"] and s != "CASH" else None),
                       "source": notes.get(s)})
    sc = res["vm"].scorecard() or {}
    generated = datetime.now(timezone.utc).isoformat(timespec="seconds")
    doc = {
        "engine": ENGINE, "version": VERSION, "generated_at": generated, "as_of": months[t_last],
        "decided_at": months[t_last], "source": SOURCE,
        "assets": assets, "classes": [{"id": c, "n": n} for c, n in U.CLASSES], "groups": U.GROUPS,
        "levels": U.LEVELS, "beta_cap": U.BETA_CAP, "delta": U.DELTA, "tau": U.TAU, "kappa": U.KAPPA,
        "costs": {"fund": U.COST_FUND, "coin": U.COST_COIN, "hedge_fee_yearly": round(U.HEDGE_FEE * 12, 4)},
        "rf": B.r4(rf_y),
        "today": {
            "syms": syms, "sigma": [[round(v, 6) for v in row] for row in info["sigma"]],
            "pi": [B.r6(v) for v in info["pi"]], "mu": [B.r6(v) for v in today_info["mu"]],
            "caps": info["caps"], "betas": [B.r4(v) for v in info["betas"]], "factor_betas": fb,
            "shrink": B.r4(info["shrink"]), "views": [dict(v, q=B.r4(v["q"]), omega=B.r6(v["omega"]),
                                                          mom=B.r4(v["mom"])) for v in info["views"]],
            "view_confidence": B.r4(info["conf"]), "picker": pv,
            "portfolios": now, "spy_below_trend": spy_down,
            "hedge": {mid: B.hedge_now(now[mid]["beta"] or 0) for mid in ("bl_growth", "bl_balanced")},
        },
        "view_model": {"fit": ({"b": [B.r6(x) for x in res["vm"].fit["b"]], "t": [B.r4(x) for x in res["vm"].fit["t"]],
                                "n": res["vm"].fit["n"]} if res["vm"].fit else None),
                       "record": {k: (B.r4(v) if isinstance(v, float) else v) for k, v in sc.items()}},
        "score_view_model": ({"fit": {"b": [B.r6(x) for x in res["svm"].fit["b"]], "t": [B.r4(x) for x in res["svm"].fit["t"]],
                                      "n": res["svm"].fit["n"]},
                              "views": [{"s": v["s"], "q": B.r4(v["q"]), "score": v["score"]} for v in info.get("score_views") or []],
                              "confidence": B.r4(info.get("score_conf") or 0.0),
                              "note": "The combined score's tool weights were set on 1996-2010, so this method is judged on 2011 onward only."}
                             if res.get("svm") and res["svm"].fit else None),
        "backtest": {"months": curve_months, "start": 10000, "methods": methods, "rebalancing": rebal,
                     "weights": hist, "half_split": "2010-12"},
        "factors": U.FACTORS, "methods_meta": U.METHODS, "rebal_meta": U.REBAL,
        "method": [
            "Every month end the optimizer uses only data up to that month: five years of monthly returns (shrunk "
            "towards equal correlations, Ledoit-Wolf), market weights for the starting returns (Black-Litterman), and "
            "a view per fund from a rule fitted on earlier months only (12-1 month momentum and a 10-month trend).",
            "Black-Litterman portfolios aim at a yearly volatility of 6%, 10% or 14% under the caps, the group "
            "limits and a beta to the S&P 500 of at most " + ("%.1f" % U.BETA_CAP) + ". A pull towards the weights "
            "already held keeps trading down. Cash (3-month bills) fills what is not invested.",
            "The score version is the balanced Black-Litterman portfolio with its views taken from JustHodl's combined score "
            "(the blend of the tested tools, data/combined-score.json) instead of momentum and trend: a rule fitted on earlier "
            "months turns each fund's score into an expected return. The score's own weights were set on 1996-2010, so judge "
            "this one on 2011 onward.",
            "Risk parity (equal risk contribution), hierarchical risk parity, inverse volatility and equal weight stay fully "
            "invested in the funds. Risk parity sizes each fund so it adds the same share of the portfolio's risk.",
            "The hedged version buys a 1x inverse S&P 500 fund to bring beta to 0.3 while the S&P 500 sits below its "
            "10-month average, and holds none otherwise.",
            "Returns are after %.2f%% a trade for funds and %.2f%% for bitcoin. Funds' returns include dividends."
            % (U.COST_FUND * 100, U.COST_COIN * 100),
            "Before a fund listed, Treasuries are built from FRED constant-maturity yields as par bonds, corporate "
            "bonds from the ICE BofA total return indexes and gold from the gold price, each less the fund's fee; "
            "the table shows how close each built stretch is to the real fund where both exist."],
        "elapsed_seconds": round(time.time() - t0, 1),
        "coverage": {"notes": notes, "fred": {k: len(v) for k, v in fr.items()}},
    }
    if event.get("dry"):
        return {"dry": True, "as_of": doc["as_of"], "methods": [(m["id"], m["stats"]["cagr"], m["stats"]["max_dd"])
                                                                for m in methods]}
    put_json(client, DOC, doc)
    state = {"engine": ENGINE, "version": VERSION, "at": generated, "as_of": doc["as_of"],
             "elapsed_seconds": round(time.time() - t0, 1), "sources": notes}
    put_json(client, STATE, state, gz=False)
    return dict(state, ok=True)


def lambda_handler(event, context):
    chain_guard.begin(event, context)
    return run(event, context)
