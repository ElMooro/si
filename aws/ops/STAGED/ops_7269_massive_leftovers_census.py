#!/usr/bin/env python3
"""ops 7269 - read only, re-runnable: what the fleet still sends on to Massive, measured.

Khalid, 2026-12-06: "Ok now keep finishing the massive stuff so we can cancel it".

Since ops 7205 the whole fleet answers from the warehouse first; ops 7139 shows four kinds of request still sent on to
Massive. This op finds out exactly which requests those are and why the warehouse has nothing for them:

  1. the stocks' whole-market day file: which weekdays of the last year have no file, and is a later file there
     (then the day was no session); what Massive itself answers for such a day (three small questions)
  2. the coins' day file: which days are kept, where, and when each newest file is written
  3. one ticker's bars: of every ticker that traded on the newest session, which the price bank holds, which it holds
     stale, which it does not hold - and whether the warehouse's own per-ticker files have them; then the same for the
     engines that still send bars on (liquidity profile, factor risk, deal scanner, corporate actions)
  4. the engines that ask Massive without the stand-in, and the banks: did each run in the last three days
Nothing is written. No engine is run. Massive is asked three times; its key travels in a header and is never logged.
The firm book's symbols are private: counted and classed, never printed.
"""
from collections import Counter
from datetime import datetime, timedelta, timezone
from pathlib import Path
import ast
import gzip
import json
import re
import sys
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
NAME = "ops_7269_massive_leftovers_census"
BUCKET = "justhodl-dashboard-live"
_MASK = [(re.compile(r"(api_?key=|apikey=|token=|Bearer\s+)[^&\s\"']*", re.I), r"\1***"), (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***"),
         (re.compile(r"\b[A-Za-z0-9_\-]{40,}\b"), "<long token>")]
NO_SHIM = ("justhodl-benzinga-earnings", "justhodl-brief-compiler", "justhodl-equity-research", "justhodl-estimate-revisions", "justhodl-etf-constituents", "justhodl-etf-fund-flows",
           "justhodl-etf-global-desk", "justhodl-fleet-monitor", "justhodl-flow-lookthrough", "justhodl-liquidity-inflection", "justhodl-options-flow-scanner", "justhodl-polygon-bank",
           "justhodl-polygon-daily-snapshot", "justhodl-polygon-full", "justhodl-polygon-today", "justhodl-provider-catalog", "justhodl-signal-logger", "justhodl-symdir", "justhodl-tv-bars",
           "justhodl-polygon-eod", "justhodl-us-eod", "justhodl-exchange-bars", "justhodl-prospective-evaluator", "justhodl-tradingview", "justhodl-daily-report-v3", "justhodl-portfolio-snapshot")
LEFT = ("justhodl-breadth-thrust", "justhodl-ma200-reclaim", "justhodl-supply-chain-graph", "justhodl-crypto-ma200", "justhodl-corporate-actions", "justhodl-deal-scanner",
        "justhodl-factor-risk", "justhodl-liquidity-profile", "justhodl-risk-regime")


def clean(text):
    text = str(text)
    for rx, to in _MASK:
        text = rx.sub(to, text)
    return text.replace("\n", " ")


def literal(path, name):
    """A module-level list or tuple of strings read from a source file without running it."""
    tree = ast.parse("\n".join(ln for ln in Path(path).read_text(encoding="utf-8", errors="replace").split("\n") if "\x40" not in ln))
    found = None
    for node in tree.body:
        if isinstance(node, ast.Assign) and any(isinstance(t, ast.Name) and t.id == name for t in node.targets):
            try:
                found = ast.literal_eval(node.value)
            except Exception:  # noqa: BLE001
                pass
    return list(found or [])


def main():
    import boto3
    from ops_report import report
    import massive_standin as MS
    s3 = boto3.client("s3", region_name="us-east-1")
    cw = boto3.client("cloudwatch", region_name="us-east-1")
    now = datetime.now(timezone.utc)
    with report(NAME) as r:
        def keys(prefix):
            out, token = {}, None
            while True:
                kw = {"Bucket": BUCKET, "Prefix": prefix, "MaxKeys": 1000}
                if token:
                    kw["ContinuationToken"] = token
                page = s3.list_objects_v2(**kw)
                for o in page.get("Contents") or []:
                    out[o["Key"]] = (o["LastModified"], o["Size"])
                token = page.get("NextContinuationToken")
                if not token:
                    return out

        def read(key):
            raw = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
            return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)

        def section(title, body):
            r.section(title)
            try:
                body()
            except Exception as e:  # noqa: BLE001
                r.warn("this part could not be finished: %s %s" % (type(e).__name__, clean(str(e))[:200]))

        r.heading("ops 7269 - what the fleet still sends on to Massive, measured (read only)")
        r.log("stand-in module of the checkout: %s; the switch says %s" % (MS.VERSION, clean(json.dumps(MS._doc(MS.SWITCH_KEY, 0) if hasattr(MS, "_doc") else None))[:200]))
        state = {}

        def stocks_day():
            held = {}
            for y in (now.year - 1, now.year):
                for k, v in keys("data/warm/polygon-full/grouped/%d/" % y).items():
                    m = re.search(r"/(\d{4}-\d{2}-\d{2})\.json\.gz$", k)
                    if m:
                        held[m.group(1)] = v
            days = sorted(held)
            state["sessions"] = days
            r.log("whole-market day files: %d kept for %d-%d, newest %s (written %s UTC, %s bytes)" % (len(days), now.year - 1, now.year, days[-1], held[days[-1]][0].strftime("%m-%d %H:%M"), format(held[days[-1]][1], ",")))
            missing, d = [], now.date()
            for _ in range(330):
                d -= timedelta(days=1)
                if d.weekday() < 5 and d.isoformat() not in held and d.isoformat() >= days[0]:
                    missing.append(d.isoformat())
            later = [x for x in missing if x < days[-1]]
            r.log("weekdays of the last 330 days without a file: %d - %s" % (len(missing), ", ".join("%s %s" % (x, datetime.strptime(x, "%Y-%m-%d").strftime("%a")) for x in sorted(missing))))
            r.log("of them, %d are followed by a later file (so the day was no session); %d are newer than the newest file: %s" % (len(later), len(missing) - len(later), [x for x in missing if x > days[-1]]))
            state["holiday"] = sorted(later)[-1] if later else None
            for x in sorted(missing)[-4:]:
                r.log("    the stand-in for %s: %s" % (x, "an answer" if MS.stand_in("https://api.polygon.io/v2/aggs/grouped/locale/us/market/stocks/%s?adjusted=true" % x, now) else "nothing"))
            newest = read("data/warm/polygon-full/grouped/%s/%s.json.gz" % (days[-1][:4], days[-1]))
            state["newest"] = newest
            r.log("the newest file's envelope: keys %s; resultsCount %s; a stand-in block: %s" % (sorted(k for k in newest if k != "results"), newest.get("resultsCount"), bool(newest.get("stand_in"))))
            try:
                today = read("data/warm/polygon-full/today.json.gz")
                rows = today.get("results") or today.get("tickers") or []
                r.log("the forming-bar file: keys %s; %d rows; first row keys %s; says %s" % (sorted(k for k in today if k not in ("results", "tickers")), len(rows), sorted(rows[0].keys()) if rows and isinstance(rows[0], dict) else None,
                                                                                               clean(json.dumps({k: today.get(k) for k in ("day", "session", "as_of", "updated", "generated_at", "source", "status") if k in today}))[:300]))
            except Exception as e:  # noqa: BLE001
                r.log("the forming-bar file was not read: %s" % type(e).__name__)
        section("1. the stocks' whole-market day file", stocks_day)

        def ask_massive():
            ssm = boto3.client("ssm", region_name="us-east-1")
            key = ssm.get_parameter(Name="/justhodl/massive-api-key", WithDecryption=True)["Parameter"]["Value"]
            sat = now.date()
            while sat.weekday() != 5:
                sat -= timedelta(days=1)
            asks = [("a holiday (%s)" % state.get("holiday"), "/v2/aggs/grouped/locale/us/market/stocks/%s?adjusted=true" % state.get("holiday")),
                    ("a Saturday (%s)" % sat, "/v2/aggs/grouped/locale/us/market/stocks/%s?adjusted=true" % sat),
                    ("the coins' day of a Saturday (%s)" % sat, "/v2/aggs/grouped/locale/global/market/crypto/%s?adjusted=true" % sat)]
            for label, path in asks:
                if "None" in path:
                    continue
                try:
                    with urllib.request.urlopen(urllib.request.Request("https://api.polygon.io" + path, headers={"Authorization": "Bearer " + key, "User-Agent": "JustHodl-ops/1.0"}), timeout=60) as resp:
                        raw = resp.read()
                        doc = json.loads(raw)
                        r.log("Massive, %s: HTTP %s, %s bytes, keys %s, resultsCount %s, queryCount %s, status %s, results %s" % (
                            label, resp.status, format(len(raw), ","), sorted(doc.keys()), doc.get("resultsCount"), doc.get("queryCount"), doc.get("status"),
                            "absent" if "results" not in doc else "%d rows" % len(doc["results"] or [])))
                except urllib.error.HTTPError as e:
                    r.log("Massive, %s: HTTP %s %s" % (label, e.code, clean(e.read()[:160].decode("utf-8", "replace"))))
                except Exception as e:  # noqa: BLE001
                    r.log("Massive, %s: %s" % (label, type(e).__name__))
        section("1b. what Massive itself answers for a day without a session", ask_massive)

        def coins_day():
            shelf = {re.search(r"(\d{4}-\d{2}-\d{2})", k).group(1): v for k, v in keys("data/warm/massive-standin/grouped-crypto/").items() if re.search(r"\d{4}-\d{2}-\d{2}", k)}
            bank = {re.search(r"(\d{4}-\d{2}-\d{2})", k).group(1): v for k, v in keys("data/warm/polygon-bank/grouped-crypto/").items() if re.search(r"\d{4}-\d{2}-\d{2}", k)}
            r.log("coin day files: the shelf keeps %d (%s .. %s), the Polygon bank %d (%s .. %s)" % (len(shelf), min(shelf or ["-"]), max(shelf or ["-"]), len(bank), min(bank or ["-"]), max(bank or ["-"])))
            missing, d = [], now.date()
            for _ in range(262):
                d -= timedelta(days=1)
                if d.isoformat() not in shelf and d.isoformat() not in bank:
                    missing.append(d.isoformat())
            r.log("days of the last 262 kept by neither: %d - %s" % (len(missing), ", ".join(sorted(missing)[-30:])))
            for back in (1, 2, 3):
                x = (now.date() - timedelta(days=back)).isoformat()
                ans = MS.stand_in("https://api.polygon.io/v2/aggs/grouped/locale/global/market/crypto/%s?adjusted=true" % x, now)
                r.log("    %s: shelf %s | bank %s | the stand-in: %s" % (x, shelf[x][0].strftime("%m-%d %H:%M") if x in shelf else "-", bank[x][0].strftime("%m-%d %H:%M") if x in bank else "-",
                                                                         "an answer of %s bytes" % format(len(ans), ",") if ans else "nothing"))
            old = sorted(missing)[:3] + sorted(missing)[len(missing) // 2:len(missing) // 2 + 2]
            r.log("    the oldest and middle days not kept: %s" % old)
        section("2. the coins' day file", coins_day)

        def tickers():
            newest = state.get("newest") or {}
            rows = [x for x in newest.get("results") or [] if isinstance(x, dict) and x.get("T") and x.get("c")]
            dollars = {x["T"]: float(x["c"]) * float(x.get("v") or 0) for x in rows}
            total = sum(dollars.values()) or 1.0
            bank = keys(MS.FMP_ROOT)
            eod = keys("data/warm/polygon-full/eod/")
            sample = sorted(eod)[:3]
            r.log("the price bank keeps %d files; the warehouse's own per-ticker folder %d (for example %s)" % (len(bank), len(eod), sample))
            eod_names = set(re.sub(r"\.json(\.gz)?$", "", k.rsplit("/", 1)[-1]).upper() for k in eod)
            cls, names = Counter(), {}
            for t, usd in dollars.items():
                src = MS.source_of(t)
                if not src:
                    c = "not a name the stand-in reads"
                else:
                    k = MS.FMP_ROOT + MS._key_name(src[1])
                    if k not in bank:
                        c = "not in the price bank"
                    elif (now - bank[k][0]).days >= 7:
                        c = "in the price bank, file not written for 7 days or more"
                    else:
                        c = "in the price bank, fresh"
                cls[c] += 1
                names.setdefault(c, []).append((usd, t))
            state["dollars"], state["bank"], state["eod_names"] = dollars, bank, eod_names
            for c, n in cls.most_common():
                usd = sum(u for u, _ in names[c])
                top = sorted(names[c], reverse=True)[:28]
                in_eod = sum(1 for _, t in names[c] if t.upper() in eod_names)
                r.log("%-58s %6d tickers, %6.2f%% of the dollars traded; %d of them in the warehouse's own per-ticker folder" % (c, n, 100.0 * usd / total, in_eod))
                if c != "in the price bank, fresh":
                    r.log("      largest: %s" % ", ".join("%s $%.0fm" % (t, u / 1e6) for u, t in top))
            # what the stand-in really answers for the largest names of each class (a 35-day range to today)
            start, end = (now - timedelta(days=35)).strftime("%Y-%m-%d"), now.strftime("%Y-%m-%d")
            for c in ("not in the price bank", "in the price bank, file not written for 7 days or more", "not a name the stand-in reads"):
                top = [t for _, t in sorted(names.get(c) or [], reverse=True)[:40]]
                got = [t for t in top if MS.stand_in("https://api.polygon.io/v2/aggs/ticker/%s/range/1/day/%s/%s?adjusted=true&limit=50" % (t, start, end), now)]
                r.log("    of the 40 largest '%s', the stand-in answers a 35-day range for %d" % (c, len(got)))
        section("3. one ticker's bars: what the warehouse holds of the names that trade", tickers)

        def engines():
            start, end = (now - timedelta(days=35)).strftime("%Y-%m-%d"), now.strftime("%Y-%m-%d")
            dollars, bank, eod_names = state.get("dollars") or {}, state.get("bank") or {}, state.get("eod_names") or set()

            def why(t):
                src = MS.source_of(t)
                if not src:
                    return "not a name the stand-in reads"
                if src[0] != "stock":
                    return "a %s the bank does not keep" % src[0]
                k = MS.FMP_ROOT + MS._key_name(src[1])
                if k not in bank:
                    return "not in the price bank" + (" (the warehouse's own folder has it)" if t.upper() in eod_names else "") + ("" if t in dollars or t.replace("-", ".") in dollars else "; did not trade on the newest session")
                return "in the price bank, file of %s" % bank[k][0].strftime("%Y-%m-%d")

            uni = sorted(set(literal(ROOT / "aws/lambdas/justhodl-liquidity-profile/source/lambda_function.py", "UNIVERSE")))[:300]
            none = [t for t in uni if not MS.stand_in("https://api.polygon.io/v2/aggs/ticker/%s/range/1/day/%s/%s?adjusted=true&limit=50" % (t, start, end), now)]
            r.log("liquidity profile: %d names asked, the stand-in has nothing for %d: %s" % (len(uni), len(none), "; ".join("%s (%s)" % (t, why(t)) for t in none)[:900]))
            etfs = literal(ROOT / "aws/lambdas/justhodl-factor-risk/source/lambda_function.py", "ALL_ETFS")
            far = (now - timedelta(days=400)).strftime("%Y-%m-%d")
            none = [t for t in etfs if not MS.stand_in("https://api.polygon.io/v2/aggs/ticker/%s/range/1/day/%s/%s?adjusted=true&sort=asc&limit=500" % (t, far, end), now)]
            r.log("factor risk, its seven funds: nothing for %s" % (none or "none of them"))
            try:
                book = read("data/firm-book.json") if False else None
            except Exception:  # noqa: BLE001
                book = None
            try:
                src = (ROOT / "aws/lambdas/justhodl-factor-risk/source/lambda_function.py").read_text(encoding="utf-8", errors="replace")
                m = re.search(r'^FIRM_KEY\s*=\s*["\']([^"\']+)["\']', src, re.M)
                fb = read(m.group(1)) if m else {}
                eb = fb.get("equity_book")
                rows = eb if isinstance(eb, list) else (eb or {}).get("positions") or (eb or {}).get("rows") or (eb or {}).get("book") or []
                syms = sorted({str(x.get("symbol") or x.get("ticker") or "").upper() for x in rows if isinstance(x, dict)} - {""})
                syms = syms[:400]
                none = [t for t in syms if not MS.stand_in("https://api.polygon.io/v2/aggs/ticker/%s/range/1/day/%s/%s?adjusted=true&sort=asc&limit=500" % (t, far, end), now)]
                kinds = Counter(why(t).split(";")[0].split(" (")[0] for t in none)
                r.log("factor risk, the firm book: %d symbols (not printed), the stand-in has nothing for %d - by reason: %s" % (len(syms), len(none), dict(kinds)))
                shapes = Counter("has a dot or dash" if re.search(r"[.\-]", t) else "over five letters" if len(t) > 5 else "has a digit" if re.search(r"\d", t) else "plain" for t in none)
                r.log("    shapes of those symbols: %s" % dict(shapes))
            except Exception as e:  # noqa: BLE001
                r.log("factor risk, the firm book was not read: %s" % type(e).__name__)
            try:
                deals = read("data/deal-scanner.json")
                syms = sorted({str(x.get("ticker") or x.get("symbol") or "").upper() for k in ("deals", "items", "rows", "top", "all") for x in (deals.get(k) or []) if isinstance(x, dict)} - {""})
                syms = syms[:200]
                none = [t for t in syms if not MS.stand_in("https://api.polygon.io/v2/aggs/ticker/%s/range/1/day/%s/%s?adjusted=true&sort=asc&limit=150" % (t, start, end), now)]
                r.log("deal scanner: %d names in its document (keys %s), nothing for %d: %s" % (len(syms), sorted(deals.keys())[:12], len(none), "; ".join("%s (%s)" % (t, why(t)) for t in none)[:700]))
            except Exception as e:  # noqa: BLE001
                r.log("deal scanner's document was not read: %s" % type(e).__name__)
            try:
                idx = read("data/corporate-actions-index.json")
                rows = idx.get("tickers") or idx.get("index") or idx.get("rows") or []
                names = sorted(rows.keys()) if isinstance(rows, dict) else sorted({str(x.get("ticker") or "") for x in rows if isinstance(x, dict)} - {""})
                day = (state.get("sessions") or [end])[-1]
                step = max(1, len(names) // 240)
                asked = names[::step][:240]                       # a spread of the index: every ticker costs two reads
                none = [t for t in asked if not MS.stand_in("https://api.polygon.io/v2/aggs/ticker/%s/range/1/day/%s/%s?adjusted=false&limit=5" % (t, day, day), now)]
                kinds = Counter(why(t).split(";")[0].split(", file")[0] for t in none)
                r.log("corporate actions: %d names in its index (keys %s); bars as traded for %s asked for a spread of %d: nothing for %d - %s; for example %s" % (
                    len(names), sorted(idx.keys())[:10], day, len(asked), len(none), dict(kinds), "; ".join("%s (%s)" % (t, why(t)) for t in none[:14])))
                held = [t for t in none if why(t).startswith("in the price bank")]
                r.log("    of those, %d are in the price bank (so it is the split history the shelf lacks): %s" % (len(held), held[:20]))
            except Exception as e:  # noqa: BLE001
                r.log("corporate actions' index was not read: %s %s" % (type(e).__name__, clean(str(e))[:120]))
        section("3b. the engines that still send bars on", engines)

        def alive():
            for fn in LEFT + NO_SHIM:
                try:
                    got = cw.get_metric_statistics(Namespace="AWS/Lambda", MetricName="Invocations", Dimensions=[{"Name": "FunctionName", "Value": fn}],
                                                   StartTime=now - timedelta(days=3), EndTime=now, Period=3600, Statistics=["Sum"])["Datapoints"]
                    err = cw.get_metric_statistics(Namespace="AWS/Lambda", MetricName="Errors", Dimensions=[{"Name": "FunctionName", "Value": fn}],
                                                   StartTime=now - timedelta(days=3), EndTime=now, Period=86400 * 3, Statistics=["Sum"])["Datapoints"]
                    hours = sorted(p["Timestamp"] for p in got if p["Sum"])
                    runs = int(sum(p["Sum"] for p in got))
                    r.log("    %-36s %s%3d runs in three days, %d errors; hours (UTC) %s; last %s" % (fn, "LEFTOVER " if fn in LEFT else "", runs, int(sum(p["Sum"] for p in err)),
                                                                                                  sorted({h.strftime("%H") for h in hours})[:12], hours[-1].strftime("%m-%d %H:00") if hours else "never"))
                except Exception as e:  # noqa: BLE001
                    r.log("    %-36s not read: %s" % (fn, type(e).__name__))
        section("4. did each of these run in the last three days", alive)


if __name__ == "__main__":
    main()
