"""ops 7024 - read-only audit before five COT changes Khalid left to judgement (2026-11-28).
Nothing is written to the bucket, no function is invoked, no schedule is touched.  Re-runnable.

  1. the five other engines that read COT data: schedules as they stand, runs of the last 8 days, what each last wrote
  2. the COT tracker reads a vendor's copy: is it the CFTC's legacy futures-only report, figure for figure?
  3. the COT feed: how many of its series are futures-only (the bank holds those) and how many futures-and-options
  4. the CFTC's three combined (futures-and-options) reports: columns, rows, first week - would the bank's code take them
  5. prices the warehouse holds that could stand for the nine leaders with no price
  6. banked futures prices: closes at or below zero, and the largest one-day moves (the roll, April 2020)
"""
from datetime import datetime, timedelta, timezone
from pathlib import Path
import csv
import gzip
import io
import json
import re
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
SCANNER_SRC = ROOT / "aws" / "lambdas" / "justhodl-cot-extremes-scanner" / "source"
BANK_SRC = ROOT / "aws" / "lambdas" / "justhodl-cftc-full-datasets" / "source"
NAME = "ops_7024_cot_readers_and_prices_audit"
REGION, LIVE, ACCOUNT = "us-east-1", "justhodl-dashboard-live", "857687956942"
ENGINES = ["cftc-futures-positioning-agent", "justhodl-cftc-deep-view", "justhodl-cot-tracker", "justhodl-cot-feed", "justhodl-crypto-cot"]
COMBINED = {"tff": "yw9f-hn96", "disagg": "kh3c-gbw2", "legacy": "jun7-fc8e"}
CANDIDATES = ["^MID", "^SP400", "^N225", "^NKX", "EFA", "EEM", "IEFA", "IEMG", "MDY", "IJH", "EWJ", "TLT", "IEF", "SHY", "WEAT", "ZWUSX", "ZWUSD", "KEUSX",
              "UBUSD", "TNUSD", "SR3USD", "SR1USD", "ZTUSD", "ZQUSD", "ZBUSD", "ZNUSD", "USDJPY", "JPYUSD", "^VIX", "^TYX", "^TNX", "^IRX", "ZOUSX"]
_MASK = [(re.compile(r"(api_?key=)[^&\s\"']*", re.I), r"\1***"), (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***")]


def clean(text):
    text = str(text)
    for pat, rep in _MASK:
        text = pat.sub(rep, text)
    return text


def main():
    import boto3
    from ops_report import report
    sys.path.insert(0, str(SCANNER_SRC))
    sys.path.insert(0, str(BANK_SRC))
    import cftc_bank
    import cot_markets
    import cot_warehouse
    s3 = boto3.client("s3", region_name=REGION)
    events = boto3.client("events", region_name=REGION)
    sched = boto3.client("scheduler", region_name=REGION)
    logs = boto3.client("logs", region_name=REGION)
    lam = boto3.client("lambda", region_name=REGION)
    now = datetime.now(timezone.utc)
    with report(NAME) as r:
        def say(text):
            r.log(clean(text)[:1500])

        def get(key):
            return json.loads(s3.get_object(Bucket=LIVE, Key=key)["Body"].read())

        def head(key):
            try:
                h = s3.head_object(Bucket=LIVE, Key=key)
                return "%.1f KB, written %s (%.1f days ago)" % (h["ContentLength"] / 1024, h["LastModified"].strftime("%Y-%m-%d %H:%M"), (now - h["LastModified"]).total_seconds() / 86400)
            except Exception as e:
                return "not there (%s)" % type(e).__name__
        r.heading("7024 - the five other COT readers, the missing prices and the roll, %s" % now.isoformat(timespec="minutes"))

        # ------------------------------------------------------------------ 1
        r.section("1. The five engines: schedules, runs, outputs")
        all_sched = []
        try:
            for page in sched.get_paginator("list_schedules").paginate():
                all_sched += page.get("Schedules") or []
        except Exception as e:
            say("scheduler list: %s" % type(e).__name__)
        for fn in ENGINES:
            say("== %s" % fn)
            try:
                c = lam.get_function_configuration(FunctionName=fn)
                say("   function: %s MB, %s s, %s, code changed %s" % (c.get("MemorySize"), c.get("Timeout"), c.get("Runtime"), str(c.get("LastModified"))[:16]))
            except Exception as e:
                say("   function: %s" % type(e).__name__)
            try:
                u = lam.get_function_url_config(FunctionName=fn)
                say("   has a function URL (auth %s)" % u.get("AuthType"))
            except Exception:
                pass
            arn = "arn:aws:lambda:%s:%s:function:%s" % (REGION, ACCOUNT, fn)
            try:
                for name in events.list_rule_names_by_target(TargetArn=arn).get("RuleNames") or []:
                    rule = events.describe_rule(Name=name)
                    inputs = [t.get("Input") for t in events.list_targets_by_rule(Rule=name).get("Targets") or [] if t["Arn"].startswith(arn)]
                    say("   rule %s: %s %s | input %s" % (name, rule.get("ScheduleExpression"), rule.get("State"), [i[:200] if i else None for i in inputs]))
            except Exception as e:
                say("   rules: %s" % type(e).__name__)
            for s in all_sched:
                if (s.get("Target") or {}).get("Arn", "").startswith(arn):
                    try:
                        g = sched.get_schedule(Name=s["Name"], GroupName=s.get("GroupName") or "default")
                        say("   schedule %s (group %s): %s %s tz %s | input %s" % (s["Name"], s.get("GroupName"), g.get("ScheduleExpression"), g.get("State"),
                                                                              g.get("ScheduleExpressionTimezone"), str((g.get("Target") or {}).get("Input"))[:200]))
                    except Exception as e:
                        say("   schedule %s: %s" % (s["Name"], type(e).__name__))
            try:
                start = int((now - timedelta(days=8)).timestamp() * 1000)
                runs, errs = [], 0
                for page in logs.get_paginator("filter_log_events").paginate(logGroupName="/aws/lambda/" + fn, startTime=start, filterPattern='"REPORT RequestId"',
                                                                             PaginationConfig={"MaxItems": 400}):
                    for ev in page.get("events") or []:
                        m = re.search(r"Duration: ([\d.]+) ms.*?Max Memory Used: (\d+) MB", ev["message"])
                        runs.append((datetime.fromtimestamp(ev["timestamp"] / 1000, timezone.utc).strftime("%m-%d %H:%M"), m.group(1) if m else "?", m.group(2) if m else "?"))
                for page in logs.get_paginator("filter_log_events").paginate(logGroupName="/aws/lambda/" + fn, startTime=start,
                                                                             filterPattern='?"Task timed out" ?Traceback ?"[ERROR]"', PaginationConfig={"MaxItems": 200}):
                    errs += len(page.get("events") or [])
                per_day = {}
                for t, _, _ in runs:
                    per_day[t[:5]] = per_day.get(t[:5], 0) + 1
                say("   runs in 8 days: %d (by day %s) | error lines %d | last five: %s" % (len(runs), per_day, errs, ["%s %.1fs %sMB" % (t, float(d) / 1000 if d != "?" else 0, m) for t, d, m in runs[-5:]]))
            except Exception as e:
                say("   runs: %s" % type(e).__name__)

        say("-- outputs")
        for key in ("data/cftc-all-cache.json", "data/cftc-deep-view.json", "data/cot-extremes.json", "screener/cot-latest.json", "data/cot-feed.json", "data/crypto-cot.json",
                    "data/crypto-cot-history.json", "data/tv-watchlists.json"):
            say("   %-34s %s" % (key, head(key)))
        try:
            cache = get("data/cftc-all-cache.json")
            data = cache.get("data") or {}
            kinds, dates = {}, {}
            for k, v in data.items():
                kinds[v.get("report_type")] = kinds.get(v.get("report_type"), 0) + 1
                d = (v.get("current") or {}).get("report_date")
                dates[d] = dates.get(d, 0) + 1
            say("   agent cache: cached_at %s, %d contracts, by report %s, newest report dates %s, weeks kept %s" % (
                cache.get("cached_at"), len(data), kinds, dates, sorted({len(v.get("weekly_reports") or []) for v in data.values()})))
        except Exception as e:
            say("   agent cache: %s" % type(e).__name__)
        for key in ("data/cftc-deep-view.json", "data/crypto-cot.json"):
            try:
                d = get(key)
                say("   %s keys: %s" % (key, {k: (v if isinstance(v, (str, int, float)) or v is None else type(v).__name__) for k, v in list(d.items())[:14]}))
            except Exception as e:
                say("   %s: %s" % (key, type(e).__name__))

        # ------------------------------------------------------------------ 2
        r.section("2. The COT tracker's vendor copy against the bank (legacy, futures only)")
        man = cot_warehouse_manifest = json.loads(s3.get_object(Bucket=LIVE, Key=cftc_bank.MANIFEST_KEY)["Body"].read())
        say("bank: phase %s, reports %s" % ((man.get("run") or {}).get("phase") or man.get("phase"), sorted((man.get("reports") or {}).keys())))

        def bank_rows(rep, year):
            raw = gzip.decompress(s3.get_object(Bucket=LIVE, Key=cftc_bank.year_key(rep, year))["Body"].read()).decode("utf-8")
            return list(csv.DictReader(io.StringIO(raw)))
        legacy = bank_rows("legacy", now.year)
        by_name, by_code = {}, {}
        for row in legacy:
            d = row["report_date_as_yyyy_mm_dd"][:10]
            by_name.setdefault(row["market_and_exchange_names"].strip().upper(), {})[d] = row
            by_code.setdefault(row["cftc_contract_market_code"].strip(), {})[d] = row
        try:
            tr = get("screener/cot-latest.json")
            cons = tr.get("contracts") or []
            say("tracker document: generated %s, latest report %s, %d contracts, window %s" % (tr.get("generated_at"), tr.get("latest_report_date"), len(cons), tr.get("date_window")))
            matched, equal, unequal, missing, pairs, names = 0, 0, [], [], [], []
            for c in cons:
                rows = by_name.get(str(c.get("exchange") or "").strip().upper())
                if not rows:
                    missing.append("%s (%s)" % (c.get("symbol"), str(c.get("exchange"))[:44]))
                    continue
                matched += 1
                row = rows.get(c.get("latest_date"))
                code = next(iter(rows.values()))["cftc_contract_market_code"].strip()
                pairs.append("%s=%s|%s" % (c.get("symbol"), code, c.get("sector")))
                names.append("%s|%s|%s|%s" % (c.get("symbol"), code, c.get("sector"), c.get("name")))
                if not row:
                    unequal.append("%s: the bank has no row dated %s" % (c.get("symbol"), c.get("latest_date")))
                    continue
                same = (int(float(row["open_interest_all"] or 0)) == int(c.get("open_interest_all") or 0) and
                        int(float(row["noncomm_positions_long_all"] or 0)) == int(c.get("noncomm_long") or 0) and
                        int(float(row["noncomm_positions_short_all"] or 0)) == int(c.get("noncomm_short") or 0) and
                        int(float(row["comm_positions_long_all"] or 0)) == int(c.get("comm_long") or 0))
                if same:
                    equal += 1
                else:
                    unequal.append("%s %s: open interest %s vs bank %s, non-commercial long %s vs %s" % (c.get("symbol"), c.get("latest_date"), c.get("open_interest_all"),
                                                                                                    row["open_interest_all"], c.get("noncomm_long"), row["noncomm_positions_long_all"]))
            say("matched to a bank market by the CFTC's own market name: %d of %d; equal on open interest and three position columns: %d" % (matched, len(cons), equal))
            for u in unequal[:12]:
                say("   differs: %s" % u)
            say("   not matched by name: %s" % missing[:30])
            for i in range(0, len(pairs), 8):
                say("   map: " + " ".join(pairs[i:i + 8]))
            for i in range(0, len(names), 4):
                say("   names: " + " ;; ".join(names[i:i + 4]))
            say("   weeks per contract in the tracker's window: %s | history rows kept: %s" % (sorted({c.get("n_weeks") for c in cons}), sorted({len(c.get("history") or []) for c in cons})))
            newest = max(d for rows in by_code.values() for d in rows)
            say("the bank's newest legacy report: %s; the tracker's: %s" % (newest, tr.get("latest_report_date")))
        except Exception as e:
            say("tracker document: %s %s" % (type(e).__name__, str(e)[:120]))

        # ------------------------------------------------------------------ 3
        r.section("3. The COT feed: futures-only against futures-and-options")
        try:
            feed = get("data/cot-feed.json")
            prices = feed.get("prices") or {}
            kinds, sets, asof, codes = {}, {}, {}, {"F": set(), "FO": set()}
            for bare, p in prices.items():
                m = re.match(r"([0-9A-Z+]{4,7})_(FO|F)_(.+)$", bare)
                kind = m.group(2) if m else "?"
                kinds[kind] = kinds.get(kind, 0) + 1
                sets[p.get("ds")] = sets.get(p.get("ds"), 0) + 1
                asof[p.get("asof")] = asof.get(p.get("asof"), 0) + 1
                if m:
                    codes[kind].add(m.group(1))
            say("feed: generated %s, wanted %s, resolved %s, misses %d, %s s" % (feed.get("generated_at"), feed.get("wanted"), feed.get("resolved"), len(feed.get("misses") or []), feed.get("elapsed_s")))
            say("   resolved by kind %s | by data set %s | by report date %s | markets: %d futures-only, %d combined" % (kinds, sets, asof, len(codes["F"]), len(codes["FO"])))
            say("   misses (first 12): %s" % (feed.get("misses") or [])[:12])
            ids = {v["dataset"]: k for k, v in cftc_bank.REPORTS.items()}
            newest_rows = {}
            for rep in ("tff", "disagg"):
                rows = bank_rows(rep, now.year)
                top = max(x["report_date_as_yyyy_mm_dd"][:10] for x in rows)
                newest_rows[rep] = {x["cftc_contract_market_code"].strip(): x for x in rows if x["report_date_as_yyyy_mm_dd"][:10] == top}
            top = max(x["report_date_as_yyyy_mm_dd"][:10] for x in legacy)
            newest_rows["legacy"] = {x["cftc_contract_market_code"].strip(): x for x in legacy if x["report_date_as_yyyy_mm_dd"][:10] == top}
            same = diff = absent = 0
            samples = []
            for bare, p in prices.items():
                m = re.match(r"([0-9A-Z+]{4,7})_(FO|F)_(.+)$", bare)
                if not m or m.group(2) != "F" or p.get("ds") not in ids:
                    continue
                row = newest_rows[ids[p["ds"]]].get(m.group(1))
                if not row or p.get("col") not in row or row[p["col"]] == "":
                    absent += 1
                    if len(samples) < 6:
                        samples.append("%s col %s: %s" % (bare, p.get("col"), "no row" if not row else "no such column or blank"))
                    continue
                if abs(float(row[p["col"]]) - float(p["value"])) < 1e-9 and row["report_date_as_yyyy_mm_dd"][:10] == p.get("asof"):
                    same += 1
                else:
                    diff += 1
                    if len(samples) < 6:
                        samples.append("%s: feed %s (%s) vs bank %s (%s)" % (bare, p["value"], p.get("asof"), row[p["col"]], row["report_date_as_yyyy_mm_dd"][:10]))
            say("   futures-only series against the bank's newest week: %d equal, %d differ, %d not found | %s" % (same, diff, absent, samples))
            wl = get("data/tv-watchlists.json")
            want = {"F": 0, "FO": 0}
            for l in wl.get("lists") or []:
                for sy in l.get("symbols") or []:
                    sy = str(sy)
                    if sy.split(":")[0] in ("COT", "COT3"):
                        m = re.match(r"([0-9A-Z+]{4,7})_(FO|F)_(.+)$", sy.split(":", 1)[1])
                        if m:
                            want[m.group(2)] += 1
            say("   the watchlists ask for: %s (counted with repeats)" % want)
        except Exception as e:
            say("feed: %s %s" % (type(e).__name__, str(e)[:160]))

        # ------------------------------------------------------------------ 4
        r.section("4. The CFTC's combined (futures-and-options) reports")
        import ssl
        import urllib.request

        def cfetch(url, cap=2_000_000, timeout=90):
            """One read-only request to the CFTC's public reporting host (the audit's own; the bank only knows its three reports)."""
            assert url.startswith("https://publicreporting.cftc.gov/resource/")
            req = urllib.request.Request(url, headers={"User-Agent": cftc_bank.AGENT, "Accept-Encoding": "identity"})
            opener = urllib.request.build_opener(cftc_bank.NoRedirect(), urllib.request.HTTPSHandler(context=ssl.create_default_context()))
            with opener.open(req, timeout=timeout) as resp:
                return resp.read(cap)
        for rep, ds in COMBINED.items():
            try:
                base = "https://publicreporting.cftc.gov/resource/%s" % ds
                head_csv = cfetch(base + ".csv?$limit=1").decode("utf-8").splitlines()[0]
                cols = [c.strip('"') for c in head_csv.split(",")]
                ours = [c.strip('"') for c in gzip.decompress(s3.get_object(Bucket=LIVE, Key=cftc_bank.year_key(rep, now.year))["Body"].read()).decode("utf-8").splitlines()[0].split(",")]
                span = json.loads(cfetch(base + ".json?$select=count(*)%20as%20n,min(report_date_as_yyyy_mm_dd)%20as%20a,max(report_date_as_yyyy_mm_dd)%20as%20b"))
                this = json.loads(cfetch(base + ".json?$select=count(*)%20as%20n&$where=report_date_as_yyyy_mm_dd%20%3E=%20%27" + str(now.year) + "-01-01T00:00:00.000%27"))
                needs = [c for c in cftc_bank.REPORTS[rep]["needs"] + cftc_bank.ALWAYS if c not in cols]
                say("%s combined (%s): %d columns (futures-only has %d; only here %s; only there %s) | rows %s from %s to %s | this year %s | columns the bank's check needs that are missing: %s" % (
                    rep, ds, len(cols), len(ours), sorted(set(cols) - set(ours))[:6], sorted(set(ours) - set(cols))[:6], span[0].get("n"), str(span[0].get("a"))[:10], str(span[0].get("b"))[:10],
                    this[0].get("n"), needs))
            except Exception as e:
                say("%s combined (%s): %s %s" % (rep, ds, type(e).__name__, str(e)[:100]))

        # ------------------------------------------------------------------ 5
        r.section("5. Prices in the warehouse that could stand for the nine leaders without one")
        nop = [(c, v["t"], v["name"]) for c, v in cot_markets.CORE.items() if not v.get("px")]
        say("leaders without a price: %s" % nop)

        def fmp_key(sym):
            return cot_warehouse.FMP_ROOT + "".join(ch if (ch.isalnum() or ch in "._-^") else "_" for ch in sym) + ".json.gz"
        for sym in CANDIDATES:
            try:
                doc = json.loads(gzip.decompress(s3.get_object(Bucket=LIVE, Key=fmp_key(sym))["Body"].read()))
                ords, closes = cot_warehouse.price_series(doc, "fmp")
                from datetime import date
                say("   %-8s banked: %d closes, %s to %s, last %.4f" % (sym, len(ords), date.fromordinal(ords[0]).isoformat() if ords else None,
                                                                  date.fromordinal(ords[-1]).isoformat() if ords else None, closes[-1] if closes else float("nan")))
            except Exception as e:
                say("   %-8s not banked (%s)" % (sym, type(e).__name__))
        for pre in ("ZW", "KE", "UB", "TN", "SR", "^N2", "^MID", "^SP4", "^MSCI", "^MX", "WEAT", "EFA", "EEM"):
            try:
                keys = [o["Key"].rsplit("/", 1)[-1] for o in s3.list_objects_v2(Bucket=LIVE, Prefix=cot_warehouse.FMP_ROOT + pre, MaxKeys=40).get("Contents") or []]
                say("   keys beginning %-6s %s" % (pre, keys[:24]))
            except Exception as e:
                say("   keys beginning %s: %s" % (pre, type(e).__name__))
        for pre in ("data/warm/", "data/warm/fmp/", "data/warm/history-book/", "data/warm/polygon-full/", "data/warm/fred/"):
            try:
                out = s3.list_objects_v2(Bucket=LIVE, Prefix=pre, Delimiter="/", MaxKeys=200)
                say("   folders under %s: %s" % (pre, [p["Prefix"][len(pre):] for p in out.get("CommonPrefixes") or []][:60]))
            except Exception as e:
                say("   folders under %s: %s" % (pre, type(e).__name__))

        # ------------------------------------------------------------------ 6
        r.section("6. Banked prices of the priced leaders: closes at or below zero, largest one-day moves")
        from datetime import date
        prices = cot_warehouse.load_prices(s3, LIVE, log=lambda *a: None)
        say("price series loaded: %d" % len(prices))
        flagged = 0
        for code, info in cot_markets.CORE.items():
            if not info.get("px") or code not in prices:
                continue
            ords, closes = prices[code]["ords"], prices[code]["closes"]
            bad = []
            if info["t"] in ("CL", "NG", "HO", "RB", "BZ"):
                try:
                    raw = json.loads(gzip.decompress(s3.get_object(Bucket=LIVE, Key=fmp_key(info["px"][1]))["Body"].read()))
                    rows = raw if isinstance(raw, list) else raw.get("rows") or raw.get("historical") or raw.get("data") or []
                    bad = [(str(x.get("date"))[:10], x.get("close")) for x in rows if isinstance(x, dict) and isinstance(x.get("close"), (int, float)) and x["close"] <= 0]
                except Exception as e:
                    bad = [type(e).__name__]
            moves = sorted(((abs(closes[i] / closes[i - 1] - 1), date.fromordinal(ords[i]).isoformat(), closes[i - 1], closes[i]) for i in range(1, len(closes)) if closes[i - 1] > 0),
                           reverse=True)[:3]
            if bad or (moves and moves[0][0] > 0.25):
                flagged += 1
                say("   %-4s %-7s %d closes from %s | at or below zero: %s | largest one-day moves: %s" % (
                    info["t"], info["px"][1], len(closes), date.fromordinal(ords[0]).isoformat(), bad[:4], ["%s %.4g->%.4g (%+.0f%%)" % (d, a, b, 100 * (b / a - 1)) for _, d, a, b in moves]))
        say("series with a close at or below zero or a one-day move over 25%%: %d" % flagged)
        for code, t in (("067651", "CL"), ("023651", "NG")):
            try:
                doc = get("data/cot-desk/%s.json" % code)
                study = (doc.get("studies") or doc.get("study") or {})
                say("   %s market document: top keys %s" % (t, sorted(doc.keys())[:30]))
                txt = json.dumps(study)
                wild = re.findall(r'"(?:worst_pct|best_pct|mean_pct)": (-?\d+\.?\d*)', txt)
                say("   %s study: largest figures %s" % (t, sorted({float(x) for x in wild}, key=abs, reverse=True)[:6]))
            except Exception as e:
                say("   %s market document: %s" % (t, type(e).__name__))
        r.kv(read_only=True, engines=len(ENGINES))
        r.ok("audit read; nothing written, nothing invoked")


if __name__ == "__main__":
    main()
