#!/usr/bin/env python3
"""ops 7082 - the four engines behind the Institutional money desk: their own runs (READ-ONLY, never invokes).

Khalid, 2026-11-29: "etf flows and holding and institutional money and actions buying and selling is extremely
important to me and i want to implement it to the fullest".  Lit on 2026-11-30, each by ONE run by hand:
  justhodl-institutions   04:22:53 UTC (ops 7078)   its own run 23:22 UTC daily
  justhodl-etf-bank       04:54:22 UTC (ops 7079)   its own run 11:40 UTC daily
  justhodl-etf-universe   05:21:33 UTC (ops 7080)   its own run 12:12 UTC daily
  justhodl-13f-harvest    06:06:49 UTC (ops 7085, after the backfill of ops 7084 on the runner)   09:23 UTC daily
This op reads, and changes nothing:
  - the code each function holds against the repo's, its schedule, that a failed run does not retry itself;
  - its log: every run since first light, whether each was on its schedule and alone that day, errors, time, memory;
  - what each wrote: how fresh it is, and that it still says what it should;
  - the ETF bank's ledgers against ETF Global's file, fund-day by fund-day, on trading-day neighbours (issuers do not
    date their shares alike), a split apart told from a disagreement;
  - how far the bank's rotation through iShares' workbooks has come.
It starts no engine.  Re-runnable at any time.
"""
from collections import Counter
from datetime import datetime, timedelta, timezone
from pathlib import Path
import gzip
import io
import json
import re
import sys
import urllib.request
import zipfile

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7082_institutional_money_own_runs_check"
REGION, LIVE = "us-east-1", "justhodl-dashboard-live"
_MASK = [(re.compile(r"(api_?key=)[^&\s\"']*", re.I), r"\1***"), (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***")]
UTC = timezone.utc
ENGINES = [
    {"fn": "justhodl-13f-harvest", "sched": "justhodl-13f-harvest-daily", "cron": "cron(23 9 * * ? *)", "at": (9, 23), "hand": datetime(2026, 11, 30, 6, 7, 0, tzinfo=UTC),
     "first": datetime(2026, 11, 30, 9, 23, tzinfo=UTC), "modules": ("lambda_function.py", "hv_parse.py"), "max_s": 860, "max_mb": 1400},
    {"fn": "justhodl-etf-bank", "sched": "justhodl-etf-bank-daily", "cron": "cron(40 11 * * ? *)", "at": (11, 40), "hand": datetime(2026, 11, 30, 5, 1, 0, tzinfo=UTC),
     "first": datetime(2026, 11, 30, 11, 40, tzinfo=UTC), "modules": ("lambda_function.py", "eb_parse.py"), "max_s": 860, "max_mb": 1850},        # 2,048 MB since 1.1.0 reads whole histories (it used 950 of 1,536 before)
    {"fn": "justhodl-etf-universe", "sched": "justhodl-etf-universe-daily", "cron": "cron(12 12 * * ? *)", "at": (12, 12), "hand": datetime(2026, 11, 30, 5, 25, 0, tzinfo=UTC),
     "first": datetime(2026, 11, 30, 12, 12, tzinfo=UTC), "modules": ("lambda_function.py", "eu_build.py"), "max_s": 600, "max_mb": 2700,
     # ops 7089: one corrected run (mutual fund share classes left out), disclosed to Khalid
     # ops 7090: one more (tickers that no longer trade left out, gold once), disclosed with it
     # ops 7091: and one (a fund's line counts for a US stock only when it is that stock), disclosed with them
     # ops 7107: one run of 1.1.0 (both holdings banks, every asset class), disclosed with the second build
     "also_by_hand": [datetime(2026, 11, 30, 13, 26, 8, tzinfo=UTC), datetime(2026, 11, 30, 13, 59, 25, tzinfo=UTC), datetime(2026, 11, 30, 15, 1, 16, tzinfo=UTC),
                      datetime(2026, 11, 30, 18, 35, 56, tzinfo=UTC)]},
    {"fn": "justhodl-institutions", "sched": "justhodl-institutions-daily", "cron": "cron(22 23 * * ? *)", "at": (23, 22), "hand": datetime(2026, 11, 30, 4, 28, 30, tzinfo=UTC),
     "first": datetime(2026, 11, 30, 23, 22, tzinfo=UTC), "modules": ("lambda_function.py", "inst_build.py"), "max_s": 700, "max_mb": 5200},
]
ETFG = "data/warm/polygon-bank/etf-global-fund-flows-by-date/"
SOURCES = ("ishares", "ssga", "invesco", "proshares", "direxion", "fmp")


def clean(text):
    text = str(text)
    for pat, rep in _MASK:
        text = pat.sub(rep, text)
    return text


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name=REGION)
    lam = boto3.client("lambda", region_name=REGION)
    scheduler = boto3.client("scheduler", region_name=REGION)
    logs = boto3.client("logs", region_name=REGION)
    now = datetime.now(UTC)
    fails = []
    with report(NAME) as r:
        def say(text, limit=1700):
            r.log(clean(text)[:limit])

        def check(ok, text):
            (r.ok if ok else r.fail)(clean(text)[:1700])
            if not ok:
                fails.append(text)
            return ok

        def get(key):
            body = s3.get_object(Bucket=LIVE, Key=key)["Body"].read()
            return json.loads(gzip.decompress(body) if body[:2] == b"\x1f\x8b" else body)

        def age_h(stamp):
            return (now - datetime.fromisoformat(str(stamp).replace("Z", "+00:00"))).total_seconds() / 3600.0

        r.heading("7082 - the Institutional money engines' own runs, %s (read-only)" % now.isoformat(timespec="minutes"))
        own_all = {}
        for e in ENGINES:
            fn = e["fn"]
            r.section(fn)
            cfg = lam.get_function_configuration(FunctionName=fn)
            with urllib.request.urlopen(lam.get_function(FunctionName=fn)["Code"]["Location"], timeout=60) as resp:
                zf = zipfile.ZipFile(io.BytesIO(resp.read()))
            src = ROOT / "aws/lambdas" / fn / "source"
            same = [m for m in e["modules"] if m in zf.namelist() and zf.read(m).decode("utf-8") == (src / m).read_text(encoding="utf-8")]
            check(len(same) == len(e["modules"]) and cfg.get("State") == "Active", "the function holds the repo's %d modules, byte for byte (code changed %s, %s MB, %s s)" % (
                len(e["modules"]), str(cfg.get("LastModified"))[:19], cfg.get("MemorySize"), cfg.get("Timeout")))
            g = scheduler.get_schedule(Name=e["sched"], GroupName="default")
            try:
                attempts = lam.get_function_event_invoke_config(FunctionName=fn).get("MaximumRetryAttempts")
            except Exception:                        # noqa: BLE001
                attempts = None
            check(g.get("ScheduleExpression") == e["cron"] and g.get("State") == "ENABLED" and attempts == 0,
                  "%s: %s %s tz %s; a failed run is retried %s times by Lambda" % (e["sched"], g.get("ScheduleExpression"), g.get("State"), g.get("ScheduleExpressionTimezone"), attempts))
            start = int((e["hand"] - timedelta(hours=3)).timestamp() * 1000)
            group = "/aws/lambda/" + fn
            runs, errors = [], []
            for page in logs.get_paginator("filter_log_events").paginate(logGroupName=group, startTime=start, filterPattern='"REPORT RequestId"', PaginationConfig={"MaxItems": 300}):
                for ev in page.get("events") or []:
                    m = re.search(r"Duration: ([\d.]+) ms.*Memory Size: (\d+) MB.*Max Memory Used: (\d+) MB", ev["message"])
                    runs.append((datetime.fromtimestamp(ev["timestamp"] / 1000, UTC), m and round(float(m.group(1)) / 1000, 1), m and int(m.group(3)), m and int(m.group(2))))
            for pat in ('"Task timed out"', '"Traceback"', '"Runtime.OutOfMemory"', '"Runtime exited"', '"[ERROR]"'):
                for page in logs.get_paginator("filter_log_events").paginate(logGroupName=group, startTime=start, filterPattern=pat, PaginationConfig={"MaxItems": 40}):
                    errors += [(datetime.fromtimestamp(ev["timestamp"] / 1000, UTC).strftime("%m-%d %H:%M"), ev["message"][:200]) for ev in page.get("events") or []]
            runs.sort()
            say("every run since first light (ended, seconds, memory): %s" % [(t.strftime("%m-%d %H:%M:%S"), d, "%s of %s MB" % (mem, size)) for t, d, mem, size in runs])
            by_hand = [x for x in runs if any(timedelta(0) <= x[0] - h0 <= timedelta(minutes=16) for h0 in e.get("also_by_hand", []))]
            if by_hand:
                say("started by hand after first light, disclosed (not its own): %s" % [(t.strftime("%m-%d %H:%M:%S"), d) for t, d, _, _ in by_hand])
            own = [x for x in runs if x[0] > e["hand"] + timedelta(minutes=5) and x not in by_hand]
            own_all[fn] = own
            h, mi = e["at"]
            on_time = [x for x in own if 0 <= ((x[0].hour * 60 + x[0].minute) - (h * 60 + mi)) % 1440 <= 16]
            per_day = {}
            for t, _, _, _ in own:
                per_day[t.date().isoformat()] = per_day.get(t.date().isoformat(), 0) + 1
            due = int(((now - timedelta(minutes=16)) - e["first"]).total_seconds() // 86400) + 1 if now > e["first"] + timedelta(minutes=16) else 0
            if due == 0 and not own:
                say("its first own run is due %s UTC: nothing of its own to judge yet (the run by hand ended before %s UTC)" % (e["first"].strftime("%Y-%m-%d %H:%M"), e["hand"].strftime("%H:%M:%S")))
            else:
                check(len(own) == len(on_time) == due and all(v == 1 for v in per_day.values()), "since first light: %d runs of its own, all on its schedule at %02d:%02d UTC, one a day (%d were due): %s" % (len(own), h, mi, due, per_day))
                check(all(d is not None and d < e["max_s"] and mem is not None and mem < e["max_mb"] for _, d, mem, _ in own), "its own runs fit: %s" % [(d, mem) for _, d, mem, _ in own])
            check(not errors, "no error, timeout or memory failure in its log: %s" % errors[:4])
            gbs = sum((d or 0) * (size or 0) / 1024.0 for _, d, _, size in runs)
            say("all its runs so far: %.0f GB-seconds, about $%.4f of Lambda time; a run a day at this size is about $%.2f a month" % (
                gbs, gbs * 0.0000166667, 30 * 0.0000166667 * (sum((d or 0) * (size or 0) / 1024.0 for _, d, _, size in runs[-1:]) or 0)))

        # ------------------------------------------------------------------------------------------ what they wrote
        r.section("What the ETF bank holds")
        man = get("data/warm/etf-bank/manifest.json")
        say("manifest: version %s, generated %s (%.1f h ago), run %s s, universe %s funds as of %s" % (man.get("version"), man.get("generated_at"), age_h(man["generated_at"]), man.get("run_seconds"), man["universe"]["us_listed_funds"], man["universe"]["as_of"]))
        check(age_h(man["generated_at"]) < 26 or not own_all.get("justhodl-etf-bank"), "the bank's manifest is less than a day old")
        ledgers, cover, exact = {}, 0.0, 0
        for src in SOURCES:
            led = get("data/warm/etf-bank/ledger/%s.json.gz" % src)
            ledgers[src] = led["funds"]
            funds = led["funds"]
            newest = sorted({f["rows"][0][0] for f in funds.values() if f["rows"]}, reverse=True)
            deep = sum(1 for f in funds.values() if len(f["rows"]) >= 60)
            two = sum(1 for f in funds.values() if len(f["rows"]) >= 2)
            rep = man["sources"].get(src) or {}
            say("%-9s %d funds; newest day %s; %d with two days or more, %d with 60 or more; this run: %s, %s requests, errors %s" % (src, len(funds), newest[:1], two, deep, rep.get("status"), rep.get("requests"), rep.get("errors")))
            check(rep.get("status") == "ok" and len(funds) >= {"ishares": 400, "ssga": 150, "invesco": 200, "proshares": 150, "direxion": 100, "fmp": 5000}[src], "%s: read, %d funds on file" % (src, len(funds)))
            if src != "fmp":
                exact += len(funds)
                cover += sum((f["rows"][0][3] or 0) for f in funds.values() if f["rows"])
        check(cover > 6e12 and exact >= 1200, "issuers' own figures: $%.2ftn in %d funds" % (cover / 1e12, exact))
        bank_state = get("data/warm/etf-bank/_state/state.json.gz")
        seen, miss = bank_state.get("workbooks") or {}, bank_state.get("workbook_misses") or {}
        say("iShares workbooks read so far: %d of %d funds (150 a run, largest first); asked and not read: %d %s; holdings kept this run: %s" % (
            len(set(seen) - set(miss)), len(ledgers["ishares"]), len(miss), dict(Counter(v.get("why") for v in miss.values())), man.get("holdings_kept_now")))
        keys = [o["Key"] for page in s3.get_paginator("list_objects_v2").paginate(Bucket=LIVE, Prefix="data/warm/etf-bank/holdings/") for o in page.get("Contents", [])]
        say("funds' holdings on file: %d" % len(keys))

        r.section("The bank's shares against ETF Global's, on trading-day neighbours")
        files = sorted(o["Key"] for o in s3.list_objects_v2(Bucket=LIVE, Prefix=ETFG).get("Contents", []))[-2:]
        eg = {}
        for k in files:
            rows = get(k)
            rows = rows if isinstance(rows, list) else (rows.get("results") or rows.get("rows") or [])
            for x in rows:
                if x.get("shares_outstanding") is not None and x.get("composite_ticker") and x.get("effective_date"):
                    eg.setdefault(x["composite_ticker"], {})[str(x["effective_date"])[:10]] = float(x["shares_outstanding"])
        say("ETF Global rows on file: %d funds (%s); its newest day %s" % (len(eg), [k.rsplit("/", 1)[-1] for k in files], max((max(v) for v in eg.values()), default=None)))
        for name in ("ishares", "ssga", "invesco", "proshares", "direxion"):
            same = close = n = split = 0
            worst = []
            for t, f in ledgers[name].items():
                days = sorted(eg.get(t) or {})
                if not days:
                    continue
                for row in f["rows"][:25]:
                    if row[0] not in eg[t] or not row[2]:
                        continue
                    i = days.index(row[0])
                    rels = [row[2] / eg[t][days[j]] - 1 for j in (i - 1, i, i + 1) if 0 <= j < len(days) and eg[t][days[j]]]
                    if not rels:
                        continue
                    n += 1
                    rel = min(rels, key=abs)
                    if abs(rel) <= 1e-4:
                        same += 1
                    if abs(rel) <= 5e-3:
                        close += 1
                    else:
                        ratio = rel + 1
                        k2 = round(ratio) if ratio >= 1 else 1.0 / max(round(1.0 / ratio), 1)
                        if k2 != 1 and abs(ratio / k2 - 1) <= 0.02:
                            split += 1
                        else:
                            worst.append((abs(rel), t, row[0], round(row[2]), round(eg[t][row[0]])))
            worst.sort(reverse=True)
            say("%-9s fund-days compared %d: equal within 0.01%% on %.1f%%, within 0.5%% on %.1f%%, a split apart on %d; furthest %s" % (name, n, 100.0 * same / max(n, 1), 100.0 * close / max(n, 1), split, [(w[1], w[2], w[3], w[4]) for w in worst[:4]]))
            if name != "ssga" and n >= 100:           # State Street's finder dates most funds two sessions back in a holiday week: told, not judged
                check((close + split) / n >= 0.9, "%s: the issuer's shares and ETF Global's agree within 0.5%% (or differ by a split) on %.1f%% of %d fund-days" % (name, 100.0 * (close + split) / n, n))

        r.section("What the ETF universe published")
        try:
            U = get("data/etf-universe.json")
        except Exception as exc:                 # noqa: BLE001
            U = None
            say("data/etf-universe.json is not in the bucket yet (%s): the engine has not been lit" % type(exc).__name__)
        if U:
            tot, srcs = U["totals"], U["sources"]
            say("version %s, generated %s (%.1f h ago), as of %s, run %s s" % (U.get("version"), U.get("generated_at"), age_h(U["generated_at"]), U.get("as_of"), U.get("run_seconds")))
            say("totals %s" % json.dumps(tot))
            say("sources %s" % json.dumps({k: v for k, v in srcs.items() if k != "inputs"}))
            say("ledgers it read were written: %s" % (srcs.get("inputs") or {}).get("ledgers_updated_at"))
            check(age_h(U["generated_at"]) < 26 or not own_all.get("justhodl-etf-universe"), "the universe's headline is less than a day old")
            check(tot["funds"] >= 5000 and tot["current"] >= 0.9 * tot["funds"] and (srcs["funds"].get("issuer") or 0) >= 300 and 1.2e13 < tot["aum"] < 2e13, "%d funds, %d current; %s from their issuers' own figures, %s from ETF Global, %s estimated" % (
                tot["funds"], tot["current"], srcs["funds"].get("issuer"), srcs["funds"].get("etfg"), srcs["funds"].get("fmp")))
            for k in ("aum", "w1", "w5", "w20"):
                s = sum(g[k] or 0 for g in U["by"]["asset_class"])
                check(abs(s - tot[k]) <= max(100.0, 1e-9 * abs(tot[k])) + len(U["by"]["asset_class"]), "%s by asset class sums to the whole: %.0f against %.0f" % (k, s, tot[k]))
            for name in ("in5", "out5", "in5_pct", "out5_pct"):
                say("%-9s %s" % (name, [(x["t"], round((x.get("w5") or 0) / 1e6), x.get("p5"), x.get("src"), x.get("note")) for x in (U["boards"].get(name) or [])[:6]]))
            ft = get("data/etf-universe/funds.json")
            frows = [dict(zip(ft["columns"], row)) for row in ft["rows"]]
            say("the largest funds: %s" % [(f["t"], str(f.get("name"))[:34], f.get("issuer"), round((f.get("aum") or 0) / 1e9), f.get("src"), f.get("as_of")) for f in frows[:40]], 3800)
            classes = [f["t"] for f in frows if len(str(f["t"])) == 5 and str(f["t"]).isalpha() and str(f["t"]).endswith("X") and f.get("src") != "etfg"]
            check(not classes and srcs.get("mutual_fund_share_classes_left_out") is not None, "no mutual fund's share class is among the funds (%d found); left out %s" % (len(classes), srcs.get("mutual_fund_share_classes_left_out")))
            est = [f for f in frows if f.get("src") == "fmp"]
            big40 = frows[:40]
            odd = [f["t"] for f in frows if not re.fullmatch(r"[A-Z0-9]{1,6}([.\-][A-Z0-9]{1,3})?", str(f["t"]))]
            check(srcs.get("not_trading_left_out") is not None and sum(f.get("aum") or 0 for f in est) < 0.02 * tot["aum"] and not [f for f in big40 if f.get("src") == "fmp"] and not odd,
                  "estimated from FMP's file: %d funds, $%.1fbn (under 2%% of the whole); %s tickers that no longer trade left out; none of the forty largest is an estimate; %d tickers are not a ticker" % (
                      len(est), sum(f.get("aum") or 0 for f in est) / 1e9, srcs.get("not_trading_left_out"), len(odd)))
            lt = U["lookthrough"]
            say("most owned by funds: %s" % [(x["t"], x["out"], x["funds"]) for x in lt["most_owned"][:10]])
            told = srcs.get("lines_not_the_us_security") or {}
            check(lt["most_owned"] and lt["most_owned"][0]["out"] <= 65 and sum(told.values()) > 0 and not [x for name in lt for x in lt[name] if re.fullmatch(r"[A-Z]{4}X", str(x.get("t")))],
                  "the stock most owned by funds is owned %s%%; %d lines told apart from the US stock whose ticker they carry; no share class on a look-through board" % (lt["most_owned"][0]["out"], sum(told.values())))
            hold_src = srcs.get("holdings") or {}
            say("holdings by source: %s" % hold_src)
            for t in ("SPY", "IVV", "QQQ", "TQQQ", "SOXL"):
                f = get("data/etf-universe/f/%s.json" % t)
                say("%s: source %s, as of %s, %d days, 1d %s 5d %s 20d %s 60d %s ($m), holdings %s from %s" % (t, f.get("src"), f.get("as_of"), len(f["series"]), *[None if f.get(k) is None else round(f[k] / 1e6) for k in ("w1", "w5", "w20", "w60")],
                                                                                                          f["holdings"]["n"], f["holdings"]["source"]))

        r.section("What the institutions engine published")
        H = get("data/institutions.json")
        st = get("data/warm/institutions/_state/state.json.gz")
        say("version %s, generated %s (%.1f h ago), %s against %s; quarters on file %d; state: period %s, unfolded %s, updated %s" % (
            H.get("version"), H.get("generated_at"), age_h(H["generated_at"]), H["period"], H["prior"], len(H["quarters"]), st.get("period"), st.get("unfolded"), st.get("updated_at")))
        say("totals %s" % json.dumps(H["totals"]))
        check(H["totals"]["managers"] >= 7000 and (H["quality"]["named_share_pct"] or 0) >= 98 and len(H["quarters"]) >= 8, "%d managers, %.2f%% of dollars named, %d quarters" % (H["totals"]["managers"], H["quality"]["named_share_pct"], len(H["quarters"])))
        say("it rebuilds only when the warehouse has a new 13F window or harvest; between those its daily run reads the listing and stops (its fingerprint of the newest windows is %s)" % ("set" if st.get("fingerprint") else "NOT set"))
        check(H["period"] >= "2026-06-30", "the quarter published: %s against %s (the September quarter follows the first run that finds the harvest: 23:22 UTC on 2026-11-30)" % (H["period"], H["prior"]))

        r.section("What the 13F harvest holds")
        hm = get("data/warm/13f-harvest/manifest.json")
        hs = get("data/warm/13f-harvest/_state/state.json.gz")
        obj = s3.head_object(Bucket=LIVE, Key=hm["file"])
        say("manifest: generated %s (%.1f h ago), first day %s after %s; %s filings in the index, %s read, %s rows, %s left; read in its last run %s (%s rows); not read %s; throttled %s; %s s" % (
            hm.get("generated_at"), age_h(hm["generated_at"]), hm.get("first_day"), hm.get("after_data_set"), hm.get("filings_in_index"), hm.get("filings_read"), hm.get("rows"), hm.get("left_to_read"),
            hm.get("read_now"), hm.get("rows_now"), hm.get("not_read_now"), hm.get("throttled"), hm.get("run_seconds")))
        say("by quarter: %s; newest filing day %s; by filing day %s" % (hm.get("by_quarter"), hm.get("newest_filing_day"), dict(list((hm.get("by_filing_day") or {}).items())[:6])))
        check(age_h(hm["generated_at"]) < 26 and (hm.get("left_to_read") or 0) < 400 and not hm.get("throttled"), "the harvest is less than a day old, nothing waits beyond a day's filings, the SEC did not refuse it")
        check(hs.get("etag") == obj["ETag"] and hs.get("key") == hm["file"], "%s (%.1f MB, written %s) is the file the bank's state names" % (hm["file"], obj["ContentLength"] / 1e6, obj["LastModified"].strftime("%m-%d %H:%M")))
        check(((hm.get("by_quarter") or {}).get("2026-09-30") or {}).get("filers", 0) >= 8000, "the September quarter: %s managers' reports" % ((hm.get("by_quarter") or {}).get("2026-09-30") or {}).get("filers"))

        r.kv(failed_checks=len(fails), **{e["fn"].replace("justhodl-", "").replace("-", "_") + "_own_runs": len(own_all.get(e["fn"]) or []) for e in ENGINES})
        if fails:
            raise SystemExit(1)
        r.ok("the four engines are as they should be")


if __name__ == "__main__":
    main()
