#!/usr/bin/env python3
"""ops 7118 - justhodl-etf-assets' own runs, and its series against ETF Global's while both are there (READ-ONLY, never invokes).

Khalid, 2026-11-30: "Lets do this first i want all etf coverage and composition and inflows and outflows covered".
justhodl-etf-assets was lit on 2026-11-30 by ONE run by hand (ops 7117, ended 20:50:05 UTC); its own run is 11:52 UTC daily.
This op reads, and changes nothing:
  1. the code the function holds against the repo's, its schedule, that a failed run does not retry itself; every run
     since first light - on its schedule, one a day, in time, without error
  2. the ledger: how many days each fund has, the sessions the newest readings are dated on, what the last run added
  3. once funds have days enough: the flows made of the copy against ETF Global's for the same days, by issuer; which
     funds pair an old figure with a new NAV (the universe's own test)
  4. a rehearsal of the day ETF Global stops: with ETF Global's series withheld, where each fund's flows would come
     from, in funds and in dollars, and what would be left without a daily series
It starts no engine. Re-runnable at any time.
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
sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-etf-universe" / "source"))
NAME = "ops_7118_etf_assets_own_runs_and_copy_check"
REGION, LIVE = "us-east-1", "justhodl-dashboard-live"
_MASK = [(re.compile(r"(api_?key=|apikey=|token=|Bearer\s+)[^&\s\"']*", re.I), r"\1***"), (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***"), (re.compile(r"\b[0-9a-fA-F]{24,}\b"), "[hex]")]
UTC = timezone.utc
FN, SCHED, CRON, AT = "justhodl-etf-assets", "justhodl-etf-assets-daily", "cron(52 11 * * ? *)", (11, 52)
HAND = datetime(2026, 11, 30, 20, 50, 10, tzinfo=UTC)          # when the ONE run by hand ended
FIRST = datetime(2026, 12, 1, 11, 52, tzinfo=UTC)              # its first own run
MODULES = ("lambda_function.py", "ea_build.py")
ISSUERS = ("ishares", "ssga", "invesco", "proshares", "direxion")


def clean(text):
    text = str(text)
    for pat, rep in _MASK:
        text = pat.sub(rep, text)
    return text


def bn(x):
    return "$%.2ftn" % (x / 1e12) if abs(x) >= 1e12 else "$%.1fbn" % (x / 1e9)


def main():
    import boto3
    from ops_report import report
    import eu_build as B
    s3 = boto3.client("s3", region_name=REGION)
    lam = boto3.client("lambda", region_name=REGION)
    scheduler = boto3.client("scheduler", region_name=REGION)
    logs = boto3.client("logs", region_name=REGION)
    now = datetime.now(UTC)
    fails = []
    with report(NAME) as r:
        def say(text, limit=1800):
            r.log(clean(text)[:limit])

        def check(ok, text):
            (r.ok if ok else r.fail)(clean(text)[:1700])
            if not ok:
                fails.append(text)
            return ok

        def get(key, default=None):
            try:
                body = s3.get_object(Bucket=LIVE, Key=key)["Body"].read()
            except Exception:                        # noqa: BLE001
                return default
            return json.loads(gzip.decompress(body) if body[:2] == b"\x1f\x8b" else body)

        r.heading("7118 - justhodl-etf-assets: its own runs, and the copy against ETF Global, %s (read-only)" % now.isoformat(timespec="minutes"))
        # ------------------------------------------------------------------------------------------- 1. the function
        r.section("1. The function and its runs")
        cfg = lam.get_function_configuration(FunctionName=FN)
        with urllib.request.urlopen(lam.get_function(FunctionName=FN)["Code"]["Location"], timeout=60) as resp:
            zf = zipfile.ZipFile(io.BytesIO(resp.read()))
        src = ROOT / "aws/lambdas" / FN / "source"
        same = [m for m in MODULES if m in zf.namelist() and zf.read(m).decode("utf-8") == (src / m).read_text(encoding="utf-8")]
        check(len(same) == len(MODULES) and cfg.get("State") == "Active", "the function holds the repo's %d modules, byte for byte (code changed %s, %s MB, %s s)" % (
            len(MODULES), str(cfg.get("LastModified"))[:19], cfg.get("MemorySize"), cfg.get("Timeout")))
        g = scheduler.get_schedule(Name=SCHED, GroupName="default")
        try:
            attempts = lam.get_function_event_invoke_config(FunctionName=FN).get("MaximumRetryAttempts")
        except Exception:                            # noqa: BLE001
            attempts = None
        check(g.get("ScheduleExpression") == CRON and g.get("State") == "ENABLED" and attempts == 0, "%s: %s %s; a failed run is retried %s times by Lambda" % (SCHED, g.get("ScheduleExpression"), g.get("State"), attempts))
        start = int((HAND - timedelta(hours=3)).timestamp() * 1000)
        group = "/aws/lambda/" + FN
        runs, errors = [], []
        for page in logs.get_paginator("filter_log_events").paginate(logGroupName=group, startTime=start, filterPattern='"REPORT RequestId"', PaginationConfig={"MaxItems": 300}):
            for ev in page.get("events") or []:
                m = re.search(r"Duration: ([\d.]+) ms.*Memory Size: (\d+) MB.*Max Memory Used: (\d+) MB", ev["message"])
                runs.append((datetime.fromtimestamp(ev["timestamp"] / 1000, UTC), m and round(float(m.group(1)) / 1000, 1), m and int(m.group(3)), m and int(m.group(2))))
        for pat in ('"Task timed out"', '"Traceback"', '"Runtime.OutOfMemory"', '"Runtime exited"', '"[ERROR]"'):
            for page in logs.get_paginator("filter_log_events").paginate(logGroupName=group, startTime=start, filterPattern=pat, PaginationConfig={"MaxItems": 40}):
                errors += [(datetime.fromtimestamp(ev["timestamp"] / 1000, UTC).strftime("%m-%d %H:%M"), re.sub(r"https?://\S+", "[address]", ev["message"])[:160]) for ev in page.get("events") or []]
        runs.sort()
        say("every run since first light (ended, seconds, memory): %s" % [(t.strftime("%m-%d %H:%M:%S"), d, "%s of %s MB" % (mem, size)) for t, d, mem, size in runs][-24:])
        first_light = [x for x in runs if x[0] <= HAND + timedelta(minutes=5)]
        check(len(first_light) == 1, "ONE run by hand at first light, disclosed: %s" % [(t.strftime("%m-%d %H:%M:%S"), d) for t, d, _, _ in first_light])
        own = [x for x in runs if x[0] > HAND + timedelta(minutes=5)]
        on_time = [x for x in own if 0 <= ((x[0].hour * 60 + x[0].minute) - (AT[0] * 60 + AT[1])) % 1440 <= 16]
        per_day = Counter(t.date().isoformat() for t, _, _, _ in own)
        due = int(((now - timedelta(minutes=16)) - FIRST).total_seconds() // 86400) + 1 if now > FIRST + timedelta(minutes=16) else 0
        if due == 0 and not own:
            say("its first own run is due %s UTC: nothing of its own to judge yet" % FIRST.strftime("%Y-%m-%d %H:%M"))
        else:
            check(len(own) == len(on_time) == due and all(v == 1 for v in per_day.values()), "since first light: %d runs of its own, all at 11:52 UTC, one a day (%d were due): %s" % (len(own), due, dict(per_day)))
            # 2,048 MB since 2026-11-30 21:2x UTC: first light used 760 of 1,024 with one day in the ledger, and the ledger grows to 420 days a fund
            check(all(d is not None and d < 800 and mem is not None and mem < 1850 for _, d, mem, _ in own), "its own runs fit their fifteen minutes and their memory: %s" % [(d, mem) for _, d, mem, _ in own][-10:])
        check(not errors, "no error, timeout or memory failure in its log: %s" % errors[:4])
        gbs = sum((d or 0) * (size or 0) / 1024.0 for _, d, _, size in runs)
        say("all its runs so far: %.0f GB-seconds, about $%.4f of Lambda time; a run a day at the last run's size is about $%.2f a month" % (
            gbs, gbs * 0.0000166667, (runs[-1][1] or 0) * (runs[-1][3] or 0) / 1024.0 * 0.0000166667 * 30.4 if runs else 0.0))

        # --------------------------------------------------------------------------------------------- 2. the ledger
        r.section("2. The ledger")
        man = get("data/warm/etf-assets/manifest.json") or {}
        say("manifest: %s" % json.dumps({k: v for k, v in man.items() if k != "note"})[:1700])
        age = (now - datetime.fromisoformat(str(man.get("generated_at")).replace("Z", "+00:00"))).total_seconds() / 3600.0 if man.get("generated_at") else 999.0
        check(age < 26 and (man.get("answers") or {}).get("status 200", 0) >= 0.9 * max(1, man.get("asked", 0)) and man.get("refused_too_many", 0) < 5,
              "the last run is %.1f h old; FMP answered for %s of %s funds, told 'too many requests' %s times" % (age, (man.get("answers") or {}).get("status 200"), man.get("asked"), man.get("refused_too_many")))
        ledger = (get("data/warm/etf-assets/ledger.json.gz") or {}).get("funds") or {}
        info = (get("data/warm/etf-assets/info.json.gz") or {}).get("funds") or {}
        n_rows = Counter(len(f.get("rows") or []) for f in ledger.values())
        newest = Counter(f["rows"][0][0] for f in ledger.values() if f.get("rows"))
        say("funds by days on file: %s" % dict(sorted(n_rows.items(), reverse=True)[:12]))
        say("the sessions the newest readings are dated on: %s" % dict(sorted(newest.items(), reverse=True)[:6]))
        deep = max(n_rows) if n_rows else 0
        check(sum(1 for f in ledger.values() if f.get("rows")) >= 5500 and len(info) >= 7000, "%d funds have a row, %d are described; the longest ledger is %d days" % (sum(1 for f in ledger.values() if f.get("rows")), len(info), deep))
        coarse = [t for t, d in info.items() if not d.get("fine") and (ledger.get(t) or {}).get("rows") and d.get("seen") == (man.get("generated_at") or "")[:10]]
        say("funds described as rounded today that hold rows from an earlier, finer figure: %d %s" % (len(coarse), coarse[:10]))
        # the universe reads a fund's copy only when the figure is the listed fund's own and not a whole fund's (every share class): eu_build.copy_same
        fmp_led = (get("data/warm/etf-bank/ledger/fmp.json.gz") or {}).get("funds") or {}
        cap_of = {t: (f.get("rows") or [[None, None, None, None]])[0][3] for t, f in fmp_led.items()}
        known = (get("data/warm/etf-universe/_state/state.json.gz") or {}).get("copy_same") or {}
        say("verdicts the universe has kept (what ETF Global said of a fund's copied figure while it was there): %d funds, %d the fund's own, %d not" % (
            len(known), sum(1 for v in known.values() if v and v[0]), sum(1 for v in known.values() if v and not v[0])))

        # ------------------------------------------------------------------------- 3. the copy against ETF Global
        r.section("3. Flows made of the copy against ETF Global's for the same days")
        tbl = get("data/etf-universe/funds.json") or {}
        funds = {row[tbl["columns"].index("t")]: dict(zip(tbl["columns"], row)) for row in tbl.get("rows") or []}
        keys = sorted(o["Key"] for o in s3.list_objects_v2(Bucket=LIVE, Prefix="data/warm/polygon-bank/etf-global-fund-flows-by-date/").get("Contents", []) if o["Key"].endswith(".json.gz"))[-2:]
        eg_rows = {}
        for k in keys:
            rows = get(k) or []
            rows = rows if isinstance(rows, list) else (rows.get("results") or rows.get("rows") or [])
            for x in rows:
                eg_rows.setdefault(str(x.get("composite_ticker") or "").upper(), []).append(x)
        eg = {t: B.series_etfg(rows) for t, rows in eg_rows.items()}
        eg_newest = max((max(s_) for s_ in eg.values() if s_), default=None)
        say("ETF Global's files: %s; %d funds; its newest day %s" % ([k.rsplit("/", 1)[-1] for k in keys], len(eg), eg_newest))
        not_the_etf, how = set(), Counter()
        for t, f in ledger.items():
            if f.get("rows"):
                reads, verdict = B.copy_same(f["rows"][0], eg.get(t) or {}, cap_of.get(t), (known.get(t) or [None])[0])
                how["ETF Global, now" if verdict is not None else "remembered" if t in known else "an older figure or FMP's market value"] += 1
                if not reads:
                    not_the_etf.add(t)
        apart = sorted(((ledger[t]["rows"][0][3], t) for t in not_the_etf), reverse=True)
        say("whose fund a copied figure is, told by: %s" % dict(how))
        say("not the listed fund's own (a whole fund's, every share class) and not read: %d funds, %s; the largest ($m) %s" % (len(apart), bn(sum(a for a, _t in apart)), [(t, round(a / 1e6)) for a, t in apart[:16]]))
        by_iss, told = {}, Counter()
        if deep < 4:
            say("no fund has four days yet: the comparison begins when the ledger is four sessions deep (it is %d)" % deep)
        else:
            for t, f in ledger.items():
                rows = f.get("rows") or []
                if t in not_the_etf:
                    continue
                iss = (funds.get(t) or {}).get("issuer") or (info.get(t) or {}).get("issuer") or "not named"
                sound = B.copy_sound(rows)
                told[sound] += 1
                e = eg.get(t) or {}
                c = B.series_copy(rows)
                days = sorted(e)
                where = {d: i for i, d in enumerate(days)}
                if len(c) < 3 or not e:
                    continue
                best = None
                for lag in (-1, 0, 1):
                    common = [d for d in c if d in where and 0 <= where[d] + lag < len(days)]
                    if len(common) < 3:
                        continue
                    fc, fe = sum(c[d][0] for d in common), sum(e[days[where[d] + lag]][0] for d in common)
                    if best is None or abs(fc - fe) < abs(best[0] - best[1]):
                        best = (fc, fe, len(common), lag)
                if not best:
                    continue
                aum = rows[0][3]
                row = by_iss.setdefault(iss, {"n": 0, "aum": 0.0, "close": 0, "moved": 0, "sign": 0, "fc": 0.0, "fe": 0.0, "unsound": 0, "far": []})
                row["n"] += 1
                row["aum"] += aum
                row["fc"] += best[0]
                row["fe"] += best[1]
                row["unsound"] += sound is False
                ok = abs(best[0] - best[1]) <= 0.005 * aum + B.NAV_STEP / rows[0][1] * aum
                row["close"] += ok
                if max(abs(best[0]), abs(best[1])) >= 0.01 * aum:
                    row["moved"] += 1
                    row["sign"] += (best[0] > 0) == (best[1] > 0)
                if not ok:
                    row["far"].append((abs(best[0] - best[1]), t))
            say("the universe's test of each fund's rows: sound %d, an old figure beside a new NAV %d, too few days to tell %d" % (told[True], told[False], told[None]))
            tot = Counter()
            for name, row in sorted(by_iss.items(), key=lambda kv: -kv[1]["aum"])[:50]:
                say("  %-30s %4d funds %9s: sums within 0.5%% of assets (and the rounding) on %d; of %d that moved 1%%, the direction agrees on %d; net %s against ETF Global's %s; not sound %d; furthest %s" % (
                    str(name)[:30], row["n"], bn(row["aum"]), row["close"], row["moved"], row["sign"], bn(row["fc"]), bn(row["fe"]), row["unsound"], [t for _d, t in sorted(row["far"], reverse=True)[:4]]))
                for k in ("n", "close", "moved", "sign"):
                    tot[k] += row[k]
            if tot["n"]:
                check(tot["close"] >= 0.8 * tot["n"] and (not tot["moved"] or tot["sign"] >= 0.85 * tot["moved"]),
                      "over the days both have, the copy's flows sum to ETF Global's within 0.5%% of assets on %d of %d funds (%.1f%%); the direction agrees on %d of %d funds that moved" % (
                          tot["close"], tot["n"], 100.0 * tot["close"] / tot["n"], tot["sign"], tot["moved"]))

        # ------------------------------------------------------------------- 4. the day ETF Global stops, rehearsed
        r.section("4. The day ETF Global stops, rehearsed (its series withheld)")
        iss_ledgers = {}
        for name in ISSUERS:
            for t, f in ((get("data/warm/etf-bank/ledger/%s.json.gz" % name) or {}).get("funds") or {}).items():
                ct = B.clean_ticker(t)
                if ct and f.get("rows"):
                    iss_ledgers.setdefault(ct, {}).update(B.series_issuer(f["rows"]))
        market_day = max([max(s_) for s_ in iss_ledgers.values() if s_] or [now.strftime("%Y-%m-%d")])
        picked, dollars = Counter(), Counter()
        left = Counter()
        for t, f in funds.items():
            aum = f.get("aum") or 0
            rows = (ledger.get(t) or {}).get("rows") or []
            if t in not_the_etf:
                rows = []
            c = B.series_copy(rows) if B.copy_sound(rows) else {}
            _s, src = B.choose({"2020-01-02": [0.0, 1.0, 1.0]} if t in eg else {}, iss_ledgers.get(t) or {}, market_day, c)
            if src == "issuer" and len(iss_ledgers.get(t) or {}) < 2:
                src = "issuer (days too few for a flow)"
            src = {"etfg": "nothing daily (ETF Global's series as it was left)", None: "nothing daily"}.get(src, src)
            if src.startswith("nothing") and rows:
                src = "nothing daily yet (the copy has %s)" % ("fewer than eight days" if len(rows) < B.SOUND_MIN else "days, not sound or not current")
            picked[src] += 1
            dollars[src] += aum
            if src.startswith("nothing"):
                left[f.get("issuer") or "not named"] += aum
        whole = sum(dollars.values())
        for src, n in picked.most_common():
            say("  %-64s %5d funds %9s (%.1f%%)" % (src, n, bn(dollars[src]), 100.0 * dollars[src] / max(1.0, whole)))
        say("left without a daily series, by issuer: %s" % [(k, bn(v)) for k, v in left.most_common(10)])
        # ------------------------------------------------------------------------- 5. what a fund is, without ETF Global
        r.section("5. FMP's words for what a fund is, against ETF Global's profile of it (a measure)")
        pairs, iss_pairs = Counter(), Counter()
        for t, d in info.items():
            f = funds.get(t)
            if f and f.get("cls") and d.get("asset_class"):
                pairs[(str(f["cls"]), str(d["asset_class"]))] += 1
            if f and f.get("issuer") and d.get("issuer"):
                iss_pairs[(str(f["issuer"]), str(d["issuer"]))] += 1
        by_cls = {}
        for (ours, theirs), n in pairs.items():
            by_cls.setdefault(ours, []).append((n, theirs))
        for ours, lst in sorted(by_cls.items(), key=lambda kv: -sum(n for n, _w in kv[1])):
            say("  %-22s %5d funds; FMP calls them: %s" % (ours, sum(n for n, _w in lst), [(w, n) for n, w in sorted(lst, reverse=True)[:9]]))
        no_prof = [t for t, f in funds.items() if not f.get("cls")]
        say("funds the universe has no class for: %d, %s; of them FMP names a class for %d: %s" % (
            len(no_prof), bn(sum(funds[t].get("aum") or 0 for t in no_prof)), sum(1 for t in no_prof if (info.get(t) or {}).get("asset_class")),
            dict(Counter((info.get(t) or {}).get("asset_class") for t in no_prof).most_common(8))))
        say("issuer names, ETF Global's -> FMP's, the commonest: %s" % [("%s -> %s" % k, n) for k, n in iss_pairs.most_common(30)], 2600)
        r.kv(read_only=True, failed=len(fails), own_runs=len(own), deepest_days=deep, issuer_bn=round(dollars["issuer"] / 1e9), copy_bn=round(dollars["copy"] / 1e9))
        if fails:
            raise SystemExit(1)


if __name__ == "__main__":
    main()
