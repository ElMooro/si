"""ops 7030 - read-only audit before the Global Markets rebuild (Khalid, 2026-11-28: "build an engine that track
different global stock market performances and their bonds also. and identify the catalyst behind the boom or dump
and the major stocks leading the boom or the bust. cover as many countries as possible and also display a global
map visual that shows every stock market performace, bond market, sovereign cds, sovereign ciss . call it global
markets").  Nothing is written to the bucket, no function is invoked, no schedule is touched.  Re-runnable.

  1. the engine of that name as it stands: function, schedule, runs, what it last wrote
  2. what the warehouse holds, bank by bank (every folder under data/warm/)
  3. national stock indexes in the FMP price bank: which, how deep, how fresh
  4. whole-market files: company profiles by country, end-of-day files by date (the leaders of each market)
  5. country funds in the Polygon bank, and what their constituent files look like
  6. currencies against the dollar
  7. government bonds, sovereign CDS, sovereign CISS: the documents the site already publishes
  8. news and dated events that could name a catalyst
"""
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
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
NAME = "ops_7030_global_markets_audit"
REGION, LIVE, ACCOUNT = "us-east-1", "justhodl-dashboard-live", "857687956942"
FN = "justhodl-global-markets"
FMP_PX = "data/warm/fmp/historical-price-eod-full/"
POLY_EOD = "data/warm/polygon-full/eod/"
FUNDS = ("ACWI SPY QQQ IWM EFA VEU EEM VT VXUS EWJ EWG EWU EWQ EWL EWA EWC EWP EWI EWN EWD EDEN ENOR EFNL EWK EWO EIRL EWS EWH EIS ENZL "
         "MCHI FXI ASHR KWEB INDA EPI EWY EWT EWZ EWW EZA TUR EPOL EWM EIDO THD EPHE VNM KSA QAT UAE KWT ECH EPU ARGT COLO GXG GREK EGPT NGE PAK "
         "AFK FM ILF EZU VGK FEZ AAXJ EEMA EWZS FLJP FLGB FLCA FLBR FLMX FLKR FLTW FLIN FLCH FLGR FLFR FLSW FLAU FLHK FLSA EPRF NORW PGAL EUSA EWUS").split()
_MASK = [(re.compile(r"(api_?key=)[^&\s\"']*", re.I), r"\1***"), (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***")]
_IDS = re.compile(r"isin|cusip|sedol|figi|lei$|underlier", re.I)


def clean(text):
    text = str(text)
    for pat, rep in _MASK:
        text = pat.sub(rep, text)
    return text


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name=REGION)
    sched = boto3.client("scheduler", region_name=REGION)
    events = boto3.client("events", region_name=REGION)
    logs = boto3.client("logs", region_name=REGION)
    lam = boto3.client("lambda", region_name=REGION)
    now = datetime.now(timezone.utc)
    with report(NAME) as r:
        def say(text):
            r.log(clean(text)[:1800])

        def raw(key):
            body = s3.get_object(Bucket=LIVE, Key=key)["Body"].read()
            return gzip.decompress(body) if body[:2] == b"\x1f\x8b" else body

        def get(key):
            return json.loads(raw(key))

        def head(key):
            try:
                h = s3.head_object(Bucket=LIVE, Key=key)
                return "%.1f KB, written %s (%.1f days ago)" % (h["ContentLength"] / 1024, h["LastModified"].strftime("%Y-%m-%d %H:%M"), (now - h["LastModified"]).total_seconds() / 86400)
            except Exception as e:                          # noqa: BLE001
                return "not there (%s)" % type(e).__name__

        def folders(prefix):
            out = []
            for page in s3.get_paginator("list_objects_v2").paginate(Bucket=LIVE, Prefix=prefix, Delimiter="/"):
                out += [p["Prefix"][len(prefix):].rstrip("/") for p in page.get("CommonPrefixes") or []]
            return out

        def keys(prefix, limit=200000):
            out = []
            for page in s3.get_paginator("list_objects_v2").paginate(Bucket=LIVE, Prefix=prefix):
                for o in page.get("Contents") or []:
                    out.append((o["Key"], o["Size"], o["LastModified"]))
                if len(out) >= limit:
                    break
            return out

        def shape(obj, depth=0):
            """A few words on what a JSON value is: its keys, never its values beyond a number or a short word."""
            if isinstance(obj, dict):
                ks = list(obj)
                if depth >= 2:
                    return "{%d keys}" % len(ks)
                return "{" + ", ".join("%s: %s" % (k, shape(obj[k], depth + 1)) for k in ks[:26] if not _IDS.search(str(k))) + (", ... %d keys" % len(ks) if len(ks) > 26 else "") + "}"
            if isinstance(obj, list):
                return "[%d x %s]" % (len(obj), shape(obj[0], depth + 1) if obj else "")
            if isinstance(obj, str):
                return "'%s'" % obj[:28]
            return str(obj)[:20]

        def section(n, title, fn):
            r.section("%d. %s" % (n, title))
            try:
                fn()
            except Exception as e:                          # noqa: BLE001
                say("THIS PART FAILED: %s: %s" % (type(e).__name__, str(e)[:300]))

        r.heading("7030 - Global Markets: what stands, what the warehouse holds, %s" % now.isoformat(timespec="minutes"))

        # ------------------------------------------------------------------ 1
        def part1():
            c = lam.get_function_configuration(FunctionName=FN)
            say("function: %s MB, %s s, %s, code changed %s, role %s, env names %s, layers %d" % (
                c.get("MemorySize"), c.get("Timeout"), c.get("Runtime"), str(c.get("LastModified"))[:16], c.get("Role", "").split("/")[-1],
                sorted((c.get("Environment") or {}).get("Variables") or {}), len(c.get("Layers") or [])))
            try:
                say("reserved concurrency: %s" % (lam.get_function_concurrency(FunctionName=FN).get("ReservedConcurrentExecutions")))
            except Exception as e:                          # noqa: BLE001
                say("concurrency: %s" % type(e).__name__)
            arn = "arn:aws:lambda:%s:%s:function:%s" % (REGION, ACCOUNT, FN)
            for name in events.list_rule_names_by_target(TargetArn=arn).get("RuleNames") or []:
                rule = events.describe_rule(Name=name)
                say("rule %s: %s %s" % (name, rule.get("ScheduleExpression"), rule.get("State")))
            for page in sched.get_paginator("list_schedules").paginate():
                for s in page.get("Schedules") or []:
                    if (s.get("Target") or {}).get("Arn", "").startswith(arn):
                        g = sched.get_schedule(Name=s["Name"], GroupName=s.get("GroupName") or "default")
                        say("schedule %s (group %s): %s %s tz %s input %s" % (s["Name"], s.get("GroupName"), g.get("ScheduleExpression"), g.get("State"),
                                                                              g.get("ScheduleExpressionTimezone"), str((g.get("Target") or {}).get("Input"))[:120]))
            start = int((now - timedelta(days=8)).timestamp() * 1000)
            runs = []
            for page in logs.get_paginator("filter_log_events").paginate(logGroupName="/aws/lambda/" + FN, startTime=start, filterPattern='"REPORT RequestId"',
                                                                         PaginationConfig={"MaxItems": 200}):
                for ev in page.get("events") or []:
                    m = re.search(r"Duration: ([\d.]+) ms.*Max Memory Used: (\d+) MB", ev["message"])
                    runs.append((datetime.fromtimestamp(ev["timestamp"] / 1000, timezone.utc).strftime("%m-%d %H:%M"), m and round(float(m.group(1)) / 1000, 1), m and int(m.group(2))))
            say("runs in 8 days: %d | %s" % (len(runs), runs[-12:]))
            doc = get("data/global-markets.json")
            say("its document: %s | version %s, generated %s, %s of %s funds with data, regime %s" % (
                head("data/global-markets.json"), doc.get("version"), str(doc.get("generated_at"))[:19], doc.get("n_with_data"), doc.get("n_etfs"), doc.get("composite_regime")))
            say("top keys: %s" % list(doc))
            say("funds' last dates: %s" % {k: v.get("last_date") for k, v in (doc.get("by_sym") or {}).items()})
        section(1, "The engine of that name as it stands", part1)

        # ------------------------------------------------------------------ 2
        banks = {}

        def part2():
            names = folders("data/warm/")
            say("%d folders under data/warm/: %s" % (len(names), ", ".join(names)))
            for b in ("fmp", "fmp-bank", "polygon-bank", "provider-bank", "official-yields", "gdelt", "gdelt-full", "tv-bars", "polygon-full"):
                if b in names:
                    banks[b] = folders("data/warm/%s/" % b)
                    say("%s/: %d folders: %s" % (b, len(banks[b]), ", ".join(banks[b])[:1500]))
            for sub in [x for x in banks.get("provider-bank", [])]:
                say("provider-bank/%s/: %s" % (sub, ", ".join(folders("data/warm/provider-bank/%s/" % sub))[:900]))
        section(2, "The warehouse, bank by bank", part2)

        # ------------------------------------------------------------------ 3
        def last_of(key):
            try:
                doc = get(key)
            except Exception as e:                          # noqa: BLE001
                return None, None, 0, type(e).__name__
            rows = doc if isinstance(doc, list) else (doc.get("rows") or doc.get("historical") or doc.get("data") or doc.get("results") or doc.get("bars") or [])
            days = sorted(str((x.get("date") or x.get("d") or x.get("t") or ""))[:10] for x in rows if isinstance(x, dict))
            if not days and rows and isinstance(rows[0], list):
                days = sorted(str(x[0])[:10] for x in rows)
            extra = "" if isinstance(doc, list) else ",".join(k for k in doc if k not in ("rows", "historical", "data", "results", "bars"))[:60]
            return (days[0] if days else None), (days[-1] if days else None), len(days), extra

        def part3():
            px = keys(FMP_PX)
            names = [k[len(FMP_PX):-len(".json.gz")] for k, _, _ in px if k.endswith(".json.gz")]
            say("FMP price bank: %d symbols, %.2f GB" % (len(names), sum(s for _, s, _ in px) / 1e9))
            suffix = Counter()
            for n in names:
                suffix["^index" if n.startswith("^") else ("." + n.rsplit(".", 1)[1] if "." in n else ("6-letter (currency?)" if re.fullmatch(r"[A-Z]{6}", n) else ("USD-suffixed" if n.endswith("USD") else "plain")))] += 1
            say("by kind of symbol: %s" % suffix.most_common(70))
            idx = sorted(n for n in names if n.startswith("^"))
            say("%d index symbols" % len(idx))
            with ThreadPoolExecutor(max_workers=16) as pool:
                got = list(pool.map(lambda n: (n, last_of(FMP_PX + n + ".json.gz")), idx))
            fresh = Counter(g[1][1] for g in got)
            say("their newest close, by day: %s" % sorted(fresh.items(), key=lambda kv: str(kv[0]), reverse=True)[:8])
            line = []
            for n, (first, last, cnt, _) in got:
                line.append("%s %s>%s n%d" % (n, str(first)[2:], str(last)[5:], cnt))
            for i in range(0, len(line), 12):
                say(" | ".join(line[i:i + 12]))
            for ds in [d for d in banks.get("fmp", []) if re.search(r"index|indexes|exchange|market-hours|holiday|country|sector-perf|industry-perf", d)]:
                ks = keys("data/warm/fmp/%s/" % ds, 4000)
                say("fmp/%s: %d files, newest %s" % (ds, len(ks), max(ks, key=lambda x: x[2])[0][len("data/warm/fmp/"):] if ks else None))
            for ds in ("index-list", "indexes-list", "available-indexes", "stock-list", "exchange-list", "available-exchanges", "available-countries"):
                if ds in banks.get("fmp", []):
                    ks = sorted(keys("data/warm/fmp/%s/" % ds, 50), key=lambda x: x[2])
                    doc = get(ks[-1][0])
                    rows = doc if isinstance(doc, list) else (doc.get("rows") or doc.get("data") or [])
                    say("fmp/%s newest %s: %s" % (ds, ks[-1][0].rsplit("/", 1)[1], shape(doc)[:400]))
                    if ds in ("index-list", "indexes-list", "available-indexes") and rows:
                        txt = ["%s=%s/%s/%s" % (x.get("symbol"), str(x.get("name"))[:34], x.get("exchange"), x.get("currency")) for x in rows if isinstance(x, dict)]
                        for i in range(0, len(txt), 14):
                            say("; ".join(txt[i:i + 14]))
                    elif rows and isinstance(rows[0], (str, dict)):
                        say("   %s" % str(rows[:60])[:1500])
        section(3, "National stock indexes in the FMP price bank", part3)

        # ------------------------------------------------------------------ 4
        def read_table(key):
            data = raw(key)
            if key.endswith((".csv.gz", ".csv")) or data[:1] not in (b"[", b"{"):
                rd = csv.reader(io.StringIO(data.decode("utf-8-sig", "replace")))
                header = next(rd)
                return header, [dict(zip(header, row)) for row in rd]
            doc = json.loads(data)
            rows = doc if isinstance(doc, list) else (doc.get("rows") or doc.get("data") or [])
            return (list(rows[0]) if rows else []), rows

        def part4():
            names = banks.get("fmp-bank") or folders("data/warm/fmp-bank/")
            for b in names:
                ks = keys("data/warm/fmp-bank/%s/" % b, 12000)
                if not ks:
                    continue
                newest = max(ks, key=lambda x: x[2])
                say("fmp-bank/%s: %d files, %.2f GB, first %s, newest %s (%s)" % (b, len(ks), sum(s for _, s, _ in ks) / 1e9, min(k for k, _, _ in ks).rsplit("/", 1)[1][:40],
                                                                             newest[0][len("data/warm/fmp-bank/") + len(b) + 1:][:60], newest[2].strftime("%m-%d %H:%M")))
            prof = [b for b in names if "profile" in b]
            for b in prof[:1]:
                ks = sorted(keys("data/warm/fmp-bank/%s/" % b, 400), key=lambda x: x[0])
                day = sorted(set(re.findall(r"\d{4}-\d{2}-\d{2}", " ".join(k for k, _, _ in ks))))
                say("profile files: %s ... dates seen %s" % ([k.rsplit("/", 1)[1] for k, _, _ in ks[-6:]], day[-3:]))
                latest = [k for k, _, _ in ks if (day and day[-1] in k)] or [k for k, _, _ in ks][-12:]
                header, rows = [], []
                for k in latest[:12]:
                    h, rws = read_table(k)
                    header, rows = h, rows + rws
                say("profile columns: %s" % [h for h in header if not _IDS.search(h)])
                say("profiles: %d rows" % len(rows))

                def num(x):
                    try:
                        return float(x)
                    except (TypeError, ValueError):
                        return 0.0
                capk = next((h for h in header if h.lower() in ("marketcap", "mktcap", "market_cap")), None)
                live = [x for x in rows if str(x.get("isActivelyTrading", "true")).lower() != "false" and str(x.get("isEtf", "false")).lower() != "true" and str(x.get("isFund", "false")).lower() != "true"]
                by_country = Counter(x.get("country") or "?" for x in live)
                say("trading companies by country (%d countries): %s" % (len(by_country), by_country.most_common(110)))
                by_exch = Counter((x.get("exchange") or "?") for x in live)
                say("by exchange (%d): %s" % (len(by_exch), by_exch.most_common(90)))
                say("currencies: %s" % Counter(x.get("currency") or "?" for x in live).most_common(60))
                big = sorted(live, key=lambda x: -num(x.get(capk)))[:12] if capk else []
                say("largest by %s as filed: %s" % (capk, [(x.get("symbol"), x.get("country"), x.get("currency"), x.get("exchange"), "%.0f" % num(x.get(capk))) for x in big]))
                for cc, ex in (("JP", None), ("DE", None), ("KR", None), ("IN", None), ("BR", None), ("GB", None)):
                    top = sorted([x for x in live if x.get("country") == cc], key=lambda x: -num(x.get(capk)))[:8]
                    say("   %s top: %s" % (cc, [(x.get("symbol"), str(x.get("companyName"))[:18], x.get("exchange"), x.get("currency"), x.get("sector"), "%.3g" % num(x.get(capk)), x.get("isAdr")) for x in top]))
            eod = [b for b in names if "eod" in b]
            for b in eod[:2]:
                ks = sorted(keys("data/warm/fmp-bank/%s/" % b, 12000), key=lambda x: x[0])
                days = sorted(set(m for k, _, _ in ks for m in re.findall(r"\d{4}-\d{2}-\d{2}", k)))
                say("%s: %d files, days %s .. %s (%d days); the last 30: %s" % (b, len(ks), days[:1], days[-1:], len(days), [d[5:] for d in days[-30:]]))
                want = now.date()
                held = set(days)
                miss = [str(want - timedelta(days=i)) for i in range(1, 400) if (want - timedelta(days=i)).weekday() < 5 and str(want - timedelta(days=i)) not in held]
                say("weekdays of the last 400 days with no file: %d (%s ...)" % (len(miss), miss[:12]))
                newest = [k for k, _, _ in ks if days and days[-1] in k]
                header, rows = read_table(newest[0])
                say("newest file %s: columns %s, %d rows, sample %s" % (newest[0].rsplit("/", 1)[1], header, len(rows), [tuple(x.values())[:8] for x in rows[:2]]))
                suf = Counter(("." + str(x.get("symbol")).rsplit(".", 1)[1]) if "." in str(x.get("symbol")) else "plain" for x in rows)
                say("symbols by exchange suffix: %s" % suf.most_common(80))
        section(4, "Whole-market files: profiles by country, end-of-day files by date", part4)

        # ------------------------------------------------------------------ 5
        def part5():
            with ThreadPoolExecutor(max_workers=16) as pool:
                got = list(pool.map(lambda t: (t, last_of(POLY_EOD + t + ".json.gz")), FUNDS))
            say("country and region funds in the Polygon end-of-day bank: " + " | ".join("%s %s>%s n%d" % (t, str(a)[2:7], str(b)[5:], n) if n else "%s NOT HELD" % t for t, (a, b, n, _) in got))
            say("one fund's document: %s" % shape(get(POLY_EOD + "EWJ.json.gz"))[:500])
            say("today's forming bar file: %s" % head("data/warm/polygon-full/today.json.gz"))
            for ds in [d for d in banks.get("polygon-bank", []) if "etf" in d or "constituent" in d or "holding" in d]:
                ks = keys("data/warm/polygon-bank/%s/" % ds, 9000)
                ewj = [k for k in ks if re.search(r"(^|/)EWJ[./_]", k[0])]
                say("polygon-bank/%s: %d files; EWJ: %s" % (ds, len(ks), [(k[0].rsplit("/", 1)[1], "%.0f KB" % (k[1] / 1024), k[2].strftime("%m-%d")) for k in ewj[:3]]))
                if ewj and ("constituent" in ds or "holding" in ds):
                    doc = get(ewj[0][0])
                    rows = doc if isinstance(doc, list) else (doc.get("rows") or doc.get("results") or doc.get("data") or [])
                    say("   EWJ constituents: %s" % shape(doc)[:300])
                    if rows and isinstance(rows[0], dict):
                        cols = [c for c in rows[0] if not _IDS.search(c)]
                        say("   columns (identifier columns not named): %s" % cols)
                        dk = next((c for c in ("effective_date", "processed_date", "as_of_date", "date") if c in rows[0]), None)
                        newest = max(str(x.get(dk)) for x in rows) if dk else None
                        cur = [x for x in rows if not dk or str(x.get(dk)) == newest]
                        say("   %d rows in all, %d on the newest day %s" % (len(rows), len(cur), newest))
                        wk = next((c for c in cols if "weight" in c.lower()), None)
                        cur.sort(key=lambda x: -(float(x.get(wk) or 0) if wk else 0))
                        say("   largest ten: %s" % [{c: x.get(c) for c in cols if c in (wk, "constituent_ticker", "constituent_name", "ticker", "name", "country_of_exchange", "exchange", "currency_traded",
                                                                                         "security_type", "asset_class", "us_code", "shares_held", "market_value")} for x in cur[:10]])
            for doc_key in ("data/etf-holdings-research.json", "data/etf-desk-research.json", "data/global-flow-map.json"):
                say("%s: %s" % (doc_key, head(doc_key)))
        section(5, "Country funds and their constituents", part5)

        # ------------------------------------------------------------------ 6
        def part6():
            px = keys(FMP_PX)
            names = [k[len(FMP_PX):-len(".json.gz")] for k, _, _ in px]
            fx = sorted(n for n in names if re.fullmatch(r"[A-Z]{6}", n) and ("USD" in n))
            say("%d six-letter symbols with USD in them: %s" % (len(fx), " ".join(fx)))
            for n in ("USDJPY", "EURUSD", "USDBRL", "USDKRW", "USDINR", "USDTRY", "USDZAR", "USDCNY", "USDCNH", "USDARS", "USDEGP", "USDNGN"):
                if n in names:
                    say("   %s %s" % (n, last_of(FMP_PX + n + ".json.gz")[:3]))
        section(6, "Currencies against the dollar", part6)

        # ------------------------------------------------------------------ 7
        def part7():
            for k in ("data/global-sovereign.json", "data/global-sovereign-history.json", "data/ciss-sovereign-world.json", "data/ciss-sovereign.json", "data/cds-desk.json",
                      "data/cds-desk-history.json", "data/bond-warroom.json", "data/warm/official-yields/_state.json", "data/sovereign-stress.json", "data/sovereign-fiscal.json"):
                say("%s: %s" % (k, head(k)))
            gs = get("data/global-sovereign.json")
            say("global-sovereign: %s" % shape(gs)[:900])
            rows = next((v for v in gs.values() if isinstance(v, list) and v and isinstance(v[0], dict) and ("country" in v[0] or "name" in v[0])), None) or []
            if not rows:
                for v in gs.values():
                    if isinstance(v, dict) and v and all(isinstance(x, dict) for x in v.values()):
                        rows = [dict(x, _k=k) for k, x in v.items()]
                        break
            if rows:
                say("   one row: %s" % {k: (v if not isinstance(v, (dict, list)) else shape(v)) for k, v in rows[0].items()})
                say("   %d rows: %s" % (len(rows), [(x.get("country") or x.get("name") or x.get("_k"), x.get("iso2") or x.get("code") or x.get("iso"), x.get("yield_10y") if "yield_10y" in x else x.get("y10"),
                                                 x.get("cds_5y") if "cds_5y" in x else x.get("cds"), x.get("rating") or x.get("sp_rating")) for x in rows]))
            w = get("data/ciss-sovereign-world.json")
            say("ciss-sovereign-world: %s" % shape(w)[:700])
            for name, st in (w.get("sets") or {}).items():
                ids = st.get("ids") if isinstance(st, dict) else st
                say("   set %s: %d series: %s" % (name, len(ids or []), " ".join(ids or [])[:700]))
            ser = w.get("series") or {}
            for sid in list(ser)[:2] + [x for x in ("WY_UNITED_STATES", "WC_BRAZIL", "RY_JAPAN", "RC_ITALY") if x in ser]:
                s = ser[sid]
                pts = s.get("points") or s.get("obs") or s.get("v") or s
                say("   %s: %s | n %s" % (sid, shape(s)[:260], len(pts) if hasattr(pts, "__len__") else "?"))
            cs = get("data/ciss-sovereign.json")
            say("ciss-sovereign: %s" % shape(cs)[:500])
            say("   countries: %s" % [(c.get("code") or c.get("cc"), c.get("name"), sorted((c.get("ids") or {}).keys())) for c in (cs.get("countries") or [])][:40])
            say("   world_ciss %s; one measure: %s" % (cs.get("world_ciss"), shape((cs.get("measures") or {}).get("SOV_FR") or next(iter((cs.get("measures") or {}).values()), {}))[:600]))
            cd = get("data/cds-desk.json")
            say("cds-desk: %s" % shape(cd)[:500])
            sov = (cd.get("groups") or {}).get("sovereign")
            say("   groups.sovereign: %s" % shape(sov)[:700])
            srows = sov if isinstance(sov, list) else (sov.get("rows") or sov.get("names") or []) if isinstance(sov, dict) else []
            if srows:
                say("   %d sovereign names: %s" % (len(srows), [(x.get("name") or x.get("key"), x.get("spread_bp") if "spread_bp" in x else x.get("spread"), x.get("last_date") or x.get("date"), x.get("n") or x.get("prints")) for x in srows if isinstance(x, dict)][:70]))
            oy = get("data/warm/official-yields/_state.json")
            cat = oy.get("catalog") or {}
            say("official-yields bank: %d series: %s" % (len(cat), [(k, (v.get("last") or v.get("last_date") or v.get("end")) if isinstance(v, dict) else v) for k, v in list(cat.items())][:60]))
            bw = get("data/bond-warroom.json")
            say("bond-warroom: %s" % shape(bw)[:500])
        section(7, "Government bonds, sovereign CDS, sovereign CISS", part7)

        # ------------------------------------------------------------------ 8
        def part8():
            for k in ("data/news-wire.json", "data/econ-calendar.json", "data/gdelt-news.json", "data/news-velocity.json", "data/tiingo-news.json", "data/finviz-news.json", "data/news-sentiment.json",
                      "data/catalyst-calendar.json", "data/fed-speak.json", "data/central-bank-calendar.json", "data/geo-risk.json", "data/world-uncertainty-index.json", "data/fragile-states-index.json"):
                h = head(k)
                if h.startswith("not there"):
                    say("%s: %s" % (k, h))
                    continue
                try:
                    say("%s: %s | %s" % (k, h, shape(get(k))[:520]))
                except Exception as e:                      # noqa: BLE001
                    say("%s: %s | unreadable %s" % (k, h, type(e).__name__))
            ec = get("data/econ-calendar.json")
            evs = next((v for v in ec.values() if isinstance(v, list) and v and isinstance(v[0], dict)), [])
            say("econ-calendar: %d events in the first list; one: %s" % (len(evs), {k: v for k, v in list(evs[0].items())[:16]} if evs else None))
            say("   by country: %s" % Counter(str(x.get("country") or x.get("currency") or "?") for x in evs).most_common(50))
            for ds in [d for d in banks.get("fmp", []) if re.search(r"news|press|article|calendar|economic|rating|upgrade|grades-latest|treasury|risk-premium|sector|market-cap|commodit", d)]:
                ks = keys("data/warm/fmp/%s/" % ds, 3000)
                if not ks:
                    continue
                newest = max(ks, key=lambda x: x[2])
                line = "fmp/%s: %d files, newest %s (%s)" % (ds, len(ks), newest[0][len("data/warm/fmp/") + len(ds) + 1:][:50], newest[2].strftime("%m-%d %H:%M"))
                if re.search(r"news|press|article|economic", ds):
                    try:
                        doc = get(newest[0])
                        rows = doc if isinstance(doc, list) else (doc.get("rows") or doc.get("data") or [])
                        line += " | %d rows | one: %s" % (len(rows), {k: str(v)[:60] for k, v in list(rows[0].items())[:10]} if rows and isinstance(rows[0], dict) else shape(doc)[:200])
                    except Exception as e:                  # noqa: BLE001
                        line += " | unreadable %s" % type(e).__name__
                say(line)
            for prov in banks.get("provider-bank", []):
                for ds in folders("data/warm/provider-bank/%s/" % prov):
                    if not re.search(r"news|headline|calendar|market|bond|index|rating|country|indicator|everything|top", ds):
                        continue
                    ks = keys("data/warm/provider-bank/%s/%s/" % (prov, ds), 2000)
                    if not ks:
                        continue
                    newest = max(ks, key=lambda x: x[2])
                    line = "provider-bank/%s/%s: %d files, newest %s (%s)" % (prov, ds, len(ks), newest[0].rsplit("/", 2)[-2][:20] + "/" + newest[0].rsplit("/", 1)[1][:40], newest[2].strftime("%m-%d %H:%M"))
                    try:
                        doc = get(newest[0])
                        rows = doc if isinstance(doc, list) else (doc.get("rows") or doc.get("articles") or doc.get("data") or [])
                        line += " | %s rows | one: %s" % (len(rows) if hasattr(rows, "__len__") else "?", {k: str(v)[:50] for k, v in list(rows[0].items())[:12]} if rows and isinstance(rows[0], dict) else shape(doc)[:260])
                    except Exception as e:                  # noqa: BLE001
                        line += " | unreadable %s" % type(e).__name__
                    say(line)
            for g in ("gdelt", "gdelt-full"):
                if g in banks:
                    for sub in banks[g][:6]:
                        ks = keys("data/warm/%s/%s/" % (g, sub), 3000)
                        say("%s/%s: %d+ files, newest %s" % (g, sub, len(ks), max(ks, key=lambda x: x[2])[0].rsplit("/", 1)[1] if ks else None))
        section(8, "News and dated events", part8)

        r.ok("audit read; nothing written, nothing invoked")


if __name__ == "__main__":
    main()
