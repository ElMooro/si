#!/usr/bin/env python3
"""ops 7134 - before the fleet lane (the warehouse-first shim's fall-back off Massive): what the warehouse can answer.
READ-ONLY: reads the bucket and the engines' logs, asks Massive one light request a symbol for about forty symbols to
measure against; no function is invoked, nothing is written.

  A. the engines that already read Cboe's site from AWS: are they answered
  B. the shim as it runs today: hits and misses the importers printed in the last 48 hours
  C. one stock's daily bars: the FMP price bank against the Massive bank, forty names
  D. coins, currencies and indexes: the FMP price bank against Massive's own daily bars
  E. what else the warehouse already holds of Massive's (the Polygon bank's datasets)
"""
from datetime import datetime, timedelta, timezone
from pathlib import Path
import gzip
import json
import re
import statistics
import sys
import time
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "scripts"))
NAME = "ops_7134_fleet_lane_audit"
LIVE = "justhodl-dashboard-live"
_MASK = [(re.compile(r"(api_?key=|apikey=|token=|Bearer\s+)[^&\s\"']*", re.I), r"\1***"), (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***")]
STOCKS = ("AAPL MSFT NVDA TSLA AMZN GOOGL META AVGO JPM XOM SPY QQQ IWM TLT HYG GLD IBIT SMCI PLTR COIN GME RDDT ARM CAVA BRK.B BF.B "
          "F T KO NKE CMG WMT SOFI RIVN MARA UPST ET DDS CFR ASTS").split()
COINS = "BTCUSD ETHUSD SOLUSD XRPUSD DOGEUSD AVAXUSD LINKUSD ADAUSD PEPEUSD".split()
PAIRS = ("EURUSD AUDJPY USDMXN USDJPY GBPUSD USDBRL USDZAR USDCNH AUDUSD USDCHF USDCLP USDINR USDCAD NZDUSD USDNOK EURJPY NZDJPY USDKRW "
         "USDTRY XAUUSD XAGUSD").split()
INDEXES = {"SPX": "^GSPC", "NDX": "^NDX", "VIX": "^VIX", "DJI": "^DJI", "RUT": "^RUT", "COMP": "^IXIC", "TNX": "^TNX", "DXY": "DX-Y.NYB"}
FMP_ROOT = "data/warm/fmp/historical-price-eod-full/"
EOD_ROOT = "data/warm/polygon-full/eod/"


def clean(text):
    text = str(text)
    for pat, rep in _MASK:
        text = pat.sub(rep, text)
    return text


def safe(name):
    return "".join(ch if (ch.isalnum() or ch in "._-^") else "_" for ch in str(name))


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    logs = boto3.client("logs", region_name="us-east-1")
    ssm = boto3.client("ssm", region_name="us-east-1")
    fails = []
    with report(NAME) as r:
        def say(text, limit=1900):
            r.log(clean(text)[:limit])

        def doc_of(key):
            try:
                raw = s3.get_object(Bucket=LIVE, Key=key)["Body"].read()
            except Exception:                                # noqa: BLE001
                return None
            try:
                return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
            except Exception:                                # noqa: BLE001
                return None

        def fmp_rows(symbol):
            doc = doc_of(FMP_ROOT + safe(symbol) + ".json.gz")
            rows = doc if isinstance(doc, list) else (doc or {}).get("rows") or (doc or {}).get("historical") or (doc or {}).get("data") or []
            return {x["date"][:10]: x for x in rows if isinstance(x, dict) and x.get("date") and isinstance(x.get("close"), (int, float))}, doc

        now = datetime.now(timezone.utc)
        r.heading("7134 - before the fleet lane: what the warehouse can answer in Massive's place (read-only), %s" % now.isoformat(timespec="minutes"))

        r.section("A. the engines that read Cboe's site from AWS")
        since = int((now - timedelta(days=3)).timestamp() * 1000)
        for fn in ("justhodl-cboe-options-chain", "justhodl-vix-curve", "justhodl-gap-metrics", "justhodl-tape-truth"):
            out = {}
            for label, pat in (("runs", "REPORT"), ("403", '"403"'), ("cboe lines", '"cboe"')):
                try:
                    ev = logs.filter_log_events(logGroupName="/aws/lambda/" + fn, filterPattern=pat, startTime=since, limit=50).get("events", [])
                    out[label] = len(ev)
                    if label != "runs" and ev:
                        out[label + " e.g."] = ev[-1]["message"].strip()[:150]
                except Exception as e:                       # noqa: BLE001
                    out[label] = type(e).__name__
            say("%s, last 3 days: %s" % (fn, json.dumps(out)))
        for key in ("data/cboe-options-chain.json", "data/vix-curve.json"):
            try:
                head = s3.head_object(Bucket=LIVE, Key=key)
                d = doc_of(key) or {}
                size = {k: (len(v) if isinstance(v, (list, dict)) else v) for k, v in list(d.items())[:14] if not isinstance(v, str) or len(v) < 60}
                say("%s: written %s, %d KB; top level %s" % (key, head["LastModified"].isoformat(timespec="minutes"), head["ContentLength"] // 1000, json.dumps(size)[:600]))
            except Exception as e:                           # noqa: BLE001
                say("%s: %s" % (key, type(e).__name__))

        r.section("B. the shim as it runs today (what its importers printed in 48 hours)")
        from shared_dependents import dependents
        deps = dependents(ROOT, ["aws/shared/polygon_bankfirst.py"])
        since = int((now - timedelta(hours=48)).timestamp() * 1000)
        tot = {}
        per = []
        rx = re.compile(r"hits=(\d+) stale=(\d+) gap=(\d+) misses=(\d+) unshaped=(\d+) passthrough=(\d+) bypassed=(\d+) errors=(\d+)")
        printed = 0
        for fn in deps:
            try:
                ev = logs.filter_log_events(logGroupName="/aws/lambda/" + fn, filterPattern='"polygon-bankfirst" "hits="', startTime=since, limit=60).get("events", [])
            except Exception:                                # noqa: BLE001
                continue
            got = [rx.search(e["message"]) for e in ev]
            got = [m for m in got if m]
            if not got:
                continue
            printed += 1
            s = [sum(int(m.group(i)) for m in got) for i in range(1, 9)]
            for k, v in zip(("hits", "stale", "gap", "misses", "unshaped", "passthrough", "bypassed", "errors"), s):
                tot[k] = tot.get(k, 0) + v
            per.append((s[1] + s[2] + s[3] + s[4] + s[6], fn, s, len(got)))
        say("%d importers; %d printed their count: %s" % (len(deps), printed, json.dumps(tot)))
        asked = sum(tot.get(k, 0) for k in ("hits", "stale", "gap", "misses", "unshaped", "bypassed"))
        if asked:
            say("of %d daily-bar requests the bank answered %d (%.1f%%); %d went on to Massive (stale %d, not in the bank %d, a shape it does not reproduce %d, a gap %d, stepped aside %d)"
                % (asked, tot.get("hits", 0), 100.0 * tot.get("hits", 0) / asked, asked - tot.get("hits", 0), tot.get("stale", 0), tot.get("misses", 0), tot.get("unshaped", 0), tot.get("gap", 0), tot.get("bypassed", 0)))
            say("other Massive requests passed straight through (not daily bars): %d" % tot.get("passthrough", 0))
        for n, fn, s, runs in sorted(per, reverse=True)[:14]:
            say("   %s: %d went on to Massive in %d runs (hits %d, stale %d, gap %d, misses %d, unshaped %d, passthrough %d)" % (fn, n, runs, s[0], s[1], s[2], s[3], s[4], s[5]))

        r.section("C. one stock's daily bars: the FMP price bank against the Massive bank")
        d0, _raw = fmp_rows("AAPL")
        if d0:
            last = d0[max(d0)]
            say("a row of the FMP price bank carries: %s; the document is a %s" % (sorted(last), type(_raw).__name__ if not isinstance(_raw, dict) else "dict with " + str(sorted(k for k in _raw if k not in ("rows", "historical", "data")))[:200]))
        table, lacking = [], []
        for t in STOCKS:
            bank = doc_of(EOD_ROOT + safe(t.upper())[:80] + ".json.gz") or {}
            brow = {datetime.fromtimestamp(x[0] / 1000.0, tz=timezone.utc).date().isoformat(): x for x in bank.get("rows") or [] if isinstance(x, list) and len(x) >= 6 and x[0]}
            frow, _d = fmp_rows(t.replace(".", "-"))
            if not frow:
                lacking.append(t)
                continue
            if not brow:
                say("%s: not in the Massive bank; FMP bank %s to %s (%d rows)" % (t, min(frow), max(frow), len(frow)))
                continue
            days = sorted(set(brow) & set(frow))[-500:]
            if not days:
                lacking.append(t + " (no day in common)")
                continue
            c = sum(1 for d in days if brow[d][4] and abs(frow[d]["close"] / brow[d][4] - 1) <= 0.001)
            ohl = sum(1 for d in days if all(isinstance(frow[d].get(k), (int, float)) and brow[d][i] and abs(frow[d][k] / brow[d][i] - 1) <= 0.002 for k, i in (("open", 1), ("high", 2), ("low", 3))))
            vr = [frow[d]["volume"] / brow[d][5] for d in days if isinstance(frow[d].get("volume"), (int, float)) and brow[d][5]]
            only_bank = len([d for d in brow if d not in frow and d >= days[0]])
            table.append((t, len(days), 100.0 * c / len(days), 100.0 * ohl / len(days), statistics.median(vr) if vr else float("nan"), max(brow), max(frow), min(frow), only_bank))
        for row in table:
            say("%-6s %3d days: close within 0.1%% on %5.1f%%, open/high/low within 0.2%% on %5.1f%%, volume ratio %.3f; newest Massive bank %s, FMP bank %s (FMP back to %s); %d days only Massive has" % row)
        if table:
            say("ALL %d names: close within 0.1%% on a median %.1f%% of days (worst %.1f%%); open/high/low median %.1f%%" % (
                len(table), statistics.median(x[2] for x in table), min(x[2] for x in table), statistics.median(x[3] for x in table)))
            newest = {}
            for x in table:
                newest[x[6]] = newest.get(x[6], 0) + 1
            say("the FMP price bank's newest day, by name count: %s" % json.dumps(newest))
        say("not in the FMP price bank: %s" % lacking)

        r.section("D. coins, currencies and indexes: the FMP price bank against Massive's own daily bars")
        key = ssm.get_parameter(Name="/justhodl/massive-api-key", WithDecryption=True)["Parameter"]["Value"]
        a, b = (now - timedelta(days=45)).date().isoformat(), now.date().isoformat()

        def massive(ticker):
            url = "https://api.polygon.io/v2/aggs/ticker/%s/range/1/day/%s/%s?adjusted=true&sort=asc&limit=5000" % (ticker, a, b)
            req = urllib.request.Request(url, headers={"Authorization": "Bearer " + key, "User-Agent": "JustHodl-ops/1.0"})
            try:
                with urllib.request.urlopen(req, timeout=20) as resp:
                    d = json.loads(resp.read())
            except urllib.error.HTTPError as e:
                return None, "HTTP %s" % e.code
            except Exception as e:                           # noqa: BLE001
                return None, type(e).__name__
            return {datetime.fromtimestamp(x["t"] / 1000.0, tz=timezone.utc).date().isoformat(): x for x in d.get("results") or []}, d.get("status")

        def versus(label, ticker, symbol):
            m, status = massive(ticker)
            f, _d = fmp_rows(symbol)
            if not f:
                say("%-12s FMP price bank has no %s; Massive %s" % (label, symbol, "%d days" % len(m) if m else status))
                return None
            if not m:
                say("%-12s Massive %s; FMP price bank %s: %d rows, newest %s" % (label, status, symbol, len(f), max(f)))
                return None
            best = None
            for shift in (0, 1, -1):
                pairs = []
                for d, x in m.items():
                    fd = (datetime.strptime(d, "%Y-%m-%d") + timedelta(days=shift)).date().isoformat()
                    if fd in f and x.get("c"):
                        pairs.append(abs(f[fd]["close"] / x["c"] - 1))
                if pairs:
                    score = (sum(1 for p in pairs if p <= 0.005) / len(pairs), -shift * shift)
                    if best is None or score > best[0]:
                        best = (score, shift, len(pairs), statistics.median(pairs))
            if not best:
                say("%-12s no day in common (Massive %s..%s, FMP newest %s)" % (label, min(m), max(m), max(f)))
                return None
            say("%-12s %2d days in common: close within 0.5%% on %5.1f%% (median apart %.3f%%)%s; newest Massive %s, FMP bank %s, FMP back to %s"
                % (label, best[2], 100.0 * best[0][0], 100.0 * best[3], "" if best[1] == 0 else " with FMP's day read %+d" % best[1], max(m), max(f), min(f)))
            time.sleep(0.15)
            return best[0][0]
        got = {"coins": [versus("X:" + c, "X:" + c, c) for c in COINS], "pairs": [versus("C:" + p, "C:" + p, p) for p in PAIRS],
               "indexes": [versus("I:" + k, "I:" + k, v) for k, v in INDEXES.items()]}
        for k, v in got.items():
            ok = [x for x in v if x is not None]
            say("%s: %d of %d measured; close within 0.5%% on a median %.1f%% of days" % (k, len(ok), len(v), 100.0 * statistics.median(ok) if ok else float("nan")))

        r.section("E. what else the warehouse already holds of Massive's")
        try:
            listing = s3.list_objects_v2(Bucket=LIVE, Prefix="data/warm/polygon-bank/", Delimiter="/")
            names = [p["Prefix"].split("/")[-2] for p in listing.get("CommonPrefixes", [])]
            say("the Polygon bank's datasets (%d): %s" % (len(names), names))
            man = doc_of("data/warm/polygon-bank/manifest.json") or doc_of("data/warm/polygon-bank/_manifest.json") or {}
            say("its manifest's top level: %s" % sorted(man)[:20])
        except Exception as e:                               # noqa: BLE001
            say("listing: %s" % type(e).__name__)
        for key2 in ("data/warm/polygon-full/today-manifest.json", "data/warm/us-eod/manifest.json", "data/warm/polygon-full/eod/manifest.json"):
            d = doc_of(key2) or {}
            say("%s: %s" % (key2, json.dumps({k: d[k] for k in list(d)[:40] if isinstance(d[k], (str, int, float)) and len(str(d[k])) < 90})[:500]))
        r.kv(failed_checks=len(fails), importers=len(deps))
        r.ok("the audit is read")


if __name__ == "__main__":
    main()
