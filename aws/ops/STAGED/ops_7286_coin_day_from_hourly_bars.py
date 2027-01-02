#!/usr/bin/env python3
"""ops 7286 - READ ONLY, re-runnable: can yesterday's coin day be built from FMP's HOURLY bars?

FMP finishes a coin's daily row about a day after the day ends (ops 7281), so from daily rows the warehouse is a day
behind what Massive gave. FMP's hourly bars are complete within the hour. This op builds each finished day of the last
week from its 24 hourly bars, for 40 coins, and puts it beside:
  - FMP's own final daily row of that day: the same close? the same high and low? how the hours' dollars relate to it
  - an out-of-sample estimate of the day's dollars: the hours' sum times the coin's median ratio over the EARLIER days
  - Massive's own row of that day (the Polygon bank's whole-market coin file): close, and dollars after the coin's
    volume factor
and reads yesterday (whose daily row is still provisional) the same way.
Nothing is written. No function is invoked. FMP is asked twice a coin (80 light requests); its key is never logged.
Massive is not asked.
"""
from datetime import datetime, timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo
import gzip
import json
import re
import sys
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
NAME = "ops_7286_coin_day_from_hourly_bars"
BUCKET = "justhodl-dashboard-live"
MAJORS = ["BTC", "ETH", "SOL", "XRP", "DOGE", "ADA", "AVAX", "LINK", "LTC", "BNB", "TRX", "DOT", "AAVE", "UNI", "NEAR", "ATOM", "XLM", "BCH", "HBAR", "ALGO", "FIL", "APT", "ARB", "OP", "SUI"]
NY = ZoneInfo("America/New_York")
_MASK = [(re.compile(r"(api_?key=|apikey=|token=|Bearer\s+)[^&\s\"']*", re.I), r"\1***"), (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***"),
         (re.compile(r"\b[A-Za-z0-9_\-]{40,}\b"), "<long token>")]


def clean(text):
    text = str(text)
    for rx, to in _MASK:
        text = rx.sub(to, text)
    return text.replace("\n", " ")


def median(xs):
    xs = sorted(xs)
    return xs[len(xs) // 2] if xs else None


def main():
    import boto3
    from ops_report import report
    import massive_standin as MS
    s3 = boto3.client("s3", region_name="us-east-1")
    key = boto3.client("ssm", region_name="us-east-1").get_parameter(Name="/justhodl/fmp/api-key", WithDecryption=True)["Parameter"]["Value"]
    now = datetime.now(timezone.utc)
    with report(NAME) as r:
        say = lambda t: r.log(clean(t)[:1700])      # noqa: E731

        def ask(path):
            with urllib.request.urlopen(urllib.request.Request("https://financialmodelingprep.com/stable/" + path + "&apikey=" + key, headers={"User-Agent": "JustHodl-ops/1.0"}), timeout=40) as resp:
                return json.loads(resp.read())

        def read(key_):
            raw = s3.get_object(Bucket=BUCKET, Key=key_)["Body"].read()
            return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)

        r.heading("ops 7286 - a coin's day built from FMP's hourly bars (read only), %s UTC" % now.strftime("%Y-%m-%d %H:%M"))
        today = now.date()
        days = [(today - timedelta(days=i)).isoformat() for i in range(9, 0, -1)]            # D-9 .. D-1, oldest first
        y1 = days[-1]
        try:
            table = read(MS.SCALE_KEY)
        except Exception:  # noqa: BLE001
            table = {}
        own = {}
        for d in days:
            try:
                doc = read("data/warm/polygon-bank/grouped-crypto/%s/%s.json.gz" % (d[:4], d))
                own[d] = {row["T"]: row for row in doc.get("results") or [] if row.get("c") and row.get("v")}
            except Exception:  # noqa: BLE001
                own[d] = None
        say("Massive's own coin day files kept for: %s" % [d[5:] for d in days if own.get(d)])
        # a spread of smaller coins from the coin bank's own list
        small = []
        try:
            man = read("data/warm/exchange-bars/_manifest.json") if False else None
        except Exception:  # noqa: BLE001
            man = None
        newest_own = next((own[d] for d in reversed(days) if own.get(d)), {}) or {}
        ranked = sorted((t for t in newest_own if re.fullmatch(r"X:[A-Z0-9]{2,10}USD", t)), key=lambda t: -(newest_own[t]["v"] * newest_own[t]["c"]))
        for t in ranked[60:260:14]:
            if t[2:-3] not in MAJORS:
                small.append(t[2:-3])
        coins = MAJORS + small[:15]
        say("coins: %d large, %d smaller ones spread down Massive's list by dollars traded: %s" % (len(MAJORS), len(coins) - len(MAJORS), small[:15]))

        def k_of(sym):
            hit = ((table.get("coins") or {}).get(sym) or table.get("market") or {})
            return hit.get("k") if isinstance(hit, dict) else None

        stats = {"close_exact": 0, "close_1bp": 0, "days": 0, "hl_same": 0, "bars24": 0, "est": [], "est_massive": [], "close_massive": [], "y_close_massive": [], "y_est_massive": [], "no_hourly": []}
        lines = []
        for coin in coins:
            sym = coin + "USD"
            try:
                hourly = ask("historical-chart/1hour?symbol=%s&from=%s&to=%s" % (sym, (today - timedelta(days=10)).isoformat(), today.isoformat()))
                daily = ask("historical-price-eod/full?symbol=%s&from=%s&to=%s" % (sym, days[0], today.isoformat()))
                time.sleep(0.15)
            except Exception as e:  # noqa: BLE001
                lines.append("%-6s could not be read (%s)" % (coin, type(e).__name__))
                continue
            drows = {str(x.get("date"))[:10]: x for x in daily if isinstance(x, dict)}
            by_day = {}
            for b in hourly if isinstance(hourly, list) else []:
                try:
                    at = datetime.strptime(str(b["date"])[:19], "%Y-%m-%d %H:%M:%S").replace(tzinfo=NY).astimezone(timezone.utc)
                except Exception:  # noqa: BLE001
                    continue
                by_day.setdefault(at.date().isoformat(), []).append((at, b))
            if not by_day:
                stats["no_hourly"].append(coin)
                lines.append("%-6s FMP has no hourly bars" % coin)
                continue
            built = {}
            for d, bars in by_day.items():
                bars.sort(key=lambda x: x[0])
                o, c = bars[0][1].get("open"), bars[-1][1].get("close")
                hi, lo = max(b.get("high") or 0 for _, b in bars), min(b.get("low") or 1e18 for _, b in bars)
                built[d] = {"n": len(bars), "o": o, "h": hi, "l": lo, "c": c, "hsum": sum((b.get("volume") or 0) for _, b in bars), "last": bars[-1][0].strftime("%H:%M")}
            ratios, parts = [], []
            for d in days[:-1]:                                   # finished days: the daily row is final
                bd, dr = built.get(d), drows.get(d)
                if not bd or not dr or not dr.get("close") or not bd["hsum"]:
                    continue
                stats["days"] += 1
                gap = abs(bd["c"] / dr["close"] - 1)
                stats["close_exact"] += 1 if gap < 1e-9 else 0
                stats["close_1bp"] += 1 if gap <= 1e-4 else 0
                stats["bars24"] += 1 if bd["n"] == 24 else 0
                stats["hl_same"] += 1 if abs(bd["h"] / dr["high"] - 1) <= 1e-3 and abs(bd["l"] / dr["low"] - 1) <= 1e-3 else 0
                ratio = (dr.get("volume") or 0) / bd["hsum"]
                if len(ratios) >= 3 and ratio > 0:
                    est = bd["hsum"] * median(ratios)             # the estimate uses the EARLIER days only
                    stats["est"].append(est / dr["volume"])
                    m = (own.get(d) or {}).get("X:" + sym)
                    if m and k_of(sym):
                        stats["est_massive"].append(est * k_of(sym) / (m["v"] * m["c"]))
                if ratio > 0:
                    ratios.append(ratio)
                m = (own.get(d) or {}).get("X:" + sym)
                if m:
                    stats["close_massive"].append(abs(bd["c"] / m["c"] - 1))
                parts.append("%s n%d c%+.2f%% vol/hours %.2f" % (d[8:], bd["n"], 100 * (bd["c"] / dr["close"] - 1), ratio))
            yb, yd = built.get(y1), drows.get(y1)
            ytxt = "yesterday: no hourly bars"
            if yb:
                est = yb["hsum"] * median(ratios) if ratios else None
                m = (own.get(y1) or {}).get("X:" + sym)
                ytxt = "yesterday %s: %d bars to %s UTC, close %s (the daily row says %s), the hours add up to $%.3gbn, estimated day $%sbn (the daily row says $%.3gbn)" % (
                    y1[5:], yb["n"], yb["last"], yb["c"], (yd or {}).get("close"), yb["hsum"] / 1e9, ("%.3g" % (est / 1e9)) if est else "?", ((yd or {}).get("volume") or 0) / 1e9)
                if m:
                    stats["y_close_massive"].append(abs(yb["c"] / m["c"] - 1))
                    if est and k_of(sym):
                        stats["y_est_massive"].append(est * k_of(sym) / (m["v"] * m["c"]))
            lines.append("%-6s %s | %s" % (coin, "; ".join(parts[-5:]), ytxt))
        r.section("coin by coin (the last five finished days: bars in the day, the built close against the final daily close, the daily dollars over the hours' dollars)")
        for x in lines:
            say("   " + x)
        r.section("together")
        n = max(1, stats["days"])
        say("%d finished coin-days built: 24 hourly bars in %d (%.0f%%); the built close IS the final daily close in %d (%.0f%%), within 0.01%% in %d; the day's high and low within 0.1%% in %d (%.0f%%)" % (
            stats["days"], stats["bars24"], 100.0 * stats["bars24"] / n, stats["close_exact"], 100.0 * stats["close_exact"] / n, stats["close_1bp"], stats["hl_same"], 100.0 * stats["hl_same"] / n))
        for label, xs in (("the estimated day's dollars over FMP's final daily dollars (out of sample)", stats["est"]),
                          ("the estimate at the level of Massive's venues over Massive's own dollars", stats["est_massive"]),
                          ("YESTERDAY's estimate at Massive's level over Massive's own dollars", stats["y_est_massive"])):
            xs = sorted(xs)
            if xs:
                say("%s: %d values; lowest %.2f, quarter %.2f, median %.2f, three quarters %.2f, highest %.2f; within half to double: %d" % (
                    label, len(xs), xs[0], xs[len(xs) // 4], xs[len(xs) // 2], xs[(3 * len(xs)) // 4], xs[-1], sum(1 for x in xs if 0.5 <= x <= 2.0)))
            else:
                say("%s: nothing to compare" % label)
        for label, xs in (("the built close beside Massive's own close, finished days", stats["close_massive"]), ("YESTERDAY's built close beside Massive's own close", stats["y_close_massive"])):
            xs = sorted(xs)
            if xs:
                say("%s: %d values; median %.3f%% apart, within 1%% in %d, the furthest %.2f%%" % (label, len(xs), 100 * xs[len(xs) // 2], sum(1 for x in xs if x <= 0.01), 100 * xs[-1]))
            else:
                say("%s: nothing to compare (Massive's file of that day is not kept yet)" % label)
        say("coins FMP has no hourly bars for: %s" % (stats["no_hourly"] or "none"))
        r.kv(coins=len(coins), finished_days=stats["days"], close_exact=stats["close_exact"])
    return 0


if __name__ == "__main__":
    sys.exit(main())
