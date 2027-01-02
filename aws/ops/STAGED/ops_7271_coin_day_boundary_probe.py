#!/usr/bin/env python3
"""ops 7271 - read only, re-runnable: when is a coin's day finished at FMP, and what do engines get today for yesterday?

ops 7270 found the coin bank's copy of a day written 20 minutes after midnight UTC carrying well under half of the
dollars Massive's own file shows for that day, while a copy written a day later agrees. Either FMP closes a coin's day
later than midnight UTC, or it fills the day's volume in afterwards. Engines that read a coin's newest day early in the
UTC day (the coin 200-day engine prunes its list by that day's dollars traded) must not be handed half a day.

  1. FMP's daily rows of BTC and ETH for the last days beside its hourly bars: which 24 hours add up to the daily row
  2. the same days in Massive's own day files
  3. what the stand-in hands out now for the newest days of ten large coins, beside Massive's own rows
  4. the coin bank's own rows of those days and when it last wrote them
Nothing is written. No engine is run. FMP is asked six times; its key travels in the address and is never logged.
"""
from datetime import datetime, timedelta, timezone
from pathlib import Path
import gzip
import json
import re
import sys
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
NAME = "ops_7271_coin_day_boundary_probe"
BUCKET = "justhodl-dashboard-live"
COINS = ("BTC", "ETH", "SOL", "XRP", "DOGE", "ADA", "AVAX", "LINK", "LTC", "SUI")
_MASK = [(re.compile(r"(api_?key=|apikey=|token=|Bearer\s+)[^&\s\"']*", re.I), r"\1***"), (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***"),
         (re.compile(r"\b[A-Za-z0-9_\-]{40,}\b"), "<long token>")]


def clean(text):
    text = str(text)
    for rx, to in _MASK:
        text = rx.sub(to, text)
    return text.replace("\n", " ")


def main():
    import boto3
    from ops_report import report
    import massive_standin as MS
    s3 = boto3.client("s3", region_name="us-east-1")
    now = datetime.now(timezone.utc)
    with report(NAME) as r:
        def read(key):
            got = s3.get_object(Bucket=BUCKET, Key=key)
            raw = got["Body"].read()
            return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw), got["LastModified"]

        def part(title, body):
            r.section(title)
            try:
                body()
            except Exception as e:  # noqa: BLE001
                r.warn("this part could not be finished: %s %s" % (type(e).__name__, clean(str(e))[:200]))

        r.heading("ops 7271 - when a coin's day is finished at FMP (read only), %s UTC" % now.strftime("%Y-%m-%d %H:%M"))
        days = [(now.date() - timedelta(days=i)).isoformat() for i in range(0, 5)]
        own = {}

        def massive_rows():
            for d in days[1:]:
                try:
                    doc, at = read("data/warm/polygon-bank/grouped-crypto/%s/%s.json.gz" % (d[:4], d))
                    own[d] = {row["T"]: row for row in doc.get("results") or [] if row.get("c")}
                    b = own[d].get("X:BTCUSD") or {}
                    r.log("Massive's own file of %s (kept %s UTC): BTC close %s, %.0f coins = $%.2fbn; row stamp %s" % (
                        d, at.strftime("%m-%d %H:%M"), b.get("c"), b.get("v") or 0, (b.get("v") or 0) * (b.get("c") or 0) / 1e9,
                        datetime.fromtimestamp((b.get("t") or 0) / 1000, tz=timezone.utc).strftime("%m-%d %H:%M:%S")))
                except Exception as e:  # noqa: BLE001
                    r.log("Massive's own file of %s: not kept (%s)" % (d, type(e).__name__))
        part("2. Massive's own day files", massive_rows)

        def fmp():
            key = boto3.client("ssm", region_name="us-east-1").get_parameter(Name="/justhodl/fmp/api-key", WithDecryption=True)["Parameter"]["Value"]

            def ask(path):
                with urllib.request.urlopen(urllib.request.Request("https://financialmodelingprep.com/stable/" + path + "&apikey=" + key, headers={"User-Agent": "JustHodl-ops/1.0"}), timeout=40) as resp:
                    return json.loads(resp.read())
            # other figures FMP gives for the same coins at this hour: the quote's volume (a rolling day?) and the light rows
            try:
                quotes = ask("batch-quote?symbols=BTCUSD,ETHUSD,SOLUSD")
                r.log("FMP's quotes now: %s" % "; ".join("%s price %s volume $%.2fbn (day low %s high %s, previous close %s, stamp %s)" % (
                    q.get("symbol"), q.get("price"), (q.get("volume") or 0) / 1e9, q.get("dayLow"), q.get("dayHigh"), q.get("previousClose"),
                    datetime.fromtimestamp(q["timestamp"], tz=timezone.utc).strftime("%m-%d %H:%M") if isinstance(q.get("timestamp"), (int, float)) else None) for q in quotes if isinstance(q, dict)))
            except Exception as e:  # noqa: BLE001
                r.log("FMP's quotes could not be read (%s)" % type(e).__name__)
            try:
                light = ask("historical-price-eod/light?symbol=BTCUSD&from=%s&to=%s" % (days[-1], days[0]))
                r.log("BTCUSD light rows now: %s" % "; ".join("%s price %s vol $%.2fbn" % (x.get("date"), x.get("price"), (x.get("volume") or 0) / 1e9) for x in sorted((x for x in light if isinstance(x, dict)), key=lambda x: x.get("date"))))
            except Exception as e:  # noqa: BLE001
                r.log("the light rows could not be read (%s)" % type(e).__name__)
            for sym in ("BTCUSD", "ETHUSD"):
                daily = ask("historical-price-eod/full?symbol=%s&from=%s&to=%s" % (sym, days[-1], days[0]))
                rows = sorted((x for x in daily if isinstance(x, dict)), key=lambda x: x.get("date"))
                r.log("%s daily at FMP now: %s" % (sym, "; ".join("%s close %s vol $%.2fbn" % (x.get("date"), x.get("close"), (x.get("volume") or 0) / 1e9) for x in rows)))
                hourly = ask("historical-chart/1hour?symbol=%s&from=%s&to=%s" % (sym, days[-1], days[0]))
                bars = sorted((x for x in hourly if isinstance(x, dict)), key=lambda x: x.get("date"))
                r.log("%s hourly at FMP: %d bars %s .. %s; a bar: %s" % (sym, len(bars), bars[0].get("date") if bars else None, bars[-1].get("date") if bars else None, clean(json.dumps(bars[-1]))[:200] if bars else None))
                if not bars or not rows:
                    continue
                stamp = lambda s: datetime.strptime(s[:19], "%Y-%m-%d %H:%M:%S")      # noqa: E731
                by = [(stamp(x["date"]), float(x.get("close") or 0), float(x.get("volume") or 0)) for x in bars]
                # the day just over (the row before today's): its dollars beside the hourly bars of the same UTC day - a row at
                # about half of its hours is the provisional one, a row at or above them the final one (12-03..12-05: 0.95 to 1.61)
                try:
                    y = rows[-2]
                    y0 = datetime.strptime(y["date"][:10], "%Y-%m-%d") - timedelta(hours=5)
                    inside = [b for b in by if y0 <= b[0] < y0 + timedelta(hours=24)]
                    hsum = sum(b[2] for b in inside)
                    r.log("    %s %s (the day just over): daily row %.2fbn dollars, close %s; its %d hourly bars add up to %.2fbn -> the row is %.2f of its hours; last hourly close %s" % (
                        sym, y["date"][:10], (y.get("volume") or 0) / 1e9, y.get("close"), len(inside), hsum / 1e9, ((y.get("volume") or 0) / hsum) if hsum else 0, inside[-1][1] if inside else None))
                except Exception as e:  # noqa: BLE001
                    r.log("    the day just over could not be put beside its hours (%s)" % type(e).__name__)
                for x in rows[1:-1]:
                    d0 = datetime.strptime(x["date"][:10], "%Y-%m-%d")
                    best = []
                    for h in range(-12, 13):
                        lo, hi = d0 + timedelta(hours=h), d0 + timedelta(hours=h + 24)
                        inside = [b for b in by if lo <= b[0] < hi]
                        if len(inside) < 22:
                            continue
                        vol = sum(b[2] for b in inside)
                        best.append((abs(inside[-1][1] / float(x["close"]) - 1), h, vol, inside[-1][1], len(inside)))
                    best.sort()
                    r.log("    %s %s: daily close %s; the hourly window whose last close is nearest starts %+d h from the date's 00:00 on FMP's own clock (last close %s, %d bars; hourly volume in it %.3g vs daily volume %.3g); runners-up start %s" % (
                        sym, x["date"][:10], x["close"], best[0][1], best[0][3], best[0][4], best[0][2], float(x.get("volume") or 0), [b[1] for b in best[1:4]]) if best else "    %s %s: not enough hourly bars" % (sym, x["date"][:10]))
                own_btc = {d: (own.get(d) or {}).get("X:" + sym) for d in days[1:]}
                for x in rows:
                    m = own_btc.get(x["date"][:10])
                    if m:
                        r.log("    %s %s: FMP close %s / Massive close %s = %.4f; FMP dollars / Massive dollars = %.2f" % (
                            sym, x["date"][:10], x["close"], m["c"], float(x["close"]) / m["c"], (float(x.get("volume") or 0)) / (m["v"] * m["c"]) if m.get("v") else 0))
        part("1. FMP's daily rows beside its hourly bars", fmp)

        def handed():
            lo, hi = days[-1], days[0]
            for coin in COINS:
                raw = MS.stand_in("https://api.polygon.io/v2/aggs/ticker/X:%sUSD/range/1/day/%s/%s?adjusted=true&sort=asc&limit=50" % (coin, lo, hi), now)
                if not raw:
                    r.log("    %-5s the stand-in has nothing" % coin)
                    continue
                doc = json.loads(raw)
                out = []
                for b in doc.get("results") or []:
                    d = datetime.fromtimestamp(b["t"] / 1000, tz=timezone.utc).strftime("%Y-%m-%d")
                    m = (own.get(d) or {}).get("X:%sUSD" % coin)
                    out.append("%s close %.4g vol x%.2f" % (d[5:], b["c"] / m["c"], (b["v"] * b["c"]) / (m["v"] * m["c"])) if m and m.get("v") and b.get("v") else "%s (no row of Massive's)" % d[5:])
                r.log("    %-5s stand-in over Massive's own, day by day: %s | %s" % (coin, "; ".join(out), clean(json.dumps(doc.get("stand_in")))[:160]))
        part("3. what the stand-in hands out now for the newest days", handed)

        def bank():
            for coin in ("BTC", "SOL", "SUI"):
                for root in ("data/warm/exchange-bars/", MS.FMP_ROOT):
                    try:
                        doc, at = read(root + MS._key_name(coin + "USD"))
                        rows = doc if isinstance(doc, list) else doc.get("rows") or doc.get("historical") or doc.get("data") or []
                        rows = sorted((x for x in rows if isinstance(x, dict)), key=lambda x: str(x.get("date")))[-4:]
                        r.log("    %s in %s (written %s UTC): %s" % (coin, root.split("/")[2], at.strftime("%m-%d %H:%M"), "; ".join("%s close %s vol $%.2fbn" % (str(x.get("date"))[:10], x.get("close"), (x.get("volume") or 0) / 1e9) for x in rows)))
                    except Exception as e:  # noqa: BLE001
                        r.log("    %s in %s: not kept (%s)" % (coin, root.split("/")[2], type(e).__name__))
        part("4. the banks' own rows", bank)


if __name__ == "__main__":
    main()
