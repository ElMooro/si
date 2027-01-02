#!/usr/bin/env python3
"""ops 7049 - READ-ONLY: what the BIS publishes for the currencies the price bank has no quote for.

Khalid, 2026-11-29: "Yes" to "should I refresh the BIS exchange-rate file so the 16 countries with no quote can be shown
monthly?".  The file in the warehouse (data/warm/bis/data/WS_XRU.dat.gz) is a one-off bulk pull of August, cut at 40 MB.
This op asks the BIS's own API, from the runner, what a proper pull looks like: which request works, how large it is, which of
the sixteen it covers and how fresh each is, whether any has daily prints, and whether a BIS month-end equals the price
bank's for currencies both hold.  Nothing is written.
"""
from collections import Counter, defaultdict
from datetime import date, datetime, timezone
from pathlib import Path
import csv
import gzip
import io
import json
import re
import sys
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7049_bis_exchange_rates_audit"
REGION, LIVE = "us-east-1", "justhodl-dashboard-live"
AGENT = "JustHodlBot/1.0 ops-7049"
SIXTEEN = {"AO": "AOA", "AZ": "AZN", "BY": "BYN", "ER": "ERN", "IR": "IRR", "KG": "KGS", "KP": "KPW", "MN": "MNT", "MR": "MRU", "SB": "SBD", "SS": "SSP", "SR": "SRD", "SY": "SYP", "VE": "VES", "VU": "VUV", "ZW": "ZWG"}
ALSO = {"SO": "SOS", "XM": "EUR", "JP": "JPY", "TR": "TRY", "BR": "BRL", "NG": "NGN", "EG": "EGP", "GB": "GBP", "IN": "INR"}
_MASK = [(re.compile(r"(api_?key=)[^&\s\"']*", re.I), r"\1***"), (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***")]


def clean(text):
    text = str(text)
    for pat, rep in _MASK:
        text = pat.sub(rep, text)
    return text


def ask(url, timeout=120):
    t0 = time.monotonic()
    req = urllib.request.Request(url, headers={"User-Agent": AGENT, "Accept": "text/csv, application/vnd.sdmx.data+csv;version=1.0.0, */*", "Accept-Encoding": "gzip"})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        raw = resp.read()
        enc = resp.headers.get("Content-Encoding")
        ctype = resp.headers.get("Content-Type")
    body = gzip.decompress(raw) if enc == "gzip" or raw[:2] == b"\x1f\x8b" else raw
    return body, {"seconds": round(time.monotonic() - t0, 1), "wire": len(raw), "bytes": len(body), "type": ctype}


def rows_of(body):
    text = body.decode("utf-8-sig", "replace")
    rd = csv.DictReader(io.StringIO(text))
    return rd.fieldnames or [], list(rd)


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name=REGION)
    now = datetime.now(timezone.utc)
    with report(NAME) as r:
        def say(text, limit=1800):
            r.log(clean(text)[:limit])

        r.heading("7049 - the BIS's dollar exchange rates for the sixteen currencies without a quote, %s" % now.isoformat(timespec="minutes"))

        r.section("1. Which request works")
        base = "https://stats.bis.org/api"
        tries = [
            ("v1 monthly, every area, since 2015", base + "/v1/data/WS_XRU/M.../all?startPeriod=2015-01&format=csv"),
            ("v2 monthly, every area, since 2015", base + "/v2/data/dataflow/BIS/WS_XRU/1.0/M...?startPeriod=2015-01&format=csv"),
            ("v2 monthly, stars, since 2015", base + "/v2/data/dataflow/BIS/WS_XRU/1.0/M.*.*.*?startPeriod=2015-01&format=csv"),
        ]
        best = None
        for name, url in tries:
            try:
                body, meta = ask(url)
                cols, rows = rows_of(body)
                say("%s: %s; %d rows; columns %s" % (name, meta, len(rows), cols[:16]))
                if rows and best is None and "REF_AREA" in cols:
                    best = (name, url, cols, rows, meta)
            except Exception as exc:                       # noqa: BLE001
                say("%s: %s %s" % (name, type(exc).__name__, str(exc)[:160]))
            time.sleep(1.0)
        if not best:
            r.fail("no request for the monthly rates worked")
            raise SystemExit(1)
        name, url, cols, rows, meta = best
        r.ok("the request to use: %s (%s rows, %.1f MB, %.1f s)" % (name, len(rows), meta["bytes"] / 1e6, meta["seconds"]))
        say("one row: %s" % json.dumps(rows[0], ensure_ascii=False)[:700])

        r.section("2. What it holds")
        tcol = "TIME_PERIOD" if "TIME_PERIOD" in cols else next(c for c in cols if "TIME" in c.upper())
        vcol = "OBS_VALUE" if "OBS_VALUE" in cols else next(c for c in cols if "VALUE" in c.upper())
        per = defaultdict(lambda: defaultdict(list))        # area -> (ccy, collection) -> [(period, value)]
        for x in rows:
            try:
                v = float(x[vcol])
            except (TypeError, ValueError):
                continue
            per[x["REF_AREA"]][(x["CURRENCY"], x["COLLECTION"])].append((x[tcol], v))
        for a in per:
            for k in per[a]:
                per[a][k].sort()
        lasts = Counter(max(p[-1][0] for p in per[a].values()) for a in per)
        say("%d areas; collections %s; the newest period of each area: %s" % (len(per), dict(Counter(x["COLLECTION"] for x in rows)), sorted(lasts.items())[-8:]))
        say("areas whose newest period is before 2026-06: %s" % sorted((a, max(p[-1][0] for p in per[a].values())) for a in per if max(p[-1][0] for p in per[a].values()) < "2026-06"))
        multi = {a: sorted({k[0] for k in per[a]}) for a in per if len({k[0] for k in per[a]}) > 1}
        say("areas with more than one currency code: %s" % multi)

        r.section("3. The sixteen (and Somalia)")
        for iso2, ccy in list(SIXTEEN.items()) + [("SO", "SOS")]:
            got = per.get(iso2)
            if not got:
                say("%s %s: NOT in the BIS's file" % (iso2, ccy))
                continue
            for (code, coll), pts in sorted(got.items()):
                vals = [v for _, v in pts]
                flat = 0
                for v in reversed(vals[:-1]):
                    if v == vals[-1]:
                        flat += 1
                    else:
                        break
                back = {n: (pts[-1 - n][1] if len(pts) > n else None) for n in (1, 3, 12)}
                chg = {n: (None if not back[n] else round((back[n] / vals[-1] - 1) * 100, 2)) for n in back}       # the currency against the dollar: fewer units for a dollar is a gain
                say("%s %s (BIS code %s, %s): %d months %s to %s; last %s; unchanged for %d months before it; against the dollar 1M %s%% 3M %s%% 12M %s%%; last six %s" % (
                    iso2, ccy, code, coll, len(pts), pts[0][0], pts[-1][0], vals[-1], flat, chg[1], chg[3], chg[12], [v for _, v in pts[-6:]]))

        r.section("4. Daily prints for the sixteen?")
        key = "+".join(SIXTEEN)
        for nm, u in (("v1 daily", base + "/v1/data/WS_XRU/D.%s../all?startPeriod=2026-09-01&format=csv" % key), ("v2 daily", base + "/v2/data/dataflow/BIS/WS_XRU/1.0/D.%s..?startPeriod=2026-09-01&format=csv" % key)):
            try:
                body, m2 = ask(u)
                c2, r2 = rows_of(body)
                areas = Counter(x.get("REF_AREA") for x in r2)
                newest = {a: max(x[tcol] for x in r2 if x.get("REF_AREA") == a) for a in areas}
                say("%s: %s; %d rows; by area %s; newest %s" % (nm, m2, len(r2), dict(areas), newest))
                if r2:
                    break
            except Exception as exc:                       # noqa: BLE001
                say("%s: %s %s" % (nm, type(exc).__name__, str(exc)[:160]))
            time.sleep(1.0)

        r.section("5. A BIS month-end against the price bank's, where both hold the currency")
        def bank(sym):
            body = s3.get_object(Bucket=LIVE, Key="data/warm/fmp/historical-price-eod-full/%s.json.gz" % sym)["Body"].read()
            d = json.loads(gzip.decompress(body) if body[:2] == b"\x1f\x8b" else body)
            rws = d if isinstance(d, list) else d.get("rows") or d.get("historical") or []
            return sorted((x["date"][:10], float(x["close"])) for x in rws if x.get("close"))
        for iso2, ccy, sym, invert in (("XM", "EUR", "EURUSD", True), ("JP", "JPY", "USDJPY", False), ("TR", "TRY", "USDTRY", False), ("BR", "BRL", "USDBRL", False), ("NG", "NGN", "USDNGN", False), ("EG", "EGP", "USDEGP", False), ("IN", "INR", "USDINR", False)):
            try:
                series = bank(sym)
                e = dict(per[iso2].get((ccy, "E")) or [])
                a = dict(per[iso2].get((ccy, "A")) or [])
                out = []
                for period in sorted(e)[-3:]:
                    y, m = int(period[:4]), int(period[5:7])
                    end = date(y + (m == 12), (m % 12) + 1, 1).isoformat()
                    month = [(d, v) for d, v in series if d[:7] == period and date.fromisoformat(d).weekday() < 5]
                    if not month:
                        continue
                    last = month[-1][1]
                    last = 1.0 / last if invert else last
                    avg = sum((1.0 / v if invert else v) for _, v in month) / len(month)
                    out.append((period, "BIS end %s bank %s (%+.2f%%)" % (e[period], round(last, 4), (e[period] / last - 1) * 100), "BIS average %s bank %s (%+.2f%%)" % (a.get(period), round(avg, 4), ((a.get(period) or avg) / avg - 1) * 100)))
                say("%s %s: %s" % (iso2, ccy, out))
            except Exception as exc:                       # noqa: BLE001
                say("%s %s: %s %s" % (iso2, ccy, type(exc).__name__, str(exc)[:120]))
        r.ok("read only: nothing was written, invoked or changed")


if __name__ == "__main__":
    main()
