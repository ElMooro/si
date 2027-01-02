#!/usr/bin/env python3
"""ops 7184 - PROBE (read-only): can what the warehouse does not hold yet be covered without Massive?

After the rewire (stand-in 1.5.0, the warehouse first) these kinds of request still reach Massive from the fleet:
    intraday bars     justhodl-katlin (4-hour bars, 70 days), justhodl-tape-truth (1-minute bars of a session), the chart
    the IPO calendar  justhodl-financial-secretary
(options are set aside by Khalid; ETF Global waits on the Data Exchange listing.)

This op looks at what is already paid for or already kept:
    1. the names of the folders the FMP bank keeps (names only), for anything on IPOs or intraday
    2. FMP's own answer to five light questions with the key we hold: the IPO calendar, 4-hour / 1-minute / 5-minute
       bars of a stock, 4-hour bars of a coin
    3. Massive's answer to the same three bar questions, to lay the two side by side (bar count, stamps, fields)

Nothing is written; no function is invoked.  Keys are read from the parameter store and never printed; no address that
carries a key is logged.  FMP: 5 questions.  Massive: 3 questions.
"""
from datetime import datetime, timedelta, timezone
from pathlib import Path
import json
import re
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7184_leftovers_free_cover_probe"
BUCKET = "justhodl-dashboard-live"
_MASK = [(re.compile(r"(api_?key=|apikey=|token=|Bearer\s+)[^&\s\"']*", re.I), r"\1***"), (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***")]


def clean(text):
    text = str(text)
    for pat, rep in _MASK:
        text = pat.sub(rep, text)
    return text


def ask(url, headers=None, timeout=40):
    """(status, parsed-or-None, bytes).  The address is never logged by this function or its callers."""
    req = urllib.request.Request(url, headers=dict({"User-Agent": "JustHodl-ops/1.0"}, **(headers or {})))
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read()
            try:
                return resp.status, json.loads(raw), len(raw)
            except Exception:                       # noqa: BLE001
                return resp.status, None, len(raw)
    except urllib.error.HTTPError as e:
        raw = e.read() or b""
        try:
            return e.code, json.loads(raw), len(raw)
        except Exception:                           # noqa: BLE001
            return e.code, None, len(raw)
    except Exception as e:                          # noqa: BLE001
        return type(e).__name__, None, 0


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    ssm = boto3.client("ssm", region_name="us-east-1")
    with report(NAME) as r:
        say = lambda t: r.log(clean(t)[:1700])      # noqa: E731
        now = datetime.now(timezone.utc)
        r.heading("7184 - what could cover intraday bars and the IPO calendar without Massive (read-only), %s" % now.isoformat(timespec="minutes"))

        r.section("1. the folders the FMP bank keeps (names only)")
        names, token = [], None
        while True:
            kw = dict(Bucket=BUCKET, Prefix="data/warm/fmp/", Delimiter="/")
            if token:
                kw["ContinuationToken"] = token
            page = s3.list_objects_v2(**kw)
            names += [p["Prefix"].split("/")[-2] for p in page.get("CommonPrefixes", [])]
            token = page.get("NextContinuationToken")
            if not token:
                break
        say("%d folders under data/warm/fmp/" % len(names))
        hit = [n for n in names if re.search(r"ipo|chart|intraday|minute|hour", n, re.I)]
        say("folders on IPOs or intraday: %s" % (hit or "none"))
        say("all folder names: %s" % ", ".join(sorted(names)))

        fmp_key = ssm.get_parameter(Name="/justhodl/fmp/api-key", WithDecryption=True)["Parameter"]["Value"]
        mas_key = ssm.get_parameter(Name="/justhodl/massive-api-key", WithDecryption=True)["Parameter"]["Value"]
        d = now.date()
        yday = d - timedelta(days=1)
        while yday.weekday() >= 5:
            yday -= timedelta(days=1)
        frm70 = (d - timedelta(days=70)).isoformat()
        fmp = "https://financialmodelingprep.com/stable/"

        def fmp_ask(path, **q):
            q["apikey"] = fmp_key
            st, doc, n = ask(fmp + path + "?" + urllib.parse.urlencode(q))
            time.sleep(0.4)
            return st, doc, n

        def shape(rows):
            if not isinstance(rows, list) or not rows:
                return "no rows (%s)" % (clean(json.dumps(rows))[:160] if rows is not None else "nothing parsed")
            first, last = rows[0], rows[-1]
            fields = sorted(first.keys()) if isinstance(first, dict) else type(first).__name__
            return "%d rows; fields %s; first %s; last %s" % (len(rows), fields, clean(json.dumps(first))[:170], clean(json.dumps(last))[:170])

        r.section("2. FMP's answer with the key we hold")
        st, doc, n = fmp_ask("ipos-calendar", **{"from": (d - timedelta(days=30)).isoformat(), "to": (d + timedelta(days=60)).isoformat()})
        say("the IPO calendar (30 days back, 60 ahead): HTTP %s, %d bytes; %s" % (st, n, shape(doc)))
        got = {}
        for label, path, q in (("4-hour bars, AAPL, 70 days", "historical-chart/4hour", {"symbol": "AAPL", "from": frm70, "to": d.isoformat()}),
                               ("1-minute bars, AAPL, %s" % yday, "historical-chart/1min", {"symbol": "AAPL", "from": yday.isoformat(), "to": yday.isoformat()}),
                               ("5-minute bars, AAPL, %s" % yday, "historical-chart/5min", {"symbol": "AAPL", "from": yday.isoformat(), "to": yday.isoformat()}),
                               ("4-hour bars, BTCUSD, 70 days", "historical-chart/4hour", {"symbol": "BTCUSD", "from": frm70, "to": d.isoformat()})):
            st, doc, n = fmp_ask(path, **q)
            got[label] = doc if isinstance(doc, list) else []
            say("%s: HTTP %s, %d bytes; %s" % (label, st, n, shape(doc)))

        r.section("3. Massive's answer to the same bar questions")
        hdr = {"Authorization": "Bearer " + mas_key}
        api = "https://api.polygon.io/v2/aggs/ticker/"

        def stamp(ms):
            return datetime.fromtimestamp(ms / 1000.0, tz=timezone.utc).strftime("%Y-%m-%d %H:%MZ")

        for label, path in (("4-hour bars, AAPL, 70 days", "AAPL/range/4/hour/%s/%s?adjusted=true&sort=asc&limit=50000" % (frm70, d.isoformat())),
                            ("1-minute bars, AAPL, %s" % yday, "AAPL/range/1/minute/%s/%s?adjusted=true&sort=asc&limit=50000" % (yday, yday)),
                            ("4-hour bars, BTCUSD, 70 days", "X:BTCUSD/range/4/hour/%s/%s?sort=asc&limit=50000" % (frm70, d.isoformat()))):
            st, doc, n = ask(api + path, hdr)
            time.sleep(1.3)
            rows = (doc or {}).get("results") or []
            if not rows:
                say("%s: HTTP %s, no rows (%s)" % (label, st, clean(json.dumps(doc))[:200]))
                continue
            vol = sum(float(b.get("v") or 0) for b in rows)
            say("%s: HTTP %s, %d bars; fields %s; first %s (o %s c %s v %s); last %s (c %s); volume in all %.0f" % (
                label, st, len(rows), sorted(rows[0].keys()), stamp(rows[0]["t"]), rows[0].get("o"), rows[0].get("c"), rows[0].get("v"), stamp(rows[-1]["t"]), rows[-1].get("c"), vol))
            ours = got.get(label) or []
            if ours:
                try:
                    fvol = sum(float(b.get("volume") or 0) for b in ours)
                    say("   FMP for the same question: %d bars; volume in all %.0f (%.2fx Massive's); its stamps run %s .. %s" % (
                        len(ours), fvol, (fvol / vol) if vol else 0.0, min(str(b.get("date")) for b in ours), max(str(b.get("date")) for b in ours)))
                except Exception as e:              # noqa: BLE001
                    say("   FMP rows could not be laid beside it: %s" % type(e).__name__)
        r.ok("read")
    return 0


if __name__ == "__main__":
    sys.exit(main())
