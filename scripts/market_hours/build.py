"""Market hours, holidays and world clock (Bloomberg EXCH / CDR / TZ for JustHodl), 2026-12-30, on Khalid's "Keep adding all the
features from Bloomberg that my system dont have yet and dont stop until you add all of them one by one".

Builds data/market-hours.json from the open-source exchange_calendars package (Apache 2.0): every session of 26 exchanges from
a week ago to 120 days ahead (open, lunch break and close in UTC, early closes marked), each exchange's holidays this year and
next with their names, and its regular hours in local time. Run monthly by .github/workflows/market-hours.yml (pip only on
GitHub's machine; no AWS engine). The page works out "open now" and the countdowns in the browser from these sessions.
Usage: python3 scripts/market_hours/build.py [--out FILE] [--upload]
"""
from __future__ import annotations

import argparse
from datetime import datetime, timedelta, timezone
import gzip
import json
import sys

# code, name, city, country, flag order (NYSE first, then by size of market)
EXCHANGES = [
    ("XNYS", "New York Stock Exchange and Nasdaq", "New York", "US"),
    ("CMES", "CME Group futures (stock index, rates, energy)", "Chicago", "US"),
    ("XTKS", "Tokyo Stock Exchange", "Tokyo", "JP"),
    ("XSHG", "Shanghai Stock Exchange", "Shanghai", "CN"),
    ("XHKG", "Hong Kong Exchanges", "Hong Kong", "HK"),
    ("XLON", "London Stock Exchange", "London", "GB"),
    ("XBOM", "BSE and NSE India", "Mumbai", "IN"),
    ("XPAR", "Euronext Paris", "Paris", "FR"),
    ("XETR", "Deutsche Boerse Xetra", "Frankfurt", "DE"),
    ("XTSE", "Toronto Stock Exchange", "Toronto", "CA"),
    ("XKRX", "Korea Exchange", "Seoul", "KR"),
    ("XTAI", "Taiwan Stock Exchange", "Taipei", "TW"),
    ("XSWX", "SIX Swiss Exchange", "Zurich", "CH"),
    ("XASX", "Australian Securities Exchange", "Sydney", "AU"),
    ("XAMS", "Euronext Amsterdam", "Amsterdam", "NL"),
    ("XSTO", "Nasdaq Stockholm", "Stockholm", "SE"),
    ("XMIL", "Borsa Italiana", "Milan", "IT"),
    ("XMAD", "Bolsa de Madrid", "Madrid", "ES"),
    ("XSES", "Singapore Exchange", "Singapore", "SG"),
    ("BVMF", "B3 Brasil", "Sao Paulo", "BR"),
    ("XJSE", "Johannesburg Stock Exchange", "Johannesburg", "ZA"),
    ("XMEX", "Bolsa Mexicana de Valores", "Mexico City", "MX"),
    ("XIDX", "Indonesia Stock Exchange", "Jakarta", "ID"),
    ("XSAU", "Saudi Exchange (Tadawul)", "Riyadh", "SA"),
    ("XIST", "Borsa Istanbul", "Istanbul", "TR"),
    ("XWAR", "Warsaw Stock Exchange", "Warsaw", "PL"),
]
BUCKET = "justhodl-dashboard-live"
KEY = "data/market-hours.json"


def ms(ts):
    return None if ts is None or str(ts) == "NaT" else int(ts.timestamp() * 1000)


def local(t):
    return None if t is None else "%02d:%02d" % (t.hour, t.minute)


def holiday_names(cal, start, end):
    """{date: name} from the calendar's regular holiday rules; ad hoc closures get a plain label"""
    names = {}
    try:
        for rule in cal.regular_holidays.rules:
            try:
                for d in rule.dates(start, end):
                    names.setdefault(d.date().isoformat(), rule.name)
            except Exception:  # noqa: BLE001 - a rule outside its years
                continue
    except Exception:  # noqa: BLE001
        pass
    adhoc = getattr(cal, "adhoc_holidays", None)
    for d in (list(adhoc) if adhoc is not None else []):
        try:
            k = d.date().isoformat() if hasattr(d, "date") else str(d)[:10]
        except Exception:  # noqa: BLE001
            continue
        if start.date().isoformat() <= k <= end.date().isoformat():
            names.setdefault(k, "Special closure")
    return names


def build(now=None):
    import pandas as pd
    import exchange_calendars as xc
    now = now or datetime.now(timezone.utc)
    first = (now - timedelta(days=7)).date()
    last = (now + timedelta(days=120)).date()
    y0, y1 = now.year, now.year + 1
    out = []
    for code, name, city, cc in EXCHANGES:
        try:
            cal = xc.get_calendar(code, start=pd.Timestamp("%d-01-01" % (y0 - 1)), end=pd.Timestamp("%d-12-31" % y1))
        except ValueError:
            try:       # its holidays are recorded only to an earlier year: keep what is known and say so
                cal = xc.get_calendar(code, start=pd.Timestamp("%d-01-01" % (y0 - 1)))
            except Exception as e:  # noqa: BLE001
                print("skip %s (%s)" % (code, type(e).__name__), file=sys.stderr)
                continue
        except Exception as e:  # noqa: BLE001
            print("skip %s (%s)" % (code, type(e).__name__), file=sys.stderr)
            continue
        known_to = cal.last_session.date().isoformat()
        sch = cal.schedule
        rows = sch.loc[str(first):str(last)]
        sessions = []
        reg_close = (cal.close_times[-1][1] if cal.close_times else None)
        for d, r in rows.iterrows():
            close_local = r["close"].tz_convert(str(cal.tz)).time() if r["close"] is not None else None
            early = bool(reg_close and close_local and (close_local.hour, close_local.minute) < (reg_close.hour, reg_close.minute)) and code != "CMES"
            sessions.append([d.date().isoformat(), ms(r["open"]), ms(r["close"]), ms(r.get("break_start")), ms(r.get("break_end")), 1 if early else 0])
        span0, span1 = pd.Timestamp("%d-01-01" % y0), min(pd.Timestamp("%d-12-31" % y1), cal.last_session)
        all_days = pd.date_range(span0, span1, freq="D")
        open_days = set(d.date() for d in sch.loc[str(span0.date()):str(span1.date())].index)
        names = holiday_names(cal, span0, span1)
        hols = []
        for d in all_days:
            if d.weekday() >= 5 and code not in ("XSAU",):
                continue
            if code == "XSAU" and d.weekday() in (4, 5):        # Saudi weekend is Friday and Saturday
                continue
            if d.date() not in open_days:
                hols.append([d.date().isoformat(), names.get(d.date().isoformat(), "Closed")])
        early_days = [[s[0], datetime.fromtimestamp(s[2] / 1000, timezone.utc).astimezone(__import__("zoneinfo").ZoneInfo(str(cal.tz))).strftime("%H:%M")] for s in sessions if s[5]]
        br = None
        if getattr(cal, "break_start_times", None) and cal.break_start_times and cal.break_start_times[-1][1] is not None:
            br = [local(cal.break_start_times[-1][1]), local(cal.break_end_times[-1][1])]
        out.append({"code": code, "name": name, "city": city, "cc": cc, "tz": str(cal.tz), "open": local(cal.open_times[-1][1]), "close": local(reg_close),
                    "break": br, "known_to": known_to, "sessions": sessions, "holidays": hols, "early": early_days,
                    "trading_days": {str(y): sum(1 for d in open_days if d.year == y) for y in (y0, y1) if str(y) <= known_to[:4]}})
    return {"engine": "market-hours (GitHub workflow)", "version": "1.0.0", "generated_at": now.isoformat(timespec="seconds"),
            "covers": {"sessions_from": first.isoformat(), "sessions_to": last.isoformat(), "holiday_years": [y0, y1]},
            "source": [{"name": "exchange_calendars (open source, Apache 2.0): exchange rules and announced closures", "url": "https://github.com/gerrymanoim/exchange_calendars"}],
            "note": "Times are each exchange's regular continuous session. Pre-market and after-hours trading are not shown. Closures announced after this file was built show from the next monthly build.",
            "exchanges": out}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default="")
    ap.add_argument("--upload", action="store_true")
    a = ap.parse_args()
    doc = build()
    n = len(doc["exchanges"])
    print("exchanges %d, first %s, sessions %d" % (n, doc["exchanges"][0]["code"] if n else None, sum(len(e["sessions"]) for e in doc["exchanges"])))
    if n < 24 or doc["exchanges"][0]["code"] != "XNYS":
        print("too few exchanges", file=sys.stderr)
        sys.exit(1)
    body = json.dumps(doc, separators=(",", ":")).encode()
    if a.out:
        open(a.out, "wb").write(body)
    if a.upload:
        import boto3
        boto3.client("s3").put_object(Bucket=BUCKET, Key=KEY, Body=gzip.compress(body, 6), ContentType="application/json", ContentEncoding="gzip", CacheControl="max-age=3600")
        print("uploaded %s (%d bytes)" % (KEY, len(body)))


if __name__ == "__main__":
    main()
