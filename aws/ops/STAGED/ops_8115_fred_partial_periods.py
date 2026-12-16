"""ops 8115 - read-only: which half-filled periods does FRED keep when it rolls a series up to a lower frequency?

ops 8114 showed jh-fred-units.js matches FRED's values everywhere both have a value; the only differences are which periods exist:
the period still filling at the end (and the first one), the day after a holiday, and the biweekly start. This probe asks FRED for
the same series cut at several end dates and logs, for the period after FRED's last one, how many native rows exist ('.' rows too)
against how many the calendar holds. Writes nothing. The API key is read from SSM and never printed.
"""
import datetime as dt
import json
import sys
import time
import urllib.parse
import urllib.request
from pathlib import Path

import boto3

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

NAME = "ops_8115_fred_partial_periods"


def key():
    return boto3.client("ssm").get_parameter(Name="/justhodl/fred/api-key", WithDecryption=True)["Parameter"]["Value"]


def raw(k, sid, **kw):
    q = {"series_id": sid, "api_key": k, "file_type": "json"}
    q.update({a: b for a, b in kw.items() if b})
    url = "https://api.stlouisfed.org/fred/series/observations?" + urllib.parse.urlencode(q)
    err = ""
    for i in range(4):
        try:
            with urllib.request.urlopen(url, timeout=60) as r:
                d = json.loads(r.read().decode())
            return [[o["date"], o["value"]] for o in d.get("observations", [])]
        except Exception as e:  # noqa: BLE001
            err = str(e).replace(k, "***")[:120]
            time.sleep(2 + 3 * i)
    raise RuntimeError("FRED %s: %s" % (sid, err))


def D(s):
    return dt.date.fromisoformat(s)


def nxt(label, f):
    d = D(label)
    if f in ("wef", "wew"):
        return d + dt.timedelta(days=7)
    m = {"m": 1, "q": 3, "sa": 6, "a": 12}[f]
    y, mo = d.year + (d.month - 1 + m) // 12, (d.month - 1 + m) % 12 + 1
    return dt.date(y, mo, 1)


def span(label, f):
    s = D(label)
    if f in ("wef", "wew"):
        return s - dt.timedelta(days=6), s
    e = nxt(label, f) - dt.timedelta(days=1)
    return s, e


PROBES = [
    ("DGS10", "2025-01-01", "", ["m", "q", "sa", "a", "wef"]),
    ("DGS10", "2025-01-01", "2026-11-30", ["q", "sa"]),
    ("DGS10", "2025-01-01", "2026-12-04", ["q"]),
    ("DGS10", "2025-01-01", "2026-12-08", ["q"]),
    ("DGS10", "2025-01-01", "2026-12-11", ["q"]),
    ("DGS10", "2025-01-01", "2026-11-13", ["q", "m"]),
    ("DGS10", "2025-01-01", "2026-09-16", ["q", "m"]),
    ("DGS10", "2025-01-01", "2026-09-15", ["m"]),
    ("SP500", "2025-01-01", "", ["m", "q", "sa", "a"]),
    ("DFF", "2025-01-01", "", ["m", "q", "sa", "a", "wef"]),
    ("CBBTCUSD", "2025-01-01", "", ["m", "q", "sa", "a"]),
    ("CBBTCUSD", "2025-01-01", "2026-12-17", ["m"]),
    ("CBBTCUSD", "2025-01-01", "2026-11-16", ["m"]),
    ("CBBTCUSD", "2025-01-01", "2026-11-15", ["m"]),
    ("WALCL", "2025-01-01", "2026-11-25", ["q"]),
    ("WALCL", "2025-01-01", "2026-11-18", ["q"]),
    ("WALCL", "2025-01-01", "2026-11-11", ["q"]),
    ("WALCL", "2025-01-01", "2026-11-04", ["q"]),
    ("WALCL", "2025-01-01", "2026-12-16", ["m"]),
    ("WALCL", "2025-01-01", "2026-12-23", ["m"]),
    ("WALCL", "2003-01-15", "2004-12-31", ["m", "q"]),
    ("WALCL", "2003-01-08", "2004-12-31", ["m"]),
    ("CPIAUCSL", "2020-01-01", "", ["q", "sa", "a"]),
    ("CPIAUCSL", "2020-02-01", "2021-12-31", ["q", "a"]),
    ("CPIAUCSL", "2020-03-01", "2021-12-31", ["q"]),
]

with report(NAME) as r:
    r.heading("FRED's rule for periods still filling")
    k = key()
    for sid, start, end, freqs in PROBES:
        nat = raw(k, sid, observation_start=start, observation_end=end)
        cut = "end " + (end or "latest")
        for f in freqs:
            agg = raw(k, sid, observation_start=start, observation_end=end, frequency=f, aggregation_method="avg")
            agg = [a for a in agg if a[1] not in (".", "")]
            if not agg:
                r.log("%s %s %s: FRED returned nothing" % (sid, f, cut)); continue
            first, last = agg[0][0], agg[-1][0]
            nl = nxt(last, f)
            s, e = span(nl.isoformat(), f)
            rows = [n for n in nat if s <= D(n[0]) <= e]
            good = [n for n in rows if n[1] not in (".", "")]
            cal = (e - s).days + 1
            wk = sum(1 for i in range(cal) if (s + dt.timedelta(days=i)).weekday() < 5)
            fs, fe = span(first, f)
            frows = [n for n in nat if fs <= D(n[0]) <= fe]
            fgood = [n for n in frows if n[1] not in (".", "")]
            r.log("%s %s %s: FRED first %s (native rows in it %d, values %d), last %s; next period %s..%s holds %d rows, %d values, calendar %d days %d weekdays; last native %s"
                  % (sid, f, cut, first, len(frows), len(fgood), last, s, e, len(rows), len(good), cal, wk, nat[-1][0] if nat else "-"))
            time.sleep(0.4)
    missing = [n[0] for n in raw(k, "DGS10", observation_start="2026-07-01") if n[1] in (".", "")]
    r.log("DGS10 '.' rows since 2026-07-01: %s" % missing)
