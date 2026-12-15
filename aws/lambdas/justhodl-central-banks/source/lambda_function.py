"""justhodl-central-banks -- every central bank's policy rate on one screen (the world interest rate probability and
central bank monitors of the big terminals): each bank's rate, its last move and the run of moves it belongs to, the
change over 3 and 12 months, the rate a year ago, its range since 1996, the real rate against the latest inflation
and against the IMF's inflation forecast for next year; and for the world as a whole, the share of banks hiking and
cutting each month since 1995, the economy-weighted average and the median rate, and the median real rate.

The United States comes first, then the other banks by the size of their economy (IMF, purchasing power).

Sources: BIS central bank policy rates (WS_CBPOL, daily) and BIS consumer prices (WS_LONG_CPI, change from a year
before), both asked whole once a day; economy sizes and the inflation forecasts from the site's economic forecasts
document (data/econ-forecasts.json, IMF World Economic Outlook). When BIS cannot be reached the last good copy kept
under data/central-banks/_bis/ is used and the page says so.
Writes data/central-banks.json, data/central-banks/history.json and data/central-banks/_state.json. Runs once a day.
No signal: a descriptive screen.
"""
from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
import gzip
import json
import os
import time
import urllib.request

import cb_core as C

ENGINE = "justhodl-central-banks"
VERSION = "1.0.1"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
DOC = "data/central-banks.json"
HIST = "data/central-banks/history.json"
STATE = "data/central-banks/_state.json"
KEPT = "data/central-banks/_bis/"
EF = "data/econ-forecasts.json"
UA = "justhodl-central-banks/1.0 (+https://justhodl.ai)"
BIS = "https://stats.bis.org/api/v1/data/"
FILES = {
    "policy": BIS + "WS_CBPOL/D../all?startPeriod=1995-01-01&detail=dataonly&format=csv",
    "cpi": BIS + "WS_LONG_CPI/M..771/all?startPeriod=1994-01&detail=dataonly&format=csv",
}
MIN_AREAS = 10
STALE_DAYS = 400
MOVES_YEARS = 6
SOURCES = [
    {"name": "BIS central bank policy rates", "url": "https://data.bis.org/topics/CBPOL", "note": "daily policy rate of each central bank, as the BIS records it"},
    {"name": "BIS consumer prices", "url": "https://data.bis.org/topics/CPI", "note": "change in consumer prices from a year before, monthly"},
    {"name": "IMF World Economic Outlook, via the JustHodl economic forecasts", "url": "/econ-forecasts.html", "note": "economy sizes (purchasing power) and next year's inflation forecast"},
]


def s3():
    import boto3
    return boto3.client("s3")


def get_raw(client, key):
    try:
        raw = client.get_object(Bucket=BUCKET, Key=key)["Body"].read()
        return gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw
    except Exception:  # noqa: BLE001
        return None


def get_json(client, key):
    raw = get_raw(client, key)
    try:
        return json.loads(raw) if raw else None
    except Exception:  # noqa: BLE001
        return None


def put_json(client, key, obj, gz=False, max_age=600):
    body = json.dumps(obj, separators=(",", ":"), allow_nan=False).encode()
    extra = {"ContentType": "application/json", "CacheControl": "public, max-age=%d" % max_age}
    if gz:
        body = gzip.compress(body)
        extra["ContentEncoding"] = "gzip"
    client.put_object(Bucket=BUCKET, Key=key, Body=body, **extra)


def http_text(url, timeout=90, tries=3):
    last = None
    for k in range(tries):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": UA, "Accept": "text/csv", "Accept-Encoding": "gzip"})
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                raw = resp.read()
                if raw[:2] == b"\x1f\x8b":
                    raw = gzip.decompress(raw)
                return raw.decode("utf-8")
        except Exception as e:  # noqa: BLE001
            last = e
            time.sleep(2 * (k + 1))
    raise last


def live_or_kept(client, name, status):
    """Ask BIS; keep a good answer; fall back to the kept copy."""
    try:
        text = http_text(FILES[name])
        parsed = C.parse_csv(text)
        if len(parsed) < MIN_AREAS:
            raise ValueError("only %d areas" % len(parsed))
        client.put_object(Bucket=BUCKET, Key=KEPT + name + ".csv.gz", Body=gzip.compress(text.encode()),
                          ContentType="text/csv", ContentEncoding="gzip")
        status[name] = "live"
        return parsed
    except Exception as e:  # noqa: BLE001
        raw = get_raw(client, KEPT + name + ".csv.gz")
        if raw:
            status[name] = "kept copy (BIS: %s)" % str(e)[:80]
            return C.parse_csv(raw.decode("utf-8"))
        status[name] = "missing (BIS: %s)" % str(e)[:80]
        return {}


def imf_inputs(ef):
    """PPP size and next year's inflation forecast by ISO3 (the euro area as the sum of its members)."""
    rows = {x.get("id"): x for x in ((ef or {}).get("imf") or {}).get("rows") or []}
    ppp = {k: v.get("ppp_bn") for k, v in rows.items() if v.get("ppp_bn")}
    ppp["EURO"] = round(sum(ppp.get(c) or 0 for c in C.EURO_MEMBERS), 1) or None
    infl = {}
    for k, v in rows.items():
        c = ((v.get("v") or {}).get("PCPIPCH") or {})
        if c.get("next") is not None:
            infl[k] = c["next"]
    return ppp, infl, (ef or {}).get("year")


def packed(ser, start, end):
    months = C.months_between(start, end)
    return {"start": start, "v": [C.r(ser.get(m), 3) for m in months]}


def lambda_handler(event=None, context=None):
    t0 = time.time()
    client = s3()
    status, notes = {}, []
    pol = live_or_kept(client, "policy", status)
    cpi = live_or_kept(client, "cpi", status)
    if not pol:
        raise RuntimeError("no policy rates: %s" % status)
    ppp, infl, ef_year = imf_inputs(get_json(client, EF))
    as_of = max(obs[-1][0] for a, obs in pol.items() if a in C.BANKS)
    cutoff = (date.fromisoformat(as_of) - timedelta(days=STALE_DAYS)).isoformat()

    rows, stale = [], []
    for area, obs in pol.items():
        if area not in C.BANKS or not obs:
            continue
        iso3 = C.BANKS[area][0]
        if obs[-1][0] < cutoff:
            if area in ("AR", "HR"):
                stale.append({"area": area, "country": C.BANKS[area][1], "bank": C.BANKS[area][2], "last": obs[-1][0],
                              "rate": C.r(obs[-1][1], 3), "why": "joined the euro in January 2023" if area == "HR" else "no figure from the BIS since then"})
            continue
        rows.append(C.bank_row(area, obs, cpi.get(area), infl.get(iso3), ppp.get(iso3), as_of))
    rows = C.order_rows(rows)

    monthly = {a: C.month_end(obs) for a, obs in pol.items() if a in C.BANKS}
    cpi_m = {a: C.month_end(obs) for a, obs in cpi.items()}
    weights = {a: ppp.get(C.BANKS[a][0]) for a in monthly}
    end = as_of[:7]
    skip = {(a, y) for a, obs in pol.items() if a in C.BANKS for y in C.noisy_years(C.moves(obs))}
    agg = C.aggregates(monthly, weights, cpi_m, C.months_between("1995-01", end), skip)
    summ = C.summary(rows, agg)

    us = next((x for x in rows if x["area"] == "US"), None)
    if us and abs((us["rate"] * 8) - round(us["rate"] * 8)) < 1e-6 and round(us["rate"] * 8) % 2 == 1:
        notes.append("For the Federal Reserve the BIS records the middle of its target range (%s%%)." % us["rate"])
    notes.append("A move is any change in the rate the bank sets. Banks whose BIS series is a market rate that moves "
                  "most days are marked and their moves are not counted.")
    notes.append("A month counts as a hike when the rate ended it at least 0.04 points higher than the month before, "
                  "and as a cut when it ended at least 0.04 points lower. Years in which a bank's BIS series changed more than "
                  "24 times are left out of these counts, since the series was then a market rate.")
    notes.append("The real rate is the policy rate minus the change in consumer prices from a year before, from the "
                  "latest BIS month; the forward real rate takes off the IMF's inflation forecast for %s instead." % (str(ef_year + 1) if ef_year else "next year"))
    notes.append("The weighted world rate weighs each bank by the size of its economy today (IMF, purchasing power); "
                  "before 1999 the euro countries count one by one. Countries with very high inflation, such as Turkey "
                  "and Argentina, pull the average up, so the median is shown beside it.")
    if any(v != "live" for v in status.values()):
        notes.append("BIS could not be reached on this run: " + "; ".join("%s %s" % kv for kv in status.items() if kv[1] != "live") + ".")

    doc = {
        "engine": ENGINE, "version": VERSION, "schema": "central-banks.v1",
        "generated": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "as_of": as_of, "imf_year": ef_year,
        "summary": summ, "rows": rows, "stale": stale,
        "euro_members": C.EURO_MEMBERS,
        "aggregates": {"fields": C.AGG_FIELDS, "rows": agg},
        "status": status, "notes": notes, "sources": SOURCES,
    }
    since = (date.fromisoformat(as_of) - timedelta(days=365 * MOVES_YEARS)).isoformat()
    hist = {"generated": doc["generated"], "as_of": as_of, "monthly": {}, "cpi": {}, "moves": {}}
    for a, ser in monthly.items():
        ks = sorted(ser)
        hist["monthly"][a] = packed(ser, ks[0], ks[-1])
    for a, ser in cpi_m.items():
        ks = sorted(k for k in ser if k >= "1995-01")
        if ks and (a in C.BANKS):
            hist["cpi"][a] = packed(ser, ks[0], ks[-1])
    for x in rows:
        if x.get("market"):
            continue
        obs = pol[x["area"]]
        mv = [m for m in C.moves(obs) if m[0] >= since]
        hist["moves"][x["area"]] = {"from": since, "start": C.r(C.value_on(obs, since), 3), "moves": [[d, C.r(b, 3)] for d, a, b in mv]}

    put_json(client, HIST, hist, gz=True)
    put_json(client, DOC, doc)
    state = {"engine": ENGINE, "version": VERSION, "ran": doc["generated"], "seconds": round(time.time() - t0, 1),
             "status": status, "banks": len(rows), "as_of": as_of}
    put_json(client, STATE, state, max_age=60)
    return {"ok": True, "banks": len(rows), "as_of": as_of, "status": status, "seconds": state["seconds"]}
