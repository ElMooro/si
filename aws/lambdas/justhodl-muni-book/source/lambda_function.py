"""justhodl-muni-book - US municipal bond yields (Bloomberg MUNI / muni curves for JustHodl).

Khalid, 2026-12-30 03:24 UTC: "Keep adding all the features from Bloomberg that my system dont have yet and dont stop until you
add all of them one by one". MSRB's EMMA terms bar automated reading and storing, so the yields come from the public daily
holdings of the iShares National Muni Bond fund (MUB, BlackRock's product data service, the same one justhodl-em-baskets and
justhodl-corp-bonds read): about 8,000 investment-grade tax-exempt bonds with their yield to worst and maturity.
  Month-end holdings since October 2007 are banked privately once (muni-book-bank/v1/m/), a few dozen months a run until done;
  the newest day is read every run. Treasury yields at each tenor come from FRED for the muni/Treasury ratio.
Writes data/muni-book.json.
"""
from __future__ import annotations

try:  # the site's sign-in door (aws/shared/jh_pass)
    import jh_pass  # noqa: F401
except Exception:  # noqa: BLE001
    pass
from datetime import date, datetime, timedelta, timezone
import gzip
import json
import os
import time
import urllib.parse
import urllib.request

import mu_build as B

ENGINE = "justhodl-muni-book"
VERSION = "1.0.0"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
DOC = "data/muni-book.json"
STATE = "muni-book-bank/v1/_state.json"
MONTH = "muni-book-bank/v1/m/%s.json.gz"
API = ("https://www.blackrock.com/varnish-api/blk-one01-product-data/product-data/api/v2/get-product-data?appType=PRODUCT_PAGE"
       "&appSubType=ISHARES&targetSite=us-ishares&locale=en_US&portfolioId=239766&userType=individual&component=holdings")
FRED = "https://api.stlouisfed.org/fred/series/observations?"
FIRST = "2007-10"
UA = "Mozilla/5.0 (JustHodl-MuniBook/1.0)"
SOURCE = [{"name": "iShares National Muni Bond ETF (MUB): BlackRock's daily published holdings, yields to worst and maturities", "url": "https://www.ishares.com/us/products/239766/"},
          {"name": "US Treasury constant maturity yields through FRED (Federal Reserve H.15)", "url": "https://fred.stlouisfed.org/series/DGS10"}]


def secret(names, params):
    try:
        from managed_secret import managed_secret
        return managed_secret(names, params) or ""
    except Exception:  # noqa: BLE001
        return ""


def s3():
    import boto3
    return boto3.client("s3")


def get_json(client, key):
    try:
        raw = client.get_object(Bucket=BUCKET, Key=key)["Body"].read()
    except Exception:  # noqa: BLE001
        return None
    if raw[:2] == b"\x1f\x8b":
        raw = gzip.decompress(raw)
    try:
        return json.loads(raw)
    except Exception:  # noqa: BLE001
        return None


def put_json(client, key, obj, gz=True, max_age=3600):
    body = json.dumps(obj, separators=(",", ":"), allow_nan=False).encode()
    extra = {"ContentType": "application/json", "CacheControl": "max-age=%d" % max_age}
    if gz:
        body = gzip.compress(body, 6)
        extra["ContentEncoding"] = "gzip"
    client.put_object(Bucket=BUCKET, Key=key, Body=body, **extra)
    return len(body)


def fetch(url, timeout=60, tries=3):
    last = None
    for k in range(tries):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": UA, "Accept": "application/json"})
            with urllib.request.urlopen(req, timeout=timeout) as r:
                return r.read()
        except Exception as e:  # noqa: BLE001
            last = e
            time.sleep(2 * (k + 1))
    raise last


def holdings(day=None):
    """(day, rows) for the fund on a date (YYYY-MM-DD) or the newest day"""
    url = API + ("&asOfDate=" + day.replace("-", "") if day else "")
    return B.rows(json.loads(fetch(url)))


def month_end(month, last_day):
    """the fund's holdings on the last working day of a month: tries the calendar month end and up to five days before"""
    d = date.fromisoformat(last_day)
    for _ in range(6):
        if d.weekday() < 5:
            try:
                day, rs = holdings(d.isoformat())
                if day and day[:7] == month and rs:
                    return day, rs
            except Exception:  # noqa: BLE001
                pass
        d -= timedelta(days=1)
    return None, []


def treasury(key, log):
    """{years: {day: yield}} for the Treasury constant maturities since 2007"""
    out = {}
    if not key:
        log("no FRED key: ratios left blank")
        return out
    for yrs, sid in B.TREASURY.items():
        try:
            d = json.loads(fetch(FRED + urllib.parse.urlencode({"series_id": sid, "api_key": key, "file_type": "json", "observation_start": "2007-09-01"})))
            out[yrs] = {o["date"]: float(o["value"]) for o in d.get("observations") or [] if o.get("value") not in (".", None, "")}
        except Exception as e:  # noqa: BLE001
            log("FRED %s: %s" % (sid, type(e).__name__))
    return out


def on_day(series, day):
    """each tenor's Treasury yield on the day, or the last one before it within a week"""
    out = {}
    d = date.fromisoformat(day)
    for yrs, s in series.items():
        for k in range(8):
            v = s.get((d - timedelta(days=k)).isoformat())
            if v is not None:
                out[yrs] = v
                break
    return out


def run(event=None, context=None, log=print):
    event = event or {}
    t0 = time.time()
    budget = 780.0
    if context is not None and hasattr(context, "get_remaining_time_in_millis"):
        budget = min(budget, context.get_remaining_time_in_millis() / 1000.0 - 60)
    client = s3()
    now = datetime.now(timezone.utc)
    today = now.date()
    state = get_json(client, STATE) or {}
    have = state.get("months") or {}
    done_now, missing = [], []
    for month, last_day in B.month_ends(FIRST, today):
        if (month in have and have[month].get("rows")) or month in (state.get("empty") or []):
            continue
        if time.time() - t0 > budget * 0.6:
            break
        day, rs = month_end(month, last_day)
        if rs:
            put_json(client, MONTH % month, {"day": day, "rows": rs})
            have[month] = {"day": day, "rows": len(rs)}
            done_now.append(month)
        else:
            missing.append(month)
            state.setdefault("empty", [])
            if month not in state["empty"] and month < (today - timedelta(days=45)).isoformat()[:7]:
                state["empty"].append(month)
    state.update({"engine": ENGINE, "version": VERSION, "months": have, "updated_at": now.isoformat(timespec="seconds")})
    put_json(client, STATE, state, gz=False, max_age=0)
    log("months: %d banked, %d read now, %d missing %s" % (len(have), len(done_now), len(missing), missing[:6]))

    day, rs = holdings()
    if not rs:
        raise RuntimeError("no holdings for the newest day")
    log("newest day %s: %d bonds" % (day, len(rs)))
    tsy = treasury(secret(("FRED_API_KEY", "FRED_KEY"), ("/justhodl/fred/api-key",)), log)
    cv = B.curve(rs)
    t_now = on_day(tsy, day)
    hist = []
    for month in sorted(have):
        m = get_json(client, MONTH % month)
        if m and m.get("rows"):
            hist.append(B.month_row(m["day"], m["rows"], on_day(tsy, m["day"])))
    if not hist or hist[-1][0][:7] != day[:7]:
        hist.append(B.month_row(day, rs, t_now))
    else:
        hist[-1] = B.month_row(day, rs, t_now) if day > hist[-1][0] else hist[-1]
    ratios = B.ratios(cv, t_now)
    unknown = sum(r[6] for r in rs if r[0] == "?") / max(1, sum(r[6] for r in rs))
    states = B.groups(rs, 0, cv)
    for s in states:
        s.append(B.STATE_NAMES.get(s[0], s[0]))
    doc = {
        "engine": ENGINE, "version": VERSION, "generated_at": now.isoformat(timespec="seconds"), "as_of": day,
        "bonds": len(rs), "yield_all": B._wavg(rs), "tax_rate": B.TOP_RATE,
        "curve": [c + [B.tax_equiv(c[1]), t_now.get(c[0])] for c in cv],
        "curve_cols": ["years", "yield", "bonds", "value", "taxable_equivalent", "treasury"],
        "ratios": {str(k): v for k, v in ratios.items()},
        "history": hist, "history_cols": ["day", "bonds", "yield_all", "y1", "y5", "y10", "y20", "y30", "ratio10", "ratio30", "slope_bp"],
        "yoy10": B.yoy(hist, 5),
        "states": states, "state_cols": ["code", "bonds", "share", "yield", "years", "y10", "gap10_bp", "name"],
        "sectors": B.groups(rs, 1, cv), "sector_cols": ["sector", "bonds", "share", "yield", "years", "y10", "gap10_bp"],
        "coverage": {"months_banked": len(have), "first_month": min(have) if have else None, "read_now": done_now, "missing": missing[:24],
                     "state_unknown_share": round(100 * unknown, 1), "treasury_read": sorted(tsy)},
        "source": SOURCE,
        "method": ["Each bond's yield is its yield to worst as BlackRock prints it (to maturity when worst is blank); averages weigh each bond by its market value in the fund.",
                   "Maturity buckets: under 2, 2-4, 4-6, 6-8, 8-12, 12-17, 17-22 and 22 or more years, shown at 1, 3, 5, 7, 10, 15, 20 and 30; a bucket needs 5 bonds.",
                   "Muni/Treasury ratio: the bucket's yield as a share of the Treasury yield of the same tenor that day.",
                   "Taxable-equivalent yield at a %.1f%% federal rate (37%% plus the 3.8%% investment income tax); state tax not counted." % B.TOP_RATE,
                   "The state comes from the issuer's name as the fund lists it."],
        "limitations": ["These are the bonds of one index fund (investment grade, tax-exempt, mostly AA), not every muni trade; MSRB's trade data is closed to automated reading.",
                        "The fund held few bonds in its first year (56 at the end of 2007), so early points are rough or blank."],
    }
    doc["read"] = B.read_line(doc)
    size = put_json(client, DOC, doc, max_age=1800)
    log("wrote %d bytes in %.1f s" % (size, time.time() - t0))
    return {"engine": ENGINE, "version": VERSION, "ok": True, "day": day, "bonds": len(rs), "months_banked": len(have), "read_now": len(done_now),
            "missing": missing[:12], "left": len([m for m, _ in B.month_ends(FIRST, today) if m not in have and m not in (state.get("empty") or [])]),
            "doc_bytes": size, "elapsed_seconds": round(time.time() - t0, 1)}


def lambda_handler(event, context):
    return run(event, context)
