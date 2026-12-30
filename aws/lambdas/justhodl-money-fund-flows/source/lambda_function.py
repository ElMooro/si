"""justhodl-money-fund-flows - money going in and out of US money market funds, by week, month, quarter and year.

Khalid, 2026-12-30: "In this engine you should also add inflows and outflows in and out of the money market fund" (the Inflows and
outflows page).

Four official counts, each used for what it alone can give:
  the funds' own monthly filings with the SEC (Form N-MFP, banked by justhodl-sec-datasets): money put in and taken out of every
  fund since November 2010, by month, by week from October 2016 and by day from June 2024; a month arrives about five weeks after it ends;
  the industry's weekly release (Investment Company Institute, brought by the ICI release lane): what the funds hold each Wednesday,
  the newest weeks, its monthly net new cash flow without interest, and its yearly tables since 1984;
  the Federal Reserve's weekly and monthly fund levels since 1980 and 1974, and its quarterly transactions since 1946;
  the S&P 500's closes.
Nothing is estimated from prices. A figure that is a change in assets (interest included) says so.

Reads each SEC file once and keeps what it needs in a private bank, money-fund-flows-bank/v1/, with the last good answer of every
source, so a source that does not answer costs a day and not the page.
Writes data/money-fund-flows.json and data/money-fund-flows/history.json.  Starts nothing, logs no signal."""
try:  # FRED first, the publisher's own number when FRED is missing or late (aws/shared/direct_stand_in)
    import direct_stand_in  # noqa: F401
except Exception:  # noqa: BLE001 - it never blocks the engine
    pass
import gzip
import io
import json
import os
import time
import urllib.error
import urllib.request
import zipfile
from datetime import datetime, timezone

import mf_build as B
import mf_read as R

ENGINE, VERSION = "justhodl-money-fund-flows", "1.0.1"
BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
DOC, HIST, BANK = "data/money-fund-flows.json", "data/money-fund-flows/history.json", "money-fund-flows-bank/v1/"
FILES, FEED, SPX = "data/warm/sec-datasets/manifest.json", "data/ici-fund-flows.json", "data/quant-tools/spx.json"
FRED = "https://api.stlouisfed.org/fred/series/observations?file_type=json&series_id=%s&api_key=%s"
SERIES = ("WRMFNS", "WIMFNS", "RMFNS", "IMFNS", "MMMFFAQ027S", "BOGZ1FU634090005Q", "BOGZ1FU634090005A")
UA = {"User-Agent": "Mozilla/5.0 (compatible; JustHodl-research/1.0)", "Accept-Encoding": "gzip"}
SOURCES = [
    {"name": "SEC, Form N-MFP data sets", "what": "money put in and taken out, every fund, since November 2010", "url": "https://www.sec.gov/data-research/sec-markets-data/dera-form-n-mfp-data-sets"},
    {"name": "Investment Company Institute", "what": "weekly fund assets, monthly and yearly net new cash flow", "url": "https://www.ici.org/research/stats/mmf"},
    {"name": "Federal Reserve", "what": "weekly fund levels since 1980 (H.6), quarterly transactions since 1946 (Z.1)", "url": "https://www.federalreserve.gov/releases/h6/"}]


def client():
    import boto3
    return boto3.client("s3", region_name="us-east-1")


def get_json(s3, key):
    try:
        b = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
        return json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)
    except Exception:  # noqa: BLE001
        return None


def put_json(s3, key, doc, encoded=True, age=300):
    b = gzip.compress(json.dumps(doc, separators=(",", ":"), allow_nan=False).encode(), 6)
    kw = {"ContentType": "application/json" if encoded else "application/gzip", "CacheControl": "max-age=%d" % age}
    if encoded:
        kw["ContentEncoding"] = "gzip"
    s3.put_object(Bucket=BUCKET, Key=key, Body=b, **kw)
    return len(b)


def http(url, timeout=40, tries=3):
    err = None
    for k in range(tries):
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=timeout) as r:
                b = r.read()
                return gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b
        except urllib.error.HTTPError as ex:
            err = RuntimeError("HTTP %d" % ex.code)                # the address holds a key: never in a message
            if ex.code in (400, 401, 403, 404):
                break
        except Exception as ex:  # noqa: BLE001
            err = RuntimeError(type(ex).__name__)
        time.sleep(2 * (k + 1))
    raise err


def fred_key():
    from managed_secret import managed_secret
    return managed_secret(("FRED_API_KEY", "FRED_KEY"), ("/justhodl/fred/api-key",))


def filings(s3, notes, left=lambda: 600.0):
    """every fund filing the SEC has published, newest per fund and month; a file is read once and again only when the SEC changed it"""
    man = ((get_json(s3, FILES) or {}).get("sets") or {}).get("nmfp", {}).get("files") or {}
    files = {n: r for n, r in man.items() if "#" not in n and r.get("key")}
    bank = get_json(s3, BANK + "filings.json.gz") or {"files": {}, "rows": {}}
    todo = [n for n, r in files.items() if bank["files"].get(n) != r.get("sha256") or n not in bank["rows"]]
    read = 0
    for n in sorted(todo, key=lambda n: files[n].get("period") or n, reverse=True):
        if left() < 120:
            notes["filings"] = "%d of %d files still to read, the next run goes on" % (len(todo) - read, len(files))
            break
        try:
            raw = s3.get_object(Bucket=BUCKET, Key=files[n]["key"])["Body"].read()
            bank["rows"][n] = R.filings(zipfile.ZipFile(io.BytesIO(raw)))
            bank["files"][n] = files[n].get("sha256")
            read += 1
        except Exception as ex:  # noqa: BLE001 - one file that can't be read keeps its last good copy
            notes["filings " + n] = "not read (%s)" % type(ex).__name__
    if read:
        put_json(s3, BANK + "filings.json.gz", bank, encoded=False)
    return R.newest([r for v in bank["rows"].values() for r in v]), {"files": len(bank["rows"]), "read_now": read, "newest_file": max((r.get("period") or "" for r in files.values()), default=None)}


def fred(s3, notes):
    key, out, bank = None, {}, get_json(s3, BANK + "fred.json.gz") or {}
    try:
        key = fred_key()
    except Exception as ex:  # noqa: BLE001
        notes["FRED"] = "no key (%s)" % type(ex).__name__
    for sid in SERIES:
        try:
            obs = json.loads(http(FRED % (sid, key)))["observations"] if key else []
            v = [[x["date"], float(x["value"])] for x in obs if x.get("value") not in (None, "", ".")]
            if len(v) < .9 * len(bank.get(sid) or []) or not v:
                raise ValueError("shorter than the kept copy")
            out[sid] = v
        except Exception as ex:  # noqa: BLE001
            out[sid] = bank.get(sid) or []
            notes[sid] = "not read today (%s), kept copy used" % str(ex)[:60]
        time.sleep(.3)
    if any(out[s] != bank.get(s) for s in SERIES):
        put_json(s3, BANK + "fred.json.gz", out, encoded=False)
    return out


def documents(by_month, ser, feed, more, spx, now, notes, src):
    filed, repair = B.months(by_month)
    ici = R.ici_weeks(feed, (more or {}).get("weeks"))
    monthly = B.monthly_line(filed, ser)
    weekly = B.weekly_line(B.weeks(by_month), ser, ici)
    quarterly, yearly = B.quarterly_line(monthly, ser), B.yearly_line(monthly, ser, more)
    brd = B.board(weekly, monthly, ici, ser, spx)
    last = max(filed)
    rel = (more or {}).get("release")
    new = {"m": rel["m"], **{k: {n: B.r2(v) for n, v in rel[k].items()} for k in ("all", "taxable", "tax_exempt") if k in rel}} if rel else None
    doc = {
        "engine": ENGINE, "version": VERSION, "generated_at": now.isoformat(timespec="seconds"), "unit": "billions of dollars",
        "board": brd, "reading": B.reading(weekly, monthly, brd), "new_money": new,
        "filed": {"month": last, "funds": filed[last]["funds"], "silent": filed[last]["silent"], "est": round(100 * filed[last]["est"], 1), "replaced": repair["replaced"], "check": B.against_fed(filed, ser)},
        "test": B.test(monthly, spx) if spx else None, "spikes": B.spikes(monthly, spx) if spx else None,
        "yearly": [r for r in yearly if r[0] >= "1984"],
        "freshness": {"week": brd["week"], "month": last, "release_month": rel["m"] if rel else None, "fed_quarter": (ser.get("BOGZ1FU634090005Q") or [["-"]])[-1][0][:7], "spx": spx["d"][-1] if spx else None},
        "sources": SOURCES, "notes": notes, "files": src}
    pw, pm = B.closes(spx, [r[0] for r in weekly]) if spx else {}, B.closes(spx, [B.last_day(r[0]) for r in monthly]) if spx else {}
    hist = {
        "engine": ENGINE, "generated_at": doc["generated_at"], "unit": "billions of dollars",
        "cols": {"w": ["d", "all", "government", "prime", "tax_exempt", "retail", "institutional", "assets", "measure", "spx"],
                 "m": ["m", "all", "government", "prime", "tax_exempt", "retail", "institutional", "a_all", "a_government", "a_prime", "a_tax_exempt", "a_retail", "a_institutional", "est", "measure", "spx"],
                 "q": ["q", "all", "government", "prime", "tax_exempt", "assets", "measure", "whole"], "y": ["y", "all", "assets", "new", "interest", "months", "new_months"]},
        "w": [r + [pw.get(r[0])] for r in weekly], "m": [r + [pm.get(B.last_day(r[0]))] for r in monthly], "q": quarterly, "y": yearly}
    return doc, hist


def lambda_handler(event, context):
    t0, s3, notes, now = time.time(), client(), {}, datetime.now(timezone.utc)
    left = (lambda: context.get_remaining_time_in_millis() / 1000) if hasattr(context, "get_remaining_time_in_millis") else (lambda: 600.0)
    by_month, src = filings(s3, notes, left)
    if not by_month:
        raise RuntimeError("no money fund filing could be read")
    ser = fred(s3, notes)
    feed, more, spx = get_json(s3, FEED), get_json(s3, BANK + "ici.json.gz"), get_json(s3, SPX)
    if not (feed or more):
        notes["industry weeks"] = "not found"
    doc, hist = documents(by_month, ser, feed, more, spx, now, notes, src)
    if not doc["board"]["week"] or not doc["board"]["rows"]:
        raise RuntimeError("no weekly reading: the last good document stays")
    size = put_json(s3, DOC, doc), put_json(s3, HIST, hist)
    out = {"ok": True, "week": doc["board"]["week"], "month": doc["board"]["month"], "weeks": len(hist["w"]), "months": len(hist["m"]), "bytes": size, "read_now": src["read_now"], "notes": notes, "seconds": round(time.time() - t0, 1)}
    print(json.dumps(out))
    return out
