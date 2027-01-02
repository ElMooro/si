#!/usr/bin/env python3
"""Keep the chart's US stock/ETF market banks current (Khalid 2026-10-06: "data has always to stay fresh").

Why this exists: the nightly justhodl-tv-bars universe refresh contacts TradingView first; since the
2026-10-04 custody change a TradingView upgrade refusal (HTTP 400) ends the whole batch with no
fallback, so every bank stopped at 2026-10-02. That rule is left untouched. This job does not contact
TradingView or Yahoo at all: it appends missing sessions to US-listed banks from Polygon's grouped-daily
endpoint -- the same licensed source and API key the approved justhodl-polygon-daily-snapshot (APR-0001)
already uses -- and labels every appended bar "polygon-grouped-daily:<date>".

Rules (append-only, provenance kept):
  * only US-listed banks (US:, NASDAQ:, NYSE:, AMEX:, ARCA:, NYSEARCA:, BATS:, CBOE:, OTC:) are touched;
  * only sessions strictly after the bank's last bar are added -- existing rows are never revised;
  * the bar timestamp follows the bank's own convention (09:30 America/New_York, as the banks already use);
  * identity guard: the first appended close must be within 0.6x-1.6x of the bank's last close, otherwise
    the symbol is skipped and reported (a different instrument or an unadjusted split is never spliced);
  * merged through market_history_integrity.merged_document (bar validation + per-bar source labels).

Usage:  python3 scripts/refresh_market_banks.py [--days 7] [--dry-run] [--only SYM,SYM]
Needs AWS credentials (S3 read/write on the live bucket, SSM read of /justhodl/polygon/api-key).
"""
import argparse
import gzip
import math
import json
import os
import re
import sys
import time
import urllib.request
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "aws", "shared"))
sys.path.insert(0, os.path.join(HERE, "..", "aws", "lambdas", "justhodl-tv-bars", "source"))
from market_history_integrity import merged_document, read_bank, valid_bar  # noqa: E402
import split_heal  # noqa: E402

BUCKET = os.environ.get("S3_BUCKET", "justhodl-dashboard-live")
INDEX_KEY = "data/warm/tv-bars/universe/_index.json"
US_PREFIXES = ("US", "NASDAQ", "NYSE", "AMEX", "ARCA", "NYSEARCA", "BATS", "CBOE", "OTC")
NY = ZoneInfo("America/New_York")


def us_ticker(sym):
    """'NASDAQ:AAPL' -> 'AAPL'; non-US or spread/expression symbols -> None."""
    if ":" not in sym:
        return None
    ex, core = sym.split(":", 1)
    if ex.upper() not in US_PREFIXES:
        return None
    core = core.upper()
    return core if re.fullmatch(r"[A-Z][A-Z0-9.]{0,9}", core) else None


def session_ts(day):
    """Bank convention: one bar per session stamped at the 09:30 New York open (13:30/14:30 UTC)."""
    d = datetime.strptime(day, "%Y-%m-%d").replace(hour=9, minute=30, tzinfo=NY)
    return int(d.timestamp())


def day_of(row):
    return datetime.fromtimestamp(row[0], tz=NY).strftime("%Y-%m-%d")


def polygon_row(day, r):
    """Polygon grouped-daily result -> bank row [ts, o, h, l, c, v] or None if invalid."""
    try:
        row = [session_ts(day), float(r["o"]), float(r["h"]), float(r["l"]), float(r["c"]),
               float(r["v"]) if r.get("v") is not None else None]
    except (KeyError, TypeError, ValueError):
        return None
    return row if valid_bar(row) else None


# 2026-12-24: nine banks (SOXX, ITA, QUAL, DXJ, ...) had stood still since the day their shares split: the first new close was a
# third of the last one, so the identity guard refused it, that day and every day after. A split the calendar has on record now
# puts the older bars on today's share count first; a jump nobody recorded is still refused.
def on_todays_shares(bars, ticker, recorded, applied=()):
    """(bars, splits found). A split on record counts where the close moved, over that day, nearer to the split's own size than to
    no change at all (SOXX split 3 for 1 on a day it also fell 12%). Bars that need nothing come back as they are."""
    out, found, done = bars, [], {x["date"] for x in applied}
    for day, factor in sorted((recorded or {"by": {}})["by"].get(ticker, ())):
        if day in done or 0.8 < factor < 1.25:
            continue
        j = next((i for i, b in enumerate(out) if day_of(b) >= day), 0)
        if not j or not out[j - 1][4] or not out[j][4]:
            continue
        off = abs(math.log(out[j][4] / out[j - 1][4] / factor))
        if off > min(0.26, abs(math.log(factor)) / 2):
            continue
        out = [b if i >= j else [b[0]] + [round(x * factor, 6) for x in b[1:5]] + [round(v / factor, 2) if v else v for v in b[5:6]] + list(b[6:])
               for i, b in enumerate(out)]
        found.append({"date": day, "factor": round(factor, 6)})
    return out, found


def fill_inside(doc, sessions, ticker):
    """Sessions the bank skipped between two bars it holds (BITO had none from 2026-11-18 to 2026-12-04). Filled only where the
    whole-market file gives the bank's own close on the bars either side of the hole."""
    bars = doc.get("bars") or []
    have = {day_of(b): b[4] for b in bars}
    if not have:
        return []
    held, rows = sorted(have), []
    same = lambda d: d in sessions and ticker in sessions[d] and have[d] and abs(sessions[d][ticker]["c"] / have[d] - 1) < 0.02
    for d in sorted(sessions):
        if d in have or not held[0] < d < held[-1] or ticker not in sessions[d]:
            continue
        if same(max(x for x in held if x < d)) and same(min(x for x in held if x > d)):
            row = polygon_row(d, sessions[d][ticker])
            if row:
                rows.append(row)
    return rows


# 2026-12-24: the three coin banks came from Yahoo through the TradingView feed, which has been still since Oct 4: they still said
# bitcoin 84,826 with the coin at 47,976. The coin files the bucket already keeps carry them on.
COIN_BANKS = {"COINBASE:BTCUSD": "BTC", "X:BTCUSD": "BTC", "COINBASE:ETHUSD": "ETH"}
COIN_KEY = "data/warm/katlin/crypto-bars/%s.json.gz"


def coin_rows(doc, coin, today):
    """(rows for a coin bank, reason): finished UTC days from its last bar on (that bar was read in the middle of its day). Only where
    the coin file gives the bank's own closes on the days before. Volume is left out: the bank counts dollars, the file coins."""
    bars, days = doc.get("bars") or [], {str(r[0])[:10]: r for r in coin or [] if str(r[0])[:10] < today}
    utc = lambda b: datetime.fromtimestamp(b[0], tz=timezone.utc).strftime("%Y-%m-%d")
    if len(bars) < 40 or not days:
        return [], "no coin file"
    gaps = sorted(abs(days[utc(b)][4] / b[4] - 1) for b in bars[-31:-1] if utc(b) in days and b[4])
    if len(gaps) < 20 or gaps[len(gaps) // 2] > 0.005:
        return [], "the coin file is not this coin's price"
    last, out = utc(bars[-1]), []
    for d in sorted(days):
        if d < last or (d == last and abs(days[d][4] / bars[-1][4] - 1) < 0.005):
            continue
        r = [int(datetime.strptime(d, "%Y-%m-%d").replace(tzinfo=timezone.utc).timestamp())] + [float(x) for x in days[d][1:5]] + [None]
        if valid_bar(r):
            out.append(r)
    return out, "append %d" % len(out) if out else "current"


def plan_append(doc, sessions, ticker, earliest=None, missing=(), recorded=None):
    """New rows for one bank: sessions after its last bar, identity-guarded. Returns (rows, reason)."""
    bars = doc.get("bars") or []
    if not bars:
        return [], "empty bank"
    last_ts, last_close = bars[-1][0], bars[-1][4]
    last_day = datetime.fromtimestamp(last_ts, tz=NY).strftime("%Y-%m-%d")
    rows = []
    hole = min((d for d in missing if d > last_day), default=None)
    for day in sorted(sessions):
        if day <= last_day:
            continue
        if hole and day > hole:
            break                        # a session nobody could give: the ones after it wait for it
        r = sessions[day].get(ticker)
        if r is None:
            continue
        row = polygon_row(day, r)
        if row:
            rows.append(row)
    if not rows:
        return [], "current" if last_day >= max(sessions or [""]) else "waiting for %s" % hole if hole else "no polygon rows"
    # never leave a hole: every weekday between the bank's last bar and the first new row must have been fetched
    # (a fetched weekday with no row is a holiday or a halt, not a hole)
    if earliest:
        first_day = datetime.fromtimestamp(rows[0][0], tz=NY).date()
        d = datetime.strptime(last_day, "%Y-%m-%d").date() + timedelta(days=1)
        while d < first_day:
            if d.weekday() < 5 and d.strftime("%Y-%m-%d") < earliest:
                return [], "gap: sessions before %s not fetched (raise --days)" % earliest
            d += timedelta(days=1)
    healed, _ = on_todays_shares([list(b) for b in bars[-10:]] + rows, ticker, recorded, doc.get("splits_applied") or ())
    last_close, first_close = healed[len(healed) - len(rows) - 1][4], healed[-len(rows)][4]
    ratio = first_close / last_close if last_close else 0
    if not 0.6 <= ratio <= 1.6:
        return [], "identity guard: close %.4g vs bank %.4g" % (rows[0][4], last_close)
    return rows, "append %d" % len(rows)


def trading_days(n, today=None):
    d = (today or datetime.now(NY)).date()
    out = []
    while len(out) < n:
        if d.weekday() < 5:
            out.append(d.strftime("%Y-%m-%d"))
        d -= timedelta(days=1)
    return out


def fetch_grouped(day, key):
    url = ("https://api.polygon.io/v2/aggs/grouped/locale/us/market/stocks/%s?adjusted=true&include_otc=true&apiKey=%s"
           % (day, key))
    with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": "justhodl/1.0"}), timeout=90) as r:
        data = json.loads(r.read())
    return {x["T"]: x for x in (data.get("results") or []) if x.get("T")}


# 2026-12-24: the run of Dec 23's close was refused on every date (HTTP 429: 25 questions in a few seconds on a plan that allows
# five a minute) and no bank moved. The warehouse holds the same whole-market files, so they are read first; the provider is asked
# only for a session that is not there yet, slowly, and not again after a refusal.
GROUPED_KEY = "data/warm/polygon-full/grouped/%s/%s.json.gz"
US_EOD_MANIFEST = "data/warm/us-eod/manifest.json"
WHOLE_MARKET_MIN = 5000
CALL_GAP_S = 13
STAND_IN = "fmp-eod-bulk:stand-in"


def warehouse_json(s3, key):
    try:
        raw = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
        return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
    except Exception:  # noqa: BLE001
        return None


def warehouse_grouped(s3, day):
    """One session's whole-market file as the warehouse holds it: ({ticker: row}, stand_in), or (None, False)."""
    doc = warehouse_json(s3, GROUPED_KEY % (day[:4], day))
    rows = {x["T"]: x for x in (doc or {}).get("results") or [] if isinstance(x, dict) and x.get("T")} if isinstance(doc, dict) else {}
    return (rows, bool(doc.get("stand_in"))) if len(rows) >= WHOLE_MARKET_MIN else (None, False)


def gather_sessions(s3, days, key, ask=None, sleep=time.sleep):
    """-> ({day: rows}, days that came from the stand-in, days nobody could give). A day the provider answers with no rows, or the
    warehouse calls no session, is a holiday. days newest first."""
    ask = ask or fetch_grouped
    none = set((warehouse_json(s3, US_EOD_MANIFEST) or {}).get("no_session") or [])
    sessions, stand_in, asked, missing, refused = {}, set(), [], set(), False
    for day in days:
        rows, stand = warehouse_grouped(s3, day)
        if rows is None and day not in none and key and not refused:
            if asked:
                sleep(CALL_GAP_S)
            asked.append(day)
            try:
                rows = ask(day, key)
            except Exception as e:  # noqa: BLE001
                refused = True
                print("grouped %s: %s %s" % (day, type(e).__name__, str(e)[:80]))
        if rows is None and day not in none:
            missing.add(day)
        if rows:
            sessions[day] = rows
            if stand:
                stand_in.add(day)
        print("grouped %s: %d tickers%s" % (day, len(rows or {}), " (warehouse)" if rows and day not in asked else ""))
    return sessions, stand_in, missing


def refresh_series_cache(s3, sym, t, bkey, rows, label, dry_run=False, whole=False, utc=False):
    """The symbol directory serves /quote and /series from data/series-cache/ (up to 10 days old). Append the same
    new bars to any cache entry built from this bank so quotes and charts move with the bank; entries built from
    any other source are left alone. whole=True: older bars of the bank changed too (a split, a filled gap), so a copy of it is
    written again from the bank."""
    import hashlib
    done = []
    venues = [v + ":" + t.upper() for v in ("NYSE", "NASDAQ", "AMEX", "NYSEARCA", "ARCA", "BATS", "CBOE", "US")]
    for sid in dict.fromkeys([sym, sym.upper(), t, t.upper(), "tv:" + sym] + venues):
        h = hashlib.sha1(sid.encode()).hexdigest()
        ck = "data/series-cache/%s/%s.json" % (h[:2], h)
        try:
            c = json.loads(s3.get_object(Bucket=BUCKET, Key=ck)["Body"].read())
        except Exception:  # noqa: BLE001
            continue
        if not isinstance(c.get("obs"), list) or not c["obs"]:
            continue
        last = c["obs"][-1][0]
        src = str(c.get("source") or "")
        own = isinstance(c.get("ohlc"), list) and (src.endswith(bkey) or src.startswith("warehouse:tv-bars"))
        if own and not whole and not utc:      # a copy left on the share count of before a split (EMBJ) is out of step with its bank
            held = {day_of(r): r[4] for r in rows[-400:]}
            whole_here = any(x[1] and x[0] in held and abs(held[x[0]] / x[1] - 1) > 0.05 for x in c["obs"][-300:])
        else:
            whole_here = whole
        if own and whole_here:
            c["ohlc"] = [[datetime.fromtimestamp(r[0], tz=timezone.utc).strftime("%Y-%m-%d") if utc else day_of(r)] + list(r[1:5]) + [r[5] if len(r) > 5 else None] for r in rows]
            c["obs"] = [[x[0], x[4]] for x in c["ohlc"]]
            c["bar_sources"] = [label] * len(rows)
            c["n"], c["first"], c["last"] = len(rows), c["obs"][0][0], c["obs"][-1][0]
            c["as_of"] = c["last_modified"] = datetime.now(timezone.utc).isoformat(timespec="seconds")
            if not dry_run:
                s3.put_object(Bucket=BUCKET, Key=ck, Body=json.dumps(c).encode(), ContentType="application/json", CacheControl="public, max-age=1800")
            done.append(sid)
            continue
        if utc:                      # a coin's day is the UTC day: only copies of its own bank are written
            continue
        if not str(c.get("source") or "").endswith(bkey):
            # an entry from another route: only when it is the same instrument (its last close equals the bank's)
            same = [r for r in rows if datetime.fromtimestamp(r[0], tz=NY).strftime("%Y-%m-%d") == last]
            try:
                lc = float(c["obs"][-1][1])
            except (TypeError, ValueError):
                continue
            if not same or not lc or abs(same[0][4] / lc - 1) > 0.005 or c.get("freq") not in (None, "D"):
                continue
        add = [r for r in rows if datetime.fromtimestamp(r[0], tz=NY).strftime("%Y-%m-%d") > last]
        if not add:
            continue
        for r in add:
            d = datetime.fromtimestamp(r[0], tz=NY).strftime("%Y-%m-%d")
            c["obs"].append([d, r[4]])
            if isinstance(c.get("ohlc"), list):
                c["ohlc"].append([d, r[1], r[2], r[3], r[4], r[5] if len(r) > 5 else None])
            if isinstance(c.get("bar_sources"), list):
                c["bar_sources"].append(label)
        c["n"], c["last"] = len(c["obs"]), c["obs"][-1][0]
        c["as_of"] = datetime.now(timezone.utc).isoformat(timespec="seconds")
        c["last_modified"] = c["as_of"]
        if not dry_run:
            s3.put_object(Bucket=BUCKET, Key=ck, Body=json.dumps(c).encode(), ContentType="application/json",
                          CacheControl="public, max-age=1800")
        done.append(sid)
    return done


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--days", type=int, default=25)
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--only", default="")
    ap.add_argument("--report", default="market-bank-refresh.json")
    a = ap.parse_args()
    import boto3
    s3 = boto3.client("s3", region_name="us-east-1")
    key = os.environ.get("POLYGON_API_KEY") or boto3.client("ssm", region_name="us-east-1").get_parameter(
        Name="/justhodl/polygon/api-key", WithDecryption=True)["Parameter"]["Value"]

    now_ny = datetime.now(NY)
    attempted = trading_days(a.days)
    earliest = min(attempted)
    # today's session only once it has closed (grouped-daily is final after the close)
    days = [d for d in attempted if d != now_ny.strftime("%Y-%m-%d") or (now_ny.hour, now_ny.minute) >= (16, 20)]
    sessions, stand_in, missing = gather_sessions(s3, days, key)
    if not sessions:
        print("no sessions available; nothing to do")
        return 0

    idx = json.loads(s3.get_object(Bucket=BUCKET, Key=INDEX_KEY)["Body"].read())
    only = {x.strip() for x in a.only.split(",") if x.strip()}
    report = {"started": datetime.now(timezone.utc).isoformat(timespec="seconds"), "sessions": sorted(sessions),
              "source": "the warehouse's whole-market files (polygon grouped-daily, adjusted=true, APR-0001 provider; FMP's stand-in where marked)",
              "stand_in": sorted(stand_in), "missing": sorted(missing), "updated": {}, "skipped": {}}
    recorded = split_heal.load_recorded(s3, BUCKET)
    updates = {}
    todo = sorted((idx.get("symbols") or {}).items())
    # banks present in the universe folder but missing from the index (they still feed /quote via the series cache)
    known = {((m or {}).get("key") or "") for _, m in todo}
    orphan_keys = set()
    pg = s3.get_paginator("list_objects_v2")
    for page in pg.paginate(Bucket=BUCKET, Prefix="data/warm/tv-bars/universe/"):
        for o in page.get("Contents") or []:
            k = o["Key"]
            if k.endswith(".json.gz") and k not in known:
                nm = k.rsplit("/", 1)[1][:-8]
                if "__" in nm:
                    sym0 = nm.replace("__", ":", 1)
                    if us_ticker(sym0) and not any(x == sym0 for x, _ in todo):
                        todo.append((sym0, {"key": k}))
                        orphan_keys.add(sym0)
    report["orphans"] = sorted(orphan_keys)
    for sym, meta in todo:
        if only and sym not in only:
            continue
        t = us_ticker(sym)
        if not t and sym not in COIN_BANKS:
            continue
        bkey = (meta or {}).get("key") or "data/warm/tv-bars/universe/%s.json.gz" % re.sub(r"[^A-Za-z0-9_.\-!]", "__", sym)
        try:
            doc = read_bank(s3, BUCKET, bkey)
            if not t:
                coin = (warehouse_json(s3, COIN_KEY % COIN_BANKS[sym]) or {}).get("rows")
                rows, why = coin_rows(doc, coin, report["started"][:10])
                if not rows:
                    report["skipped"][sym] = why
                    continue
                new = merged_document(doc, rows, doc.get("symbol") or sym, doc.get("tv_symbol") or sym, "warehouse-coin-day:" + COIN_BANKS[sym])
                if not a.dry_run:
                    s3.put_object(Bucket=BUCKET, Key=bkey, Body=gzip.compress(json.dumps(new).encode()),
                                  ContentType="application/gzip", CacheControl="public, max-age=900")
                updates[sym] = {"key": bkey, "n": new["n"], "first": new["first_date"], "last": new["last_date"], "as_of": new["as_of"]}
                report["updated"][sym] = {"added": len(rows), "last": new["last_date"], "close": rows[-1][4],
                                          "series_cache": refresh_series_cache(s3, sym, sym.split(":")[1], bkey, new["bars"], "bank:" + new["last_date"], a.dry_run, whole=True, utc=True)}
                continue
            rows, why = plan_append(doc, sessions, t, earliest, missing, recorded)
            rows = fill_inside(doc, sessions, t) + rows
            if not rows and not on_todays_shares(doc.get("bars") or [], t, recorded, doc.get("splits_applied") or ())[1]:
                report["skipped"][sym] = why
                try:   # bank already current (e.g. an earlier run): still bring a lagging series cache up to it
                    cs = refresh_series_cache(s3, sym, t, bkey, (doc.get("bars") or []), "bank:" + str(doc.get("last_date")), a.dry_run)
                    if cs:
                        report.setdefault("cache_caught_up", {})[sym] = cs
                except Exception:  # noqa: BLE001
                    pass
                continue
            new = doc
            for stand in (False, True):
                part = [x for x in rows if (day_of(x) in stand_in) is stand]
                if part:
                    new = merged_document(new, part, doc.get("symbol") or sym, doc.get("tv_symbol") or sym,
                                          STAND_IN if stand else "polygon-grouped-daily:" + day_of(part[-1]))
            bars, splits = on_todays_shares(new.get("bars") or [], t, recorded, doc.get("splits_applied") or ())
            if splits:
                new = dict(new, bars=bars, splits_applied=(new.get("splits_applied") or []) + splits)
            if not a.dry_run:
                s3.put_object(Bucket=BUCKET, Key=bkey, Body=gzip.compress(json.dumps(new).encode()),
                              ContentType="application/gzip", CacheControl="public, max-age=900")
            if sym not in orphan_keys:
                updates[sym] = {"key": bkey, "n": new["n"], "first": new["first_date"], "last": new["last_date"], "as_of": new["as_of"]}
            report["updated"][sym] = {"added": len(rows), "last": new["last_date"], "close": bars[-1][4], **({"splits": splits} if splits else {})}
            try:
                cs = refresh_series_cache(s3, sym, t, bkey, (new.get("bars") or rows), "polygon-grouped-daily:" + new["last_date"], a.dry_run, whole=bool(splits) or bool(rows and day_of(rows[0]) < str(doc.get("last_date"))))
                if cs:
                    report["updated"][sym]["series_cache"] = cs
            except Exception as e:  # noqa: BLE001
                report["updated"][sym]["series_cache_error"] = str(e)[:100]
        except Exception as e:  # noqa: BLE001
            report["skipped"][sym] = "error %s: %s" % (type(e).__name__, str(e)[:100])
    if updates and not a.dry_run:
        cur = json.loads(s3.get_object(Bucket=BUCKET, Key=INDEX_KEY)["Body"].read())   # re-read: other writers
        cur.setdefault("symbols", {}).update(updates)
        cur["updated_at"] = datetime.now(timezone.utc).isoformat(timespec="seconds")
        cur["n_symbols"] = len(cur["symbols"])
        s3.put_object(Bucket=BUCKET, Key=INDEX_KEY, Body=json.dumps(cur, default=str).encode(),
                      ContentType="application/json", CacheControl="no-cache")
    report["finished"] = datetime.now(timezone.utc).isoformat(timespec="seconds")
    report["n_updated"], report["n_skipped"] = len(report["updated"]), len(report["skipped"])
    json.dump(report, open(a.report, "w"), indent=1)
    if not a.dry_run:
        s3.put_object(Bucket=BUCKET, Key="data/ops/market-bank-refresh/latest.json", Body=json.dumps(report).encode(),
                      ContentType="application/json", CacheControl="no-cache")
    print("updated %d banks, skipped %d (%s)" % (len(report["updated"]), len(report["skipped"]),
          ", ".join("%s=%s" % kv for kv in list(report["skipped"].items())[:12])))
    return 0


if __name__ == "__main__":
    sys.exit(main())
