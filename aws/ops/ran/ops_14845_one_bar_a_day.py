#!/usr/bin/env python3
"""ops 14845 - put the daily price files right (aws/shared/daily_bars.py has the rules).

1. Every chart bank (data/warm/tv-bars/universe/): month and quarter bars, and mid-session readings beside the day's own bar, are
   taken out. A bank is written only when every weekday it held is still there. The two currency banks (EURUSD, BRLUSD) came from
   Yahoo, whose currency days close where they open; they are rebuilt from FMP's daily history, already in the bucket.
2. The symbol directory's saved answers (data/series-cache/) copied from those banks lose the same rows; the ones read from Yahoo
   for a currency get each day's real close (the next day's opening price) and their own dates.
A copy of every file as it stood goes to backups/one-bar-a-day-<stamp>/ first. WAY BACK: copy those files over their keys.
Run again: it changes nothing that is already right."""
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo
import gzip
import json
import re
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
import daily_bars as D  # noqa: E402

B, UNI, CACHE = "justhodl-dashboard-live", "data/warm/tv-bars/universe/", "data/series-cache/"
IDX = UNI + "_index.json"
CURRENCY = {"FX:EURUSD": "FX_IDC:EURUSD", "C:BRLUSD": "FX_IDC:BRLUSD"}
BEFORE = datetime(2026, 12, 24, 16, 30, tzinfo=timezone.utc)      # the market bank refresh of 16:36 UTC may have healed some already
YAHOO_FX = re.compile(r"^Yahoo daily history \(([A-Z]{3,6})=X\)")


def unpack(raw):
    return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)


def key_of(sid):
    import hashlib
    h = hashlib.sha1(sid.encode()).hexdigest()
    return "%s%s/%s.json" % (CACHE, h[:2], h)


def iso(t):
    return D.utc_day(t).isoformat()


def fold_sundays(rows):
    """FMP lists the Sunday evening of a currency on its own since March 2025; the evening belongs to Monday's day."""
    out = []
    for r in rows:
        d = D.utc_day(r[0])
        if out and D.utc_day(out[-1][0]).weekday() == 6 and d.weekday() == 0:
            s = out.pop()
            r = [r[0], s[1], max(s[2], r[2]), min(s[3], r[3]), r[4], r[5]]
        out.append(r)
    return [r for r in out if D.utc_day(r[0]).weekday() < 5]


def london_day(iso_day):
    """The day a Yahoo currency bar belongs to, from its UTC date: midnight in London is 23:00 UTC the day before in summer."""
    d = date.fromisoformat(iso_day)
    for x in (d, d + timedelta(days=1)):
        if datetime(x.year, x.month, x.day, tzinfo=ZoneInfo("Europe/London")).astimezone(timezone.utc).date() == d:
            return x
    return d


def yahoo_currency(rows):
    """-> rows with their own dates and closes, or None when they are not flat days or the dates do not come out as weekdays."""
    ranged = [r for r in rows if r[2] > r[3]]
    if len(ranged) < 60:
        return None
    out = [[london_day(r[0]).isoformat()] + list(r[1:]) for r in rows]
    if len({r[0] for r in out}) != len(out):
        return None
    flat = [1 if r[2] > r[3] and abs(r[4] - r[1]) <= .1 * (r[2] - r[3]) else 0 for r in rows]
    has = [1 if r[2] > r[3] else 0 for r in rows]
    n = 0
    for i in range(len(out) - 1):
        a, b = max(0, i - 30), min(len(out) - 1, i + 31)
        if sum(has[a:b]) < 5 or sum(flat[a:b]) < .8 * sum(has[a:b]):
            continue
        nxt = rows[i + 1][1]
        if (date.fromisoformat(out[i + 1][0]) - date.fromisoformat(out[i][0])).days > 4 or not nxt > 0:
            continue
        out[i][4], out[i][2], out[i][3] = nxt, max(out[i][2], nxt), min(out[i][3], nxt)
        n += 1
    return out if n else None


def main():
    from ops_report import report
    import boto3
    from botocore.config import Config
    from botocore.exceptions import ClientError
    with report("ops_14845_one_bar_a_day") as r:
        s3 = boto3.client("s3", region_name="us-east-1", config=Config(max_pool_connections=64, retries={"max_attempts": 8, "mode": "adaptive"}))
        stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        back = "backups/one-bar-a-day-%s/" % stamp
        bad = []

        def read(key):
            return unpack(s3.get_object(Bucket=B, Key=key)["Body"].read())

        def keep(key):
            """The file as it stood before today's work: the newest version older than BEFORE, else the one there now."""
            vs = [v for v in s3.list_object_versions(Bucket=B, Prefix=key).get("Versions") or [] if v["Key"] == key]
            old = [v for v in vs if v["LastModified"] < BEFORE]
            src = {"Bucket": B, "Key": key}
            if old:
                src["VersionId"] = max(old, key=lambda v: v["LastModified"])["VersionId"]
            s3.copy_object(Bucket=B, Key=back + key, CopySource=src)
            return src

        def write(key, doc, gz):
            body = json.dumps(doc).encode()
            s3.put_object(Bucket=B, Key=key, Body=gzip.compress(body) if gz else body, ContentType="application/gzip" if gz else "application/json",
                          CacheControl="public, max-age=900" if gz else "public, max-age=1800")

        now = datetime.now(timezone.utc).isoformat(timespec="seconds")
        keys = [o["Key"] for p in s3.get_paginator("list_objects_v2").paginate(Bucket=B, Prefix=UNI) for o in p.get("Contents") or [] if o["Key"].endswith(".json.gz")]
        removed_of, index_new, changed = {}, {}, {}

        def bank(key):
            doc = read(key)
            rows = doc.get("bars") or []
            sym = doc.get("tv_symbol") or doc.get("symbol") or key[len(UNI):-8].replace("__", ":", 1)
            if sym in CURRENCY:
                return key, sym, doc, None, None, []
            got, labels, gone = D.tidy(rows, sym, doc.get("bar_sources"))
            return key, sym, doc, got, labels, gone

        with ThreadPoolExecutor(16) as ex:
            banks = list(ex.map(bank, keys))
        r.log("banks read: %d" % len(banks))
        already = {}
        for key, sym, doc, got, labels, gone in banks:
            rows = doc.get("bars") or []
            if sym in CURRENCY:
                ref = read(key_of(CURRENCY[sym]))
                if not str(ref.get("source") or "").startswith("FMP daily history"):
                    bad.append("%s: its FMP history is not on file" % sym)
                    continue
                new = [[int(datetime.fromisoformat(x[0]).replace(tzinfo=timezone.utc).timestamp())] + [float(v) for v in x[1:5]] + [float(x[5]) if len(x) > 5 and x[5] is not None else None] for x in ref["ohlc"]]
                got = fold_sundays(new)
                if [x[:5] for x in got] == [x[:5] for x in rows]:
                    continue
                labels = ["fmp-eod-full:" + ref["fmp_symbol"]] * len(got)
                r.log("%s: %d Yahoo bars %s to %s give way to %d of FMP, %s to %s" % (sym, len(rows), iso(rows[0][0]), iso(rows[-1][0]), len(got), iso(got[0][0]), iso(got[-1][0])))
            else:
                if not gone and got == rows:
                    already[sym] = doc.get("market_history_quality", {}).get("rows_set_aside")
                    continue
                zone = D.zone_of(sym)
                was = {D.session_day(x[0], zone) for x in rows if D.trades_weekends(sym) or D.session_day(x[0], zone).weekday() < 5}
                now_days = {D.utc_day(x[0]) for x in got}
                lost = sorted(was - now_days)
                r.log("%s: %d bars -> %d, taken out %s, days lost %s" % (sym, len(rows), len(got), dict(Counter(x["why"] for x in gone)), [str(x) for x in lost][:6]))
                if (len(lost) > 25 and sym != "CME_MINI:ES1!") or len(got) != len(now_days) or len(gone) > .08 * len(rows):
                    bad.append("%s left alone: the repair would lose real days" % sym)
                    continue
                removed_of[key] = {(iso(x["row"][0]),) + tuple(round(float(v), 6) for v in x["row"][1:5]) for x in gone}
            keep(key)
            new = dict(doc, bars=got, n=len(got), first_date=iso(got[0][0]), last_date=iso(got[-1][0]),
                       repaired={"at": now, "by": "ops 14845", "taken_out": dict(Counter(x["why"] for x in gone)) if gone else "Yahoo's currency closes",
                                 "copy_before": back + key, "rule": "one bar a trading day (aws/shared/daily_bars.py)"})
            if any(labels):
                new["bar_sources"] = labels
                new["source"] = labels[0] if len(set(labels)) == 1 else "mixed-bank:unqualified"
            if sym in CURRENCY:
                new["as_of"] = now
                new.pop("market_history_quality", None)
            write(key, new, True)
            changed[key] = (sym, got)
            index_new[sym] = {"n": len(got), "first": new["first_date"], "last": new["last_date"]}
        r.log("banks put right: %d; files already healed by a merge: %s" % (len(changed), {k: v for k, v in already.items() if v}))
        # rows a merge healed before this run: take them from the file as it stood
        for key, sym, doc, got, labels, gone in banks:
            if already.get(sym) and key not in removed_of:
                src = keep(key)
                old = unpack(s3.get_object(**src)["Body"].read())
                g = D.tidy(old.get("bars") or [], sym)[2]
                removed_of[key] = {(iso(x["row"][0]),) + tuple(round(float(v), 6) for v in x["row"][1:5]) for x in g}
                r.log("%s: healed by the refresh, %d rows taken out" % (sym, len(g)))
        if index_new:
            cur = read(IDX)
            for sym, v in index_new.items():
                if sym in cur.get("symbols", {}):
                    cur["symbols"][sym].update(v)
            cur["updated_at"] = now
            s3.put_object(Bucket=B, Key=IDX, Body=json.dumps(cur, default=str).encode(), ContentType="application/json", CacheControl="no-cache")

        gone_rows = set().union(*removed_of.values()) if removed_of else set()
        currency_rows = {sym: got for sym, got in changed.values() if sym in CURRENCY}
        for sym in CURRENCY:
            if sym not in currency_rows:
                currency_rows[sym] = read(next(k for k, s, *_ in banks if s == sym))["bars"]
        cache = [o["Key"] for p in s3.get_paginator("list_objects_v2").paginate(Bucket=B, Prefix=CACHE) for o in p.get("Contents") or [] if o["Key"].endswith(".json")]
        why = Counter()

        def saved(key):
            try:
                doc = read(key)
            except ClientError as e:
                why[e.response["Error"]["Code"]] += 1
                return None
            except Exception as e:  # noqa: BLE001
                why[type(e).__name__] += 1
                return None
            rows = doc.get("ohlc") if isinstance(doc, dict) else None
            if not isinstance(rows, list) or len(rows) < 30:
                return None
            src, sid = str(doc.get("source") or ""), str(doc.get("id") or "")
            lab = doc.get("bar_sources") if isinstance(doc.get("bar_sources"), list) and len(doc["bar_sources"]) == len(rows) else None
            pairs = list(zip(rows, lab or [None] * len(rows)))
            try:
                fx = next((s for s in CURRENCY if UNI + s.replace(":", "__") in src or (sid == s) or ("tv-bars" in src and s.split(":")[1] + "=X" in src)), None)
                m = YAHOO_FX.match(src)
                if fx:
                    got = currency_rows[fx]
                    last = iso(got[-1][0])
                    tail = [p for p in pairs if str(p[0][0])[:10] > last and date.fromisoformat(str(p[0][0])[:10]).weekday() < 5] if "topped up from FMP" in src else []
                    pairs2 = [([iso(b[0])] + b[1:], "fmp-eod-full") for b in got] + tail
                    kind = "currency bank"
                elif m and "topped up" not in src:
                    new = yahoo_currency(rows)
                    if not new:
                        return None
                    pairs2, kind = list(zip(new, lab or [None] * len(rows))), "yahoo currency"
                else:
                    pairs2 = [p for p in pairs if (str(p[0][0])[:10],) + tuple(round(float(v), 6) for v in p[0][1:5]) not in gone_rows]
                    kind = "copy of a bank"
                    if len(pairs2) == len(pairs):
                        c = Counter(str(p[0][0])[:10] for p in pairs)
                        return ("left", sid, sum(v - 1 for v in c.values()), src[:80]) if any(v > 1 for v in c.values()) else None
            except (TypeError, ValueError, KeyError):
                why["shape"] += 1
                return None
            rows2 = [p[0] for p in pairs2]
            if [x[:5] for x in rows2] == [x[:5] for x in rows]:
                return None
            days = [str(x[0])[:10] for x in rows2]
            if len(set(days)) != len(days) or days != sorted(days) or len(rows2) < .85 * len(rows):
                return ("left", sid, len(rows) - len(rows2), src[:80])
            keep(key)
            new = dict(doc, ohlc=rows2, obs=[[x[0], x[4]] for x in rows2], n=len(rows2), first=days[0], last=days[-1],
                       repaired={"at": now, "by": "ops 14845", "kind": kind, "copy_before": back + key})
            if lab:
                new["bar_sources"] = [p[1] or "legacy:unverified" for p in pairs2]
            write(key, new, False)
            return ("fixed", sid, len(rows) - len(rows2), kind)

        t0 = time.time()
        with ThreadPoolExecutor(40) as ex:
            res = [x for x in ex.map(saved, cache) if x]
        fixed = [x for x in res if x[0] == "fixed"]
        r.log("saved answers: %d read in %.0f s, put right %d %s, not readable %s" % (len(cache), time.time() - t0, len(fixed), dict(Counter(x[3] for x in fixed)), dict(why)))
        for kind in ("copy of a bank", "currency bank"):
            r.log("%s: %s" % (kind, ["%s -%d" % (x[1], x[2]) for x in fixed if x[3] == kind]))
        r.log("yahoo currency: %s" % [x[1] for x in fixed if x[3] == "yahoo currency"][:120])
        for x in res:
            if x[0] == "left":
                bad.append("saved answer %s left: %s rows, %s" % (x[1], x[2], x[3]))
        r.log("copies before: %s" % back)
        for b in bad:
            r.log("LEFT: %s" % b)


if __name__ == "__main__":
    main()
