#!/usr/bin/env python3
"""ops 14847 - the three files ops 14845 left alone, and a look at the saved answers it did not read.

Tencent and Shanghai: 14845 held back because more than 25 weekdays would go. Every one of those days was looked up: New Year, Lunar
New Year, Easter Monday, Labour Day, the July 1 and National Day holidays, one typhoon (2023-09-01). A month bar dated on a closed day.
The saved answers copied from them and from the S&P future are written again from the repaired bank, keeping newer days they were
topped up with. A copy of every file goes to backups/one-bar-a-day-<stamp>/ first. WAY BACK: copy those files over their keys."""
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timezone
from pathlib import Path
import gzip
import hashlib
import json
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
import daily_bars as D  # noqa: E402

B, UNI, CACHE = "justhodl-dashboard-live", "data/warm/tv-bars/universe/", "data/series-cache/"
CLOSED = {(1, 1), (5, 1), (7, 1), (10, 1)}
LOOKED_UP = {"2013-04-01", "2024-04-01", "2023-09-01", "2022-02-01", "2000-02-01", "2001-02-01", "2006-02-01", "2017-02-01"}
BANKS = {"HKEX:700": ["HKEX:700"], "SSE:000001": ["SHCOMP", "000001.SS", "SSE:000001"], "CME_MINI:ES1!": ["CME_MINI:ES1!"]}


def unpack(raw):
    return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)


def iso(t):
    return D.utc_day(t).isoformat()


def main():
    from ops_report import report
    import boto3
    from botocore.config import Config
    with report("ops_14847_shanghai_tencent_es") as r:
        s3 = boto3.client("s3", region_name="us-east-1", config=Config(max_pool_connections=40, retries={"max_attempts": 8, "mode": "adaptive"}))
        back = "backups/one-bar-a-day-%s/" % datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        now = datetime.now(timezone.utc).isoformat(timespec="seconds")
        read = lambda k: unpack(s3.get_object(Bucket=B, Key=k)["Body"].read())
        keep = lambda k: s3.copy_object(Bucket=B, Key=back + k, CopySource={"Bucket": B, "Key": k})
        index_new = {}
        for sym, ids in BANKS.items():
            key = UNI + sym.replace(":", "__") + ".json.gz"
            doc = read(key)
            rows = doc["bars"]
            got, labels, gone = D.tidy(rows, sym, doc.get("bar_sources"))
            if gone:
                zone = D.zone_of(sym)
                lost = {D.session_day(x[0], zone) for x in rows} - {D.utc_day(x[0]) for x in got}
                odd = [str(d) for d in sorted(lost) if d.weekday() < 5 and (d.month, d.day) not in CLOSED and str(d) not in LOOKED_UP]
                r.log("%s: %d bars -> %d, taken out %s; days that go: %d, none of them a trading day: %s %s" % (sym, len(rows), len(got), dict(Counter(x["why"] for x in gone)), len(lost), not odd, odd))
                if odd or len({D.utc_day(x[0]) for x in got}) != len(got):
                    r.log("LEFT: %s" % sym)
                    continue
                keep(key)
                new = dict(doc, bars=got, n=len(got), first_date=iso(got[0][0]), last_date=iso(got[-1][0]), bar_sources=labels,
                           repaired={"at": now, "by": "ops 14847", "taken_out": dict(Counter(x["why"] for x in gone)), "copy_before": back + key,
                                     "rule": "one bar a trading day (aws/shared/daily_bars.py)"})
                s3.put_object(Bucket=B, Key=key, Body=gzip.compress(json.dumps(new).encode()), ContentType="application/gzip", CacheControl="public, max-age=900")
                index_new[sym] = {"n": len(got), "first": new["first_date"], "last": new["last_date"]}
            for sid in ids:
                h = hashlib.sha1(sid.encode()).hexdigest()
                ck = "%s%s/%s.json" % (CACHE, h[:2], h)
                try:
                    c = read(ck)
                except Exception as e:  # noqa: BLE001
                    r.log("%s: no saved answer (%s)" % (sid, type(e).__name__))
                    continue
                old, lab = c.get("ohlc") or [], c.get("bar_sources") or []
                lab = lab if len(lab) == len(old) else ["legacy:unverified"] * len(old)
                last = iso(got[-1][0])
                tail = {str(x[0])[:10]: (x, l) for x, l in zip(old, lab) if str(x[0])[:10] > last and date.fromisoformat(str(x[0])[:10]).weekday() < 5}
                width = max((len(x) for x in old), default=6)
                head = [([iso(b[0])] + list(b[1:]) + [None] * 6)[:width] for b in got]
                pairs = list(zip(head, labels or ["legacy:unverified"] * len(got))) + [tail[d] for d in sorted(tail)]
                doubled = len(old) - len({str(x[0])[:10] for x in old})
                if not doubled and len(old) == len(pairs):
                    r.log("%s: saved answer already right, %d days to %s" % (sid, len(old), old[-1][0]))
                    continue
                if UNI not in str(c.get("source")) or len(pairs) < .85 * len(old):
                    r.log("LEFT: saved answer %s (%d to %d rows, %s)" % (sid, len(old), len(pairs), str(c.get("source"))[:90]))
                    continue
                keep(ck)
                out = [p[0] for p in pairs]
                c.update(ohlc=out, obs=[[x[0], x[4]] for x in out], bar_sources=[p[1] for p in pairs], n=len(out), first=out[0][0], last=out[-1][0],
                         repaired={"at": now, "by": "ops 14847", "copy_before": back + ck})
                s3.put_object(Bucket=B, Key=ck, Body=json.dumps(c).encode(), ContentType="application/json", CacheControl="public, max-age=1800")
                r.log("%s: saved answer %d rows (%d doubled) -> %d, to %s" % (sid, len(old), doubled, len(out), out[-1][0]))
        if index_new:
            cur = read(UNI + "_index.json")
            for sym, v in index_new.items():
                if sym in cur.get("symbols", {}):
                    cur["symbols"][sym].update(v)
            cur["updated_at"] = now
            s3.put_object(Bucket=B, Key=UNI + "_index.json", Body=json.dumps(cur, default=str).encode(), ContentType="application/json", CacheControl="no-cache")
        r.log("copies before: %s" % back)

        # what 14845 did not read: anything under the saved answers that is not <hash>.json
        rest = [(o["Key"], o["Size"]) for p in s3.get_paginator("list_objects_v2").paginate(Bucket=B, Prefix=CACHE) for o in p.get("Contents") or [] if not o["Key"].endswith(".json")]
        r.log("other files under the saved answers: %d %s" % (len(rest), Counter(k[len(CACHE):].split("/")[0][:2] and k.rsplit(".", 1)[-1][:12] for k, _ in rest).most_common(6)))
        seen, bad = Counter(), []

        def look(item):
            try:
                d = read(item[0])
            except Exception as e:  # noqa: BLE001
                return type(e).__name__, None
            rows = d.get("ohlc") if isinstance(d, dict) else None
            if not isinstance(rows, list) or len(rows) < 30:
                return "no daily bars", None
            c = Counter(str(x[0])[:10] for x in rows)
            n = sum(v - 1 for v in c.values())
            return "daily bars", (d.get("id"), n, str(d.get("source"))[:80]) if n and len(str(rows[0][0])) == 10 else None
        with ThreadPoolExecutor(32) as ex:
            for kind, b in ex.map(look, rest):
                seen[kind] += 1
                if b:
                    bad.append(b)
        r.log("of those: %s; with a doubled day: %d %s" % (dict(seen), len(bad), bad[:20]))


if __name__ == "__main__":
    main()
