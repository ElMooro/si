#!/usr/bin/env python3
"""ops 7045 - READ-ONLY: the two per-country records behind a dollar shortage, and the resolver's answer for a FRED series.

1. NY Fed central bank liquidity swap operations (data/warm/nyfed-markets/fxs-history.json.gz): who drew dollars, when.
2. Treasury's holdings table by country (data/tic-flows.json and the banked TIC files).
3. The site's own resolver for six of the Dollar desk's FRED series: shape and time taken.
Nothing is written.
"""
from collections import Counter, defaultdict
from datetime import datetime, timezone
from pathlib import Path
import gzip
import json
import re
import sys
import time
import urllib.parse
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7045_dollar_map_swaps_and_holders"
REGION, LIVE = "us-east-1", "justhodl-dashboard-live"
RESOLVER = "https://justhodl-data-proxy.raafouis.workers.dev/series?id="
_MASK = [(re.compile(r"(api_?key=)[^&\s\"']*", re.I), r"\1***"), (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***")]


def clean(text):
    text = str(text)
    for pat, rep in _MASK:
        text = pat.sub(rep, text)
    return text


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name=REGION)
    now = datetime.now(timezone.utc)
    with report(NAME) as r:
        def say(text, limit=1700):
            r.log(clean(text)[:limit])

        def raw(key):
            body = s3.get_object(Bucket=LIVE, Key=key)["Body"].read()
            return gzip.decompress(body) if body[:2] == b"\x1f\x8b" else body

        def shape(v, depth=0):
            if isinstance(v, dict):
                return {k: (shape(x, depth + 1) if depth < 2 else type(x).__name__) for k, x in list(v.items())[:16]}
            if isinstance(v, list):
                return "list[%d] of %s" % (len(v), shape(v[0], depth + 1) if v else "nothing")
            return v if isinstance(v, (int, float, bool)) or v is None else str(v)[:70]

        r.heading("7045 - swap lines by central bank, Treasuries by country, the resolver, %s" % now.isoformat(timespec="minutes"))

        r.section("1. NY Fed swap operations")
        for key in ("data/warm/nyfed-markets/fxs-history.json.gz", "data/warm/nyfed-markets/hist/fxs_all.json.gz"):
            try:
                head = s3.head_object(Bucket=LIVE, Key=key)
                d = json.loads(raw(key))
                say("%s (written %s): %s" % (key.rsplit("/", 1)[-1], head["LastModified"].strftime("%Y-%m-%d %H:%M"), json.dumps(shape(d), ensure_ascii=False)[:1100]))
            except Exception as exc:
                say("%s unreadable: %s" % (key, type(exc).__name__))
                continue
            ops = d
            for path in ("fxSwaps", "operations", "rows", "data", "items"):
                if isinstance(ops, dict) and path in ops:
                    ops = ops[path]
            if isinstance(ops, dict):
                for v in ops.values():
                    if isinstance(v, list) and v and isinstance(v[0], dict):
                        ops = v
                        break
            if not (isinstance(ops, list) and ops and isinstance(ops[0], dict)):
                say("  no list of operations found")
                continue
            say("  %d operations; fields %s" % (len(ops), sorted(ops[0])))
            say("  first %s" % json.dumps(ops[0], ensure_ascii=False)[:500])
            say("  last  %s" % json.dumps(ops[-1], ensure_ascii=False)[:500])
            who = next((f for f in ("counterparty", "counterParty", "cp") if f in ops[0]), None)
            day = next((f for f in ("tradeDate", "settlementDate", "date") if f in ops[0]), None)
            if who and day:
                days = sorted(str(o.get(day)) for o in ops)
                say("  %s from %s to %s" % (day, days[0], days[-1]))
                per = Counter(str(o.get(who)) for o in ops)
                say("  by %s: %s" % (who, per.most_common(30)))
                cur = Counter(str(o.get("currency")) for o in ops)
                typ = Counter(str(o.get("operationType")) for o in ops)
                say("  currency %s | operationType %s" % (dict(cur), dict(typ)))
                by_year = Counter(str(o.get(day))[:4] for o in ops)
                say("  by year %s" % dict(sorted(by_year.items())))
                today = now.strftime("%Y-%m-%d")
                live = [o for o in ops if str(o.get("maturityDate") or "") > today and str(o.get("settlementDate") or "") <= today]
                say("  not yet matured today: %s" % [(o.get(who), o.get("amount"), o.get("settlementDate"), o.get("maturityDate"), o.get("currency")) for o in live][:12])
                # the largest book each counterparty ever had outstanding, in dollars
                peak = {}
                for cp in per:
                    rows = [o for o in ops if str(o.get(who)) == cp and str(o.get("currency")) == "USD"]
                    events = []
                    for o in rows:
                        try:
                            amt = float(o.get("amount"))
                        except (TypeError, ValueError):
                            continue
                        events.append((str(o.get("settlementDate")), amt))
                        events.append((str(o.get("maturityDate")), -amt))
                    book, best = 0.0, (0.0, None)
                    for dday, amt in sorted(events, key=lambda e: (e[0], e[1])):
                        book += amt
                        if book > best[0]:
                            best = (book, dday)
                    peak[cp] = best
                say("  largest dollars outstanding by %s (as the operations add up): %s" % (who, sorted(((k, round(v[0]), v[1]) for k, v in peak.items()), key=lambda x: -x[1])[:20]))

        r.section("2. Treasuries by country")
        d = json.loads(raw("data/tic-flows.json"))
        say("top keys: %s" % sorted(d))
        ht = d.get("holdings_table") or {}
        say("holdings_table: %s" % json.dumps(shape(ht), ensure_ascii=False)[:1500])
        rows = ht.get("rows") or ht.get("countries") or []
        if isinstance(rows, list) and rows:
            say("rows %d; first %s" % (len(rows), json.dumps(rows[0], ensure_ascii=False)[:600]))
            say("names: %s" % [x.get("country") or x.get("name") for x in rows][:60])
        elif isinstance(rows, dict):
            say("rows (dict) %d; keys %s; one %s" % (len(rows), list(rows)[:50], json.dumps(next(iter(rows.values())), ensure_ascii=False)[:500]))
        say("months: %s" % str(ht.get("months"))[:300])
        for k in ("foreign_output", "foreign_manifest", "holder_coverage"):
            say("%s: %s" % (k, json.dumps(d.get(k), ensure_ascii=False)[:300]))
        for key in ("data/warm/tic-full/mfh.txt", "data/warm/tic-full/mfhhis01.txt", "data/warm/tic-full/slt1d.txt"):
            try:
                txt = raw(key).decode("latin-1")
                lines = txt.splitlines()
                say("%s: %d lines; lines 1-14:" % (key.rsplit("/", 1)[-1], len(lines)))
                for ln in lines[:14]:
                    say("   | %s" % ln[:200])
            except Exception as exc:
                say("%s unreadable: %s" % (key, type(exc).__name__))
        say("tic-full manifest: %s" % raw("data/warm/tic-full/manifest.json").decode()[:420])

        r.section("3. The resolver, six of the desk's FRED series")
        for sid in ("DTWEXBGS", "TWEXBGSMTH", "TWEXBGSANL", "RBUSBIS", "TWEXMTHY", "RTWVDCA684NMFRBDAL", "CCRETT01USQ661N"):
            t0 = time.monotonic()
            try:
                req = urllib.request.Request(RESOLVER + urllib.parse.quote("fred:" + sid, safe=""), headers={"User-Agent": "JustHodlBot/1.0 ops-7045"})
                with urllib.request.urlopen(req, timeout=50) as resp:
                    body = resp.read()
                p = json.loads(body)
                obs = p.get("obs") or []
                say("%s: %.2f s, %d bytes, keys %s, %d obs, first %s, last %s, source %s" % (sid, time.monotonic() - t0, len(body), sorted(p)[:12], len(obs), obs[:1], obs[-1:], str(p.get("source"))[:80]))
            except Exception as exc:
                say("%s: %s after %.2f s" % (sid, type(exc).__name__, time.monotonic() - t0))
            time.sleep(0.5)
        r.ok("read only: nothing was written, invoked or changed")


if __name__ == "__main__":
    main()
