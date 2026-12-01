#!/usr/bin/env python3
"""ops 7128 - justhodl-institutions 1.2.1: ONE corrected run. APPLY, once.

Why: the September quarter on the site (the engine's own 23:22 UTC run of 2026-11-30, version 1.2.0) counts American
Century's report twice - its amendment of 2026-11-20 is marked "new holdings" and is the whole list again - so that
manager shows as the quarter's largest buyer at +$234.7bn, 55% of all managers' net. The quarter before, First Eagle,
Assenagon, Cantor and thirty more are doubled the same way, which reads as selling this quarter. 1.2.1 reads such an
amendment as what it is (ops 7125; dry run ops 7075). The engine's next own run is 23:22 UTC, a day away: this op
starts it once now so the desk does not show the wrong figures for a day.

  1. the function holds the repo's modules byte for byte, its schedule is live, Lambda's own retry is 0
  2. if the published headline is already 1.2.1 the function is NOT started (run again, this op only reports)
  3. ONE run started by hand ({}: the version is in the build's fingerprint, so the run rebuilds), watched by what it writes
  4. what it wrote: totals before and after, the managers that were doubled, the boards' largest rows
"""
from pathlib import Path
import gzip
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7128_institutions_corrected_run"
FN = "justhodl-institutions"
MODULES = ("lambda_function.py", "inst_build.py")
LIVE = "justhodl-dashboard-live"
HEAD_KEY = "data/institutions.json"
WANT = "1.2.1"
WATCH = ("AMERICAN CENTURY COMPANIES", "FIRST EAGLE INVESTMENT", "ASSENAGON", "CAMBRIDGE INVESTMENT RESEARCH", "CANTOR FITZGERALD", "CHECK CAPITAL", "MIZUHO SECURITIES USA")


def bn(x):
    x = x or 0
    return "%s$%.1fbn" % ("-" if x < 0 else "+", abs(x) / 1e9)


def main():
    import boto3
    from ops_report import report
    import first_light as FL
    import first_light_run as FR
    s3 = boto3.client("s3", region_name="us-east-1")
    logs = boto3.client("logs", region_name="us-east-1")
    fails = []
    with report(NAME) as r:
        def say(text, limit=1900):
            r.log(FR.clean(text)[:limit])

        def check(ok, text):
            (r.ok if ok else r.fail)(FR.clean(text)[:1800])
            if not ok:
                fails.append(text)
            return ok

        def stop(text):
            r.fail(FR.clean(text)[:900])
            r.kv(failed_checks=len(fails) + 1)
            raise SystemExit(1)

        def get(key, default=None):
            try:
                raw = s3.get_object(Bucket=LIVE, Key=key)["Body"].read()
            except Exception:                    # noqa: BLE001
                return default
            return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)

        def managers():
            tbl = get("data/institutions/managers.json") or {}
            cols = tbl.get("columns") or []
            return [dict(zip(cols, x)) for x in tbl.get("rows") or []]

        def watched(rows):
            out = {}
            for m in rows:
                name = str(m.get("name") or "").upper()
                for w in WATCH:
                    if w in name and (m.get("value") or 0) > (out.get(w, {}).get("value") or 0):
                        out[w] = m
            return out

        r.heading("7128 - justhodl-institutions %s: one corrected run" % WANT)
        FL.prepare(r, say, check, stop, FN, MODULES)
        r.section("What is on the site now")
        head = get(HEAD_KEY) or {}
        t0 = head.get("totals") or {}
        say("version %s, generated %s, %s against %s: held %s, bought %s, sold %s, net %s (stocks %s, ETFs %s)" % (
            head.get("version"), head.get("generated_at"), head.get("period"), head.get("prior"), bn(t0.get("value_usd")), bn(t0.get("bought_usd")), bn(-(t0.get("sold_usd") or 0)),
            bn(t0.get("net_usd")), bn(t0.get("stocks_net_usd")), bn(t0.get("etfs_net_usd"))))
        was = watched(managers()) if head.get("version") != WANT else {}
        ran = None
        if head.get("version") == WANT:
            r.ok("the headline is already %s: the function is NOT started by this op" % WANT)
        else:
            r.section("One run")
            ran, _h = FL.start_once(say, stop, FN, HEAD_KEY, 880)
            time.sleep(10)
        r.section("What it wrote")
        head = get(HEAD_KEY) or {}
        t, q = head.get("totals") or {}, head.get("quality") or {}
        check(head.get("version") == WANT, "the headline is version %s (generated %s), %s against %s" % (head.get("version"), head.get("generated_at"), head.get("period"), head.get("prior")))
        say("held %s, bought %s, sold %s, net %s (stocks %s, ETFs %s); managers %s, in both %s" % (
            bn(t.get("value_usd")), bn(t.get("bought_usd")), bn(-(t.get("sold_usd") or 0)), bn(t.get("net_usd")), bn(t.get("stocks_net_usd")), bn(t.get("etfs_net_usd")), t.get("managers"), t.get("managers_in_both")))
        check((q.get("amendments_reread") or 0) >= 5 and (q.get("amendments_reread_before") or 0) >= 20,
              "amendments marked new holdings that are the list again, not added a second time: %s this quarter, %s the quarter before" % (q.get("amendments_reread"), q.get("amendments_reread_before")))
        check(3.5e12 < (t.get("bought_usd") or 0) < 5.3e12 and 3.5e12 < (t.get("sold_usd") or 0) < 4.9e12 and abs((t.get("net_usd") or 0) - 399e9) < 25e9,
              "the totals are the dry run's (bought $5.17tn, sold $4.78tn, net +$399bn): bought %s, sold %s, net %s" % (bn(t.get("bought_usd")), bn(-(t.get("sold_usd") or 0)), bn(t.get("net_usd"))))
        rows = managers()
        now = watched(rows)
        for w in WATCH:
            a, b = was.get(w), now.get(w)
            if not b:
                say("   %-32s not in the managers table" % w)
                continue
            before = (b.get("value") or 0) - (b.get("net") or 0)
            say("   %-32s book %9s, net %9s = %4.0f%% of the book it had (positions %s: new %s, closed %s, added %s, cut %s; amended %s)%s" % (
                str(b.get("name"))[:32], bn(b.get("value"))[1:], bn(b.get("net")), 100.0 * (b.get("net") or 0) / before if before > 0 else float("nan"), b.get("n"), b.get("new"), b.get("closed"),
                b.get("added"), b.get("cut"), b.get("amended"), "" if not a else "   WAS book %s, net %s" % (bn(a.get("value"))[1:], bn(a.get("net")))))
        ac = now.get("AMERICAN CENTURY COMPANIES") or {}
        ac_before = (ac.get("value") or 0) - (ac.get("net") or 0)
        check(bool(ac) and ac_before > 0 and abs(ac.get("net") or 0) < 0.25 * ac_before, "American Century's book is counted once: %s, net %s" % (bn(ac.get("value"))[1:], bn(ac.get("net"))))
        comp = [m for m in rows if m.get("comparable")]
        for title, pick in (("largest net buyers", sorted(comp, key=lambda m: -(m.get("net") or 0))[:8]), ("largest net sellers", sorted(comp, key=lambda m: (m.get("net") or 0))[:8])):
            say("%s: %s" % (title, [(str(m.get("name"))[:26], bn(m.get("net")), "%.0f%%" % (100.0 * (m.get("net") or 0) / max(1.0, (m.get("value") or 0) - (m.get("net") or 0)))) for m in pick]))
        whole = [m for m in comp if (m.get("value") or 0) - (m.get("net") or 0) > 2e9 and abs(m.get("net") or 0) > 0.45 * ((m.get("value") or 0) - (m.get("net") or 0)) and (m.get("added") or 0) + (m.get("cut") or 0) > 0.8 * (m.get("n") or 1)]
        say("managers of $2bn and more whose net is 45%% of the book they had with four in five positions moved the same way round: %d %s" % (
            len(whole), [(str(m.get("name"))[:26], bn(m.get("net")), m.get("amended")) for m in sorted(whole, key=lambda m: -abs(m.get("net") or 0))[:10]]))
        for name, key in (("bought", "bought"), ("sold", "sold"), ("ETFs bought", "etfs_bought"), ("ETFs sold", "etfs_sold")):
            rows_ = ((head.get("boards") or {}).get(key) or head.get(key) or [])[:8]
            say("%-12s %s" % (name, [(s.get("t"), bn(s.get("net"))) for s in rows_]))
        r.section("The run's own account")
        try:
            for e in logs.filter_log_events(logGroupName="/aws/lambda/" + FN, filterPattern="REPORT", limit=40).get("events", [])[-2:]:
                say(e["message"].strip()[:300])
            errs = logs.filter_log_events(logGroupName="/aws/lambda/" + FN, filterPattern='?"Traceback" ?"Task timed out" ?"Runtime exited"', limit=5).get("events", [])
            check(not errs, "no error, timeout or memory failure in its log: %s" % [e["message"][:160] for e in errs])
        except Exception as exc:                 # noqa: BLE001
            say("log: %s" % type(exc).__name__)
        r.kv(failed_checks=len(fails), ran=ran.isoformat(timespec="seconds") if ran else "", version=head.get("version"))
        if fails:
            raise SystemExit(1)
        r.ok("the September quarter is published under %s" % WANT)


if __name__ == "__main__":
    main()
