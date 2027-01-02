#!/usr/bin/env python3
"""ops 7290 - read only, re-runnable: the two new banks on their own schedules.

justhodl-borrow-bank runs weekdays 14:40 New York; justhodl-taiwan-revenue daily 10:30 UTC. This op reads what each
left behind: its runs of the last three days (start, duration, memory, its own summary line, any error), its state,
and what it publishes or keeps. Nothing is written; no function is run; no key is read.
"""
from datetime import datetime, timedelta, timezone
from pathlib import Path
import gzip
import json
import re
import sys
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7290_borrow_and_taiwan_own_runs"
BUCKET = "justhodl-dashboard-live"
BORROW, TAIWAN = "justhodl-borrow-bank", "justhodl-taiwan-revenue"
ISIN, FIGI = re.compile(r"\b[A-Z]{2}[A-Z0-9]{9}\d\b"), re.compile(r"\bBBG[A-Z0-9]{9}\b")


def clean(text):
    text = re.sub(r"[\w.+-]+\x40[\w-]+\.[\w.-]+", "***", str(text))
    text = ISIN.sub("<isin>", FIGI.sub("<figi>", text))
    return re.sub(r"\b[A-Za-z0-9_\-]{48,}\b", "<long token>", text).replace("\n", " ")


def stranger(key):
    try:
        with urllib.request.urlopen(urllib.request.Request("https://%s.s3.amazonaws.com/%s" % (BUCKET, key), headers={"User-Agent": "JustHodl-ops/1.0"}), timeout=30) as resp:
            return resp.status
    except urllib.error.HTTPError as e:
        return e.code


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    logs = boto3.client("logs", region_name="us-east-1")
    sched = boto3.client("scheduler", region_name="us-east-1")
    now = datetime.now(timezone.utc)
    bad = []
    with report(NAME) as r:
        def check(ok, text):
            (r.ok if ok else r.fail)(clean(text)[:900])
            if not ok:
                bad.append(text)

        def read(key):
            raw = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
            return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)

        def runs(fn, tag):
            out = []
            try:
                pages = logs.get_paginator("filter_log_events").paginate(logGroupName="/aws/lambda/" + fn, startTime=int((now - timedelta(days=3)).timestamp() * 1000),
                                                                         filterPattern='?"REPORT RequestId" ?"%s" ?"ERROR" ?"Task timed out" ?"Traceback"' % tag, PaginationConfig={"MaxItems": 400})
                for page in pages:
                    for ev in page.get("events") or []:
                        out.append((datetime.fromtimestamp(ev["timestamp"] / 1000, timezone.utc).strftime("%m-%d %H:%M:%S"), ev["message"].strip()))
            except Exception as e:  # noqa: BLE001
                r.warn("%s: its log could not be read (%s)" % (fn, type(e).__name__))
            return out

        r.heading("ops 7290 - the borrow bank and the Taiwan revenue bank on their own schedules, %s UTC" % now.strftime("%Y-%m-%d %H:%M"))
        for name in ("justhodl-borrow-bank-daily", "justhodl-taiwan-revenue-daily"):
            try:
                s = sched.get_schedule(Name=name)
                r.log("schedule %s: %s %s (%s)" % (name, s.get("ScheduleExpression"), s.get("State"), s.get("ScheduleExpressionTimezone")))
            except Exception as e:  # noqa: BLE001
                check(False, "schedule %s could not be read: %s" % (name, type(e).__name__))

        r.section("1. the borrow bank")
        lines = runs(BORROW, "[borrow-bank]")
        for at, msg in lines[-12:]:
            if msg.startswith("REPORT"):
                r.log("   %s %s" % (at, " ".join(re.findall(r"(?:Duration|Max Memory Used): [\d.]+ \w+", msg)[:3])))
            else:
                r.log("   %s %s" % (at, clean(msg)[:600]))
        check(not any("ERROR" in m or "Traceback" in m or "timed out" in m for _, m in lines), "no run of the last three days ended in an error (%d runs)" % sum(1 for _, m in lines if m.startswith("REPORT")))
        try:
            state, latest = read("borrow-bank/_state.json.gz"), read("borrow-bank/us/latest.json.gz")
            days = state.get("days") or []
            r.log("days held: %d, from %s to %s; the last five: %s" % (len(days), days[0] if days else None, days[-1] if days else None, days[-5:]))
            us = latest["us"]
            check(latest["day"] == days[-1] and len(latest["rows"]) >= 15000 and not us.get("stale"), "latest is of %s: %d tickers, file stamped %s New York, %s hours before the run; sessions held %s" % (
                latest["day"], len(latest["rows"]), us.get("file_time_new_york"), us.get("file_age_hours"), latest.get("sessions_held")))
            moved = sorted(((v[4], t, v[0]) for t, v in latest["rows"].items() if v[4] is not None), key=lambda x: -abs(x[0]))[:10]
            r.log("largest one-session moves in the fee (points, ticker, fee now): %s" % [(round(a, 1), t, f) for a, t, f in moved])
            r.log("the table: %s" % json.dumps({k: v for k, v in us.items() if k not in ("left_out", "signature")}))
            got = {k: stranger(k) for k in ("borrow-bank/us/latest.json.gz", "borrow-bank/_state.json.gz")}
            check(all(v in (401, 403) for v in got.values()), "a stranger is still refused the bank: %s" % sorted(set(got.values())))
        except Exception as e:  # noqa: BLE001
            check(False, "the borrow bank's documents could not be read: %s: %s" % (type(e).__name__, str(e)[:160]))

        r.section("2. the Taiwan revenue bank")
        lines = runs(TAIWAN, "[taiwan-revenue]")
        for at, msg in lines[-12:]:
            if msg.startswith("REPORT"):
                r.log("   %s %s" % (at, " ".join(re.findall(r"(?:Duration|Max Memory Used): [\d.]+ \w+", msg)[:3])))
            else:
                r.log("   %s %s" % (at, clean(msg)[:700]))
        check(not any("Traceback" in m or "timed out" in m for _, m in lines), "no run of the last three days crashed or ran out of time (%d runs)" % sum(1 for _, m in lines if m.startswith("REPORT")))
        try:
            state = read("data/warm/taiwan-revenue/_state.json.gz")
            held = state.get("months") or {}
            whole = sorted(m for m, mk in held.items() if all((mk.get(k) or {}).get("n") for k in ("sii", "otc")))
            r.log("state of %s: %d months with both markets, from %s to %s" % (state.get("updated_at"), len(whole), whole[0] if whole else None, whole[-1] if whole else None))
            raw = s3.get_object(Bucket=BUCKET, Key="data/taiwan-revenue.json")["Body"].read()
            doc = json.loads(raw)
            ch = doc.get("chain") or {}
            check(doc.get("ok") is True and not (doc.get("checks") or {}).get("name_differs"), "the reading: %s bytes, generated %s, month %s, history from %s, %d chain companies" % (
                format(len(raw), ","), doc.get("generated_at"), doc.get("month"), doc.get("history_from"), len(ch.get("companies") or [])))
            ip = doc.get("in_progress") or {}
            r.log("month being filed: %s, %s of about %s filed; chain companies filed: %s" % (ip.get("month"), ip.get("filed"), ip.get("expected"), [(c["code"], c["name"], c["yoy"], c["first_seen"]) for c in ip.get("chain") or []][:30]))
            r.log("the chain together: %s; pulse %s" % (json.dumps(ch.get("all")), json.dumps(ch.get("pulse"))))
            check(stranger("data/taiwan-revenue.json") == 200, "a visitor can read the reading")
        except Exception as e:  # noqa: BLE001
            check(False, "the Taiwan bank's documents could not be read: %s: %s" % (type(e).__name__, str(e)[:160]))
        r.kv(failed=len(bad))
        if bad:
            raise SystemExit(1)
    return 0


if __name__ == "__main__":
    sys.exit(main())
