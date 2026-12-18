"""ops 10801 - READ-ONLY follow-up to ops 10800 (daily health run, Friday 2026-12-18 11 UTC).

Two things ops 10800 read but could not size:
  1. symdir's meter line jumped $18.47 -> $23.84 in a day (Dec 16 -> 17 was +$2.06) while the standard-names / watchlist
     recount threads ran overnight (ops 10301-10316). At $5/day it would meet the $50 per-engine cap around Dec 23 and be
     CAP-held - and symdir is the site's symbol directory. This op reads the governor's meter daily record for the top
     engines over the last 8 days (invocations, $) so the day-by-day shape is on record.
  2. The storage fuse's state day is still 2026-12-16 (last assessment: Dec 15) at two consecutive health runs, while
     storage_selftest's live read already carries a complete Dec 16 point. storage_check is dry by default (evaluate and
     report, record nothing): this op asks it why today's assessment has not run (the partial reason for yday = Dec 17)
     and what it would assess if forced - without forcing or recording anything.

Nothing is held, released, retimed, written or deleted. Governor control.json is not touched.
"""
import json
import re
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))

REGION = "us-east-1"
GOVERNOR = "justhodl-spend-governor"
WATCH = ["justhodl-symdir", "justhodl-tv-bars", "justhodl-polygon-bank", "justhodl-eia-bank", "justhodl-finra-full", "justhodl-outcome-checker"]
SECRET_KV = re.compile(r"(?i)\b(api[_-]?key|apikey|access[_-]?key|token|secret|password|passwd|authorization|signature|key)(\s*[=:]\s*|%3D)[^\s&\"',}]+")


def redact(line):
    return SECRET_KV.sub(lambda m: m.group(1) + m.group(2) + "***", str(line))


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report

    cfg = Config(retries={"max_attempts": 6, "mode": "standard"}, connect_timeout=10, read_timeout=120)
    lam = boto3.client("lambda", region_name=REGION, config=cfg)

    def gov(payload, tries=6):
        for _ in range(tries):   # reserved concurrency 1: a running tick answers TooManyRequests
            try:
                resp = lam.invoke(FunctionName=GOVERNOR, InvocationType="RequestResponse", Payload=json.dumps(payload).encode())
                body = json.loads(resp["Payload"].read() or b"{}")
                if resp.get("FunctionError"):
                    return {"error": redact(json.dumps(body))[:600]}
                return body
            except lam.exceptions.TooManyRequestsException:
                time.sleep(30)
        return {"error": "governor busy after %d attempts" % tries}

    facts = {}
    with report("ops_10801_health_followup_symdir_meter_and_storage_gate") as r:
        r.heading("ops 10801 - health follow-up: meter daily record for the top engines + the storage fuse's dry gate (read-only)")

        r.section("A. meter daily record (invocations, $) - last 8 days")
        st = gov({"action": "status"})
        if "error" in st:
            r.fail("status invoke failed: %s" % str(st["error"])[:600])
            sys.exit(1)
        daily = (st.get("meter") or {}).get("daily") or {}
        days = sorted(daily)[-8:]
        r.log("meter daily days on record: %s" % ", ".join(days))
        for fn in WATCH:
            short = fn.replace("justhodl-", "")
            cells = []
            total = 0.0
            for d in days:
                row = (daily.get(d) or {}).get(fn) or (daily.get(d) or {}).get(short)
                if row and isinstance(row, (list, tuple)) and len(row) >= 2:
                    cells.append("%s %d inv $%.2f" % (d[5:], int(row[0]), float(row[1])))
                    total += float(row[1])
                else:
                    cells.append("%s -" % d[5:])
            r.log("%s: %s | 8-day $%.2f" % (short, " | ".join(cells), total))
            facts[short + "_8d_usd"] = round(total, 2)
        today_rows = daily.get(days[-1]) or {} if days else {}
        top_today = sorted(((k, v) for k, v in today_rows.items() if isinstance(v, (list, tuple)) and len(v) >= 2), key=lambda kv: -float(kv[1][1]))[:12]
        r.log("top engines %s so far: %s" % (days[-1] if days else "-", ", ".join("%s %d inv $%.2f" % (k.replace("justhodl-", ""), int(v[0]), float(v[1])) for k, v in top_today)))
        if days:
            yday_rows = daily.get(days[-2]) or {} if len(days) > 1 else {}
            top_yday = sorted(((k, v) for k, v in yday_rows.items() if isinstance(v, (list, tuple)) and len(v) >= 2), key=lambda kv: -float(kv[1][1]))[:12]
            r.log("top engines %s: %s" % (days[-2] if len(days) > 1 else "-", ", ".join("%s %d inv $%.2f" % (k.replace("justhodl-", ""), int(v[0]), float(v[1])) for k, v in top_yday)))
        sym = [float(((daily.get(d) or {}).get("justhodl-symdir") or [0, 0])[1]) for d in days[-3:]]
        if sym and max(sym) >= 3.0:
            r.warn("symdir spent $%.2f on its highest of the last three days; at that pace the $50 per-engine cap is met before month-end and symdir would be CAP-held (manual release only) - Khalid's call whether the recount keeps running" % max(sym))

        r.section("B. storage fuse: why no assessment since Dec 16, and what a forced one would read (dry: records nothing)")
        sst = gov({"action": "storage_selftest"}, tries=3)
        live = (sst.get("live") or {}) if "error" not in sst else {}
        live_days = sorted((live.get("days") or {}))
        r.log("live S3 daily points on record: %s | partial: %s" % (", ".join(live_days), json.dumps(live.get("partial") or {})))
        from datetime import datetime, timedelta, timezone
        yday = (datetime.now(timezone.utc) - timedelta(days=1)).date().isoformat()
        if yday not in live_days:
            r.log("the hourly tick's gate assesses yesterday only (yday = %s): no point for %s yet, so every tick since 05:00 UTC passed; "
                  "a day whose S3 point lands after the following midnight is never assessed by the tick" % (yday, yday))
        sc = gov({"action": "storage_check"}, tries=3)   # force=True + dry=True in the handler: evaluates, records nothing
        if "error" in sc:
            r.warn("storage_check (dry) failed: %s" % str(sc["error"])[:400])
        else:
            a = sc.get("assessment") or {}
            r.log("dry forced assessment (not recorded): day %s vs %s | %s -> %s GB (delta %s GB, %s%%) | objects %s | level %s | %s" % (
                a.get("day"), a.get("prev"), a.get("prev_gb"), a.get("gb"), a.get("delta_gb"), a.get("delta_pct"), a.get("objects"), a.get("level"), a.get("reason")))
            facts["dry_assessed_day"] = a.get("day")
            facts["dry_level"] = a.get("level")
            facts["dry_delta_gb"] = a.get("delta_gb")
            if a.get("level"):
                r.warn("a forced assessment would read level %s for %s - the tick skipped it; Khalid's call whether to run {\"action\":\"storage_check\",\"dry\":false}" % (a.get("level"), a.get("day")))
        sto = st.get("storage") or {}
        r.log("state.storage: day %s | last %s" % (sto.get("day"), json.dumps(sto.get("last") or {}, default=str)[:300]))
        facts["storage_state_day"] = sto.get("day")

        r.section("C. summary")
        r.kv(**{k: str(v) for k, v in facts.items()})
        r.ok("follow-up read; nothing changed")
    sys.exit(0)


if __name__ == "__main__":
    main()
