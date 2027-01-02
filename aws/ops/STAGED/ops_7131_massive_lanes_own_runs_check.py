#!/usr/bin/env python3
"""ops 7131 - Request J (replace Massive): the chart's daily candles and today's forming bar after their deploys.
READ-ONLY and re-runnable: reads function code, logs and the warehouse; starts nothing, writes nothing.

  justhodl-polygon-today 1.1.0  every five minutes in the New York session (the fan-out's lane): Massive's snapshot
                                first, FMP's four whole-exchange quote files when it is refused
  justhodl-tv-bars v1.4         its append, Mon-Fri 22:52 UTC: a session the warehouse holds is read from the warehouse,
                                Massive is asked only for one that is not there
"""
from datetime import datetime, timedelta, timezone
from pathlib import Path
import gzip
import io
import json
import re
import sys
import urllib.request
import zipfile

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7131_massive_lanes_own_runs_check"
REGION, LIVE = "us-east-1", "justhodl-dashboard-live"
UTC = timezone.utc
_MASK = [(re.compile(r"(api_?key=|apikey=|token=|Bearer\s+)[^&\s\"']*", re.I), r"\1***"), (re.compile(r"[\w.+-]+\x40[\w-]+\.[\w.-]+"), "***")]


def clean(text):
    text = str(text)
    for pat, rep in _MASK:
        text = pat.sub(rep, text)
    return text


def main():
    import boto3
    from ops_report import report
    s3, lam, logs = (boto3.client(x, region_name=REGION) for x in ("s3", "lambda", "logs"))
    now, fails = datetime.now(UTC), []
    with report(NAME) as r:
        def say(text, limit=1800):
            r.log(clean(text)[:limit])

        def check(ok, text):
            (r.ok if ok else r.fail)(clean(text)[:1700])
            if not ok:
                fails.append(text)
            return ok

        def get(key):
            body = s3.get_object(Bucket=LIVE, Key=key)["Body"].read()
            return json.loads(gzip.decompress(body) if body[:2] == b"\x1f\x8b" else body)

        def code(fn, modules):
            cfg = lam.get_function_configuration(FunctionName=fn)
            with urllib.request.urlopen(lam.get_function(FunctionName=fn)["Code"]["Location"], timeout=60) as resp:
                zf = zipfile.ZipFile(io.BytesIO(resp.read()))
            src = ROOT / "aws/lambdas" / fn / "source"
            same = [m for m in modules if m in zf.namelist() and zf.read(m).decode("utf-8") == (src / m).read_text(encoding="utf-8")]
            changed = datetime.fromisoformat(str(cfg.get("LastModified")).replace("+0000", "+00:00"))
            check(len(same) == len(modules) and cfg.get("State") == "Active", "%s holds the repo's %d modules, byte for byte (code changed %s, %s MB, %s s)" % (
                fn, len(modules), changed.strftime("%m-%d %H:%M"), cfg.get("MemorySize"), cfg.get("Timeout")))
            return changed

        def runs_since(fn, since, said_pat):
            group, start = "/aws/lambda/" + fn, int(since.timestamp() * 1000)
            runs, errors, said = [], [], []
            for page in logs.get_paginator("filter_log_events").paginate(logGroupName=group, startTime=start, filterPattern='"REPORT RequestId"', PaginationConfig={"MaxItems": 400}):
                for ev in page.get("events") or []:
                    m = re.search(r"Duration: ([\d.]+) ms.*Max Memory Used: (\d+) MB", ev["message"])
                    runs.append((datetime.fromtimestamp(ev["timestamp"] / 1000, UTC), m and round(float(m.group(1)) / 1000, 1), m and int(m.group(2))))
            for pat in ('"Task timed out"', '"Traceback"', '"Runtime.OutOfMemory"', '"[ERROR]"'):
                for page in logs.get_paginator("filter_log_events").paginate(logGroupName=group, startTime=start, filterPattern=pat, PaginationConfig={"MaxItems": 30}):
                    errors += [(datetime.fromtimestamp(ev["timestamp"] / 1000, UTC).strftime("%m-%d %H:%M"), ev["message"][:160]) for ev in page.get("events") or []]
            for page in logs.get_paginator("filter_log_events").paginate(logGroupName=group, startTime=start, filterPattern=said_pat, PaginationConfig={"MaxItems": 400}):
                said += [(datetime.fromtimestamp(ev["timestamp"] / 1000, UTC), ev["message"].strip()) for ev in page.get("events") or []]
            return sorted(runs), errors, sorted(said)

        r.heading("7131 - the chart's daily candles and the forming bar after their deploys, %s (read-only)" % now.isoformat(timespec="minutes"))

        r.section("justhodl-polygon-today (today's forming bar)")
        changed = code("justhodl-polygon-today", ["lambda_function.py"])
        runs, errors, said = runs_since("justhodl-polygon-today", changed, '"justhodl-polygon-today"')
        docs = []
        for at, line in said:
            try:
                docs.append((at, json.loads(line[line.index("{"):])))
            except Exception:                            # noqa: BLE001
                continue
        new = [(at, d) for at, d in docs if d.get("version") == "1.1.0"]
        wrote = [(at, d) for at, d in new if d.get("wrote")]
        say("runs since the deploy: %d (first %s, last %s); seconds %s; memory %s MB" % (
            len(runs), runs and runs[0][0].strftime("%H:%M"), runs and runs[-1][0].strftime("%H:%M"), sorted({x[1] for x in runs})[-3:], sorted({x[2] for x in runs})[-2:]))
        say("what they said: version 1.1.0 on %d, wrote on %d; hosts %s; from the stand-in %d; not written because %s" % (
            len(new), len(wrote), sorted({str(d.get("host")) for _a, d in wrote}), sum(1 for _a, d in wrote if d.get("stand_in")), sorted({str(d.get("why"))[:70] for _a, d in new if not d.get("wrote")})))
        if wrote:
            say("the last one: %s" % json.dumps({k: v for k, v in wrote[-1][1].items() if k != "sample_spy"}))
        check(not errors, "no error or timeout in its log since the deploy: %s" % errors[:3])
        man = get("data/warm/polygon-full/today-manifest.json")
        age = (now - datetime.fromisoformat(man["generated_at"])).total_seconds() / 60.0
        say("the manifest: version %s, session %s, as of %s, written %.0f minutes ago, %s names, host %s, stand-in %s, %.2f s" % (
            man.get("version"), man.get("session"), man.get("as_of"), age, man.get("n"), man.get("host"), man.get("stand_in"), man.get("seconds") or 0))
        from zoneinfo import ZoneInfo
        ny = now.astimezone(ZoneInfo("America/New_York"))
        in_session = ny.weekday() < 5 and (9, 40) <= (ny.hour, ny.minute) <= (16, 50)
        if in_session or wrote:
            check(len(wrote) >= 1 and man.get("version") == "1.1.0" and (age < 12 or not in_session), "it runs as 1.1.0 and writes the forming bars%s" % (" every five minutes" if in_session else ""))
            check(man.get("stand_in") is None and str(man.get("host")).startswith("https://api."), "Massive answered, so the stand-in was not used: host %s" % man.get("host"))
            check((man.get("n") or 0) >= 8000, "%s names carry today's bar" % man.get("n"))
        else:
            say("outside the session and no run of 1.1.0 has written yet: its first session run is the proof (run this op again then)")

        r.section("justhodl-tv-bars (the chart's daily candles)")
        changed = code("justhodl-tv-bars", ["lambda_function.py", "market_history_integrity.py"])
        idx = json.loads(s3.get_object(Bucket=LIVE, Key="data/warm/tv-bars/universe/_index.json")["Body"].read())
        pa = {k: v for k, v in (idx.get("polygon_append") or {}).items() if k != "sample"}
        say("the bank's last append: %s" % json.dumps(pa))
        at = datetime.fromisoformat(pa["at"]) if pa.get("at") else None
        lasts = {}
        for s, m in (idx.get("symbols") or {}).items():
            if s.split(":")[0] in ("US", "NASDAQ", "NYSE", "AMEX", "NYSEARCA", "BATS", "CBOE") and isinstance(m, dict):
                lasts[(m.get("last") or "")[:10]] = lasts.get((m.get("last") or "")[:10], 0) + 1
        say("last bar of its US names: %s" % dict(sorted(lasts.items())[-4:]))
        runs, errors, _said = runs_since("justhodl-tv-bars", changed, '"polygon-append"')
        say("runs since the deploy (ended, seconds, MB): %s" % [(x[0].strftime("%m-%d %H:%M"), x[1], x[2]) for x in runs[-6:]])
        check(not errors, "no error or timeout in its log since the deploy: %s" % errors[:3])
        if at and at > changed:
            check("from_warehouse" in pa and pa.get("failed") == 0, "the append ran with v1.4 at %s: through %s, %s names appended, from the warehouse %s, from the stand-in %s, Massive asked %s time(s), refused %s, waiting %s" % (
                at.strftime("%m-%d %H:%M"), pa.get("through"), pa.get("appended_symbols"), pa.get("from_warehouse"), pa.get("from_stand_in"), pa.get("calls"), pa.get("massive_refused"), pa.get("waiting_for_the_warehouse")))
            check((pa.get("appended_symbols") or 0) >= 250 and max(lasts, key=lasts.get) == pa.get("through"), "the bank's US names end on %s" % pa.get("through"))
        else:
            say("the append has not run since the deploy (it runs Mon-Fri 22:52 UTC): run this op again after it")
        r.kv(failed_checks=len(fails), read_only=True)
        if fails:
            raise SystemExit(1)
        r.ok("both lanes are as they should be; nothing was started or changed")


if __name__ == "__main__":
    main()
