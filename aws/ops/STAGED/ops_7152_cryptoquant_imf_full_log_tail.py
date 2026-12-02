"""ops 7152 - READ-ONLY: what justhodl-cryptoquant and justhodl-imf-full say when they fail (daily health run 2026-12-02).

Ops 7151 read the metrics: justhodl-cryptoquant has errored on every invocation since Nov 25 (3 of 3 a day - the
21:05 UTC scheduled run and its two async retries - about 120 s each; Nov 22-24 it ran clean at ~130 s), and
justhodl-imf-full hit its 850 s timeout three times on Monday Nov 30 (Nov 23 it finished in 67 s). But its single
filter_log_events call over nine days found no failure line for either - that call scans a bounded slice of the group
and returns an empty page with a nextToken when the slice has no match, so a 9-day window needs paging. This reads:
  A. for each engine, the last 3 days of its log group, PAGED, for Traceback / Task timed out / errorMessage / [ERROR]
     lines (redacted; first 8 distinct), and
  B. the newest log stream's last 40 events (redacted) - the engine's own account of its last run.
No invoke, no change. Exit 1 only if neither log group can be read.
"""
from datetime import datetime, timedelta, timezone
from pathlib import Path
import re
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))

REGION = "us-east-1"
ENGINES = ("justhodl-cryptoquant", "justhodl-imf-full")
BAD = '?"Traceback" ?"Task timed out" ?"Runtime exited" ?"errorMessage" ?"Runtime.ImportModuleError" ?"ERROR"'
SECRET_KV = re.compile(r"(?i)\b(api[_-]?key|apikey|access[_-]?key|token|secret|password|passwd|authorization|signature|key)(\s*[=:]\s*|%3D)[^\s&\"',}]+")
LONG_TOKEN = re.compile(r"[A-Za-z0-9_\-+/=]{28,}")
QUERY = re.compile(r"\?[^\s\"']+")


def redact(line):
    line = SECRET_KV.sub(lambda m: m.group(1) + m.group(2) + "***", str(line))
    line = QUERY.sub("?***", line)
    return LONG_TOKEN.sub(lambda m: m.group(0) if ("-" in m.group(0) or "_" in m.group(0)) and not any(c.isdigit() for c in m.group(0)) else "***", line)


def selftest():
    assert "***" in redact("api_key=ABCDEFGH12345") and "justhodl-cryptoquant" in redact("fn justhodl-cryptoquant ok")
    assert redact("https://api.x.com/v1/a?token=abc&b=2").endswith("?***")


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report

    selftest()
    cfg = Config(retries={"max_attempts": 6, "mode": "standard"}, connect_timeout=10, read_timeout=60)
    logs = boto3.client("logs", region_name=REGION, config=cfg)
    now = datetime.now(timezone.utc)
    facts, readable = {}, 0

    with report("ops_7152_cryptoquant_imf_full_log_tail") as r:
        r.heading("ops 7152 - cryptoquant and imf-full: their failure lines (paged) and the newest stream's tail (read-only)")
        for fn in ENGINES:
            group = "/aws/lambda/" + fn
            r.section("%s - failure lines, last 3 days, paged" % fn)
            since = int((now - timedelta(days=3)).timestamp() * 1000)
            bad, token, pages = [], None, 0
            try:
                while pages < 40:
                    kw = dict(logGroupName=group, filterPattern=BAD, startTime=since, limit=100)
                    if token:
                        kw["nextToken"] = token
                    page = logs.filter_log_events(**kw)
                    pages += 1
                    bad.extend(page.get("events") or [])
                    token = page.get("nextToken")
                    if not token or len(bad) >= 60:
                        break
                readable += 1
            except Exception as exc:  # noqa: BLE001
                r.warn("%s: %s: %s" % (group, type(exc).__name__, redact(str(exc))[:200]))
                continue
            r.log("%d failure line(s) over %d page(s)" % (len(bad), pages))
            facts[fn.replace("justhodl-", "") + "_failure_lines_3d"] = len(bad)
            seen = []
            for ev in bad:
                msg = " ".join(ev["message"].split())
                sig = re.sub(r"\d", "0", msg)[:70]
                if sig in seen:
                    continue
                seen.append(sig)
                r.log("  %s %s" % (datetime.fromtimestamp(ev["timestamp"] / 1000, tz=timezone.utc).strftime("%m-%d %H:%M"), redact(msg)[:420]))
                if len(seen) >= 8:
                    break
            r.section("%s - newest stream, last 40 events" % fn)
            try:
                streams = logs.describe_log_streams(logGroupName=group, orderBy="LastEventTime", descending=True, limit=1).get("logStreams") or []
                if not streams:
                    r.warn("no streams")
                    continue
                stream = streams[0]
                r.log("stream %s | last event %s" % (stream["logStreamName"][-30:], datetime.fromtimestamp(stream.get("lastEventTimestamp", 0) / 1000, tz=timezone.utc).isoformat()))
                evs = logs.get_log_events(logGroupName=group, logStreamName=stream["logStreamName"], limit=40, startFromHead=False).get("events") or []
                for ev in evs:
                    msg = " ".join(ev["message"].split())
                    r.log("  %s %s" % (datetime.fromtimestamp(ev["timestamp"] / 1000, tz=timezone.utc).strftime("%m-%d %H:%M:%S"), redact(msg)[:360]))
                facts[fn.replace("justhodl-", "") + "_last_event"] = datetime.fromtimestamp(stream.get("lastEventTimestamp", 0) / 1000, tz=timezone.utc).isoformat()
            except Exception as exc:  # noqa: BLE001
                r.warn("%s newest stream: %s: %s" % (group, type(exc).__name__, redact(str(exc))[:200]))
        r.kv(**{k: str(v) for k, v in facts.items()})
        if not readable:
            r.fail("neither log group could be read")
            sys.exit(1)
        r.ok("read-only; nothing invoked, nothing changed")
    sys.exit(0)


if __name__ == "__main__":
    if "--selftest" in sys.argv:
        selftest()
        print("selftest ok")
    else:
        main()
