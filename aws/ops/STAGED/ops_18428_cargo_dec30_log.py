"""ops 18428 (read only) - failing-engines task: every [port-cargo] log line of the Dec 30 runs (12:38-13:25 UTC) and of
the last run that published (Dec 26 12:38-12:50 UTC), cut short with addresses removed, to see how many pages each run
asks, how fast, and where the shared minute quota stops it. Nothing is invoked or changed."""
from pathlib import Path
import re
import sys
from datetime import datetime, timezone

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "aws" / "ops"), str(ROOT / "aws" / "shared")]
SCRUB = re.compile(r"(https?://\S+|[A-Za-z0-9_\-]{32,})")
WINDOWS = (("Dec 26", datetime(2026, 12, 26, 12, 38), datetime(2026, 12, 26, 12, 55)),
           ("Dec 30", datetime(2026, 12, 30, 12, 38), datetime(2026, 12, 30, 13, 25)))


def main():
    import boto3
    from ops_report import report
    logs = boto3.client("logs", region_name="us-east-1")
    with report("ops_18428_cargo_dec30_log") as r:
        r.heading("ops 18428 - port cargo log lines")
        for name, a, b in WINDOWS:
            r.section(name)
            token, n = None, 0
            while True:
                kw = dict(logGroupName="/aws/lambda/justhodl-port-cargo", limit=10000,
                          startTime=int(a.replace(tzinfo=timezone.utc).timestamp() * 1000),
                          endTime=int(b.replace(tzinfo=timezone.utc).timestamp() * 1000))
                if token:
                    kw["nextToken"] = token
                resp = logs.filter_log_events(**kw)
                for ev in resp.get("events", []):
                    m = " ".join(ev.get("message", "").split())
                    if not m or m.startswith(("START", "END", "INIT_START")):
                        continue
                    n += 1
                    if n <= 140:
                        t = datetime.fromtimestamp(ev["timestamp"] / 1000, timezone.utc).strftime("%H:%M:%S")
                        r.log("%s %s" % (t, SCRUB.sub("<x>", m)[:220]))
                token = resp.get("nextToken")
                if not token:
                    break
            r.log("%d lines in all" % n)


if __name__ == "__main__":
    main()
