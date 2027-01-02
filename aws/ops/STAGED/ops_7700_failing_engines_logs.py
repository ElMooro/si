"""ops 7700 - READ-ONLY: the full log of the newest failing run for the engines ops 7699 found failing (Dec 13).

ops 7699: signal-genealogy 18/18 (complete_artifact_exceeds_budget), portfolio-snapshot 9/9 (retention vs lifecycle guard),
morning-intelligence 9/9 since 12-11 and proven-alpha 6/6 since 12-11 (no error line in the tail window),
cycle-clock / macro-nowcast one failed run a day since 12-11 ("Native ... publication failed; inspect reviewed request
evidence"), estimate-revisions 7/11 ("Original received calendar required"). This op prints, per engine, the newest log
stream that holds a failure (or the newest stream), up to 70 lines, redacted, plus the REPORT lines (duration, memory).
Nothing is invoked or written.
"""
from datetime import datetime, timedelta, timezone
from pathlib import Path
import re
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
REGION = "us-east-1"
ENGINES = ["justhodl-proven-alpha", "justhodl-morning-intelligence", "justhodl-cycle-clock", "justhodl-macro-nowcast",
           "justhodl-estimate-revisions", "justhodl-signal-genealogy"]
FAIL = re.compile(r"(?i)\[ERROR\]|Traceback|Task timed out|errorMessage|Runtime exited|Status: error")
SECRET_KV = re.compile(r"(?i)\b(api[_-]?key|apikey|access[_-]?key|token|secret|password|passwd|authorization|signature|key)(\s*[=:]\s*|%3D)[^\s&\"',}]+")
LONG_TOKEN = re.compile(r"[A-Za-z0-9+/=]{32,}")
EMAIL = re.compile(r"[\w.+-]+@[\w-]+\.[\w.]+")
BOT = re.compile(r"bot\d+:[\w-]+")


def redact(line):
    line = SECRET_KV.sub(lambda m: m.group(1) + m.group(2) + "***", str(line))
    line = BOT.sub("bot***", EMAIL.sub("<email>", line))
    return LONG_TOKEN.sub("***", line)


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report

    assert "***" in redact("token=abc") and "bot***" in redact("https://api.telegram.org/bot123:AAx/send")
    cfg = Config(retries={"max_attempts": 8, "mode": "adaptive"}, connect_timeout=10, read_timeout=60)
    logs = boto3.client("logs", region_name=REGION, config=cfg)
    now = datetime.now(timezone.utc)
    t0 = int((now - timedelta(days=3)).timestamp() * 1000)
    with report("ops_7700_failing_engines_logs") as r:
        r.heading("ops 7700 - newest failing run's log for six failing engines (read-only)")
        for fn in ENGINES:
            r.section(fn)
            g = "/aws/lambda/" + fn
            try:
                st = logs.describe_log_streams(logGroupName=g, orderBy="LastEventTime", descending=True, limit=8)["logStreams"]
            except Exception as exc:  # noqa: BLE001
                r.warn("streams: %s" % type(exc).__name__)
                continue
            picked = None
            for s in st:
                ev = logs.get_log_events(logGroupName=g, logStreamName=s["logStreamName"], startTime=t0, limit=1000, startFromHead=True)["events"]
                if not ev:
                    continue
                if picked is None:
                    picked = (s, ev)
                if any(FAIL.search(e["message"]) for e in ev):
                    picked = (s, ev)
                    break
            if not picked:
                r.log("no events in 3 days in the newest 8 streams")
                continue
            s, ev = picked
            r.log("stream last event %s, %d events" % (datetime.fromtimestamp(s.get("lastEventTimestamp", 0) / 1000, timezone.utc).isoformat()[:16], len(ev)))
            idx = [i for i, e in enumerate(ev) if FAIL.search(e["message"])]
            sel = ev[max(0, (idx[0] if idx else len(ev)) - 45): (idx[0] + 25) if idx else len(ev)]
            for e in sel[-70:]:
                msg = redact(e["message"].rstrip().replace("\n", " | "))
                r.log("%s %s" % (datetime.fromtimestamp(e["timestamp"] / 1000, timezone.utc).strftime("%m-%d %H:%M:%S"), msg[:300]))
            for e in ev:
                if e["message"].startswith("REPORT"):
                    r.log("REPORT " + e["message"][7:200].replace("\t", " ").strip())


if __name__ == "__main__":
    main()
