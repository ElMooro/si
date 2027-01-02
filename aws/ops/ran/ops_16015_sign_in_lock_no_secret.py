"""ops 16015 - read-only: which of our engines say they cannot read the service secret, so their questions to other engines
carry no pass. Findings sealed, nothing is changed."""
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import datetime as dt
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/ops/checks", "scripts"):
    sys.path.insert(0, str(ROOT / p))
from ops_report import report  # noqa: E402
import boto3  # noqa: E402
from botocore.config import Config  # noqa: E402

CFG = Config(max_pool_connections=30, connect_timeout=10, read_timeout=30, retries={"max_attempts": 8, "mode": "adaptive"})
logs = boto3.client("logs", region_name="us-east-1", config=CFG)
NAMES = sorted(d.name for d in (ROOT / "aws/lambdas").iterdir() if (d / "source").is_dir() and any("jh_pass" in p.read_text(errors="ignore") for p in (d / "source").rglob("*.py")) or (d / "config.json").exists() and "door_guard" in (d / "config.json").read_text(errors="ignore"))


def said(name):
    c, last = Counter(), 0
    try:
        for page in logs.get_paginator("filter_log_events").paginate(logGroupName="/aws/lambda/" + name, startTime=int((time.time() - 15 * 3600) * 1000), filterPattern='?"no service secret" ?"mode not read"', PaginationConfig={"MaxItems": 100}):
            for e in page["events"]:
                c[e["message"].strip()[:90]] += 1
                last = max(last, e["timestamp"])
    except logs.exceptions.ResourceNotFoundException:
        c["no log"] += 1
    except Exception as e:  # noqa: BLE001
        c[type(e).__name__] += 1
    return name, c, last


def main():
    import sealed_report
    out = ["%d engines asked" % len(NAMES)]
    with report("ops_16015_sign_in_lock_no_secret") as rep:
        rep.heading("16015 - engines without the service secret")
        with ThreadPoolExecutor(6) as ex:
            for n, c, last in ex.map(said, NAMES):
                if c and set(c) != {"no log"}:
                    out.append("%s %s last %s" % (n, dict(c), dt.datetime.fromtimestamp(last / 1000, dt.timezone.utc).strftime("%d %H:%M")))
        rep.lines.append("```\n" + sealed_report.seal("\n".join(out)) + "```\n")
        rep.log("done, findings sealed")


if __name__ == "__main__":
    main()
