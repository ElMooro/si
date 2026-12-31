"""justhodl-spend-backstop 1.0.0 (Khalid, 2026-12-24: "make sure ... no anomaly would ever drive my monthly spending above the $600 max budget").

Every hour: what left the live bucket for the internet, and what the database was asked, since the last look.  The checks and the brakes are
scripts/spend_backstop.py, byte for byte (tests/deployment/test_spend_backstop.py keeps the copies equal); GitHub runs the same file from
outside AWS and takes over when this engine has not looked for 2.2 hours.  This engine's role may not change who reads the bucket: when it sees a
flood it says so at once and asks the GitHub run to close it.  A database storm it stops itself, through the governor.  Runbook: docs/ops/SPEND_GOVERNOR.md.

  {}                     the hourly look
  {"action": "look"}     reads only
  {"action": "whole"}    reads only: the last hour's downloads over the whole log (the second reading a high figure gets), and how long it took
"""
import time
from datetime import timedelta

import spend_backstop as sb


def lambda_handler(event, context):
    action = (event or {}).get("action", "run")
    if action == "whole":
        t0, now = time.monotonic(), sb.utc_now()
        m = sb.sl.measure(sb.client("s3"), sb.LIVE, now - timedelta(hours=1), now, sb.ACCOUNT, sb.HOME, k=6000, budget_s=170, workers=48, whole=True)
        return dict({k: m.get(k) for k in ("ok", "reason", "gb_out", "hours", "log_files", "read")}, seconds=round(time.monotonic() - t0, 1))
    if action not in ("run", "look"):
        return {"error": "unknown action"}
    run = sb.Run(sb.utc_now(), look=action == "look", key=sb.FLOW, hands=False)
    trouble = run.go((run.downloads, run.database))
    return {"ok": not trouble, "trouble": trouble, "notes": run.notes, "last": run.state.get("last")}
