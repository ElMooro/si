"""justhodl-spend-backstop 1.0.0 (Khalid, 2026-12-24: "make sure ... no anomaly would ever drive my monthly spending above the $600 max budget").

Every hour: what left the live bucket for the internet, and what the database was asked, since the last look.  The checks and the brakes are
scripts/spend_backstop.py, byte for byte (tests/deployment/test_spend_backstop.py keeps the copies equal); GitHub runs the same file from
outside AWS and takes over when this engine has not looked for 2.2 hours.  Runbook: docs/ops/SPEND_GOVERNOR.md.

  {}                     the hourly look
  {"action": "look"}     reads only
  {"action": "drill"}    proves it may refuse an address: 192.0.2.1 (an address nobody has) is refused and let back in, the policy read each time
"""
import spend_backstop as sb


def lambda_handler(event, context):
    action = (event or {}).get("action", "run")
    if action not in ("run", "look", "drill"):
        return {"error": "unknown action"}
    run = sb.Run(sb.utc_now(), look=action == "look", key=sb.FLOW)
    if action == "drill":
        had = list(run.state.get("denied") or [])
        before = run.policy()
        try:
            run.deny(had + ["192.0.2.1"])
            refused = any(s.get("Sid") == sb.SID and "192.0.2.1" in str(s["Condition"]) for s in run.policy()["Statement"])
        finally:
            run.deny(had)
        return {"ok": refused and run.policy() == before, "refused": refused, "block_readable": bool(run.public_block())}
    trouble = run.go((run.downloads, run.database))
    return {"ok": not trouble, "trouble": trouble, "notes": run.notes, "last": run.state.get("last")}
