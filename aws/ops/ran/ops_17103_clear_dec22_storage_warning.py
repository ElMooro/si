"""ops 17103 - on Khalid's yes (2026-12-24): take 2026-12-22 off the storage guard's list of warning days, because its cause is
fixed (search library 2.0, issue #205). The guard's lines stay as they are: Dec 23 is still read against them, and a high day after
it still trips. One field of spend-governor/state.json, backed up first, written only if nothing else changed the file.
His question and answer: "Should I clear the December 22 warning?" - "Yes, clear it" (2026-12-24 02:12 UTC).
UNDO: put "2026-12-22" back into storage.warn_days of that file. The dry storage check (records nothing) is read after."""
from datetime import datetime, timezone
from pathlib import Path
import json
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
PRIVATE, KEY, DAY = "justhodl-ops-private-857687956942", "spend-governor/state.json", "2026-12-22"


def main():
    import boto3
    from ops_report import report
    s3, lam = boto3.client("s3", region_name="us-east-1"), boto3.client("lambda", region_name="us-east-1")

    def dry(r, label):
        out = lam.invoke(FunctionName="justhodl-spend-governor", Payload=json.dumps({"action": "storage_check", "dry": True}).encode())
        r.log("%s, the guard's dry check: %s" % (label, json.dumps(json.loads(out["Payload"].read()), default=str)[:900]))

    with report("ops_17103_clear_dec22_storage_warning") as r:
        r.heading("ops 17103 - the Dec 22 storage warning is cleared")
        while 5 <= datetime.now(timezone.utc).minute <= 12:      # the governor's own hourly run writes this file at :07
            time.sleep(20)
        o = s3.get_object(Bucket=PRIVATE, Key=KEY)
        raw, etag = o["Body"].read(), o["ETag"]
        st = json.loads(raw)
        sto = st["storage"]
        r.log("before: warn_days %s, trip_days %s, last assessed %s (%s)" % (sto.get("warn_days"), sto.get("trip_days"), (sto.get("last") or {}).get("day"), (sto.get("last") or {}).get("level")))
        if DAY not in (sto.get("warn_days") or []):
            dry(r, "now")
            r.ok("nothing to clear")
            return
        dry(r, "before")
        now = datetime.now(timezone.utc)
        s3.put_object(Bucket=PRIVATE, Key="spend-governor/backups/state-before-17103-%s.json" % now.strftime("%Y%m%dT%H%M%SZ"), Body=raw, ContentType="application/json")
        sto["warn_days"] = [d for d in sto["warn_days"] if d != DAY]
        sto.setdefault("cleared", []).append({"day": DAY, "at": now.isoformat(), "why": "cause fixed: search library 2.0 (issue 205); Khalid's yes"})
        s3.put_object(Bucket=PRIVATE, Key=KEY, Body=json.dumps(st, default=str, indent=1, sort_keys=True).encode(), ContentType="application/json", ServerSideEncryption="AES256", IfMatch=etag)
        back = json.loads(s3.get_object(Bucket=PRIVATE, Key=KEY)["Body"].read())["storage"]
        if DAY in back.get("warn_days", []):
            r.fail("the day is still listed")
            sys.exit(1)
        dry(r, "after")
        r.log("undo: put %s back into storage.warn_days of %s (backup beside it in spend-governor/backups/)" % (DAY, KEY))
        r.ok("after: warn_days %s; the lines are unchanged" % back.get("warn_days"))


if __name__ == "__main__":
    main()
