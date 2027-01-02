"""ops 10347 - raise justhodl-symdir's own monthly cap to $75 (control.json engine_caps) for one full watchlist recount
and the fills that follow.  Khalid, 2026-12-19 15:42 UTC: "Raise it just one time to do the full recount and fill in the
missing ones".  It goes back to $50 when the recount is done (ops in this thread).  Backs up control.json first; touches
nothing else.  Also prints what counts against the cap: month-to-date less what had accrued at the Dec 15 release.
"""
import json
import pathlib
import sys
import time

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
BUCKET = "justhodl-ops-private-857687956942"
KEY = "spend-governor/control.json"
FN = "justhodl-symdir"


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    lam = boto3.client("lambda", region_name="us-east-1")
    with report("ops_10347_symdir_cap_75_once") as r:
        try:
            ctl = json.loads(s3.get_object(Bucket=BUCKET, Key=KEY)["Body"].read())
        except s3.exceptions.NoSuchKey:
            ctl = {}
        stamp = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
        s3.put_object(Bucket=BUCKET, Key="spend-governor/backups/control-before-10347-%s.json" % stamp, Body=json.dumps(ctl).encode())
        before = (ctl.get("engine_caps") or {}).get(FN)
        ctl.setdefault("engine_caps", {})[FN] = 75.0
        ctl.setdefault("engine_cap_notes", {})[FN] = ("Khalid 2026-12-19 15:42 UTC: raise once for one full watchlist recount and "
                                                     "fills; back to the $50 default when done (ops 10347)")
        s3.put_object(Bucket=BUCKET, Key=KEY, Body=json.dumps(ctl, indent=1).encode(), ContentType="application/json")
        resp = json.loads(lam.invoke(FunctionName="justhodl-spend-governor", Payload=json.dumps({"action": "caps"}).encode())["Payload"].read())
        top = dict(resp.get("month_to_date_top") or [])
        rel = (resp.get("released") or {}).get(FN) or {}
        mtd = float(top.get(FN, 0) or 0)
        counted = mtd - float(rel.get("mtd_at_release") or 0)
        r.kv(cap_before=before if before is not None else "default 50", cap_now=(resp.get("overrides") or {}).get(FN),
             symdir_mtd=round(mtd, 2), mtd_at_release=rel.get("mtd_at_release"), counted_against_cap=round(counted, 2),
             headroom=round(75.0 - counted, 2))
        if (resp.get("overrides") or {}).get(FN) != 75.0:
            r.fail("governor does not show the $75 override")
            sys.exit(1)
        r.ok("symdir cap $75 for the recount; counted so far $%.2f" % counted)


if __name__ == "__main__":
    main()
