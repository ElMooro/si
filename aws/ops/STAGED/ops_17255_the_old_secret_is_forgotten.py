"""ops 17255 - Khalid, 2026-12-25: "Yes, replace the pass".  Step 3: the old service secret is taken out: the second parameter is gone and the stored files answer
the new word alone (aws/ops/checks/service_secret.py).  Then deploy-workers with all-three.  Public: counts only."""
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/ops/checks", "aws/shared"):
    sys.path.insert(0, str(ROOT / p))


def main():
    import door_bucket
    import service_secret as s
    from ops_report import report
    c = s.clients()
    with report("ops_17255_the_old_secret_is_forgotten") as r:
        r.heading("ops 17255 - the old service secret is taken out")
        second = door_bucket.second(c["ssm"])
        if second and s.earlier(c["ssm"]) != second:
            raise SystemExit("the second one is not the one that was in use before: nothing is taken out")
        said = s.drop(c) if second else "it was gone already"
        ok = not door_bucket.second(c["ssm"]) and bool(s.earlier(c["ssm"])) and s.earlier(c["ssm"]) != s.value(c["ssm"])
        r.log("the bucket %s; the second one gone, the way back still readable in the store's own history: %s" % (said, ok))
        return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
