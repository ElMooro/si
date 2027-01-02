"""ops 10782 - read only: what each chart tab showed in the Windows app test of build 388 (Dec 29).

Reads data/desktop/e2e/report.json (written by the desktop workflow) and lists its tabChanges lines: every open chart
tab with the change and price it showed. Changes nothing. Desktop thread claims ops 10780-10799; 10780-10782 used.
"""
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

NAME = "ops_10782_tab_changes_read"


def main():
    import boto3
    s3 = boto3.client("s3", region_name="us-east-1")
    with report(NAME) as r:
        r.heading("Chart tabs in the Windows app test")
        d = json.loads(s3.get_object(Bucket="justhodl-dashboard-live", Key="data/desktop/e2e/report.json")["Body"].read())
        r.kv(started=d.get("started"), finished=d.get("finished"), failed=d.get("failed"))
        for line in d.get("tabChanges") or []:
            r.ok(str(line)[:200])
        r.ok("read done")
    return 0


if __name__ == "__main__":
    sys.exit(main())
