"""ops 9987 - read-only: which provider requests failed in the accounting source refreshes of Dec 17 and Dec 19
(the forensic screen's source), and what the provider answered (HTTP status and rate-limit headers only; no body,
no key). Reads the retained private journal."""
from pathlib import Path
import json
import re
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "aws" / "ops"), str(ROOT / "aws" / "ops" / "checks"), str(ROOT / "aws" / "shared")]
BUCKET = "justhodl-dashboard-live"
RUNS = ["50144718848", "50472598362"]


def main():
    import boto3
    from ops_report import report
    import financial_statement_campaign as campaign
    s3 = boto3.client("s3", region_name="us-east-1")

    def get(key):
        return json.loads(s3.get_object(Bucket=BUCKET, Key=key)["Body"].read())

    with report("ops_9987_accounting_refresh_failures") as r:
        r.heading("ops 9987 - accounting refresh failed requests")
        for run in RUNS:
            rid = "scheduled-accounting-source:" + run
            r.section(rid)
            try:
                st = get(campaign.request_key(rid, "refresh"))
            except Exception as exc:  # noqa: BLE001
                r.warn("refresh journal: %s" % str(exc)[:100])
                continue
            errs = st.get("source_errors") or {}
            r.log("status %s, captures %d, errors %d" % (st.get("status"), len(st.get("captures") or {}), len(errs)))
            for url, et in list(errs.items())[:6]:
                safe = re.sub(r"apikey=[^&]+", "apikey=***", url)
                try:
                    j = get(campaign.request_key(rid, url))
                    r.log("%s -> %s; http %s; headers %s; journal status %s" % (safe[:160], et, j.get("http_status"),
                          json.dumps(j.get("headers"))[:300], j.get("status")))
                except Exception as exc:  # noqa: BLE001
                    r.log("%s -> %s; request journal: %s" % (safe[:160], et, str(exc)[:80]))
        r.ok("probe done")


if __name__ == "__main__":
    main()
