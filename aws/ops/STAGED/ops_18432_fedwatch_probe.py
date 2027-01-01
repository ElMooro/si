"""ops 18432 (read only) - failing-engines task, Jan 1: why FedWatch stopped publishing on Dec 30. Reads the phase its last
failed request stopped at, then asks Yahoo once per contract for the twelve monthly fed funds futures the engine plans
today, the way the engine asks (10 days of daily bars) and with a month, counting the bars only; and reads the Fed's
meeting calendar page through the engine's own parser. Nothing is invoked or written."""
from pathlib import Path
import json
import sys
import urllib.request
from datetime import datetime, timezone

ROOT = Path(__file__).resolve().parents[3]
SRC = ROOT / "aws" / "lambdas" / "justhodl-fedwatch-rate-probability" / "source"
sys.path[:0] = [str(ROOT / "aws" / "ops"), str(ROOT / "aws" / "shared"), str(SRC)]


def get(url):
    req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0 (JustHodl research)"})
    with urllib.request.urlopen(req, timeout=30) as r:
        return r.status, r.read()


def main():
    import boto3
    from ops_report import report
    import fedwatch_research_model as M
    s3 = boto3.client("s3", region_name="us-east-1")
    with report("ops_18432_fedwatch_probe") as r:
        r.heading("ops 18432 - FedWatch probe")
        objs, tok = [], None
        while True:
            kw = dict(Bucket="justhodl-dashboard-live", Prefix=M.PREFIX + "requests/")
            if tok:
                kw["ContinuationToken"] = tok
            p = s3.list_objects_v2(**kw)
            objs += p.get("Contents", [])
            tok = p.get("NextContinuationToken")
            if not tok:
                break
        for o in sorted(objs, key=lambda o: o["LastModified"])[-4:]:
            d = json.loads(s3.get_object(Bucket="justhodl-dashboard-live", Key=o["Key"])["Body"].read())
            r.log("request %s status %s phase %s error %s" % (o["LastModified"].strftime("%m-%d %H:%M"), d.get("status"), d.get("phase"), d.get("error")))
        plan = M.plan(datetime.now(timezone.utc).isoformat())
        r.section("futures bars")
        for item in plan:
            row = []
            for rng in ("10d", "1mo"):
                url = item["request_url"].replace("range=10d", "range=" + rng)
                try:
                    st, raw = get(url)
                    res = (json.loads(raw).get("chart") or {}).get("result") or []
                    ts = (res[0].get("timestamp") or []) if res else []
                    last = datetime.fromtimestamp(ts[-1], timezone.utc).strftime("%m-%d") if ts else "-"
                    row.append("%s: %s bars, last %s" % (rng, len(ts), last))
                except Exception as e:  # noqa: BLE001
                    row.append("%s: %s" % (rng, type(e).__name__ + (" " + str(getattr(e, "code", "")) if hasattr(e, "code") else "")))
            r.log("%s %s | %s" % (item["symbol"], item["contract_month"], " | ".join(row)))
        r.section("calendar")
        try:
            st, raw = get(M.CALENDAR_URL)
            names = [n for n in dir(M) if "calendar" in n.lower() or "meeting" in n.lower()]
            r.log("calendar page %s, %d bytes; parser names %s" % (st, len(raw), names))
        except Exception as e:  # noqa: BLE001
            r.warn("calendar: %s" % type(e).__name__)


if __name__ == "__main__":
    main()
