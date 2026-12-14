"""ops 7764 - justhodl-fortress 2.2.4 (7763's run stopped at once on a leftover name in 2.2.3's feed log line; nothing published) reads data/sp500.json's members block ({ticker: [fields...]}). Read the last
published data/fortress.json (2.2.2: expect no S&P 500 rows), wait for the new code, run the engine once by hand
(disclosed one-off; its schedule stays 03:30 UTC Tue-Sat), then read what it published."""
from pathlib import Path
import base64
import io
import json
import sys
import time
import zipfile

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
B = "justhodl-dashboard-live"
FN = "justhodl-fortress"


def main():
    import boto3
    import urllib.request
    from botocore.config import Config
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=960, retries={"max_attempts": 0}))

    def doc(key):
        o = s3.get_object(Bucket=B, Key=key)
        return json.loads(o["Body"].read()), o["LastModified"]

    def tally(d):
        board = d.get("board") or []
        ledger = d.get("ledger") or []
        spx_board = [x for x in board if x.get("sp500")]
        tagged = [x for x in ledger if "SP500" in (x.get("flags") or [])]
        return board, spx_board, ledger, tagged

    with report("ops_7764_fortress_sp500_proof") as r:
        r.heading("ops 7764 - fortress S&P 500 members read")
        sp, _ = doc("data/sp500.json")
        mem = sp.get("members")
        r.kv(sp500_members_type=type(mem).__name__, sp500_members=len(mem or {}), sp500_as_of=sp.get("as_of"))

        r.section("errors logged since Dec 12 (scheduled runs)")
        logs = boto3.client("logs", region_name="us-east-1")
        try:
            ev = logs.filter_log_events(logGroupName="/aws/lambda/" + FN, startTime=int((time.time() - 3 * 86400) * 1000),
                                        filterPattern='?ERROR ?Traceback ?"Task timed out" ?REPORT', limit=200).get("events", [])
            for e in ev[-25:]:
                r.log(time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime(e["timestamp"] / 1000)) + " " + e["message"][:300].strip())
        except Exception as exc:  # noqa: BLE001
            r.warn("log read: %s" % exc)

        before, lm = doc("data/fortress.json")
        b, sb, l, t = tally(before)
        r.section("before (last published)")
        r.kv(version=before.get("version") or before.get("v"), generated=before.get("generated_at"), last_modified=str(lm),
             board=len(b), board_sp500=len(sb), ledger=len(l), ledger_sp500_tag=len(t))

        for _ in range(36):
            url = lam.get_function(FunctionName=FN)["Code"]["Location"]
            z = zipfile.ZipFile(io.BytesIO(urllib.request.urlopen(url, timeout=120).read()))
            if 'VERSION = "2.2.4"' in z.read("lambda_function.py").decode():
                break
            time.sleep(20)
        else:
            r.fail("%s: 2.2.4 not deployed" % FN)
            return
        r.ok("%s carries 2.2.4" % FN)

        r.section("live run")
        t0 = time.time()
        out = lam.invoke(FunctionName=FN, Payload=b"{}", LogType="Tail")
        tail = base64.b64decode(out.get("LogResult", "")).decode("utf-8", "replace")
        r.kv(seconds=round(time.time() - t0, 1), function_error=out.get("FunctionError"))
        for line in tail.splitlines()[-10:]:
            r.log(line[:400])

        after, lm2 = doc("data/fortress.json")
        b, sb, l, t = tally(after)
        r.section("after")
        r.kv(version=after.get("version") or after.get("v"), generated=after.get("generated_at"), last_modified=str(lm2),
             n_scored=after.get("n_scored"), tiers=json.dumps(after.get("tiers")), board=len(b), board_sp500=len(sb),
             ledger=len(l), ledger_sp500_tag=len(t), inputs_sp500=(after.get("inputs") or {}).get("sp500"))
        for x in sb[:12]:
            r.log("%s %s tier=%s composite=%s" % (x.get("ticker"), x.get("name"), x.get("tier"), x.get("composite")))
        (r.ok if lm2 > lm else r.fail)("fortress.json rewritten by this run")
        (r.ok if len(sb) > 0 else r.fail)("%d of %d board rows are S&P 500 members" % (len(sb), len(b)))


if __name__ == "__main__":
    main()
