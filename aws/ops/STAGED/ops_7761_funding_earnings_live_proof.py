"""ops 7761 - live proof after commit 241cc6f4 (early-warning 1.2.0, earnings 1.3.0). Confirm both functions carry the
new code, run early-warning's bank-funding section alone and the earnings desk once, then read what they published."""
from datetime import datetime, timezone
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


def main():
    import boto3
    import urllib.request
    from botocore.config import Config
    from ops_report import report
    s3 = boto3.client("s3", region_name="us-east-1")
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=900, retries={"max_attempts": 0}))

    def doc(key):
        o = s3.get_object(Bucket=B, Key=key)
        return json.loads(o["Body"].read()), o["LastModified"]

    with report("ops_7761_funding_earnings_live_proof") as r:
        r.heading("ops 7761 - bank funding and earnings calendar, live runs")
        for fn, marker in (("justhodl-early-warning", 'VERSION = "1.2.0"'), ("justhodl-earnings", 'VERSION = "1.3.0"')):
            for _ in range(30):
                url = lam.get_function(FunctionName=fn)["Code"]["Location"]
                z = zipfile.ZipFile(io.BytesIO(urllib.request.urlopen(url, timeout=60).read()))
                if marker in z.read("lambda_function.py").decode():
                    break
                time.sleep(20)
            else:
                r.fail("%s: new code not deployed" % fn)
                return
            r.ok("%s carries %s" % (fn, marker))

        t = time.time()
        out = lam.invoke(FunctionName="justhodl-early-warning", Payload=json.dumps({"only": ["bank-funding"]}).encode(), LogType="Tail")
        tail = base64.b64decode(out.get("LogResult", "")).decode("utf-8", "replace")
        r.kv(early_warning_seconds=round(time.time() - t, 1), function_error=out.get("FunctionError"))
        for line in tail.splitlines()[-12:]:
            r.log(line[:400])
        ov, lm = doc("data/early-warning.json")
        bf = (ov.get("sections") or {}).get("bank-funding") or {}
        r.kv(overview_generated=ov.get("generated_at"), bank_funding_ok=bf.get("ok"), bf_as_of=bf.get("as_of"), problem=bf.get("problem"))
        r.log("headline: %s" % bf.get("headline"))
        (r.ok if bf.get("ok") else r.fail)("bank-funding section %s" % ("read fresh" if bf.get("ok") else "still failing"))

        t = time.time()
        out = lam.invoke(FunctionName="justhodl-earnings", Payload=b"{}", LogType="Tail")
        tail = base64.b64decode(out.get("LogResult", "")).decode("utf-8", "replace")
        r.kv(earnings_seconds=round(time.time() - t, 1), function_error=out.get("FunctionError"))
        for line in tail.splitlines()[-8:]:
            r.log(line[:400])
        e, lm = doc("data/earnings.json")
        um = e.get("upcoming_meta") or {}
        r.kv(v=e.get("v"), generated=e.get("generated_at"), n_upcoming=um.get("n"), n_sp500=um.get("n_sp500"),
             window="%s..%s" % (um.get("from"), um.get("to")), beat_league=len(e.get("beat_league") or []),
             reporters=(e.get("stats") or {}).get("n_reporters"))
        for u in (e.get("upcoming") or [])[:15]:
            r.log("%s %s %s sp500=%s mcap_b=%s eps_e=%s" % (u["date"], u["t"], u.get("time"), u["sp500"], u.get("mcap_b"), u.get("eps_e")))
        r.log("by day: " + json.dumps({d: v["n"] for d, v in (um.get("by_day") or {}).items()}))
        (r.ok if (um.get("n") or 0) > 50 else r.fail)("earnings.json lists %s upcoming reporters" % um.get("n"))


if __name__ == "__main__":
    main()
