"""ops 16493 (retail tracker task): put the working Nasdaq key back and load the retail history (Khalid's yes, Dec 23
22:59 UTC: "Yes, switch the key").

ops 16492 found the key saved by hand on Dec 15 (parameter version 2, 32 characters) answers 429 "account disabled" while
the older key (version 1, 20 characters) reads NDAQ/RTAT.  This op:
  1. saves the version 1 value as a new version of /justhodl/nasdaq-datalink/api-key (version 2 stays in the
     parameter's history, recoverable); logs the version numbers;
  2. clears ndl_limit's stop only if it is the one ops 16490 set at 21:55 UTC today;
  3. runs justhodl-retail-flow (RequestResponse, one run at a time, ndl_limit spacing and caps inside) up to 3 times,
     stopping at the first run that reports a 429 / account lock or loads nothing new;
  4. after the engine runs, makes one Sharadar call (SHARADAR/TICKERS, one row, status and row count only);
  5. reports the private load state (years, first and last day) and the public page document's headline numbers.
No key and no raw row is printed."""
import gzip
import json
import pathlib
import subprocess
import sys
import tempfile
import time
import os
import urllib.parse

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
PARAM = "/justhodl/nasdaq-datalink/api-key"
BUCKET = "justhodl-dashboard-live"
FN = "justhodl-retail-flow"


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    ssm = boto3.client("ssm", region_name="us-east-1")
    s3 = boto3.client("s3")
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=960, retries={"max_attempts": 0}))
    with report("ops_16493_switch_key_and_load") as r:
        r.section("1. the stored key")
        hist = ssm.get_parameter_history(Name=PARAM, WithDecryption=True, MaxResults=50)["Parameters"]
        cur = ssm.get_parameter(Name=PARAM, WithDecryption=True)["Parameter"]
        v1 = [h for h in hist if str(h.get("Version")) == "1"]
        if not v1 or len((v1[0].get("Value") or "").strip()) != 20:
            r.fail("version 1 (the 20-character key) not found; nothing changed")
            return
        old = v1[0]["Value"].strip()
        if cur["Value"].strip() == old:
            r.log("stored key already is the 20-character key (version %s)" % cur.get("Version"))
        else:
            kw = {"Name": PARAM, "Value": old, "Type": "SecureString", "Overwrite": True}
            if v1[0].get("KeyId"):
                kw["KeyId"] = v1[0]["KeyId"]
            res = ssm.put_parameter(**kw)
            r.log("saved the 20-character key as version %s; the Dec 15 key stays in history as version %s" % (res.get("Version"), cur.get("Version")))
            r.kv(new_version=res.get("Version"), dec15_version=cur.get("Version"))

        r.section("2. our own pause")
        try:
            st = json.loads(s3.get_object(Bucket=BUCKET, Key="ndl-limit/stop.json")["Body"].read())
            r.log("stop on file: caller %s, at %s, until %s" % (st.get("caller"), st.get("at"), st.get("until")))
            if st.get("caller") == "ops" and str(st.get("at", "")).startswith("2026-12-23T21:5"):
                s3.delete_object(Bucket=BUCKET, Key="ndl-limit/stop.json")
                r.log("cleared it (it was the one ops 16490 set at 21:55 UTC)")
            else:
                r.warn("a different stop is on file; left in place and stopping")
                return
        except s3.exceptions.NoSuchKey:
            r.log("no stop on file")

        r.section("3. load the retail history, one run at a time")
        for i in range(3):
            t0 = time.time()
            out = lam.invoke(FunctionName=FN, InvocationType="RequestResponse", LogType="Tail", Payload=b'{"budget_s": 860}')
            body = out["Payload"].read().decode("utf-8", "replace")[:600]
            import base64
            tail = base64.b64decode(out.get("LogResult") or b"").decode("utf-8", "replace")
            lines = [l for l in tail.splitlines() if any(w in l for w in ("[access]", "[bank]", "429", "QELx", "error", "Error"))]
            r.log("run %d (%.0f s): %s" % (i + 1, time.time() - t0, body.replace(old, "<KEY>")))
            for l in lines[-12:]:
                r.log("   %s" % l.replace(old, "<KEY>")[:300])
            stp = None
            try:
                stp = json.loads(s3.get_object(Bucket=BUCKET, Key="ndl-limit/stop.json")["Body"].read())
            except Exception:  # noqa: BLE001
                pass
            if stp or "429" in body or "QELx06" in tail:
                r.warn("Nasdaq answered 429 / the account lock: stopped loading")
                break
            try:
                state = json.loads(gzip.decompress(s3.get_object(Bucket=BUCKET, Key="rtat-bank/_state.json.gz")["Body"].read()))
            except Exception:  # noqa: BLE001
                state = {}
            yrs = {y: (v or {}).get("days") for y, v in sorted((state.get("years") or {}).items())}
            r.log("   load state: first %s, last %s, years %s, current year loaded %s, complete %s" % (
                state.get("first_day"), state.get("last_day"), yrs, state.get("current_year_loaded"), state.get("complete")))
            if state.get("complete"):
                break
            if not any(w in tail for w in ("by export", "new day")):
                r.log("   nothing new loaded this run; stopping")
                break

        r.section("4. Sharadar, one call")
        time.sleep(4)
        url = "https://data.nasdaq.com/api/v3/datatables/SHARADAR/TICKERS.json?qopts.per_page=1&api_key=" + urllib.parse.quote(old)
        with tempfile.NamedTemporaryFile("w", delete=False) as cfg:
            cfg.write('url = "%s"\n' % url)
            p = cfg.name
        res = subprocess.run(["curl", "-sS", "--max-time", "40", "-K", p, "-w", "\n__HTTP__%{http_code}"], capture_output=True)
        os.unlink(p)
        b, _, code = res.stdout.decode("utf-8", "replace").rpartition("\n__HTTP__")
        try:
            n = len(((json.loads(b).get("datatable") or {}).get("data")) or [])
        except Exception:  # noqa: BLE001
            n = -1
        r.log("SHARADAR/TICKERS: HTTP %s, %d row(s)%s" % (code.strip(), n, "" if code.strip() == "200" else ", answer: " + b.replace(old, "<KEY>")[:300]))
        r.kv(sharadar_http=code.strip())

        r.section("5. the public page document")
        try:
            d = json.loads(s3.get_object(Bucket=BUCKET, Key="data/retail-flow.json")["Body"].read())
            r.log("retail-flow.json: status %s, generated %s, as_of %s" % (d.get("status"), d.get("generated_at"), d.get("as_of")))
            cov = d.get("coverage") or {}
            r.log("coverage: %s" % json.dumps(cov)[:400])
            r.kv(page_status=d.get("status"), as_of=d.get("as_of"))
        except Exception as ex:  # noqa: BLE001
            r.log("retail-flow.json: %r" % ex)
        r.ok("done")


if __name__ == "__main__":
    main()
