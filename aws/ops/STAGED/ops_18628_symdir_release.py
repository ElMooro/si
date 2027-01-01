"""ops 18628 - the symbol engine's hold of Jan 1 was the guard's own mistake: end it and take it off the month's count.

The guard's record of normal days was wiped at the month change, so a normal busy hour read as a storm (governor 1.9.3 puts
the record back).  ops 18627 read who made the calls: our own checks, his devices and our engines.  Here: (1) the record is
back (at least 7 whole days) - else stop; (2) release_anomaly with false_alarm; (3) search, a series and a quote are read
through the data proxy.  No limit is changed.  Details go in the sealed part."""
from pathlib import Path
import base64
import gzip
import json
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

import boto3
from botocore.config import Config

ROOT = next(p for p in Path(__file__).resolve().parents if (p / "aws" / "ops").is_dir())
for p in ("aws/ops", "aws/shared", "aws/ops/checks"):
    sys.path.insert(0, str(ROOT / p))
from ops_report import report  # noqa: E402
import jh_pass  # noqa: E402
import sealed_report  # noqa: E402

CFG = Config(retries={"max_attempts": 8, "mode": "standard"}, connect_timeout=10, read_timeout=200)
lam = boto3.client("lambda", region_name="us-east-1", config=CFG)
s3 = boto3.client("s3", region_name="us-east-1", config=CFG)
BUCKET = "justhodl-ops-private-857687956942"
PROXY = "https://justhodl-data-proxy.raafouis.workers.dev"
SYM, EDG = "justhodl-symdir", "justhodl-edgar-insiders"
WHY = "no record of normal days after the month change; every call was ours"


def state():
    return json.loads(s3.get_object(Bucket=BUCKET, Key="spend-governor/state.json")["Body"].read())


def gov(payload):
    for _ in range(8):
        try:
            r = lam.invoke(FunctionName="justhodl-spend-governor", Payload=json.dumps(payload).encode())
            body = json.loads(r["Payload"].read() or b"{}")
            if r.get("FunctionError"):
                raise RuntimeError("governor error")
            return body
        except lam.exceptions.TooManyRequestsException:
            time.sleep(15)
    raise RuntimeError("governor busy")


def conc(fn):
    return lam.get_function_concurrency(FunctionName=fn).get("ReservedConcurrentExecutions")


def probe(path):
    url = PROXY + path
    h = dict(jh_pass.headers(url), **{"User-Agent": "justhodl-ops/18628", "Cache-Control": "no-cache"})
    t = time.time()
    try:
        with urllib.request.urlopen(urllib.request.Request(url, headers=h), timeout=60) as r:
            b = r.read()
            return {"status": r.status, "bytes": len(b), "s": round(time.time() - t, 1), "head": b[:220].decode("utf-8", "replace")}
    except urllib.error.HTTPError as e:
        return {"status": e.code, "bytes": 0, "s": round(time.time() - t, 1), "head": e.read()[:220].decode("utf-8", "replace")}
    except Exception as e:  # noqa: BLE001
        return {"status": 0, "bytes": 0, "s": round(time.time() - t, 1), "head": type(e).__name__}


PATHS = {"search": "/symsearch?q=" + urllib.parse.quote("copper price %d" % (int(time.time()) % 97)), "search2": "/symsearch?q=unemployment",
         "series": "/series?id=" + urllib.parse.quote("worldbank:NY.GDP.MKTP.KD.ZG:USA", safe=""),
         "quote": "/quote?ids=" + urllib.parse.quote("fred:UNRATE", safe="")}


def main():
    out = {}
    with report("ops_18628_symdir_release") as r:
        r.heading("ops 18628 - end the symbol engine's false hold")
        while 5 <= time.gmtime().tm_min <= 9:      # never across the guard's own hourly look: both write the same state
            time.sleep(20)
        st = state()
        days = (st.get("meter") or {}).get("daily") or {}
        out["days"] = {d: [len(v), v.get(SYM), v.get(EDG)] for d, v in sorted(days.items())}
        out["before"] = {"anomalies": st.get("anomalies"), "reserved": {f: conc(f) for f in (SYM, EDG)}}
        out["probe_before"] = {k: probe(p) for k, p in PATHS.items()}
        try:
            whole = [d for d in days if len(days[d]) > 100]
            r.log("whole days on record: %d" % len(whole))
            if len(whole) < 8:
                r.fail("the record of normal days is not back yet; nothing released")
                raise SystemExit(1)
            held = (st.get("anomalies") or {}).get("holds") or {}
            for fn in (SYM, EDG):
                n = int(held.get(fn) or 0)
                if n:
                    out["release " + fn] = gov({"action": "release_anomaly", "function": fn, "false_alarm": WHY, "holds": n})
            time.sleep(12)
            out["after"] = {"anomalies": state().get("anomalies"), "reserved": {f: conc(f) for f in (SYM, EDG)}}
            out["probe_after"] = {k: probe(p) for k, p in PATHS.items()}
            good = all(v["status"] == 200 and v["bytes"] > 50 for v in out["probe_after"].values())
            r.kv(reserved_after=str(conc(SYM)), **{k: str(v["status"]) for k, v in out["probe_after"].items()})
            if not good or conc(SYM) == 0:
                r.fail("not all answers are back")
                raise SystemExit(1)
            r.ok("the hold is over and the lookups answer")
        finally:
            blob = base64.b64encode(gzip.compress(json.dumps(out, default=str).encode())).decode()
            r.lines += ["<!-- SEALED", sealed_report.seal(blob, (ROOT / "aws/ops/checks/sealed_report_172.pem").read_text()), "SEALED-END -->"]


if __name__ == "__main__":
    main()
