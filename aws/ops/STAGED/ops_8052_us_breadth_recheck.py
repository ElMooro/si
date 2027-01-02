"""ops 8052 - recheck the whole-US breadth ids after free_lanes put the exchange breadth engine's longer file before
market internals (USI:ADVDEC.US answered 500 in ops 8051 on a blank day in market internals), and confirm
justhodl-sharadar-bank 1.1.0 (history load by itself once the key opens prices) is deployed with 3008 MB.
Read-only apart from symdir series calls with nocache (one each); does not run the Sharadar engine.
"""
from pathlib import Path
import base64
import gzip
import io
import json
import sys
import time
import urllib.request
import zipfile

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
BUCKET = "justhodl-dashboard-live"


def zip_has(lam, fn, member, needle):
    try:
        loc = lam.get_function(FunctionName=fn)["Code"]["Location"]
    except Exception:  # noqa: BLE001
        return False
    z = zipfile.ZipFile(io.BytesIO(urllib.request.urlopen(loc, timeout=60).read()))
    return member in z.namelist() and needle in z.read(member)


def series(lam, sid):
    ev = {"mode": "series", "id": sid, "queryStringParameters": {"id": sid, "nocache": "1"}}
    out = lam.invoke(FunctionName="justhodl-symdir", Payload=json.dumps(ev).encode())
    p = json.loads(out["Payload"].read())
    body = p.get("body") or "{}"
    if p.get("isBase64Encoded"):
        body = gzip.decompress(base64.b64decode(body)).decode()
    return p.get("statusCode"), json.loads(body)



CHECK = ["USI:ADVDEC.US", "USI:ADVN.US", "USI:DECL.US", "USI:UNCH.US", "USI:UPVOL.US", "USI:DNVOL.US", "USI:YRLO.US",
         "USI:YRHI.US", "USI:TRIN.US", "USI:ADVN.NY"]


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=300, retries={"max_attempts": 0}))
    with report("ops_8052_us_breadth_recheck") as r:
        t0 = time.time()
        while not (zip_has(lam, "justhodl-symdir", "free_lanes.py", b"longer, same rules")
                   and zip_has(lam, "justhodl-sharadar-bank", "lambda_function.py", b'VERSION = "1.1.0"')):
            if time.time() - t0 > 2700:
                r.fail("symdir or sharadar-bank not deployed after 45 minutes")
                return
            time.sleep(60)
        cfg = lam.get_function_configuration(FunctionName="justhodl-sharadar-bank")
        r.log("deployed (waited %ds); sharadar-bank memory %s timeout %s" % (time.time() - t0, cfg.get("MemorySize"), cfg.get("Timeout")))
        ok = 0
        for sid in CHECK:
            try:
                st, d = series(lam, sid)
            except Exception as e:  # noqa: BLE001
                r.log("%s invoke failed %s" % (sid, type(e).__name__))
                continue
            rows = d.get("ohlc") or d.get("obs") or []
            if st == 200 and rows and str(rows[-1][0]) >= "2026-12-10":
                ok += 1
            r.log("%s status %s n %s first %s last %s source %s" % (sid, st, d.get("n"), json.dumps(rows[0][:2] if rows else None),
                  json.dumps(rows[-1][:2] if rows else None), str(d.get("source"))[:120]))
            time.sleep(1)
        r.kv(checked=len(CHECK), charting=ok, sharadar_memory=cfg.get("MemorySize"))
        good = ok >= len(CHECK) - 1 and cfg.get("MemorySize") == 3008
        (r.ok if good else r.fail)("whole-US breadth ids chart; Sharadar 1.1.0 deployed" if good else "see log")


if __name__ == "__main__":
    main()
