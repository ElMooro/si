"""ops 8008 - first run of justhodl-index-breadth and proof that its ids chart through symdir's free lanes (v1.5).

Khalid 2026-12-15: "Im having a hard time to belive that the half missing isnt available in free or cheap sources or we canf
derived them ourselves". About 130 blank watchlist ids are TradingView's "<index> Stocks Above <N>-Day Average"; the new
engine counts them from today's members (FMP) and the Polygon end-of-day bank. This op waits for both deploys, runs the
engine once (one invoke), then asks symdir for a sample of ids with nocache (one call each) and logs last date, value, source.
Writes only what the engine itself writes (data/warm/free-lanes/index-breadth*).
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
CHECK = ["INDEX:S5TH", "INDEX:S5FI", "INDEX:S5FD", "INDEX:SKTH", "INDEX:SETH", "INDEX:NDTH", "INDEX:DITH", "INDEX:S1TH",
         "INDEX:S4TH", "INDEX:S6TH", "INDEX:R2TH", "INDEX:R3TH", "INDEX:SZTH", "INDEX:ESTH", "INDEX:MNTH", "INDEX:MOTH", "INDEX:MPTH",
         "INDEX:MMTH"]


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


def main():
    import boto3
    from botocore.config import Config
    from ops_report import report
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=910, retries={"max_attempts": 0}))
    s3 = boto3.client("s3", region_name="us-east-1")
    with report("ops_8008_index_breadth_run_and_check") as r:
        t0 = time.time()
        while not (zip_has(lam, "justhodl-index-breadth", "breadth_model.py", b"def percent_above(")
                   and zip_has(lam, "justhodl-symdir", "free_lanes.py", b'"free-lanes.v1.5"')):
            if time.time() - t0 > 2700:
                r.fail("the engine or the symdir lane is not deployed after 45 minutes")
                return
            time.sleep(60)
        r.log("both deployed (waited %ds)" % (time.time() - t0))
        t1 = time.time()
        out = lam.invoke(FunctionName="justhodl-index-breadth", Payload=b"{}")
        p = json.loads(out["Payload"].read())
        r.log("engine answer in %ds: %s" % (time.time() - t1, json.dumps(p)[:1500]))
        if out.get("FunctionError"):
            r.fail("engine raised")
            return
        summ = json.loads(s3.get_object(Bucket=BUCKET, Key="data/warm/free-lanes/index-breadth.json")["Body"].read())
        r.log("lists %s" % json.dumps(summ.get("lists")))
        r.log("errors %s" % json.dumps(summ.get("errors"))[:1500])
        r.log("splits applied %s calendar %s" % (summ.get("splits_applied"), summ.get("calendar")))
        for k, v in sorted((summ.get("ids") or {}).items()):
            r.log("id %s %s" % (k, json.dumps(v)))
        time.sleep(5)
        ok = 0
        for sid in CHECK:
            try:
                st, d = series(lam, sid)
            except Exception as e:  # noqa: BLE001
                r.log("%s invoke failed %s" % (sid, type(e).__name__))
                continue
            rows = d.get("ohlc") or d.get("obs") or []
            last = rows[-1] if rows else None
            if rows and str(rows[-1][0]) >= "2026-12-10":
                ok += 1
            r.log("%s status %s n %s last %s source %s" % (sid, st, d.get("n"), json.dumps(last), str(d.get("source"))[:160]))
            time.sleep(1)
        r.kv(written=summ.get("written"), checked=len(CHECK), charting=ok, seconds=summ.get("seconds"))
        good = (summ.get("written") or 0) >= 60 and ok >= 12
        (r.ok if good else r.fail)("index breadth ids chart" if good else "too few ids written or charting")


if __name__ == "__main__":
    main()
