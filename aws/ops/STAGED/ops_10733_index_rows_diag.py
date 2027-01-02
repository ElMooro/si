"""ops 10733 (watchlist task, read only apart from symdir's own bank warm): why the ten Euronext / OMX rows wired by ops 10731 did not
answer. For each: its alias-map entry, the symbol directory's bank warm answer, the data proxy's /series answer (as given and with
the NASDAQ: prefix), whether a bank file exists, and the symbol directory's recent log lines that name the publishers."""
import json
import pathlib
import re
import sys
import time
import urllib.parse
import urllib.request

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402
B = "justhodl-dashboard-live"
PROXY = "https://justhodl-data-proxy.raafouis.workers.dev"
IDS = ["EURONEXT:ALASI", "EURONEXT:ALASG", "EURONEXT:ALASN", "EURONEXT:BNEW", "EURONEXT:BNEWE",
       "OMXBALTIC:B50PI", "OMXBALTIC:B55PI", "OMXBALTIC:B55GI", "OMXBALTIC:OMXB10", "OMXHEX:HX302010GI"]


def series(tid):
    try:
        with urllib.request.urlopen(urllib.request.Request(PROXY + "/series?id=" + urllib.parse.quote(tid, safe="") + "&nocache=%d" % time.time(),
                                                           headers={"User-Agent": "Mozilla/5.0 (JustHodl ops)"}), timeout=90) as h:
            d = json.loads(h.read())
        rows = d.get("ohlc") or []
        return "id=%s via=%s rows=%d %s..%s source=%s" % (d.get("id"), d.get("via"), len(rows), rows[0][0] if rows else "", rows[-1][0] if rows else "", str(d.get("source"))[:60])
    except urllib.error.HTTPError as e:
        return "HTTP %s %s" % (e.code, e.read()[:200])
    except Exception as e:  # noqa: BLE001
        return type(e).__name__


def main():
    import boto3
    from botocore.config import Config
    s3 = boto3.client("s3")
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=300, retries={"max_attempts": 0}))
    logs = boto3.client("logs", region_name="us-east-1")
    mp = json.loads(s3.get_object(Bucket=B, Key="data/warm/free-lanes/alias-map.json")["Body"].read()).get("map", {})
    with report("ops_10733_index_rows_diag") as r:
        for t in IDS:
            r.log("MAP|%s|%s" % (t, json.dumps(mp.get(t))[:200]))
            key = "data/warm/free-lanes/alias/" + re.sub(r"[^A-Za-z0-9_.\-!]", "__", t) + ".json.gz"
            try:
                h = s3.head_object(Bucket=B, Key=key)
                r.log("BANK|%s|%s bytes %s" % (t, h["ContentLength"], h["LastModified"]))
            except Exception as e:  # noqa: BLE001
                r.log("BANK|%s|none (%s)" % (t, type(e).__name__))
            t0 = time.time()
            try:
                res = lam.invoke(FunctionName="justhodl-symdir", Payload=json.dumps({"mode": "fmp-warm", "ids": [t], "nocache": True, "budget_s": 200}).encode())
                pay = res["Payload"].read().decode()[:300]
            except Exception as e:  # noqa: BLE001
                pay = repr(e)[:200]
            r.log("WARM|%s|%.0fs|%s" % (t, time.time() - t0, pay))
            r.log("SERIES|%s|%s" % (t, series(t)))
            r.log("SERIES|NASDAQ:%s|%s" % (t.split(":")[1], series("NASDAQ:" + t.split(":")[1])))
        try:
            ev = logs.filter_log_events(logGroupName="/aws/lambda/justhodl-symdir", startTime=int((time.time() - 3600) * 1000),
                                        filterPattern="?euronext ?Euronext ?indexes.nasdaqomx ?Traceback ?Timeout ?timed", limit=40)
            for e in ev.get("events") or []:
                r.log("LOG|%s" % e["message"][:300].replace("\n", " "))
        except Exception as e:  # noqa: BLE001
            r.log("LOG|unreadable %s" % repr(e)[:150])
        r.ok("done")


if __name__ == "__main__":
    main()
