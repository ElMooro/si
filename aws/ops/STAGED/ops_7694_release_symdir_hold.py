"""ops 7694 - release the anomaly hold on justhodl-symdir (Khalid, Dec 12 10:54 PM CT, on the task: "Lift it now").

The spend governor's anomaly sentinel held justhodl-symdir (the series service behind the data proxy's /series and /quote)
at 2026-12-12 23:07 UTC after 12,245 invocations in the 21 UTC hour; ops 7682 traced them to the one-off ops 7641
watchlist census (21:34-22:37 UTC), which has finished and is not scheduled. The hold would end by itself at 05:07 UTC.

Here: (1) governor status before; (2) {"action":"release_anomaly","function":"justhodl-symdir"}; (3) read back reserved
concurrency and status; (4) ask the proxy for two series to see that lookups answer again. The sentinel keeps watching.
"""
from pathlib import Path
import json
import sys
import time
import urllib.request

import boto3
from botocore.config import Config

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

REGION = "us-east-1"
CFG = Config(retries={"max_attempts": 8, "mode": "standard"}, connect_timeout=10, read_timeout=120)
FN = "justhodl-symdir"
PROXY = "https://justhodl-data-proxy.raafouis.workers.dev"


def c(name):
    return boto3.client(name, region_name=REGION, config=CFG)


def gov(payload):
    lam = c("lambda")
    for _ in range(8):
        try:
            r = lam.invoke(FunctionName="justhodl-spend-governor", Payload=json.dumps(payload).encode())
            body = json.loads(r["Payload"].read() or b"{}")
            if r.get("FunctionError"):
                raise RuntimeError("governor error: %s" % json.dumps(body)[:300])
            return body
        except lam.exceptions.TooManyRequestsException:
            time.sleep(15)
    raise RuntimeError("governor busy")


def conc(lam):
    try:
        return lam.get_function_concurrency(FunctionName=FN).get("ReservedConcurrentExecutions")
    except Exception as e:  # noqa: BLE001
        return "error %s" % e


def probe(path):
    req = urllib.request.Request(PROXY + path, headers={"User-Agent": "justhodl-ops/7694", "Cache-Control": "no-cache"})
    try:
        with urllib.request.urlopen(req, timeout=40) as resp:
            b = resp.read()
            return resp.status, len(b), b[:160].decode("utf-8", "replace")
    except urllib.error.HTTPError as e:
        return e.code, 0, e.read()[:160].decode("utf-8", "replace")
    except Exception as e:  # noqa: BLE001
        return 0, 0, str(e)[:160]


def main():
    lam = c("lambda")
    with report("ops_7694_release_symdir_hold") as r:
        r.heading("ops 7694 - release the justhodl-symdir anomaly hold (Khalid: lift it now)")
        before = gov({"action": "status"})
        held_before = [x for x in (before.get("anomaly_held") or []) if x and x[0] == FN]
        r.log("before: symdir hold %s; reserved concurrency %s" % (json.dumps(held_before), conc(lam)))
        if held_before:
            res = gov({"action": "release_anomaly", "function": FN})
            r.log("release_anomaly: %s" % json.dumps(res)[:600])
            time.sleep(8)
        else:
            r.log("no anomaly hold on %s (already released)" % FN)
        after = gov({"action": "status"})
        held = any(x and x[0] == FN for x in (after.get("anomaly_held") or []))
        cc = conc(lam)
        r.log("after: held %s; reserved concurrency %s" % (held, cc))
        time.sleep(10)
        res = {}
        for path in ("/series?id=" + "fred%3AUNRATE", "/series?id=" + "worldbank%3ANY.GDP.MKTP.KD.ZG%3AUSA"):
            st, n, head = probe(path)
            res[path] = st
            r.log("%s -> %s, %d bytes: %s" % (path, st, n, head))
        r.kv(released=not held, concurrency_after=str(cc), series_status=json.dumps(res))
        if held or cc == 0:
            r.fail("still held (concurrency %s)" % cc)
            raise SystemExit(1)
        r.ok("%s released; reserved concurrency %s" % (FN, cc))


if __name__ == "__main__":
    main()
