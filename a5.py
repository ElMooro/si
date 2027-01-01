# read-only: the sources the new votes would read every day
import json, gzip, os, sys, time, urllib.request
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
sys.path[:0] = ["si/aws/lambdas/justhodl-risk-on-off/source", "si/aws/shared"]
import lambda_function as E
O = "out/d/"; os.makedirs(O, exist_ok=True); E.put_json = lambda *a, **k: 0
s3 = E.client(); S = E.Sources(s3, datetime.now(timezone.utc)); out = {}
def one(n):
    k, i = n.split(":", 1)
    for t in range(2):
        try:
            if k == "yahoo": return n, S.yahoo(i)
            if k == "fred":
                r = S.fred(i)
                if i.startswith("BAML"): o = S.warehouse(i); print(i, r[0], o[0], o[-1], len(o)); r = [x for x in o if x[0] < r[0][0]] + r
                return n, r
            if k == "raw": return n, urllib.request.urlopen(urllib.request.Request(i, headers={"User-Agent": "Mozilla/5.0"}), timeout=60).read().decode("utf-8-sig", "replace")
        except Exception as ex: err = repr(ex)[:90]; time.sleep(1)
    return n, None, err
N = ["yahoo:" + x for x in "CLP=X HKD=X SEK=X DKK=X NZD=X NZDUSD=X CHF=X JPY=X AUDUSD=X GBPUSD=X CAD=X VPL VPACX EWS EWH AEF FNMIX VWEHX ^N225 ^HSI ^KS11 ^TWII ^BVSP ^MXX ^STI ^KLSE ^JKSE ^BSESN ^NDX ^XBD VGTSX ^SKEW PL=F".split()]
N += ["fred:BAMLHYH0A3CMTRIV", "raw:https://www.mof.go.jp/english/policy/jgbs/reference/interest_rate/historical/jgbcme_all.csv", "raw:https://www.mof.go.jp/english/policy/jgbs/reference/interest_rate/jgbcme.csv",
      "raw:https://stats.bis.org/api/v1/data/WS_XRU/D.CL.CLP.A/all?detail=dataonly&format=csv", "raw:https://stats.bis.org/api/v2/data/dataflow/BIS/WS_XRU/1.0/D.CL.CLP.A?format=csv"]
with ThreadPoolExecutor(5) as p:
    for r in p.map(one, N):
        if r[1] is None: print("NO", r)
        else:
            out[r[0]] = r[1]; x = r[1]
            print(r[0][:120], (x[0], x[-1], len(x), "last rows", x[-3:]) if isinstance(x, list) else (len(x), x[:300], x[-300:]), flush=True)
for k in ("data/regime-verdict.json", "data/regime-verdict/history.json", "data/risk-on-off.json", "data/risk-on-off/history.json", "data/risk-on-off/calls.json"):
    d = E.get_json(s3, k); out["doc:" + k] = d; print(k, None if d is None else list(d)[:30])
json.dump(out, gzip.open(O + "five.json.gz", "wt"))
