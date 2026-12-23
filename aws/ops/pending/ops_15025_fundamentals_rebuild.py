""" - filing-date fault (hedge-fund task, Dec 23; coordinator 23:29 UTC: settle the late-dated quarters in the filings history
first). Waits for justhodl-fundamentals-history 1.4.0 (a renamed tag takes its first filing day from the old name), runs it
until every company has been read again (at most three runs here), then counts the cells first dated 120+ days after their
quarter's or year's own filing day in 61 large companies, before (from the 1.3.0 copies saved at the start) and after.
"""
from pathlib import Path
import datetime as D
import gzip
import json
import sys
import time

import boto3
from botocore.config import Config

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

NAME = "ops_15025_fundamentals_rebuild"
BUCKET = "justhodl-dashboard-live"
FN = "justhodl-fundamentals-history"
SAMPLE = ("AAPL MSFT AMZN GOOGL META NVDA JNJ PG KO PEP WMT XOM CVX HD MRK ABBV CSCO INTC ORCL IBM T VZ DIS NKE MCD CAT DE MMM GE HON "
          "UNP UPS LMT BA ADBE CRM TXN QCOM AMGN GILD BMY PFE LLY MDT TMO DHR ABT COST TGT LOW SBUX CMCSA NFLX BKNG ADP LIN APD SHW ECL F GM").split()
KEY = ("revenue", "net_income", "operating_cash_flow", "capex", "debt_current", "cash", "total_debt", "shares_diluted", "eps_diluted", "operating_income")


def get(s3, key):
    try:
        raw = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
    except Exception:  # noqa: BLE001
        return None
    return json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)


def late(doc):
    n = l = 0
    for ax, ps in (("q", doc.get("quarters") or []), ("y", doc.get("years") or [])):
        for k in KEY:
            cells = ((doc.get("items") or {}).get(k) or {}).get(ax) or []
            for i, p in enumerate(ps):
                c = cells[i] if i < len(cells) else None
                if not c or c[0] is None or not p.get("filed") or not c[1]:
                    continue
                n += 1
                if (D.date.fromisoformat(c[1][:10]) - D.date.fromisoformat(p["filed"][:10])).days > 120:
                    l += 1
    return n, l


with report(NAME) as r:
    s3 = boto3.client("s3", region_name="us-east-1")
    lam = boto3.client("lambda", region_name="us-east-1", config=Config(read_timeout=930, retries={"max_attempts": 0}))
    before = {t: get(s3, "data/warm/fundamentals-history/t/%s.json.gz" % t) for t in SAMPLE}
    nb = [late(d) for d in before.values() if d]
    r.kv(before_cells=sum(x[0] for x in nb), before_late=sum(x[1] for x in nb), before_version=(get(s3, "data/warm/fundamentals-history/_heartbeat.json") or {}).get("version"))
    ok = False
    for _ in range(40):
        out = json.loads(lam.invoke(FunctionName=FN, Payload=json.dumps({"dry_run": True, "tickers": ["AAPL"]}).encode())["Payload"].read())
        if isinstance(out, dict) and out.get("version") == "1.4.0":
            ok = True
            break
        time.sleep(30)
    if not ok:
        r.fail("1.4.0 is not deployed yet")
        sys.exit(1)
    r.log("1.4.0 deployed")
    for run in range(3):
        t0 = time.time()
        resp = lam.invoke(FunctionName=FN, Payload=b"{}")
        out = resp["Payload"].read().decode()[:1200]
        r.log("run %d (%ds): %s" % (run + 1, time.time() - t0, out))
        if resp.get("FunctionError"):
            r.fail("run %d failed" % (run + 1))
            sys.exit(1)
        try:
            left = json.loads(out).get("run", {}).get("left_for_the_next_run")
        except Exception:  # noqa: BLE001
            left = None
        if left == 0:
            break
    after = {t: get(s3, "data/warm/fundamentals-history/t/%s.json.gz" % t) for t in SAMPLE}
    na = [late(d) for d in after.values() if d]
    r.kv(after_cells=sum(x[0] for x in na), after_late=sum(x[1] for x in na), left=left)
    a = after.get("AAPL") or {}
    ys = [y["fy"] for y in a.get("years") or []]
    rv = ((a.get("items") or {}).get("revenue") or {}).get("y") or []
    r.kv(aapl_fy2018_revenue=json.dumps(rv[ys.index(2018)] if 2018 in ys else None))
    if left != 0:
        r.fail("rebuild not finished: %s documents left" % left)
        sys.exit(1)
    r.ok("filings history rebuilt on 1.4.0")
