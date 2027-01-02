"""ops 19641 - which seasons repeat? (Season engine, Khalid 2026-12-30 17:17 UTC.)  Labels made from earlier years only, judged on the month
they had not seen, 2008 to 2026, on companies and funds as they were.  Read only; sums only."""
from pathlib import Path
import gzip
import json
import subprocess
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "aws" / "ops"), str(ROOT / "aws" / "shared"), str(ROOT / "scripts" / "season")]
try:
    import numpy as np
except ImportError:
    subprocess.run([sys.executable, "-m", "pip", "install", "-q", "numpy"], check=True)
    import numpy as np
import boto3  # noqa: E402
from ops_report import report  # noqa: E402
import walk as W  # noqa: E402

s3 = boto3.client("s3", region_name="us-east-1")


def get(key):
    b = s3.get_object(Bucket="justhodl-dashboard-live", Key=key)["Body"].read()
    return json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)


with report("ops_19641_season_walk_forward") as r:
    t0 = time.time()
    tick = get("sharadar-bank/tickers.json.gz")
    ix = {c: i for i, c in enumerate(tick["columns"])}
    stock = {x[ix["ticker"]] for x in tick["rows"] if x[ix["table"]] == "SEP" and x[ix["category"]] in W.KEEP}
    fund = {x[ix["ticker"]] for x in tick["rows"] if x[ix["table"]] == "SFP" and "ETF" in str(x[ix["category"]]) and not W.GEARED.search(str(x[ix["name"]]))}
    r.log("fund categories: %s" % sorted({str(x[ix["category"]]) for x in tick["rows"] if x[ix["table"]] == "SFP"})[:12])
    sep, sfp, cap = (get("sharadar-bank/m/%s.json.gz" % k)["t"] for k in ("sep", "sfp", "mcap"))
    months = W.months_between("1997-12", "2026-11")
    spy = sfp["SPY"]
    ks = sorted(spy)
    sp = {b: spy[b][1] / spy[a][1] - 1 for a, b in zip(ks, ks[1:])}
    names = sorted(t for t in sep if t in stock)
    R, _ = W.matrix(sep, names, months)
    C, _ = np.full(R.shape, np.nan), None
    at = {m: i for i, m in enumerate(months)}
    for i, t in enumerate(names):
        for m, v in (cap.get(t) or {}).items():
            if m in at and v and v[1]:
                C[i, at[m]] = v[1]
    member = np.zeros(R.shape, bool)
    for j in range(R.shape[1]):
        c = np.where(np.isnan(C[:, j]), -1, C[:, j])
        top = np.argsort(-c)[:W.LARGEST]
        member[top[c[top] > 0], j] = True
    r.log("stocks %d, months %d, read %.0f s" % (len(names), len(months), time.time() - t0))
    fn = sorted(t for t in sfp if t in fund)
    FR, FV = W.matrix(sfp, fn, months)
    med = np.nanmedian(FV[:, -1])
    r.log("funds %d; median of the volume field in the last month %.0f" % (len(fn), med))
    fm = FV >= W.FUND_DV
    for label, M, mem in (("STOCKS", R, member), ("FUNDS", FR, fm)):
        out, field = W.walk(M, mem, sp, months, "2008-01")
        for a, b in (("2008-01", "2016-12"), ("2017-01", "2026-11"), ("2008-01", "2026-11")):
            r.section("%s %s to %s" % (label, a, b))
            for x in W.table(out, field, a, b):
                r.log(json.dumps(x))
    r.log("%.0f s" % (time.time() - t0))
