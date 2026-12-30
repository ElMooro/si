# point-in-time test of the pick: cheapest fund among those that are almost all the thing, next 12 months
import sys; sys.path[:0] = ["lab/wi", "aws/shared"]
from common import *
import lambda_function as L, wi_xray as X, wi_build as B, wi_things as W, re, math, pickle
from concurrent.futures import ProcessPoolExecutor
SETS = ["2020q1", "2020q3", "2021q1", "2021q3", "2022q1", "2022q3", "2023q1", "2023q3", "2024q1", "2024q3", "2025q1", "2025q2"]
ETFW = re.compile(r"\bETFs?\b|Exchange.?Traded|SPDR|iShares|ProShares|WisdomTree|Index Shares|PowerShares|VanEck.*(ETF|Vectors)|Global X", re.I)
def xr(a):
    s, bc, bn = a; f = "/tmp/n_%s.zip" % s; s3.download_file(B_, "sec-datasets/raw/nport/%s_nport.zip" % s, f)
    with zipfile.ZipFile(f) as z: fu, _ = X.xray(z, {}, bc, bn, {})
    os.remove(f); out = {}
    for i, v in fu.items():
        if i[0] == "S" and (ETFW.search(v["n"]) or ETFW.search(v["reg"])): out[i] = {"n": v["n"], "net": v["net"], "x": v["x"], "asof": v["asof"]}
    return s, out
B_ = "justhodl-dashboard-live"
def fees(y):
    out = {}
    try:
        z = zipfile.ZipFile(io.BytesIO(L.IO.web(None, L.SEC_RR % y, 200, 2, L.sec_agent())))
    except Exception as e: return y, str(e)[:100]
    h, rows = X.table(z, "num"); a = {}
    for p in rows:
        t = p[h["TAG"]]
        if t in ("ExpensesOverAssets", "NetExpensesOverAssets") and p[h["SERIES"]]:
            v = X.num(p[h["VALUE"]])
            if v is not None and 0 <= v < .2: a.setdefault((p[h["SERIES"]], p[h["CLASS"]], p[h["DDATE"]]), {})[t] = v * 100
    for (s, c, d), v in a.items(): out.setdefault(s, []).append((d, round(v.get("NetExpensesOverAssets", v.get("ExpensesOverAssets")), 3)))
    return y, out
if __name__ == "__main__":
    t0 = time.time(); o = L.IO("/tmp/x"); prof, bc, bn = L.profiles(o, print)
    with ThreadPoolExecutor(4) as tx, ProcessPoolExecutor(4) as px:
        fx = [tx.submit(fees, y) for y in ("2018", "2019", "2020", "2021", "2022", "2023", "2024", "2025q1", "2025q2")]
        xs = dict(px.map(xr, [(s, bc, bn) for s in SETS])); print("xrays", {k: len(v) for k, v in xs.items()}, round(time.time() - t0))
        fee = {}
        for f in fx:
            y, d = f.result(); print("fees", y, len(d) if isinstance(d, dict) else d)
            if isinstance(d, dict):
                for s, v in d.items(): fee.setdefault(s, []).extend(v)
    ks = o.newest("sec-datasets/raw/nport/", "_nport.zip")
    def mr(k):
        z = o.zip_of(k); return X.monthly_by_fund(z, X.filings(z), {})
    R = {}
    for d in L.each(mr, ks, 6):
        for i, m in (d or {}).items(): R.setdefault(i, {}).update(m)
    print("returns", len(R), round(time.time() - t0)); pickle.dump({"xs": xs, "fee": {s: sorted(set(v)) for s, v in fee.items()}, "R": R}, gzip.open(OUT + "/testa.pkl.gz", "wb", 5))
