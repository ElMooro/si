"""ops 10383 (watchlist mapping task, read only): match the blank ECONOMICS watchlist rows to DBnomics series.

TradingView's own symbol search (ops 10381) gave each blank row its real name and original source, for example
"Finland Export Prices YoY" from Statistics Finland or "Niger Retail Sales YoY" from the BCEAO.  DBnomics republishes
those national statistics offices and central banks for free.  For each row this searches DBnomics by the real name,
reads the matching series and keeps one only when its latest value (after the YoY / MoM change the name asks for)
equals TradingView's current value; a Trading Economics value for the same month adds a second check.

Nothing is written here.  The report embeds pack "m83" for review; reviewed picks are wired by ops 10370 --picks.
"""
import importlib.util as iu
import json
import pathlib
import re
import sys
import time
import urllib.parse
from concurrent.futures import ThreadPoolExecutor

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
DBN = "https://api.db.nomics.world/v22"


def load(path, name):
    spec = iu.spec_from_file_location(name, ROOT / path)
    m = iu.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


M = load("aws/ops/STAGED/ops_10373_econ_free_match2.py", "m73")
A = load("aws/ops/STAGED/ops_6846_sp500_chart_route_audit.py", "embedmod")

CHANGE = re.compile(r"\b(yoy|mom|qoq)\b", re.I)


def query(desc):
    return re.sub(r"\s+", " ", CHANGE.sub(" ", desc)).strip()


_PACE = {"t": 0.0}
import threading as _th
_LOCK = _th.Lock()


def jget(url, timeout=40):
    """Paced DBnomics call: one request every 0.6 s across threads, backs off on HTTP 429 (Dec 21 rerun hit 429 on 683 rows)."""
    for wait in (0, 10, 30, 60):
        if wait:
            time.sleep(wait)
        with _LOCK:
            gap = 0.6 - (time.time() - _PACE["t"])
            if gap > 0:
                time.sleep(gap)
            _PACE["t"] = time.time()
        try:
            return json.loads(M.get(url, timeout=timeout))
        except Exception as ex:  # noqa: BLE001
            if "429" not in repr(ex):
                raise
    raise RuntimeError("DBnomics 429 after retries")


def datasets(q):
    d = jget(DBN + "/search?" + urllib.parse.urlencode({"q": q, "limit": 8}))
    docs = ((d.get("results") or {}).get("docs")) or d.get("docs") or []
    out = []
    for x in docs:
        p, c = x.get("provider_code"), x.get("code") or x.get("dataset_code")
        n = x.get("nb_matching_series") or 0
        if p and c and n:
            out.append((p, c, n))
    return out


def series_in(p, c, q):
    d = jget(DBN + "/series/%s/%s?%s" % (p, urllib.parse.quote(c, safe=".-_@"), urllib.parse.urlencode(
        {"q": q, "observations": 1, "limit": 12, "format": "json"})), timeout=60)
    out = []
    for s in ((d.get("series") or {}).get("docs") or []):
        pts = []
        for per, v in zip(s.get("period") or [], s.get("value") or []):
            dd = M.period(per)
            if dd and isinstance(v, (int, float)):
                pts.append((dd, float(v)))
        pts.sort()
        if len(pts) >= 8:
            out.append((p, c, s.get("series_code"), s.get("series_name") or "", pts))
    return out


def main():
    import boto3
    from ops_report import report
    rows = json.loads((ROOT / "aws/ops/STAGED/ops_10383_econ_rows.json").read_text())
    ids = sorted(rows)
    s3 = boto3.client("s3")
    t0 = time.time()
    with report("ops_10383_econ_dbnomics_match") as r:
        prices = json.loads(s3.get_object(Bucket="justhodl-dashboard-live", Key="data/te-feed.json")["Body"].read()).get("prices") or {}
        tv = {}
        for i in range(0, len(ids), 200):
            body = json.dumps({"symbols": {"tickers": ids[i:i + 200], "query": {"types": []}}, "columns": ["close", "description"]}).encode()
            for mk in ("economics2", "global"):
                try:
                    d = json.loads(M.get("https://scanner.tradingview.com/%s/scan" % mk, data=body, headers={
                        "Origin": "https://www.tradingview.com", "Referer": "https://www.tradingview.com/", "Content-Type": "application/json"}))
                    for row in d.get("data") or []:
                        tv.setdefault(row["s"], row["d"])
                except Exception:  # noqa: BLE001
                    pass
        r.kv(rows=len(ids), tv_values=len(tv), te_values=sum(1 for i in ids if i.split(":")[1] in prices))
        # probe one row so the log shows what DBnomics answers
        try:
            pr = datasets("Finland Export Prices")
            r.log("probe datasets: %s" % pr[:5])
            if pr:
                ss = series_in(pr[0][0], pr[0][1], "Finland Export Prices")
                r.log("probe series: %s" % [(a, b, c, n[:60], len(p), p[-1]) for a, b, c, n, p in ss[:4]])
        except Exception as ex:  # noqa: BLE001
            r.log("probe failed: %r" % ex)

        def one(i):
            try:
                return one_(i)
            except Exception as ex:  # noqa: BLE001
                return i, None, "error %s" % repr(ex)[:100]

        def one_(i):
            desc = rows[i]
            code = i.split(":")[1]
            cc = code[:2]
            t = tv.get(i) or [None, None]
            tvv = t[0]
            te = prices.get(code) or {}
            tev = M.te_full(te)
            if tvv is None:
                return i, None, "no TradingView value to check"
            q = query(desc)
            word = (q.split() or [""])[0].lower()
            iso3 = M.ISO.get(cc, "")
            hows = M.wants(desc)
            best, tried = None, 0
            for p, c, n in datasets(q)[:4]:
                if time.time() - t0 > 2900:
                    break
                try:
                    cands = series_in(p, c, q)
                except Exception:  # noqa: BLE001
                    continue
                for p_, c_, sc_, name, pts in cands:
                    lab = (name + " " + str(sc_)).lower()
                    toks = set(re.split(r"[^a-z0-9]+", lab))
                    if word not in lab and cc.lower() not in toks and iso3.lower() not in toks:
                        continue
                    for how in hows:
                        tried += 1
                        j = M.judge(M.transform(pts, how), tvv, te, tev)
                        if j and (best is None or j[0] > best[0]):
                            best = (j[0], dict({"kind": "dbnomics", "provider": p_, "dataset": c_, "series": sc_},
                                               **({"transform": how} if how else {}),
                                               **({"scale": j[1]} if j[1] != 1 else {})), j, name[:140])
            return i, best, "tried %d" % tried

        res = {}
        with ThreadPoolExecutor(max_workers=3) as ex:
            for i, best, note in ex.map(one, ids):
                res[i] = {"best": best, "note": note, "desc": rows[i], "tvv": (tv.get(i) or [None])[0]}
        strong = {i: v for i, v in res.items() if v["best"] and v["best"][0] >= 5}
        tv_only = {i: v for i, v in res.items() if v["best"] and i not in strong and v["best"][0] >= 3}
        errs = sum(1 for v in res.values() if v["note"].startswith("error"))
        r.kv(checked=len(res), strong_matches=len(strong), tv_only=len(tv_only), errors=errs, elapsed_s=int(time.time() - t0))
        for i in sorted(strong)[:80]:
            b = strong[i]["best"]
            r.log("%s %s | %s | %s | %s" % (i, strong[i]["desc"], json.dumps(b[1])[:150], b[2], b[3][:70]))
        for i in sorted(res)[:6]:
            r.log("sample note %s: %s" % (i, res[i]["note"]))
        A.embed(r, "m83", res)
        r.ok("%d strong, %d TradingView-only matches of %d rows" % (len(strong), len(tv_only), len(ids)))


if __name__ == "__main__":
    main()
