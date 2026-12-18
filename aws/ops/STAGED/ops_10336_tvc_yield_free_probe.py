"""ops 10336 - read-only: free official series for the watchlist's blank TVC:* government yield rows.

Khalid 2026-12-18 14:51 UTC: "Make sure to map all the free ones."  For each blank TVC yield id (TVC:DE30, TVC:DE01Y,
TVC:EU05, TVC:HK10Y, TVC:SG02Y ...) this reads TradingView's last close and compares it with: the system's own
official-yields lane (Bundesbank, Bank of England, Bank of Canada, RBA, Japan MOF, and the scanner bank), Bundesbank
BBSIS for German tenors, the ECB yield curve (AAA and all governments) for euro-area tenors, and the Hong Kong Monetary
Authority's and Monetary Authority of Singapore's public data pages (endpoint discovery only).  Writes nothing; pack "yld".
"""
import importlib.util
import json
import pathlib
import re
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
UA = {"User-Agent": "Mozilla/5.0 (JustHodl ops)", "Accept": "application/json, text/csv, */*"}
TID = re.compile(r"^TVC:([A-Z]{2})(\d{2})(M?)(Y?)$")


def load(name, rel):
    spec = importlib.util.spec_from_file_location(name, ROOT / rel)
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


def get(url, timeout=40):
    try:
        with urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=timeout) as h:
            return h.status, h.read()
    except urllib.error.HTTPError as e:
        return e.code, (e.read() or b"")[:300]
    except Exception as e:  # noqa: BLE001
        return 0, type(e).__name__.encode()


def csv_last(raw):
    rows = []
    for line in raw.decode("utf-8", "replace").splitlines():
        m = re.match(r'^"?(\d{4}-\d{2}-\d{2})"?[;,]"?([-0-9.,]+)"?', line)
        if m:
            try:
                rows.append((m.group(1), float(m.group(2).replace(",", "."))))
            except ValueError:
                pass
    return {"rows": len(rows), "first": rows[0] if rows else None, "last": rows[-1] if rows else None}


def ecb_last(raw):
    rows = []
    for line in raw.decode("utf-8", "replace").splitlines():
        p = line.split(",")
        if len(p) > 9 and re.match(r"^\d{4}-\d{2}-\d{2}$", p[8]):
            try:
                rows.append((p[8], float(p[9])))
            except ValueError:
                pass
    return {"rows": len(rows), "first": rows[0] if rows else None, "last": rows[-1] if rows else None}


def main():
    from ops_report import report
    A = load("embedmod", "aws/ops/STAGED/ops_6846_sp500_chart_route_audit.py")
    P = load("p7987", "aws/ops/STAGED/ops_7987_alias_map_build_warm.py")
    ids = json.loads((ROOT / "aws/ops/STAGED/ops_10317_blank_watchlist_ids.json").read_text())
    ids = ids if isinstance(ids, list) else ids.get("ids", [])
    tids = sorted({i for i in ids if TID.match(i)})
    with report("ops_10336_tvc_yield_free_probe") as r:
        canon = {}
        for t in tids:
            cc, n, m, y = TID.match(t).groups()
            canon[t] = (cc, int(n), "M" if m else "Y")
        alt = sorted({"TVC:%s%02d%sY" % (cc, n, "M" if u == "M" else "") for cc, n, u in canon.values()} - set(tids))
        tv = P.tv_scan(tids + alt)
        r.kv(ids=len(tids), tv_closes=sum(1 for t in tids if (tv.get(t) or [None])[0] is not None))
        out = {}
        bbk = {}
        ecb = {}
        for t in tids:
            cc, n, u = canon[t]
            row = {"cc": cc, "n": n, "unit": u, "tv": (tv.get(t) or [None, None])[:2],
                   "tv_alt": (tv.get("TVC:%s%02d%sY" % (cc, n, "M" if u == "M" else "")) or [None])[0], "cands": {}}
            if u == "Y":
                for src in ("bbk", "boe", "boc", "rba", "mof", "tv"):
                    sid = "official-yields:%s-%dy-%s" % (cc.lower(), n, src)
                    try:
                        d = json.loads(P.http(P.PROXY + "/series?id=" + urllib.parse.quote(sid, safe=""), timeout=40))
                        rows = d.get("ohlc") or []
                        if d.get("id") == sid and rows:
                            row["cands"][sid] = {"rows": len(rows), "first": rows[0][0], "last": [rows[-1][0], rows[-1][4]]}
                    except Exception:  # noqa: BLE001
                        pass
            if cc == "DE" and u == "Y" and n <= 30:
                code = "R%02dXX" % n
                if code not in bbk:
                    st, raw = get("https://api.statistiken.bundesbank.de/rest/data/BBSIS/D.I.ZST.ZI.EUR.S1311.B.A604.%s.R.A.A._Z._Z.A?format=csv&lastNObservations=4000" % code, 60)
                    bbk[code] = csv_last(raw) if st == 200 else {"status": st}
                row["cands"]["bbk:" + code] = bbk[code]
            if cc == "EU":
                mat = "SR_%dY" % n if u == "Y" else "SR_%dM" % n
                for kind in ("G_N_A", "G_N_C"):
                    k = kind + "." + mat
                    if k not in ecb:
                        st, raw = get("https://data-api.ecb.europa.eu/service/data/YC/B.U2.EUR.4F.%s.SV_C_YM.%s?format=csvdata" % (kind, mat), 60)
                        ecb[k] = ecb_last(raw) if st == 200 else {"status": st}
                    row["cands"]["ecb:" + k] = ecb[k]
            close = row["tv"][0]
            row["match"] = sorted(k for k, v in row["cands"].items()
                                  if close is not None and isinstance(v.get("last"), (list, tuple)) and v["last"][1] is not None
                                  and abs(float(v["last"][1]) - float(close)) <= 0.04)
            out[t] = row
            r.log("%-14s tv=%s alt=%s match=%s cands=%s" % (t, close, row["tv_alt"], ",".join(row["match"]) or "-",
                  ",".join("%s:%s" % (k.split(":")[-1], (v.get("last") or [None, None])[1] if isinstance(v.get("last"), (list, tuple)) else v.get("status")) for k, v in row["cands"].items())[:200]))
            time.sleep(0.3)

        r.section("Hong Kong / Singapore endpoint discovery")
        disc = {}
        for url in ("https://api.hkma.gov.hk/public/market-data-and-statistics/daily-monetary-statistics/daily-figures-interbank-liquidity?offset=0&pagesize=2",
                    "https://api.hkma.gov.hk/public/market-data-and-statistics/monthly-statistical-bulletin/er-ir/efbn-yield-daily?offset=0&pagesize=2",
                    "https://api.hkma.gov.hk/public/market-data-and-statistics/monthly-statistical-bulletin/er-ir/efbn-yield-endperiod?offset=0&pagesize=2",
                    "https://eservices.mas.gov.sg/api/action/datastore/search.json?resource_id=9a0bf149-308c-4bd2-832d-76c8e6cb47ed&limit=2",
                    "https://eservices.mas.gov.sg/statistics/fdanet/BenchmarkPricesAndYields.aspx"):
            st, raw = get(url, 40)
            disc[url] = {"status": st, "head": raw[:600].decode("utf-8", "replace")}
            r.log("%s %s -> %s" % (st, url[:110], raw[:240].decode("utf-8", "replace").replace("\n", " ")))
        r.kv(matched=sum(1 for v in out.values() if v["match"]))
        A.embed(r, "yld", {"rows": out, "disc": disc})
        r.ok("probe ran")


if __name__ == "__main__":
    main()
