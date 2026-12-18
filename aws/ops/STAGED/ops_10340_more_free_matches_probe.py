"""ops 10340 - read-only: more free sources for blank watchlist rows, checked against TradingView's last close.

Khalid 2026-12-18 14:51 UTC: "Make sure to map all the free ones."  Covers groups the earlier probes left out:
  * S&P and Dow Jones index rows (SPCFD:S5CONS, SPCFD:SPXTR, DJCFD:DJU ...), Wilshire and Nasdaq-100 rows that FRED
    dropped (FRED:WILL5000PR ...), a few Cboe/NYSE/Euronext index rows: tried under FMP/Yahoo codes through the
    system's own /series direct lane and the proxy's /yf-ohlc.
  * ISM manufacturing rows (ISM:MAN_PMI ...): DBnomics' ISM provider.
  * Moscow Exchange index rows (RUS:MCFTRR ...): the exchange's free ISS API.
Writes nothing; pack "more".
"""
import importlib.util
import json
import pathlib
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
UA = {"User-Agent": "Mozilla/5.0 (JustHodl ops)", "Accept": "application/json, */*"}

CANDS = {
    "SPCFD:S5CONS": ["^SP500-30"], "SPCFD:S5HLTH": ["^SP500-35"], "SPCFD:S5INDU": ["^SP500-20"],
    "SPCFD:S5MATR": ["^SP500-15"], "SPCFD:S5REAS": ["^SP500-60"], "SPCFD:S5TELS": ["^SP500-50"],
    "SPCFD:S5UTIL": ["^SP500-55"], "SPCFD:SPXTR": ["^SP500TR", "^SPXTR"], "SPCFD:SP500LVOL": ["^SP5LVI", "^SPLV"],
    "SPCFD:SPGSCI": ["^SPGSCI"], "SPCFD:SVX": ["^SVX", "^SPXV"], "SPCFD:SPN": ["^SPN", "^GSPE"], "SPCFD:SPF": ["^SPF", "^SP500-40"],
    "DJCFD:DJU": ["^DJU"], "DJCFD:DWCPF": ["^DWCPF"], "DJCFD:DJCIGC": ["^DJCIGC"], "DJCFD:DJCIEN": ["^DJCIEN"],
    "NYSE:XII": ["^XII"], "NYSE:W4500": ["^W4500"], "NYSE:XBS": ["^XBS"],
    "FRED:WILL5000PR": ["^W5000"], "FRED:WILL5000PRFC": ["^FTW5000", "^W5000FLT"], "FRED:WILLREITIND": ["^WILREIT"],
    "FRED:NDQ100": ["^NDX"],
    "CBOE:SKEW": ["^SKEW"], "CBOE:IRX.P": ["^IRX"], "CBOE:VXST": ["^VIX9D"], "CBOE:OET": ["^OET"],
    "EURONEXT:E100": ["^N100"], "EURONEXT:BANK": ["^FCHI"], "KRX:KOSDAQ24": ["^KQ11"],
    "TSX:TXGM": ["^SPTTGD"], "SIX:SMIC": ["^SSMI"], "MSTAR:XBITQN": ["XBTQ"],
}
MOEX = ["MCFTRR", "MCF2TRR", "MEITTRR", "MESMTRR", "MEMMTRN", "MERETRN", "RTSTRR", "RUCBITR", "RUTNTRN", "IRUS"]
ISM = ["MAN_PMI", "MAN_EMPL", "MAN_INVENT", "MAN_PROD"]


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
        return e.code, (e.read() or b"")[:400]
    except Exception as e:  # noqa: BLE001
        return 0, type(e).__name__.encode()


def near(a, b, tol):
    try:
        a, b = float(a), float(b)
    except (TypeError, ValueError):
        return False
    return b != 0 and abs(a - b) / abs(b) <= tol


def main():
    from ops_report import report
    A = load("embedmod", "aws/ops/STAGED/ops_6846_sp500_chart_route_audit.py")
    P = load("p7987", "aws/ops/STAGED/ops_7987_alias_map_build_warm.py")
    with report("ops_10340_more_free_matches_probe") as r:
        tvids = list(CANDS) + ["RUS:" + s for s in MOEX] + ["ISM:" + s for s in ISM]
        tv = P.tv_scan(tvids)
        r.kv(ids=len(tvids), tv_closes=sum(1 for t in tvids if (tv.get(t) or [None])[0] is not None))
        out = {}

        r.section("index rows under FMP / Yahoo codes")
        for tid, syms in CANDS.items():
            close = (tv.get(tid) or [None, None])
            row = {"tv": close[:2], "cands": {}}
            for s in syms:
                c = {}
                try:
                    d = json.loads(P.http(P.PROXY + "/series?id=" + urllib.parse.quote(s, safe=""), timeout=60))
                    rows = d.get("ohlc") or []
                    c["series"] = {"id": d.get("id"), "rows": len(rows), "first": rows[0][0] if rows else None,
                                   "last": [rows[-1][0], rows[-1][4]] if rows else None, "src": d.get("source") or d.get("provider")}
                except Exception as e:  # noqa: BLE001
                    c["series"] = {"err": type(e).__name__}
                try:
                    yc = P.yahoo_closes(s)
                    c["yahoo_1mo"] = {"n": len(yc), "last": yc[-1] if yc else None}
                except Exception as e:  # noqa: BLE001
                    c["yahoo_1mo"] = {"err": type(e).__name__}
                lasts = [(c["series"].get("last") or [None, None])[1], c["yahoo_1mo"].get("last")]
                c["match"] = any(near(v, close[0], 0.006) for v in lasts if v is not None)
                row["cands"][s] = c
                time.sleep(0.4)
            row["match"] = [s for s, c in row["cands"].items() if c["match"]]
            out[tid] = row
            r.log("%-18s tv=%s (%s) match=%s %s" % (tid, close[0], (close[1] or "")[:40], ",".join(row["match"]) or "-",
                  " | ".join("%s series=%s/%s y=%s" % (s, c["series"].get("rows"), (c["series"].get("last") or [None, None])[1],
                                                        c["yahoo_1mo"].get("last")) for s, c in row["cands"].items())[:300]))

        r.section("Moscow Exchange ISS")
        for s in MOEX:
            tid = "RUS:" + s
            close = (tv.get(tid) or [None, None])
            st, raw = get("https://iss.moex.com/iss/history/engines/stock/markets/index/securities/%s.json?iss.meta=off&sort_order=desc&limit=5"
                          "&history.columns=TRADEDATE,CLOSE" % s, 40)
            last = None
            try:
                h = json.loads(raw).get("history") or {}
                data = h.get("data") or []
                last = data[0] if data else None
            except Exception:  # noqa: BLE001
                pass
            st2, raw2 = get("https://iss.moex.com/iss/history/engines/stock/markets/index/securities/%s.json?iss.meta=off&limit=1"
                            "&history.columns=TRADEDATE,CLOSE" % s, 40)
            first = None
            try:
                first = (json.loads(raw2).get("history") or {}).get("data", [None])[0]
            except Exception:  # noqa: BLE001
                pass
            m = bool(last) and near(last[1], close[0], 0.006)
            out[tid] = {"tv": close[:2], "status": st, "last": last, "first": first, "match": ["moex:" + s] if m else []}
            r.log("%-14s tv=%s (%s) iss=%s last=%s first=%s match=%s" % (tid, close[0], (close[1] or "")[:40], st, last, first, m))
            time.sleep(0.4)

        r.section("ISM on DBnomics")
        st, raw = get("https://api.db.nomics.world/v22/datasets/ISM?limit=100", 60)
        dsets = []
        try:
            dsets = [(d.get("code"), d.get("name")) for d in ((json.loads(raw).get("datasets") or {}).get("docs") or [])]
        except Exception:  # noqa: BLE001
            pass
        r.log("datasets %s: %s" % (st, dsets[:40]))
        series = {}
        for code, _ in dsets[:40]:
            st2, raw2 = get("https://api.db.nomics.world/v22/series/ISM/%s?observations=1&limit=20&format=json" % urllib.parse.quote(code), 60)
            try:
                for d in (json.loads(raw2).get("series") or {}).get("docs") or []:
                    per, val = d.get("period") or [], d.get("value") or []
                    series["%s/%s" % (code, d.get("series_code"))] = {"name": d.get("series_name"), "n": len(per),
                                                                     "first": per[0] if per else None,
                                                                     "last": [per[-1], val[-1]] if per else None}
            except Exception:  # noqa: BLE001
                series[code] = {"status": st2}
            time.sleep(0.4)
        for k, v in series.items():
            r.log("%s %s" % (k, json.dumps(v)[:220]))
        for s in ISM:
            tid = "ISM:" + s
            close = (tv.get(tid) or [None, None])
            m = sorted(k for k, v in series.items() if isinstance(v.get("last"), list) and close[0] is not None
                       and isinstance(v["last"][1], (int, float)) and abs(v["last"][1] - float(close[0])) <= 0.15)
            out[tid] = {"tv": close[:2], "match": m}
            r.log("%-14s tv=%s (%s) match=%s" % (tid, close[0], (close[1] or "")[:40], m))

        r.kv(matched=sum(1 for v in out.values() if v.get("match")))
        A.embed(r, "more", {"rows": out, "ism_series": series})
        r.ok("probe ran")


if __name__ == "__main__":
    main()
