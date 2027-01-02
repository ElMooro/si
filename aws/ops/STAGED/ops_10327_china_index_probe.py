"""ops 10327 - read-only probe: China index providers' own daily files for the blank SSE: / SZSE: watchlist ids.

Khalid 2026-12-18 14:51 UTC: "Make sure to map all the free ones."  59 blank ids are Shanghai / Shenzhen index codes.
  CSI (China Securities Index Co.) publishes daily closes for its own and the Shanghai exchange's indexes
      (csindex.com.cn index-perf, read exactly as free_lanes' "csi" kind already reads it for SSE:000300).
  CNI (Shenzhen's index company) publishes daily closes for 399xxx indexes (hq.cnindex.com.cn
      getIndexDailyDataWithDataFormat).
Each provider close is compared with TradingView's own latest close (scanner) so only the same index is kept.
Writes nothing.
"""
import importlib.util
import json
import pathlib
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/128 Safari/537.36"


def load(name, rel):
    spec = importlib.util.spec_from_file_location(name, ROOT / rel)
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


def get(url, headers=None, timeout=60):
    req = urllib.request.Request(url, headers=dict({"User-Agent": UA}, **(headers or {})))
    try:
        with urllib.request.urlopen(req, timeout=timeout) as h:
            return h.status, h.read()
    except urllib.error.HTTPError as e:
        return e.code, (e.read() or b"")[:300]
    except Exception as e:  # noqa: BLE001
        return -1, ("%s %s" % (type(e).__name__, e)).encode()


def csi(code):
    st, raw = get("https://www.csindex.com.cn/csindex-home/perf/index-perf?indexCode=%s&startDate=20050101&endDate=%s"
                  % (code, datetime.now(timezone.utc).strftime("%Y%m%d")), {"Referer": "https://www.csindex.com.cn/"})
    try:
        rows = [(str(b["tradeDate"]), float(b["close"])) for b in json.loads(raw).get("data") or [] if b.get("close")]
    except Exception:  # noqa: BLE001
        rows = []
    rows.sort()
    return st, rows, raw[:160]


def cni(code):
    st, raw = get("http://hq.cnindex.com.cn/market/market/getIndexDailyDataWithDataFormat?" + urllib.parse.urlencode(
        {"indexCode": code, "startDate": "1990-01-01", "endDate": datetime.now(timezone.utc).strftime("%Y-%m-%d"),
         "frequency": "day"}))
    rows = []
    try:
        data = json.loads(raw).get("data") or {}
        items, cols = data.get("data") or [], data.get("items") or []
        di = cols.index("timestamp") if "timestamp" in cols else 0
        ci = cols.index("close") if "close" in cols else 5
        for it in items:
            d = it[di]
            if isinstance(d, (int, float)):
                d = datetime.fromtimestamp(d / 1000, timezone.utc).strftime("%Y%m%d")
            rows.append((str(d).replace("-", "")[:8], float(it[ci])))
    except Exception:  # noqa: BLE001
        pass
    rows.sort()
    return st, rows, raw[:200]


def main():
    from ops_report import report
    A = load("embedmod", "aws/ops/STAGED/ops_6846_sp500_chart_route_audit.py")
    P = load("p7987", "aws/ops/STAGED/ops_7987_alias_map_build_warm.py")
    blank = json.loads((ROOT / "aws/ops/STAGED/ops_10317_blank_watchlist_ids.json").read_text())
    blank = blank if isinstance(blank, list) else (blank.get("ids") or list(blank))
    ids = sorted(i for i in blank if i.startswith(("SSE:", "SZSE:")))
    with report("ops_10327_china_index_probe") as r:
        tv = P.tv_scan(ids)
        r.kv(ids=len(ids), tv_rows=len(tv))
        r.section("China index providers vs TradingView")
        res = {}
        for tid in ids:
            code = tid.split(":", 1)[1]
            tvc, desc = (tv.get(tid) or [None, None])[:2]
            row = {"tv": tvc, "desc": desc}
            for name, fn in (("csi", csi), ("cni", cni)):
                if name == "cni" and not code.isdigit():
                    continue
                st, rows, head = fn(code)
                last = rows[-1] if rows else None
                match = bool(last and tvc and abs(last[1] / tvc - 1) <= 0.003)
                row[name] = {"status": st, "n": len(rows), "first": rows[0][0] if rows else None,
                             "last": last, "match": match, "head": "" if rows else head.decode("utf-8", "replace")}
                time.sleep(0.6)
            res[tid] = row
            r.log("%-12s tv=%-12s %-40s | csi %s n=%s last=%s m=%s | cni %s" % (
                tid, tvc, str(desc)[:40], row["csi"]["status"], row["csi"]["n"], row["csi"]["last"], row["csi"]["match"],
                ("%s n=%s last=%s m=%s" % (row["cni"]["status"], row["cni"]["n"], row["cni"]["last"], row["cni"]["match"]))
                if "cni" in row else "-"))
        A.embed(r, "china", {"res": res})
        m = sum(1 for v in res.values() if (v.get("csi") or {}).get("match") or (v.get("cni") or {}).get("match"))
        r.ok("%d of %d China index ids match a provider's own close" % (m, len(res)))


if __name__ == "__main__":
    main()
