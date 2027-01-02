"""ops 7997 - read-only match: China index provider (CSI), IMF World Economic Outlook through IMF's SDMX service, and
official daily government bond yields (Bank of Canada, RBA, Japan MOF, HKMA, MAS) against TradingView's latest value
for watchlist ids that still show nothing. Writes nothing anywhere but its report (pack "match").

  CSI    every blank SSE:/SZSE: index id; csindex.com.cn perf endpoint (the index provider's own site); match when
         the latest close equals TradingView's to 2 decimals; also how far back one request reaches.
  WEO    the 128 IMF DataMapper entries ops 7990 dropped (DataMapper refuses our servers) read instead from
         api.imf.org IMF.RES WEO vintages; match when the year TradingView shows equals, rounded as TradingView shows.
  Yields blank TVC: yields of CA / AU / JP / HK / SG; match when within 0.05 of TradingView's live quote (official
         end-of-day vs a live quote), same tenor, same issuer's benchmark.
"""
from pathlib import Path
import csv
import importlib.util
import io
import json
import re
import sys
import time
import urllib.parse
import xml.etree.ElementTree as ET

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
CSI_IDS = ["SSE:000013", "SSE:000028", "SSE:000050", "SSE:000051", "SSE:000057", "SSE:000059", "SSE:000061", "SSE:000063", "SSE:000070", "SSE:000071", "SSE:000072", "SSE:000073", "SSE:000074", "SSE:000075", "SSE:000076", "SSE:000079", "SSE:000093", "SSE:000115", "SSE:000146", "SSE:000148", "SSE:000161", "SSE:000300", "SSE:000806", "SSE:000918", "SSE:000942", "SSE:000948", "SSE:000971", "SSE:000982", "SSE:000984", "SSE:399983", "SSE:930606", "SSE:930792", "SSE:930928", "SSE:931393", "SSE:931479", "SSE:931522", "SSE:931574", "SSE:931593", "SSE:931695", "SSE:931802", "SSE:931877", "SSE:933000", "SSE:CESCPD", "SSE:H11080", "SSE:H11081", "SSE:H11082", "SSE:H11083", "SSE:H11084", "SSE:H11085", "SSE:H11086", "SSE:H11100", "SSE:H30332", "SSE:H30531", "SSE:N00300", "SSE:N00688", "SSE:N00905", "SZSE:399233", "SZSE:399296", "SZSE:399370", "SZSE:399376", "SZSE:399415", "SZSE:399481"]
WEO_FLOWS = ["IMF.RES,WEO_2026_APR_VINTAGE,1.0.0", "IMF.RES,WEO_2025_OCT_VINTAGE,1.0.0"]
YIELD_IDS = ["1-TVC:CA02Y", "TVC:CA02Y", "TVC:AU02Y", "TVC:JP02Y", "TVC:JP02", "TVC:JP05", "TVC:JP03MY",
             "1-TVC:HK02Y", "1-TVC:HK03Y", "TVC:HK01", "TVC:HK01M", "TVC:HK01MY", "TVC:HK02", "TVC:HK02Y", "TVC:HK03",
             "TVC:HK03M", "TVC:HK03Y", "TVC:HK06M", "TVC:HK10", "TVC:HK10Y", "TVC:HK20", "TVC:HK20Y",
             "1-TVC:SG02Y", "TVC:SG02", "TVC:SG02Y", "TVC:SG10", "TVC:SG10Y"]


def load(name, path):
    spec = importlib.util.spec_from_file_location(name, ROOT / path)
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


def main():
    from ops_report import report
    A = load("embedmod", "aws/ops/STAGED/ops_6846_sp500_chart_route_audit.py")
    P = load("p7987", "aws/ops/STAGED/ops_7987_alias_map_build_warm.py")
    out = {"csi": {}, "weo": {}, "yields": {}, "sources": {}}

    def get(url, headers=None, timeout=60):
        try:
            return P.http(url, headers=headers, timeout=timeout)
        except Exception as e:  # noqa: BLE001
            return ("ERR %s %s" % (getattr(e, "code", None) or type(e).__name__, str(e)[:80])).encode()

    with report("ops_7997_csi_weo_yields_match") as r:
        tv = P.tv_scan(CSI_IDS + YIELD_IDS)
        r.kv(tv_priced=len(tv))

        # ---- CSI
        r.section("CSI")
        good = 0
        for tid in CSI_IDS:
            code = tid.split(":")[1]
            b = get("https://www.csindex.com.cn/csindex-home/perf/index-perf?indexCode=%s&startDate=20050101&endDate=20261231" % code,
                    headers={"Referer": "https://www.csindex.com.cn/"})
            try:
                rows = json.loads(b).get("data") or []
            except Exception:  # noqa: BLE001
                rows = []
            last = rows[-1] if rows else {}
            t = tv.get(tid)
            ok = bool(rows) and t and t[0] is not None and last.get("close") is not None and round(float(last["close"]), 2) == round(float(t[0]), 2)
            good += bool(ok)
            out["csi"][tid] = {"rows": len(rows), "first": rows[0].get("tradeDate") if rows else None,
                               "last": last.get("tradeDate"), "close": last.get("close"), "tv": t[0] if t else None,
                               "tv_desc": t[1] if t else None, "name": last.get("indexNameEnAll"), "ok": ok}
            r.log("%-12s rows %4d %s..%s close %s tv %s %s %s" % (tid, len(rows), out["csi"][tid]["first"], last.get("tradeDate"),
                                                                last.get("close"), t[0] if t else None, last.get("indexNameEn"), "MATCH" if ok else ""))
            time.sleep(0.7)
        r.kv(csi_ids=len(CSI_IDS), csi_match=good)

        # ---- WEO
        r.section("WEO")
        amap = P.unpack(ROOT / "aws/ops/reports/latest/ops_7987_alias_map_build_warm.md", "alias")["map"]
        dm = {t: e for t, e in amap.items() if e.get("kind") == "imfdm"}
        r.kv(imfdm_entries=len(dm))
        tvw = P.tv_scan(sorted(dm))
        cache, good = {}, 0
        for tid, e in sorted(dm.items()):
            ind, iso = e["ind"], e["iso3"]
            series = None
            for flow in WEO_FLOWS:
                k = (flow, iso, ind)
                if k not in cache:
                    raw = get("https://api.imf.org/external/sdmx/2.1/data/%s/%s.%s.A" % (flow, iso, ind), timeout=60)
                    pts = {}
                    for m in re.finditer(rb'TIME_PERIOD="(\d{4})[^"]*"[^>]*?OBS_VALUE="([-0-9.Ee+]+)"', raw):
                        pts[m.group(1).decode()] = float(m.group(2))
                    if not pts:
                        for m in re.finditer(rb'OBS_VALUE="([-0-9.Ee+]+)"[^>]*?TIME_PERIOD="(\d{4})', raw):
                            pts[m.group(2).decode()] = float(m.group(1))
                    cache[k] = pts
                    time.sleep(0.3)
                if cache[k]:
                    series = (flow, cache[k])
                    break
            t = tvw.get(tid)
            tvv = t[0] if t else None
            through = str(e.get("through") or "")
            hit = None
            if series and tvv is not None:
                for y in sorted(series[1], reverse=True):
                    if through and y > through:
                        continue
                    v = series[1][y]
                    for nd in (1, 2, 3):
                        if round(v, nd) == round(float(tvv), nd) and len(str(tvv).split(".")[-1]) <= nd + 1:
                            hit = (y, v, nd)
                            break
                    if hit or y < str(int(through or "2025") - 1):
                        break
            good += bool(hit)
            out["weo"][tid] = {"ind": ind, "iso3": iso, "flow": series[0] if series else None,
                               "years": len(series[1]) if series else 0, "through": through, "tv": tvv,
                               "hit": hit, "name": e.get("name")}
            r.log("%-18s %s %s %s years %s tv %s -> %s" % (tid, iso, ind, (series or ["-"])[0], out["weo"][tid]["years"], tvv, hit))
        r.kv(weo_match=good)

        # ---- yields
        r.section("yields")
        src = {}
        b = get("https://www.bankofcanada.ca/valet/observations/BD.CDN.2YR.DQ.YLD,BD.CDN.5YR.DQ.YLD/json?start_date=2000-01-01")
        try:
            obs = json.loads(b)["observations"]
            src["CA02"] = [(o["d"], float(o["BD.CDN.2YR.DQ.YLD"]["v"])) for o in obs if o.get("BD.CDN.2YR.DQ.YLD", {}).get("v")]
        except Exception as e:  # noqa: BLE001
            r.log("boc %s %s" % (type(e).__name__, b[:150]))
        b = get("https://www.rba.gov.au/statistics/tables/csv/f2-data.csv").decode("utf-8-sig", "replace")
        lines = list(csv.reader(io.StringIO(b)))
        sid = next((l for l in lines if l and l[0] == "Series ID"), None)
        r.log("RBA series %s" % (sid[:6] if sid else None))
        if sid:
            for col, name in enumerate(sid):
                tag = {"FCMYGBAG2D": "AU02", "FCMYGBAG3D": "AU03", "FCMYGBAG5D": "AU05", "FCMYGBAG10D": "AU10"}.get(name)
                if tag:
                    pts = []
                    for l in lines:
                        if len(l) > col and re.match(r"\d{2}-[A-Za-z]{3}-\d{4}", l[0] or "") and l[col].strip():
                            pts.append((time.strftime("%Y-%m-%d", time.strptime(l[0], "%d-%b-%Y")), float(l[col])))
                    src[tag] = pts
        for url in ("https://www.mof.go.jp/english/policy/jgbs/reference/interest_rate/historical/jgbcme_all.csv",
                    "https://www.mof.go.jp/english/policy/jgbs/reference/interest_rate/jgbcme.csv"):
            b = get(url, timeout=90).decode("latin-1", "replace")
            lines = list(csv.reader(io.StringIO(b)))
            hdr = next((l for l in lines if l and l[0] == "Date"), None)
            r.log("MOF %s %d lines hdr %s first %s last %s" % (url[-20:], len(lines), hdr, lines[2][:3] if len(lines) > 2 else None,
                                                             [l[:3] for l in lines if l and re.match(r"\d{4}/", l[0])][-1:] ))
            if hdr:
                for tenor in ("2Y", "5Y"):
                    c = hdr.index(tenor)
                    pts = []
                    for l in lines:
                        if l and re.match(r"\d{4}/\d{1,2}/\d{1,2}$", l[0]) and len(l) > c and l[c].strip() not in ("", "-"):
                            y, m, d = l[0].split("/")
                            pts.append(("%s-%02d-%02d" % (y, int(m), int(d)), float(l[c])))
                    src.setdefault("JP" + tenor[:-1].zfill(2), [])
                    src["JP" + tenor[:-1].zfill(2)] = sorted(set(src["JP" + tenor[:-1].zfill(2)] + pts))
        for u in ("https://api.hkma.gov.hk/public/market-data-and-statistics/monthly-statistical-bulletin/er-ir/efbn-yield-daily?pagesize=3&sortby=end_of_day&sortorder=desc",
                  "https://api.hkma.gov.hk/public/market-data-and-statistics/daily-monetary-statistics/daily-figures-interbank-liquidity?pagesize=1",
                  "https://eservices.mas.gov.sg/api/action/datastore/search.json?resource_id=5f2b18a8-0883-4769-a635-879c63d3caac&limit=2&sort=end_of_day%20desc"):
            b = get(u)
            r.log("probe %s -> %s" % (u[:90], b[:500]))
        out["sources"] = {k: {"n": len(v), "first": v[0] if v else None, "last": v[-3:]} for k, v in src.items()}
        r.log("sources %s" % json.dumps(out["sources"]))
        pairs = {"1-TVC:CA02Y": "CA02", "TVC:CA02Y": "CA02", "TVC:AU02Y": "AU02", "TVC:JP02Y": "JP02", "TVC:JP02": "JP02",
                 "TVC:JP05": "JP05"}
        for tid, k in pairs.items():
            t, s = tv.get(tid), src.get(k) or []
            last = s[-1] if s else None
            ok = bool(t and t[0] is not None and last and abs(last[1] - float(t[0])) <= 0.05)
            out["yields"][tid] = {"src": k, "last": last, "tv": t[0] if t else None, "tv_desc": t[1] if t else None, "ok": ok, "n": len(s)}
            r.log("%-12s %s last %s tv %s (%s) %s" % (tid, k, last, t[0] if t else None, t[1] if t else None, "MATCH" if ok else ""))
        A.embed(r, "match", out)
        r.ok("match probe ran")


if __name__ == "__main__":
    main()
