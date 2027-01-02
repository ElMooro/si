"""ops 10330 - find working free routes for the 87 aliases ops 10326 showed failing (read-only).

ops 10326 found three causes:
  * Yahoo spellings: the data proxy's /yf-ohlc with range=max (period1=0) hands back one bar for these exotic symbols,
    so the lane has no history.  This op asks the same route for range=10y / 5y / 2y / 1y and counts bars.
  * IMF DataMapper (www.imf.org/external/datamapper) answers 403 Access Denied to cloud machines.  The same World
    Economic Outlook figures are published on the IMF's official SDMX service (api.imf.org), which the lanes already
    read.  This op lists the WEO dataflows there, picks the newest vintage, and compares each id's yearly figure with
    TradingView's current value.
  * World Bank: one timeout and one 502.  This op retries them up to three times.
Writes nothing.  Pack "reroute".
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


def load(name, rel):
    spec = importlib.util.spec_from_file_location(name, ROOT / rel)
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


def get(url, timeout=60):
    req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0 (JustHodl ops)"})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as h:
            return h.status, h.read()
    except urllib.error.HTTPError as e:
        try:
            body = e.read()
        except Exception:  # noqa: BLE001
            body = b""
        return e.code, body
    except Exception as e:  # noqa: BLE001
        return -1, ("%s %s" % (type(e).__name__, e)).encode()


def close_to(a, b):
    try:
        a, b = float(a), float(b)
    except (TypeError, ValueError):
        return False
    return abs(a - b) <= max(0.006 * abs(b), 0.051)


def main():
    from ops_report import report
    A = load("embedmod", "aws/ops/STAGED/ops_6846_sp500_chart_route_audit.py")
    P = load("p7987", "aws/ops/STAGED/ops_7987_alias_map_build_warm.py")
    acc = json.loads((ROOT / "aws/ops/STAGED/ops_10321_accepted.json").read_text())["alias"]
    diag = P.unpack(ROOT / "aws/ops/reports/latest/ops_10326_alias_fetch_diag.md", "diag")
    bad = sorted(diag.keys()) if isinstance(diag, dict) else []
    if not bad:
        bad = sorted(P.unpack(ROOT / "aws/ops/reports/latest/ops_10321_apply_free_matches.md", "applied")["chart_bad"])
    with report("ops_10330_yahoo_imf_reroute_probe") as r:
        r.kv(bad_ids=len(bad))
        tv = {}
        try:
            tv = P.tv_scan(bad) or {}
        except Exception as e:  # noqa: BLE001
            r.log("tv_scan failed: %s" % e)
        out = {"yahoo": {}, "weo": {}, "worldbank": {}, "flows": []}

        r.section("Yahoo history by range")
        for tid in bad:
            e = acc.get(tid) or {}
            if e.get("kind") != "yahoo":
                continue
            row = {"symbol": e["symbol"], "tv": (tv.get(tid) or [None])[0]}
            for rg in ("10y", "5y", "2y", "1y"):
                st, b = get(P.PROXY + "/yf-ohlc?" + urllib.parse.urlencode(
                    {"symbol": e["symbol"], "range": rg, "interval": "1d", "nowarehouse": "1"}))
                try:
                    bars = json.loads(b).get("bars") or []
                except Exception:  # noqa: BLE001
                    bars = []
                row[rg] = len(bars)
                if bars and "last" not in row:
                    row["last"] = bars[-1].get("close")
                    row["first"] = time.strftime("%Y-%m-%d", time.gmtime(int(bars[0].get("time") or 0)))
                time.sleep(0.5)
            row["best"] = max(("10y", "5y", "2y", "1y"), key=lambda k: row.get(k) or 0)
            row["match"] = close_to(row.get("last"), row.get("tv"))
            out["yahoo"][tid] = row
            r.log("%-22s %-14s 10y=%s 5y=%s 2y=%s 1y=%s first=%s last=%s tv=%s %s" % (
                tid, e["symbol"], row["10y"], row["5y"], row["2y"], row["1y"], row.get("first"), row.get("last"),
                row["tv"], "MATCH" if row["match"] else ""))

        r.section("IMF WEO dataflows on api.imf.org")
        st, raw = get("https://api.imf.org/external/sdmx/2.1/dataflow", timeout=90)
        flows = sorted(set(m.decode() for m in re.findall(rb'id="(WEO[A-Z0-9_]*)"', raw)))
        r.kv(dataflow_status=st, weo_flows=len(flows))
        r.log("WEO flows: %s" % ", ".join(flows[-12:]))
        vint = []
        for f in flows:
            m = re.match(r"^WEO_(20\d\d)_(APR|OCT)_VINTAGE$", f)
            if m:
                vint.append((int(m.group(1)), 1 if m.group(2) == "OCT" else 0, f))
        vint.sort()
        out["flows"] = flows
        cands = [v[2] for v in vint[-2:]][::-1]
        r.kv(newest_vintages=", ".join(cands))

        r.section("IMF ids against the newest WEO vintages")
        for tid in bad:
            e = acc.get(tid) or {}
            if e.get("kind") != "imfdm":
                continue
            tvv = (tv.get(tid) or [None])[0]
            row = {"iso3": e["iso3"], "ind": e["ind"], "tv": tvv, "tries": {}}
            for f in cands:
                flow = "IMF.RES,%s,1.0.0" % f
                st, b = get("https://api.imf.org/external/sdmx/2.1/data/%s/%s.%s.A" % (flow, e["iso3"], e["ind"]), timeout=60)
                ys = {}
                for m in re.finditer(rb'TIME_PERIOD="(\d{4})[^"]*"[^>]*?OBS_VALUE="([-0-9.Ee+]+)"', b):
                    ys[m.group(1).decode()] = float(m.group(2))
                if not ys:
                    for m in re.finditer(rb'OBS_VALUE="([-0-9.Ee+]+)"[^>]*?TIME_PERIOD="(\d{4})', b):
                        ys[m.group(2).decode()] = float(m.group(1))
                hit = sorted(y for y, x in ys.items() if close_to(x, tvv))
                row["tries"][flow] = {"status": st, "years": len(ys), "hit_years": hit,
                                      "y2024": ys.get("2024"), "y2025": ys.get("2025"), "y2026": ys.get("2026")}
                time.sleep(0.4)
                if hit:
                    row["flow"], row["through"] = flow, hit[-1]
                    break
            out["weo"][tid] = row
            t0 = row["tries"].get(row.get("flow") or (("IMF.RES,%s,1.0.0" % cands[0]) if cands else ""), {})
            r.log("%-18s %s %-12s tv=%s -> %s through=%s (status %s, %s years, 2024=%s 2025=%s 2026=%s)" % (
                tid, e["iso3"], e["ind"], tvv, row.get("flow") or "NO MATCH", row.get("through"), t0.get("status"),
                t0.get("years"), t0.get("y2024"), t0.get("y2025"), t0.get("y2026")))

        r.section("World Bank retries")
        for tid in bad:
            e = acc.get(tid) or {}
            if e.get("kind") != "worldbank":
                continue
            row = {"iso3": e["iso3"], "ind": e["ind"], "tv": (tv.get(tid) or [None])[0]}
            for i in range(3):
                st, b = get("https://api.worldbank.org/v2/country/%s/indicator/%s?format=json&per_page=20000"
                            % (e["iso3"], e["ind"]), timeout=90)
                row["status"] = st
                if st == 200:
                    try:
                        j = json.loads(b)
                        vals = [(x["date"], x["value"]) for x in (j[1] or []) if x.get("value") is not None]
                        row["points"], row["last"] = len(vals), (vals[0] if vals else None)
                    except Exception as ex:  # noqa: BLE001
                        row["err"] = str(ex)[:120]
                    break
                time.sleep(10)
            out["worldbank"][tid] = row
            r.log("%-18s %s %s status=%s points=%s last=%s tv=%s" % (tid, e["iso3"], e["ind"], row.get("status"),
                  row.get("points"), row.get("last"), row["tv"]))

        A.embed(r, "reroute", out)
        ym = sum(1 for v in out["yahoo"].values() if v["match"] and (v.get(v["best"]) or 0) > 20)
        wm = sum(1 for v in out["weo"].values() if v.get("flow"))
        r.ok("Yahoo with history and matching close: %d of %d; IMF ids on WEO: %d of %d" % (
            ym, len(out["yahoo"]), wm, len(out["weo"])))


if __name__ == "__main__":
    main()
