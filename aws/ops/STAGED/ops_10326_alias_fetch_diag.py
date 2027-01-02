"""ops 10326 - why 87 of the 104 free aliases wired by ops 10321 do not chart (read-only diagnosis, one at a time).

ops 10321 wrote Yahoo spellings, IMF DataMapper and World Bank yearly figures into the free-lanes alias map, but its
read-back saw "fetch HTTPError" through the data proxy's /series for 87 ids.  This op, one id at a time with a pause:
  1. invokes justhodl-symdir fmp-warm for the id and records the Lambda's answer (function error, throttling, body)
  2. reads /series?id= through the data proxy and records the HTTP status and the start of the body
  3. reads the underlying free source directly (proxy /yf-ohlc for Yahoo, IMF DataMapper API, World Bank API)
so the cause (throttling vs a source refusing vs a lane bug) is visible per id.  Writes nothing but symdir's own caches.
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


def main():
    from ops_report import report
    import boto3
    from botocore.config import Config
    A = load("embedmod", "aws/ops/STAGED/ops_6846_sp500_chart_route_audit.py")
    P = load("p7987", "aws/ops/STAGED/ops_7987_alias_map_build_warm.py")
    acc = json.loads((ROOT / "aws/ops/STAGED/ops_10321_accepted.json").read_text())["alias"]
    md = ROOT / "aws/ops/reports/latest/ops_10321_apply_free_matches.md"
    bad = sorted(P.unpack(md, "applied")["chart_bad"])
    lam = boto3.client("lambda", region_name="us-east-1",
                       config=Config(read_timeout=300, connect_timeout=20, retries={"max_attempts": 0}))
    with report("ops_10326_alias_fetch_diag") as r:
        r.kv(bad_ids=len(bad))
        out = {}
        for tid in bad:
            e = acc.get(tid) or {}
            row = {"kind": e.get("kind")}
            t0 = time.time()
            try:
                res = lam.invoke(FunctionName="justhodl-symdir", InvocationType="RequestResponse",
                                 Payload=json.dumps({"mode": "fmp-warm", "ids": [tid], "nocache": True,
                                                     "budget_s": 120}).encode())
                row["warm_err"] = res.get("FunctionError")
                row["warm_body"] = res["Payload"].read().decode("utf-8", "replace")[:400]
            except Exception as x:  # noqa: BLE001
                row["warm_err"] = "%s %s" % (type(x).__name__, str(x)[:200])
            row["warm_s"] = round(time.time() - t0, 1)
            st, body = get(P.PROXY + "/series?id=" + urllib.parse.quote(tid, safe=""))
            row["series_status"] = st
            row["series_body"] = body[:300].decode("utf-8", "replace")
            try:
                j = json.loads(body)
                row["rows"] = len(j.get("ohlc") or [])
                row["source"] = j.get("source")
            except Exception:  # noqa: BLE001
                pass
            k = e.get("kind")
            if k == "yahoo":
                st2, b2 = get(P.PROXY + "/yf-ohlc?" + urllib.parse.urlencode(
                    {"symbol": e["symbol"], "range": "max", "interval": "1d", "nowarehouse": "1"}))
                try:
                    n = len(json.loads(b2).get("bars") or [])
                except Exception:  # noqa: BLE001
                    n = None
                row["src"] = "yf %s %s bars=%s %s" % (e["symbol"], st2, n, b2[:120].decode("utf-8", "replace") if not n else "")
            elif k == "imfdm":
                st2, b2 = get("https://www.imf.org/external/datamapper/api/v1/%s/%s" % (e["ind"], e["iso3"]))
                row["src"] = "imfdm %s %s %s" % (e["ind"], st2, b2[:160].decode("utf-8", "replace"))
            elif k == "worldbank":
                st2, b2 = get("https://api.worldbank.org/v2/country/%s/indicator/%s?format=json&per_page=5"
                              % (e["iso3"], e["ind"]))
                row["src"] = "wb %s %s %s" % (e["ind"], st2, b2[:160].decode("utf-8", "replace"))
            out[tid] = row
            r.log("%-20s %-6s warm=%s %ss series=%s rows=%s | %s | %s" % (
                tid, k, row.get("warm_err"), row["warm_s"], st, row.get("rows"),
                row["series_body"][:120].replace("\n", " "), str(row.get("src"))[:160].replace("\n", " ")))
            time.sleep(2)
        A.embed(r, "diag", out)
        good = sum(1 for v in out.values() if (v.get("rows") or 0) >= 8)
        r.ok("%d of %d now chart after a one-at-a-time warm" % (good, len(out)))


if __name__ == "__main__":
    main()
