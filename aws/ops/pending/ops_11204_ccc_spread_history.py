"""ops 11204 - read-only: full daily history of the ICE BofA CCC & lower US high-yield spread (FRED BAMLH0A3HYC) for the
credit spread trend retest (Khalid, 2026-12-19 14:37 UTC: "In the credit spread trebd instead of baa use below CCC").

FRED's API shows only recent years of ICE history, so this reads the copy the warehouse keeps through the site's resolver
(the same route justhodl-fred-desk-heat uses for data/bofa-heat.json), plus FRED's API for comparison, and the high-yield and
BB spreads for context. Writes aws/ops/reports/11204-ccc.json.gz. Changes nothing. Exits 1 only when nothing could be read.
"""
import gzip
import json
import sys
import time
import urllib.parse
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
from ops_report import report  # noqa: E402

NAME = "ops_11204_ccc_spread_history"
RESOLVER = "https://justhodl-data-proxy.raafouis.workers.dev"
SERIES = ["BAMLH0A3HYC", "BAMLH0A0HYM2", "BAMLH0A1HYBB", "BAMLH0A2HYB", "BAA10Y"]


def http(url, timeout=60):
    req = urllib.request.Request(url, headers={"User-Agent": "JustHodl-QuantStudy/1.0"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return r.read()


def resolver(sid):
    d = json.loads(http(RESOLVER + "/series?id=" + urllib.parse.quote("FRED:" + sid), 90))
    pts = []
    for o in d.get("obs") or []:
        try:
            pts.append([str(o[0])[:10], float(o[1])] if isinstance(o, list) else [str(o.get("date") or o.get("d"))[:10], float(o.get("value") if o.get("value") is not None else o.get("v"))])
        except (TypeError, ValueError, KeyError, IndexError):
            pass
    return pts, {k: v for k, v in d.items() if k != "obs"}


def fred_api(sid, key):
    d = json.loads(http("https://api.stlouisfed.org/fred/series/observations?" + urllib.parse.urlencode(
        {"series_id": sid, "api_key": key, "file_type": "json", "observation_start": "1990-01-01"})))
    pts = []
    for o in d.get("observations", []):
        try:
            pts.append([o["date"], float(o["value"])])
        except (TypeError, ValueError, KeyError):
            pass
    return pts


def main():
    try:
        from managed_secret import managed_secret
        key = managed_secret(("FRED_API_KEY", "FRED_KEY"), ("/justhodl/fred/api-key",)) or ""
    except Exception:  # noqa: BLE001
        key = ""
    out = {"resolver": {}, "api": {}, "meta": {}}
    with report(NAME) as r:
        r.heading("CCC & lower spread: full daily history")
        for s in SERIES:
            for attempt in range(3):
                try:
                    pts, meta = resolver(s)
                    out["resolver"][s] = pts
                    out["meta"][s] = meta
                    r.log("resolver %s: %d rows %s..%s meta %s" % (s, len(pts), pts[0][0] if pts else "", pts[-1][0] if pts else "", json.dumps(meta)[:300]))
                    break
                except Exception as e:  # noqa: BLE001
                    r.log("resolver %s attempt %d: %s" % (s, attempt + 1, str(e)[:200]))
                    time.sleep(3)
            if key:
                try:
                    pts = fred_api(s, key)
                    out["api"][s] = pts
                    r.log("api %s: %d rows %s..%s" % (s, len(pts), pts[0][0] if pts else "", pts[-1][0] if pts else ""))
                except Exception as e:  # noqa: BLE001
                    r.log("api %s: %s" % (s, str(e)[:200]))
            time.sleep(0.5)
        (ROOT / "aws" / "ops" / "reports" / "11204-ccc.json.gz").write_bytes(gzip.compress(json.dumps(out, separators=(",", ":")).encode(), 9))
        import base64
        compact = {k: v for k, v in out["resolver"].items()}
        for k, v in out["api"].items():
            compact.setdefault("api:" + k, v)
        r.log("DATA " + base64.b64encode(gzip.compress(json.dumps(compact, separators=(",", ":")).encode(), 9)).decode())
        ccc = out["resolver"].get("BAMLH0A3HYC") or []
        r.kv(ccc_rows=len(ccc), ccc_first=ccc[0][0] if ccc else None, ccc_last=ccc[-1][0] if ccc else None)
        if not (out["resolver"] or out["api"]):
            r.fail("nothing read")
            sys.exit(1)
        r.ok("CCC rows %d from %s" % (len(ccc), ccc[0][0] if ccc else "-"))
    sys.exit(0)


if __name__ == "__main__":
    main()
