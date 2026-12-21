"""ops 13821 - read-only: bar depth and volume through the site's data proxy, and the fund / stock files the hottest-themes
engine will read (Khalid, 2026-12-21 17:33 UTC hottest themes ask). Changes nothing.

Writes aws/ops/reports/13821-theme-bars.json.gz.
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

NAME = "ops_13821_theme_bars_probe"
BUCKET = "justhodl-dashboard-live"
PROXY = "https://justhodl-data-proxy.raafouis.workers.dev"
UA = {"User-Agent": "Mozilla/5.0 (JustHodl theme-heat)"}


def get(url, timeout=60):
    t0 = time.time()
    with urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=timeout) as r:
        raw = r.read()
    return json.loads(raw), len(raw), round(time.time() - t0, 2)


def s3get(s3, key):
    raw = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
    if raw[:2] == b"\x1f\x8b":
        raw = gzip.decompress(raw)
    return json.loads(raw)


def main():
    import boto3
    s3 = boto3.client("s3")
    out = {"bars": {}, "files": {}}
    with report(NAME) as r:
        r.heading("Theme engine: bar depth through the proxy, fund and stock files")
        for sym, q in (("INTC", ""), ("SMH", ""), ("IGV", ""), ("URA", ""), ("NVDA", ""), ("^GSPC", "&nowarehouse=1"), ("CIBR", ""),
                       ("IBIT", ""), ("GLD", ""), ("XLK", "")):
            for rng in ("max", "1y"):
                try:
                    js, n, sec = get("%s/yf-ohlc?symbol=%s&range=%s&interval=1d%s" % (PROXY, urllib.parse.quote(sym), rng, q))
                    bars = js.get("bars") or js.get("data") or []
                    first = bars[0] if bars else None
                    vol_first = None
                    for b in bars:
                        v = b.get("volume") if isinstance(b, dict) else (b[5] if len(b) > 5 else None)
                        if v:
                            vol_first = b
                            break
                    out["bars"]["%s|%s" % (sym, rng)] = {"n": len(bars), "bytes": n, "sec": sec, "first": first, "last": bars[-1] if bars else None,
                                                        "vol_first": vol_first, "keys": sorted(k for k in js.keys() if k != "bars"),
                                                        "source": js.get("source")}
                    r.log("%s %s n=%d bytes=%d %.1fs first=%s volfirst=%s src=%s" % (sym, rng, len(bars), n, sec, json.dumps(first)[:90],
                                                                                    json.dumps(vol_first)[:60], js.get("source")))
                except Exception as e:  # noqa: BLE001
                    r.log("%s %s failed %s" % (sym, rng, str(e)[:100]))
        for k in ("data/etf-universe/f/SOXX.json", "data/etf-universe/f/CIBR.json", "data/etf-universe/f/URA.json"):
            try:
                d = s3get(s3, k)
                out["files"][k] = {"keys": sorted(d.keys()), "holdings": d.get("holdings"), "series_tail": (d.get("series") or [])[-5:],
                                   "series_n": len(d.get("series") or []), "head": json.dumps({x: d[x] for x in d if x not in ("series", "holdings", "lines")}, default=str)[:2000]}
            except Exception as e:  # noqa: BLE001
                out["files"][k] = {"error": type(e).__name__}
        try:
            d = s3get(s3, "data/etf-universe/stocks.json")
            out["files"]["stocks"] = {"meta": {x: d[x] for x in d if x != "rows"}, "rows_n": len(d.get("rows") or []), "rows": (d.get("rows") or [])[:20]}
        except Exception as e:  # noqa: BLE001
            out["files"]["stocks"] = {"error": type(e).__name__}
        try:
            js, n, sec = get("https://wikimedia.org/api/rest_v1/metrics/pageviews/per-article/en.wikipedia/all-access/user/Uranium/daily/20251201/20261220")
            out["wiki_daily"] = {"n": len(js.get("items") or []), "sec": sec, "tail": (js.get("items") or [])[-3:]}
            r.log("wiki daily %s" % json.dumps(out["wiki_daily"])[:200])
        except Exception as e:  # noqa: BLE001
            r.log("wiki daily failed %s" % e)
        if not out["bars"]:
            r.fail("no bars read")
            sys.exit(1)
        (ROOT / "aws" / "ops" / "reports" / "13821-theme-bars.json.gz").write_bytes(gzip.compress(json.dumps(out, default=str).encode(), 9))
        r.ok("%d bar reads, %d files" % (len(out["bars"]), len(out["files"])))
    sys.exit(0)


if __name__ == "__main__":
    main()
