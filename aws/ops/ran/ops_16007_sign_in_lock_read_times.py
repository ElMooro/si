"""ops 16007 - read-only: is a read through the sign-in door slower than the same read asked directly?

The Windows app's test ran slower once its own reads went through justhodl.ai/_door/. GET only; findings are committed
encrypted (checks/sealed_report.py)."""
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import statistics as st
import sys
import time
import traceback
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/ops/checks"):
    sys.path.insert(0, str(ROOT / p))
from ops_report import report  # noqa: E402
import jh_pass  # noqa: E402

BUCKET, PROXY, SITE = "https://justhodl-dashboard-live.s3.us-east-1.amazonaws.com", "https://justhodl-data-proxy.raafouis.workers.dev", "https://justhodl.ai"
READS = [("b", p) for p in ("/data/market-map.json", "/data/smart-money-footprints/stocks.json", "/data/smart-money-footprints/assets.json", "/data/sector-rotation.json", "/data/top-band.json", "/data/world-indices.json", "/data/search-library/manifest.json", "/data/category-odds.json")] + [
    ("p", p) for p in ("/data/market-map.json", "/data/top-band.json", "/quotes?symbols=SPY,QQQ,DIA", "/yf-ohlc?symbol=%5EGSPC&range=1y&interval=1d", "/series?id=fred:DGS10", "/series?id=fred:WALCL")] + [
    ("s", p) for p in ("/chart.html", "/jh-chart-engine.js", "/desktop/registry.json", "/index.html")]


def ask(url, headers):
    t = time.time()
    try:
        with jh_pass.plain_open(urllib.request.build_opener(), urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0 Chrome/156.0", "Accept-Encoding": "gzip", **headers}), None, 60) as f:
            first = time.time() - t
            n = len(f.read())
            return f.status, first, time.time() - t, n, f.headers.get("cf-cache-status") or "-"
    except urllib.error.HTTPError as e:
        return e.code, time.time() - t, time.time() - t, 0, "-"
    except Exception as e:  # noqa: BLE001
        return type(e).__name__, 0, time.time() - t, 0, "-"


def main():
    import sealed_report
    import door_browser as door
    door.mask()
    out, stopped = [], False
    with report("ops_16007_sign_in_lock_read_times") as rep:
        rep.heading("16007 - the same read, asked directly and through the door")
        try:
            me = {**door.headers_for(SITE + "/"), "Cookie": door.NAME + "=" + door.cookie_value()}
            for kind, path in READS:
                straight = {"b": BUCKET, "p": PROXY, "s": SITE}[kind] + path
                through = SITE + ("" if kind == "s" else "/_door/" + kind) + path
                extra = {} if kind != "s" else {"x-jh-rehearse": jh_pass.value("pass")}
                a, b = [], []
                for _ in range(4):
                    a.append(ask(straight, {}))
                    b.append(ask(through, {**me, **extra}))
                f = lambda x: "%s first %.2f all %.2f (%.2f-%.2f) %d KB %s" % (x[-1][0], st.median(r[1] for r in x), st.median(r[2] for r in x), min(r[2] for r in x), max(r[2] for r in x), x[-1][3] // 1024, x[-1][4])
                out.append("%s %-46s direct %s | door %s" % (kind, path[:46], f(a), f(b)))
            urls = [p for k, p in READS if k == "b"] * 5
            for name, base, h in (("direct", BUCKET, {}), ("door", SITE + "/_door/b", me)):
                t = time.time()
                with ThreadPoolExecutor(20) as ex:
                    got = list(ex.map(lambda p: ask(base + p, h), urls))
                out.append("40 at once %s: %.1f s, codes %s" % (name, time.time() - t, sorted({str(g[0]) for g in got})))
        except Exception:  # noqa: BLE001
            stopped = True
            out.append("stopped " + traceback.format_exc()[-1200:])
        rep.lines.append("```\n" + sealed_report.seal("\n".join(out)) + "```\n")
        rep.log("done, findings sealed")
    if stopped:
        sys.exit(1)


if __name__ == "__main__":
    main()
