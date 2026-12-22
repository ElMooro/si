"""ops 15701 - READ-ONLY.  Which official publishers behind TradingView's economic data answer a plain, keyless request
from our side (national statistics offices, central banks, exchanges).  One request per address, no retries, no key."""
import json
import pathlib
import sys
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
UA = {"User-Agent": "Mozilla/5.0 (compatible; personal research; statistics reader)", "Accept": "*/*", "Accept-Language": "en"}


def one(kv):
    k, u = kv
    t = time.time()
    h = dict(UA)
    if k == "my-bnm":
        h["Accept"] = "application/vnd.BNM.API.v1+json"
    try:
        with urllib.request.urlopen(urllib.request.Request(u.replace(" ", "%20"), headers=h), timeout=35) as r:
            b = r.read(3_000_000)
            return k, {"s": r.status, "ct": (r.headers.get("Content-Type") or "")[:50], "n": len(b), "t": round(time.time() - t, 1), "h": b[:700].decode("utf-8", "replace")}
    except Exception as ex:  # noqa: BLE001
        body = ""
        try:
            body = ex.read(300).decode("utf-8", "replace")
        except Exception:  # noqa: BLE001
            pass
        return k, {"s": getattr(ex, "code", None) or type(ex).__name__, "e": (str(ex) + " " + body)[:300], "t": round(time.time() - t, 1)}


def main():
    import importlib.util as iu
    from ops_report import report
    spec = iu.spec_from_file_location("embedmod", ROOT / "aws/ops/STAGED/ops_6846_sp500_chart_route_audit.py")
    A = iu.module_from_spec(spec)
    spec.loader.exec_module(A)
    urls = json.loads((ROOT / "aws/ops/STAGED/ops_15701_free_publishers.json").read_text())
    with report("ops_15701_free_publishers_probe") as r:
        with ThreadPoolExecutor(24) as ex:
            out = dict(ex.map(one, urls.items()))
        ok = [k for k, v in out.items() if v["s"] == 200]
        r.kv(asked=len(out), answered=len(ok))
        for k, v in out.items():
            r.log("%-14s %s %s %s" % (k, v["s"], v.get("n", ""), v.get("ct") or v.get("e", "")[:110]))
        A.embed(r, "pub", out)
        r.ok("%d of %d answer" % (len(ok), len(out)))


if __name__ == "__main__":
    main()
