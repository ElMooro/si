"""ops 8260 - read-only: inputs for the Liquidity page's new visuals (liquidity.html).

Khalid, 2026-12-16 05:03 UTC, with a photo of the Liquidity page: "This one too needs improvement and you need to implement
visuals for easy data processing and analysis". Reads what the page and a new history engine would use, raw:
FRED through the data proxy's warehouse /series route (Fed balance sheet, Treasury account, reverse repo, reserves, the
long monetary base, Fed lending, ECB and BoJ assets, the dollar, SOFR / IORB / IOER, M2), Yahoo daily for the S&P 500 and
Bitcoin, and the site documents the page already reads (liquidity flow, settlement fails, dealers' fails history, global
liquidity, liquidity agent). Writes aws/ops/reports/8260-liquidity-inputs.json.gz. Writes nothing public. Exits 1 only if
nothing could be read.
"""
import gzip
import json
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

NAME = "ops_8260_liquidity_visual_inputs"
PX = "https://justhodl-data-proxy.raafouis.workers.dev"
SITE = "https://justhodl.ai"
OUT = ROOT / "aws" / "ops" / "reports" / "8260-liquidity-inputs.json.gz"
UA = {"User-Agent": "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124 Safari/537.36"}

FRED = ["WALCL", "WTREGEN", "WDTGAL", "RRPONTSYD", "WLRRAL", "WRESBAL", "BOGMBASE", "TOTRESNS", "WLCFLL", "WSHOSHO",
        "ECBASSETSW", "JPNASSETS", "DTWEXBGS", "DTWEXM", "SOFR", "IORB", "IOER", "M2SL", "WCURCIR", "DEXUSEU", "DEXJPUS",
        "RPONTSYD", "WORAL", "H41RESPPALDKNWW"]
YF = ["^GSPC", "BTC-USD", "^IXIC"]
DOCS = ["/data/liquidity-flow.json", "/data/settlement-fails.json", "/data/fails-to-deliver/dealers.json",
        "/data/global-liquidity.json", "/data/global-liquidity-history.json", "/data/plumbing-gauges.json",
        "/data/central-banks.json", "/data/dollar-desk.json", "/data/cb-injection.json", "/data/liquidity-capacity.json",
        "/data/repo-market.json", "/data/liquidity-reversal.json", "/data/liquidity-pulse.json"]


def get(u, timeout=90):
    try:
        resp = urllib.request.urlopen(urllib.request.Request(u, headers=UA), timeout=timeout)
        return resp.status, resp.read()
    except urllib.error.HTTPError as e:
        return e.code, e.read()[:2000]
    except Exception as e:  # noqa: BLE001
        return 0, str(e).encode()


def shape(v, depth=0):
    if isinstance(v, dict):
        if depth > 3:
            return "{%d keys}" % len(v)
        return {k: shape(x, depth + 1) for k, x in list(v.items())[:60]}
    if isinstance(v, list):
        return ["list[%d]" % len(v)] + [shape(x, depth + 1) for x in v[:2]]
    if isinstance(v, str):
        return v[:120]
    return v


def main():
    data = {}
    with report(NAME) as r:
        r.heading("Liquidity page visual inputs")
        ok = asked = 0
        for s in FRED:
            asked += 1
            u = PX + "/series?id=" + urllib.request.quote("FRED:" + s)
            st, body = get(u)
            txt = body.decode("utf-8", "replace")
            data["series:" + s] = {"status": st, "body": txt}
            try:
                b = json.loads(txt)
                r.log("%s: HTTP %s n=%s %s..%s freq=%s unit=%s" % (s, st, b.get("n"), b.get("first"), b.get("last"), b.get("freq"), b.get("unit")))
                if st == 200 and b.get("n"):
                    ok += 1
            except Exception:  # noqa: BLE001
                r.log("%s: HTTP %s %d bytes (not JSON)" % (s, st, len(body)))
            time.sleep(0.3)
        for s in YF:
            asked += 1
            q = "&nowarehouse=1" if s.startswith("^") else ""
            u = PX + "/yf-ohlc?symbol=%s&range=max&interval=1d%s" % (urllib.request.quote(s), q)
            st, body = get(u)
            txt = body.decode("utf-8", "replace")
            try:
                b = json.loads(txt)
                bars = [[x["time"], x["close"]] for x in b.get("bars") or [] if x.get("close") is not None]
                data["yf:" + s] = {"status": st, "bars": bars}
                r.log("%s: HTTP %s %d bars" % (s, st, len(bars)))
                if bars:
                    ok += 1
            except Exception:  # noqa: BLE001
                data["yf:" + s] = {"status": st, "body": txt[:500]}
                r.log("%s: HTTP %s not JSON" % (s, st))
            time.sleep(0.3)
        for d in DOCS + ["PX/liquidity-data.json"]:
            asked += 1
            u = (PX + d[2:]) if d.startswith("PX") else SITE + d + ("?exact=1&nogen=1" if "?" not in d else "")
            st, body = get(u)
            rec = {"status": st, "bytes": len(body)}
            try:
                b = json.loads(body)
                rec["shape"] = shape(b)
                if len(body) < 2_500_000:
                    rec["doc"] = b
                ok += 1
            except Exception:  # noqa: BLE001
                rec["head"] = body[:300].decode("utf-8", "replace")
            data["doc:" + d] = rec
            r.log("%s: HTTP %s %d bytes" % (d, st, len(body)))
        OUT.write_bytes(gzip.compress(json.dumps(data, separators=(",", ":")).encode()))
        r.kv(read=ok, asked=asked, bytes=OUT.stat().st_size)
        if not ok:
            r.fail("nothing could be read")
            sys.exit(1)
        r.ok("%d of %d inputs read" % (ok, asked))
    sys.exit(0)


if __name__ == "__main__":
    main()
