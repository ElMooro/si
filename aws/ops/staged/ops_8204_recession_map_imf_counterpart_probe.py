"""ops 8204 - read-only: which IMF IMTS key returns Morocco's monthly exports (counterpart code for the world total),
and how far back it goes, for the recession map's trade pillar. Nothing is written. Report only."""
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

NAME = "ops_8204_recession_map_imf_counterpart_probe"
H = {"User-Agent": "Mozilla/5.0 (compatible; JustHodl-ops/1.0)", "Accept": "application/vnd.sdmx.data+csv;version=1.0.0"}
B = "https://api.imf.org/external/sdmx/2.1/data/IMF.STA,IMTS/"


def get(u):
    t0 = time.time()
    try:
        resp = urllib.request.urlopen(urllib.request.Request(u, headers=H), timeout=90)
        return resp.status, resp.read(), int((time.time() - t0) * 1000)
    except urllib.error.HTTPError as e:
        return e.code, e.read()[:800], int((time.time() - t0) * 1000)
    except Exception as e:  # noqa: BLE001
        return None, str(e)[:200].encode(), int((time.time() - t0) * 1000)


def main():
    with report(NAME) as r:
        r.heading("Recession map: IMF trade world code for Morocco")
        tries = ["MAR.XG_FOB_USD.G001.M?startPeriod=2024-01", "MAR.XG_FOB_USD.W00.M?startPeriod=2024-01",
                 "MAR.XG_FOB_USD.W.M?startPeriod=2024-01", "MAR.XG_FOB_USD._T.M?startPeriod=2024-01",
                 "MAR.XG_FOB_USD.WLD.M?startPeriod=2024-01", "MAR.XG_FOB_USD..M?startPeriod=2026-01",
                 "MAR..G001.M?startPeriod=2026-01", "MAR.XG_FOB_USD.G001.?startPeriod=2024-01"]
        for k in tries:
            st, body, ms = get(B + k)
            txt = body.decode("utf-8", "replace").splitlines()
            data = [ln for ln in txt[1:] if ",MAR," in ln]
            cps = sorted({ln.split(",")[3] for ln in data if len(ln.split(",")) > 6})[:40]
            per = sorted({ln.split(",")[5] for ln in data if len(ln.split(",")) > 6})
            r.log("%s -> %s %d ms %d lines, %d MAR rows, counterparts %s, periods %s..%s" % (
                k, st, ms, len(txt), len(data), cps, per[0] if per else "-", per[-1] if per else "-"))
            if data:
                r.log("  sample: " + data[0][:300])
            time.sleep(1)
        st, body, ms = get(B + "MAR+EGY+VNM+PHL+MYS+THA+SGP+HKG+ARE+QAT+KWT+SAU+PER+COL+ARG+CRI+ROU+BGR.XG_FOB_USD+MG_CIF_USD.G001.M?startPeriod=1995-01")
        txt = body.decode("utf-8", "replace").splitlines()
        seen = {}
        for ln in txt[1:]:
            p = ln.split(",")
            if len(p) > 6 and p[1]:
                k = p[1] + "|" + p[2]
                a = seen.setdefault(k, [0, "9999", ""])
                a[0] += 1
                a[1] = min(a[1], p[5])
                a[2] = max(a[2], p[5])
        r.log("bulk G001 -> %s %d ms %d bytes %d series" % (st, ms, len(body), len(seen)))
        for k, v in sorted(seen.items()):
            r.log("  %s n=%d %s..%s" % (k, v[0], v[1], v[2]))


if __name__ == "__main__":
    main()
