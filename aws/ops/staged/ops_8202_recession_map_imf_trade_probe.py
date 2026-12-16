"""ops 8202 - read-only: what IMF monthly trade (IMTS) actually returns, in which format, for Morocco and
other economies the recession map adds, plus the UN Comtrade public preview as a second free source.
Nothing is written to S3. Report only."""
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

NAME = "ops_8202_recession_map_imf_trade_probe"
UA = {"User-Agent": "Mozilla/5.0 (compatible; JustHodl-ops/1.0)"}


def get(u, accept=None, timeout=60):
    h = dict(UA)
    if accept:
        h["Accept"] = accept
    t0 = time.time()
    try:
        resp = urllib.request.urlopen(urllib.request.Request(u, headers=h), timeout=timeout)
        return resp.status, resp.headers.get("Content-Type"), resp.read(), int((time.time() - t0) * 1000)
    except urllib.error.HTTPError as e:
        return e.code, e.headers.get("Content-Type"), e.read()[:3000], int((time.time() - t0) * 1000)
    except Exception as e:  # noqa: BLE001
        return None, None, ("%s: %s" % (type(e).__name__, str(e)[:200])).encode(), int((time.time() - t0) * 1000)


def show(r, label, st, ct, body, ms, n=1200):
    r.log("%s -> %s %s %d ms %d bytes" % (label, st, ct, ms, len(body)))
    txt = body.decode("utf-8", "replace")
    r.log("  head: " + txt[:n].replace("\n", " | "))
    if len(txt) > n:
        r.log("  tail: " + txt[-500:].replace("\n", " | "))


def main():
    with report(NAME) as r:
        r.heading("Recession map: IMF monthly trade format check")
        b21 = "https://api.imf.org/external/sdmx/2.1/data/IMF.STA,IMTS/MAR.XG_FOB_USD.W00.M?startPeriod=2024-01"
        for acc in (None, "application/vnd.sdmx.data+csv;version=1.0.0", "text/csv"):
            show(r, "IMTS 2.1 accept=%s" % acc, *get(b21, acc))
        show(r, "IMTS 2.1 format=csv", *get(b21 + "&format=csv"))
        b30 = ("https://api.imf.org/external/sdmx/3.0/data/dataflow/IMF.STA/IMTS/+/MAR.XG_FOB_USD.W00.M"
               "?c%5BTIME_PERIOD%5D=ge:2024-01")
        show(r, "IMTS 3.0 csv", *get(b30, "application/vnd.sdmx.data+csv;version=2.0.0"))
        show(r, "IMTS 3.0 json", *get(b30, "application/vnd.sdmx.data+json;version=2.0.0"))
        show(r, "IMTS structure", *get("https://api.imf.org/external/sdmx/2.1/dataflow/IMF.STA/IMTS"), n=1500)
        show(r, "IMTS 2.1 MAR all", *get("https://api.imf.org/external/sdmx/2.1/data/IMF.STA,IMTS/MAR....?startPeriod=2025-01",
                                          "application/vnd.sdmx.data+csv;version=1.0.0"), n=2500)
        # BCRP multi-series answer: column order and last periods
        st, ct, body, ms = get("https://estadisticas.bcrp.gob.pe/estadisticas/series/api/"
                               "PD37981AM-PN01770AM-PN38714BM-PN38718BM/json/1995-1/2030-12/ing")
        txt = body.decode("utf-8", "replace")
        r.log("BCRP multi -> %s %s %d ms %d bytes" % (st, ct, ms, len(body)))
        r.log("  head: " + txt[:900].replace("\n", " "))
        r.log("  tail: " + txt[-700:].replace("\n", " "))
        # UN Comtrade public preview (no key), Morocco = 504, total trade, monthly
        show(r, "Comtrade preview MAR X 2025", *get(
            "https://comtradeapi.un.org/public/v1/preview/C/M/HS?reporterCode=504&period=202501,202502,202503"
            "&partnerCode=0&cmdCode=TOTAL&flowCode=X"), n=1500)


if __name__ == "__main__":
    main()
