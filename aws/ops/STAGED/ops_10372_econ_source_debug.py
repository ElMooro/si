"""ops 10372 - READ-ONLY.  Why ops 10369 found no candidates for many rows: raw heads of the system's directory
search, BIS policy-rate CSV, IMF production / central bank total-assets queries and OECD production for one country."""
import gzip
import json
import pathlib
import sys
import urllib.parse
import urllib.request

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
UA = "Mozilla/5.0 (JustHodl research; +https://justhodl.ai)"
PROXY = "https://justhodl-data-proxy.raafouis.workers.dev"
X = {"Accept": "application/vnd.sdmx.structurespecificdata+xml;version=2.1"}
TESTS = [
    ("search", PROXY + "/symsearch?" + urllib.parse.urlencode({"q": "Japan Industrial Production YoY", "limit": 12}), {}),
    ("search2", PROXY + "/symsearch?" + urllib.parse.urlencode({"q": "United States Leading Economic Index", "limit": 12}), {}),
    ("bis_m", "https://stats.bis.org/api/v1/data/WS_CBPOL/M.US/all?startPeriod=2025&detail=dataonly", {"Accept": "text/csv"}),
    ("bis_v2", "https://stats.bis.org/api/v2/data/dataflow/BIS/WS_CBPOL/1.0/M.US?startPeriod=2025&format=csv", {}),
    ("imf_pi", "https://api.imf.org/external/sdmx/2.1/data/IMF.STA,PI,2.0.0/JPN...?startPeriod=2025", X),
    ("imf_cbs_ta", "https://api.imf.org/external/sdmx/2.1/data/IMF.STA,MFS_CBS,24.0.0/USA.S121_A_TA_ASEC_CB1SR..M?startPeriod=2025", X),
    ("imf_cbs_any", "https://api.imf.org/external/sdmx/2.1/data/IMF.STA,MFS_CBS,24.0.0/JPN...M?startPeriod=2026", X),
    ("imf_ir", "https://api.imf.org/external/sdmx/2.1/data/IMF.STA,MFS_IR,9.0.0/JPN..M?startPeriod=2026", X),
    ("oecd_ip", "https://sdmx.oecd.org/public/rest/data/OECD.SDD.STES,DSD_STES@DF_INDSERV,4.3/JPN.M.PRVM...._Z._Z.N?startPeriod=2026&dimensionAtObservation=AllDimensions",
     {"Accept": "application/vnd.sdmx.data+csv; charset=utf-8"}),
    ("series_fred", PROXY + "/series?id=" + urllib.parse.quote("fred:JPNPROINDMISMEI", safe=""), {}),
]


def main():
    import re
    from ops_report import report
    with report("ops_10372_econ_source_debug") as r:
        for name, url, h in TESTS:
            try:
                req = urllib.request.Request(url, headers=dict({"User-Agent": UA}, **h))
                with urllib.request.urlopen(req, timeout=90) as resp:
                    raw = resp.read()
                    st = resp.status
                if raw[:2] == b"\x1f\x8b":
                    raw = gzip.decompress(raw)
                txt = raw.decode("utf-8", "replace")
                if "<Series" in txt:
                    keys = re.findall(r"<Series\b([^>]*)>", txt)
                    r.log("%s %s bytes=%d series=%d first=%s" % (name, st, len(raw), len(keys), [k[:300] for k in keys[:12]]))
                else:
                    r.log("%s %s bytes=%d head=%s" % (name, st, len(raw), txt[:1500].replace("\n", " | ")))
            except Exception as ex:  # noqa: BLE001
                body = ""
                try:
                    body = ex.read()[:300].decode("utf-8", "replace")
                except Exception:  # noqa: BLE001
                    pass
                r.log("%s FAIL %r %s" % (name, ex, body))
        r.ok("done")


if __name__ == "__main__":
    main()
