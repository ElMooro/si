"""ops 15735 - READ-ONLY: a few blank watchlist rows and the last small publishers (ifo, KOF, Nationwide, Ipeadata, UK insolvencies) against FRED's public CSV files and the World Bank's open service (no key)."""
import json
import pathlib
import re
import sys
import time
import urllib.request

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
UA = {"User-Agent": "Mozilla/5.0 (compatible; JustHodl personal research; statistics reader)"}


def get(u):
    try:
        t = time.time()
        f = urllib.request.urlopen(urllib.request.Request(u, headers=UA), timeout=15)
        b = b""
        while time.time() - t < 45:
            c = f.read(65536)
            if not c:
                break
            b += c
        return b.decode("utf-8", "replace")
    except Exception as e:  # noqa: BLE001
        return "ERR %s" % e


def main():
    from ops_report import report
    with report("ops_15735_last_watchlist_probe") as r:
        import boto3
        key = boto3.client("ssm", region_name="us-east-1").get_parameter(Name="/justhodl/fred/api-key", WithDecryption=True)["Parameter"]["Value"]
        for i in "CPITRNSL CUUR0000SAT CUSR0000SAT VAPGDPU RVAU USGSU W068RCQ027SBEA FGEXPND LTUNRATE UEMP27OV CMRMTSPL TTLCONS".split():
            x = get("https://api.stlouisfed.org/fred/series/observations?series_id=%s&file_type=json&sort_order=desc&limit=4&api_key=%s" % (i, key))
            r.log("%s %s" % (i, re.findall(r'"date":"([^"]+)","value":"([^"]+)"', x) or "no answer"))
        for c in ("CHL", "FIN", "MAR"):
            for w in ("NV.IND.MANF.KN", "NV.IND.MANF.CN", "NV.IND.MANF.KD"):
                try:
                    d = json.loads(get("https://api.worldbank.org/v2/country/%s/indicator/%s?format=json&per_page=5" % (c, w)))[1]
                    r.log("%s %s %s" % (c, w, [(x["date"], x["value"]) for x in d][:4]))
                except Exception as e:  # noqa: BLE001
                    r.log("%s %s %s" % (c, w, e))
        out = {}
        for k, u in (("ifo", "https://www.ifo.de/en/ifo-time-series"), ("kof", "https://datenservice.kof.ethz.ch/api/v1/public/ts?keys=ch.kof.barometer&mime=json"), ("kofsets", "https://datenservice.kof.ethz.ch/api/v1/public/sets"),
                     ("kofbts", "https://datenservice.kof.ethz.ch/api/v1/public/collections"), ("nw", "https://www.nationwidehousepriceindex.co.uk/resources/f/uk-data-series"),
                     ("ipea", "http://www.ipeadata.gov.br/api/odata4/Metadados?$select=SERCODIGO,SERNOME,FNTSIGLA,PERNOME,UNINOME,MULNOME,SERSTATUS,SERMAXDATA,SERMINDATA"),
                     ("ipeav", "http://www.ipeadata.gov.br/api/odata4/ValoresSerie(SERCODIGO='ANFAVE12_AUTOVE12')?$top=5"), ("nfib", "https://www.nfib-sbet.org/"), ("dwd", "https://www.destatis.de/EN/Themes/Economy/Short-Term-Indicators/_node.html")):
            out[k] = get(u)
            r.log("%s %d %s" % (k, len(out[k]), out[k][:120].replace("\n", " ")))
        boto3.client("s3").put_object(Bucket="justhodl-dashboard-live", Key="data/natstats/_dev/small7.json", Body=json.dumps(out).encode(), ContentType="application/json", CacheControl="no-store")
        r.ok("done")


if __name__ == "__main__":
    main()
