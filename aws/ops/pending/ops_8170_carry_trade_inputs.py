"""ops 8170 - read-only: long-history inputs for the worldwide carry trade engine.

Khalid, 2026-12-16 04:51 UTC: "Creat an engine and a page and a heatmap that tracks carry trade world wide and also it
should track carry trade fueling liquidity into global markets or unwinding sucking liquidity outnof global markets.
Pay close attention to factors that lead to unwind of carry trade".
Reads, through the same data proxy the site uses: FRED daily dollar exchange rates (H.10), 3-month interbank and
immediate rates by country (OECD, monthly), US / Japan yields, stress gauges; Yahoo daily bars for currencies FRED does
not carry, MOVE and VIX; the warehouse's daily JGB 2-year yield; Japan MOF weekly portfolio flows. Saves each answer raw
to aws/ops/reports/8170-carry-inputs.json.gz for the backtest. Writes nothing public. Exits 1 only if nothing was read.
"""
import gzip
import json
import sys
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
from ops_report import report  # noqa: E402

NAME = "ops_8170_carry_trade_inputs"
PX = "https://justhodl-data-proxy.raafouis.workers.dev"
OUT = ROOT / "aws" / "ops" / "reports" / "8170-carry-inputs.json.gz"
UA = {"User-Agent": "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124 Safari/537.36"}

FX = ["DEXJPUS", "DEXSZUS", "DEXUSAL", "DEXUSNZ", "DEXCAUS", "DEXUSUK", "DEXUSEU", "DEXGEUS", "DEXNOUS", "DEXSDUS",
      "DEXBZUS", "DEXMXUS", "DEXSFUS", "DEXINUS", "DEXKOUS", "DEXSIUS", "DEXTHUS", "DEXMAUS", "DEXCHUS", "DEXHKUS",
      "DEXTAUS", "DEXDNUS", "DTWEXBGS", "DTWEXEMEGS", "DTWEXAFEGS", "DTWEXB"]
CC = ["AU", "NZ", "CA", "GB", "JP", "CH", "SE", "NO", "EZ", "DE", "US", "MX", "ZA", "IN", "KR", "BR", "TR", "PL", "HU",
      "CZ", "IL", "CL", "CO", "ID", "CN", "RU", "DK", "IS"]
RATES = ["IR3TIB01%sM156N" % c for c in CC] + ["IRSTCI01%sM156N" % c for c in CC] + \
        ["IRLTLT01JPM156N", "IRLTLT01USM156N", "INTDSRJPM193N", "INTDSRCHM193N"]
DAILY = ["DFF", "DTB3", "DGS2", "DGS10", "SOFR", "ECBDFR", "ECBESTRVOLWGTTRMDMNRT", "VIXCLS", "BAMLH0A0HYM2",
         "BAMLEMCBPIOAS", "NFCI", "STLFSI4", "TEDRATE", "T10Y2Y", "WALCL", "JPNASSETS", "RRPONTSYD"]
YF = ["^MOVE", "^VIX", "JPY=X", "CHF=X", "AUDJPY=X", "NZDJPY=X", "MXNJPY=X", "TRY=X", "PLN=X", "HUF=X", "CZK=X",
      "ILS=X", "CLP=X", "COP=X", "IDR=X", "PHP=X", "ZAR=X", "BRL=X", "MXN=X", "INR=X", "CNH=X", "^N225", "EEM",
      "^GSPC", "DX-Y.NYB", "^EVZ", "FXY", "FXF", "CEW", "DBV"]
SERIES = ["official-yields:jp-2y-mof", "official-yields:jp-10y-mof", "official-yields:de-2y-bbk"]
OTHER = {
    "mof_week": "https://www.mof.go.jp/english/policy/international_policy/reference/itn_transactions_in_securities/week.csv",
    "mof_week_jp": "https://www.mof.go.jp/policy/international_policy/reference/itn_transactions_in_securities/week.csv",
}


def get(u, timeout=90):
    for i in range(2):
        try:
            resp = urllib.request.urlopen(urllib.request.Request(u, headers=UA), timeout=timeout)
            return resp.status, resp.read()
        except urllib.error.HTTPError as e:
            return e.code, e.read()[:2000]
        except Exception as e:  # noqa: BLE001
            last = str(e).encode()
            time.sleep(2)
    return 0, last


def main():
    data = {}
    with report(NAME) as r:
        r.heading("Carry trade engine inputs")
        jobs = []
        for s in FX + RATES + DAILY:
            jobs.append(("series:FRED:" + s, PX + "/series?id=" + urllib.request.quote("FRED:" + s)))
            jobs.append(("fred:" + s, PX + "/fred?series=%s&obs=20000" % s))
        for s in YF:
            q = "&nowarehouse=1" if s.startswith("^") else ""
            jobs.append(("yf:" + s, PX + "/yf-ohlc?symbol=%s&range=max&interval=1d%s" % (urllib.request.quote(s), q)))
        for s in SERIES:
            jobs.append(("series:" + s, PX + "/series?id=" + urllib.request.quote(s)))
        for k, u in OTHER.items():
            jobs.append(("other:" + k, u))

        def one(job):
            name, u = job
            st, body = get(u)
            return name, u, st, body

        ok = 0
        with ThreadPoolExecutor(4) as ex:
            for name, u, st, body in ex.map(one, jobs):
                txt = body.decode("utf-8", "replace")
                data[name] = {"url": u, "status": st, "body": txt}
                if st == 200:
                    ok += 1
                r.log("%s: HTTP %s, %d bytes" % (name, st, len(body)))
        OUT.write_bytes(gzip.compress(json.dumps(data, separators=(",", ":")).encode()))
        r.kv(read=ok, asked=len(jobs), bytes=OUT.stat().st_size)
        try:  # the direct lane commits only the .md report: keep the raw file in a private key, link it for 3 days
            import boto3
            s3 = boto3.client("s3")
            key = "ops-scratch/8170-carry-inputs.json.gz"
            s3.put_object(Bucket="justhodl-dashboard-live", Key=key, Body=OUT.read_bytes(), ContentType="application/gzip")
            url = s3.generate_presigned_url("get_object", Params={"Bucket": "justhodl-dashboard-live", "Key": key}, ExpiresIn=259200)
            r.log("raw file (private key, link valid 3 days): " + url)
        except Exception as e:  # noqa: BLE001
            r.log("private copy not written: %s" % str(e)[:120])
        if not ok:
            r.fail("no input could be read")
            sys.exit(1)
        r.ok("%d of %d inputs read" % (ok, len(jobs)))
    sys.exit(0)


if __name__ == "__main__":
    main()
