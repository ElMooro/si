"""ops 19304 - read-only: what the tools professionals use to call the S&P 500's direction can be built from (Khalid, 2026-12-31:
"Keep adding popula tools and metrics that  hedge funds and institutions use to predict direction of future sp500 moves").

Reads documents other engines already publish, FRED (with its archive of first prints where a figure is revised), Yahoo closes the
chart already uses and a few free public files (Federal Reserve Board, San Francisco Fed, Philadelphia Fed). Says for each how far
back it goes and how new it is (dates and counts only, in the clear) and hands the readings to the session sealed, for the test
against the S&P 500. Writes nothing, starts nothing, asks FMP nothing."""
import base64
import gzip
import io
import json
import re
import sys
import time
import urllib.parse
import urllib.request
import zipfile
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/shared", "aws/ops/checks"):
    sys.path.insert(0, str(ROOT / p))
from ops_report import report  # noqa: E402
import jh_pass  # noqa: E402,F401
from sealed_report import seal  # noqa: E402

CERT = """-----BEGIN CERTIFICATE-----
MIIEGzCCAoOgAwIBAgIUByJa8VW4Mc9FqcTpUUGttxWKLwcwDQYJKoZIhvcNAQEL
BQAwHTEbMBkGA1UEAwwSb3BzLXNlYWxlZC1zcHgtYm94MB4XDTI2MTIzMDE1Mjcw
M1oXDTI3MDIwODE1MjcwM1owHTEbMBkGA1UEAwwSb3BzLXNlYWxlZC1zcHgtYm94
MIIBojANBgkqhkiG9w0BAQEFAAOCAY8AMIIBigKCAYEA1XOY4MOXTyXgAu7mD1IT
ZfZa18P2bwMc4fURDId0mieBTAUwDn4b+SeLAKRb6vJqWfEKW85YrUZcvkj3iktL
tbikehzsJ3t2ddHmkS56KeXDaP8dJk1fgFZ/kU6LSvn+sr6orkjGQYLXy0UWmzTc
90SlCyVyCLUAajHJY/G5qPIiVv8ENoxHQqEjdxmFgd4/aahDzlGgrrDJ+d7/FxXJ
4k60H5Vi4IbND9DpMLDfYPnF1wocJ4RBzOpT7fR3yPg6MN/4EGrdFa9OM1Kw66qv
Ymn1sBTrMuqR6I03fIAhWKzIFD5f9etb769i4KfzRsDvHqCxYVjUoqgCzaDTUCsu
k6wyNedH0EDbpc6JaM8M+4yxlOsHSIHmaD5IqVpaSRwfyDwDZIT629q9hyl2Ezc3
SBtHaHuqdPoXs2lPzYBWUu11Xk5nKpacILukQuAJn0TrlAjFZu12hI/3OhN54pU6
YJfI6Qfj50bNBozzgdWSuTeVi0EwkF2Rg07mvg5zAzqrAgMBAAGjUzBRMB0GA1Ud
DgQWBBQ1ceKtYuEKawCy6fLzodxbdfFqjzAfBgNVHSMEGDAWgBQ1ceKtYuEKawCy
6fLzodxbdfFqjzAPBgNVHRMBAf8EBTADAQH/MA0GCSqGSIb3DQEBCwUAA4IBgQBT
qzYUsHpGtz//yMJ2qWJXoR9zjMSxPjInRYN33U4JBl1l9Piz7qfkHypREmn+WD5F
jLq8eU5DS3msuQfTBHtpYQ+/cRWAFG4A5eFMZNhvy+5cwkfn9+DRyVtxn79wbVzY
RQTLU+MCzHnPjs1ZxK5GxM8eCor5U4bNKvlq7n4cPp+20rWdGKW7zAEc3CL89c+y
8qlly/tlG62bmbVUpgOgoOb1y2KKMbj94+M9fa4WgfbCzLNuxKUyUziOSd+1F7xK
KWUxyyfGiUaBxU399vvXsXdsNwEyngKBzehx4lSzUQFZuLfrleCko2iUdu9EJ/P6
7Cc3Z2E1aFw7LBXFrdfLphQqoCC34QN4ezwkImNtvxSSn01NflkaQb5PFCG0kWW7
uOlATLxjdqfdXS6jRwf1p1VsjzVDgiRt2iQhp9jEfNmN30QUUl+91YHSkJ2aMPJV
iXhSs+CRVDPtNujZRNAL8nyJ1zoACG8VsScTdEZugvXYz+zkd6UBwGmmROe/ifY=
-----END CERTIFICATE-----
"""
PX = "https://justhodl-data-proxy.raafouis.workers.dev"
UA = {"User-Agent": "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124 Safari/537.36"}
B = "justhodl-dashboard-live"
DOCS = """data/aaii-sentiment.json data/sentiment-surveys.json data/naaim.json data/systematic-flows.json data/systematic-flows/history.json
data/dix.json data/dix-history.json data/history/finra-margin.json data/warm/finra-margin/history.json data/insider-aggregate-history.json
data/insider-history.json data/who-buys/history.json data/smart-money-reads/history.json data/crowding-board/history.json
data/surprise-index.json data/surprise-index/history.json data/central-banks.json data/central-banks/history.json data/global-liquidity-history.json
data/decision-desk/history.json data/regime-verdict/history.json data/risk-on-off.json data/risk-on-off/history.json
data/vix-curve-history.json data/vol-desk.json data/vol-desk/history.json data/dealer-gamma.json data/dealer-gamma/history.json
data/combined-score/history.json data/flow-dates/history.json data/put-call-extreme.json data/occ-volume.json data/occ-volume/series.json.gz
data/short-interest.json data/world-indices/history.json data/epu.json data/geopolitical-risk.json geo/geopolitical-risk-history.json
data/margin-lending.json data/season/n/sp.json data/market-cycle/a/SPX.json data/quant-tools/history.json data/quant-tools/market.json
data/retail-flow/history.json data/ici-flows.json data/money-fund-flows/history.json data/oecd-cli.json data/term-premium.json
data/rebalance-radar.json data/opex-calendar.json data/tool-verdicts.json data/regime-board/history.json""".split()
PREFIX = ["cot/history/", "data/central-banks/_bis/", "data/occ-volume", "data/put-call", "data/short-interest", "data/cboe"]
FRED = """DGS3MO DGS1 DGS2 DGS3 DGS5 DGS10 DGS30 DFII10 T10YIE DFF DTB3 BAA10Y AAA10Y BAA AAA VIXCLS VXVCLS VXDCLS THREEFYTP10 USEPUINDXD DCOILWTICO DTWEXBGS
DTWEXM DRTSCILM DRTSCIS DRTSCLCC WALCL WTREGEN RRPONTSYD ICSA WEI NFCI UMCSENT NCBEILQ027S FBCELLQ027S BCNSDODNS CMDEBT FGSDODNS SLGSDODNS DODFFSWCMI
TNWMVBSNNCB BOGZ1FL153064486Q BOGZ1FL893064105Q BOGZ1LM893064105Q BOGZ1FL193064005Q NCBCEBQ027S BOGZ1FA103164103Q BOGZ1FL664090005Q BOGZ1FL665080003Q MMMFFAQ027S WRMFNS WRMFSL
RECPROUSM156N GACDFSA066MSFRBPHI NOCDFSA066MSFRBPHI NOCDISA066MSFRBNY SAHMREALTIME CP GDP USREC BAMLH0A0HYM2 TOTLL BOGMBASE TEDRATE CPIAUCSL""".split()
VINT = """CFNAI CFNAIMA3 CFNAIDIFF UNRATE PAYEMS INDPRO PERMIT HOUST M2SL CPIAUCSL CPILFESL RSAFS NEWORDER AWHMAN UMCSENT GACDFSA066MSFRBPHI NOCDFSA066MSFRBPHI ICSA""".split()
YAHOO = """^GSPC ^SP500TR ^SOX ^DJT ^DJI ^RUT ^NDX ^MOVE ^VVIX ^SKEW ^VIX ^VIX3M ^VIX9D ^COR1M ^COR3M ^XAU HG=F GC=F PL=F SI=F CL=F AUDJPY=X DX-Y.NYB
XLY XLP XLU XLF XLK XLI SPY TLT IEF HYG LQD RSP IWM EEM SPHB SPLV ^FTSE ^GDAXI ^N225 ^HSI ^NYA ^W5000 ^CPC ^CPCE ^PCALL""".split()
FREE = {"ebp": "https://www.federalreserve.gov/econres/notes/feds-notes/ebp_csv.csv",
        "gsw": "https://www.federalreserve.gov/data/yield-curve-tables/feds200628.csv",
        "news": "https://www.frbsf.org/wp-content/uploads/news_sentiment_data.xlsx",
        "ads": "https://www.philadelphiafed.org/-/media/FRBP/Assets/Surveys-And-Data/ads/ADS_Index_Most_Current_Vintage.xlsx",
        "adsv": "https://www.philadelphiafed.org/-/media/FRBP/Assets/Surveys-And-Data/ads/ADS_All_Vintages-zip.zip",
        "aaii": "https://www.aaii.com/files/surveys/sentiment.xls"}
FREE.pop("aaii")            # its own engine already reads it under its own rules


def get(u, timeout=90):
    for i in range(3):
        try:
            with urllib.request.urlopen(urllib.request.Request(u, headers=UA), timeout=timeout) as h:
                return h.status, h.read()
        except Exception as e:  # noqa: BLE001
            c, b = getattr(e, "code", 0), type(e).__name__.encode()
            if c in (400, 401, 403, 404):
                break
            time.sleep(3 * (i + 1))
    return c, b


def shape(x, depth=0):
    if isinstance(x, dict):
        return {k: shape(v, depth + 1) if depth < 3 else type(v).__name__ for k, v in list(x.items())[:60]}
    if isinstance(x, list):
        return ["list %d" % len(x), shape(x[0], depth + 1) if x else None, x[-1] if x and not isinstance(x[-1], (dict, list)) else shape(x[-1], depth + 1) if x else None]
    return x if isinstance(x, (int, float)) or isinstance(x, str) and len(x) < 60 else type(x).__name__


def xlsx(b, keep=6):
    """an Excel sheet's rows without a library: [[cell, ...]] of the first (largest) sheet."""
    z = zipfile.ZipFile(io.BytesIO(b))
    ss = []
    if "xl/sharedStrings.xml" in z.namelist():
        ss = ["".join(re.findall(r"<t[^>]*>([^<]*)</t>", x)) for x in re.findall(r"<si>(.*?)</si>", z.read("xl/sharedStrings.xml").decode(), re.S)]
    n = max((x for x in z.namelist() if re.match(r"xl/worksheets/sheet\d+\.xml", x)), key=lambda x: z.getinfo(x).file_size)
    out = []
    for row in re.findall(r"<row[^>]*>(.*?)</row>", z.read(n).decode(), re.S):
        r = {}
        for ref, at, v in re.findall(r'<c r="([A-Z]+)\d+"([^>]*)>(?:<f>.*?</f>)?<v>([^<]*)</v>', row, re.S):
            r[ref] = ss[int(v)] if 't="s"' in at else v
        out.append([r.get(c) for c in "ABCDEF"[:keep]])
    return out


def main():
    import boto3
    s3 = boto3.client("s3", region_name="us-east-1")
    from managed_secret import managed_secret
    key = managed_secret(("FRED_API_KEY", "FRED_KEY"), ("/justhodl/fred/api-key",)) or ""
    out = {"docs": {}, "shapes": {}, "fred": {}, "vint": {}, "yahoo": {}, "free": {}, "keys": {}}

    def fred(s, **more):
        q = dict({"series_id": s, "api_key": key, "file_type": "json", "observation_start": "1950-01-01"}, **more)
        rows, off = [], 0
        while True:
            st, b = get("https://api.stlouisfed.org/fred/series/observations?" + urllib.parse.urlencode(dict(q, offset=off)))
            if st != 200:
                return "HTTP %s" % st
            d = json.loads(b)
            rows += d.get("observations") or []
            off += int(d.get("limit") or 100000)
            if off >= int(d.get("count") or 0):
                return rows
    with report("ops_19304_direction_inputs") as r:
        for p in PREFIX:
            try:
                L = s3.list_objects_v2(Bucket=B, Prefix=p, MaxKeys=400).get("Contents") or []
                out["keys"][p] = [(o["Key"], o["Size"], str(o["LastModified"])[:16]) for o in L]
                r.log("prefix %s: %d files" % (p, len(L)))
            except Exception as e:  # noqa: BLE001
                r.log("prefix %s: %s" % (p, type(e).__name__))
        es = [k for k, _, _ in out["keys"].get("cot/history/", []) if re.search(r"(13874|ES|SP500|S.P|SPX|VIX|1170E1)", k)]
        r.log("cot files kept: %s" % ", ".join(es[:12]))
        for k in DOCS + es[:12]:
            try:
                o = s3.get_object(Bucket=B, Key=k)
                b = o["Body"].read()
                b = gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b
                d = json.loads(b)
                out["shapes"][k] = shape(d)
                keep = len(b) < 2_500_000
                if keep:
                    out["docs"][k] = d
                r.log("doc %s: %d KB, written %s%s" % (k, len(b) // 1024, o["LastModified"].strftime("%Y-%m-%d %H:%M"), "" if keep else " (shape only)"))
            except Exception as e:  # noqa: BLE001
                r.log("doc %s: %s" % (k, type(e).__name__))
        with ThreadPoolExecutor(3) as ex:
            for s, o in zip(FRED, ex.map(fred, FRED)):
                if isinstance(o, str):
                    r.log("fred %s: %s" % (s, o))
                    continue
                v = [(x["date"], float(x["value"])) for x in o if x["value"] != "."]
                out["fred"][s] = v
                r.log("fred %s: %d, %s to %s" % (s, len(v), v[0][0] if v else "-", v[-1][0] if v else "-"))
            for s, o in zip(VINT, ex.map(lambda s: fred(s, realtime_start="1990-01-01", realtime_end="9999-12-31", observation_start="1988-01-01"), VINT)):
                if isinstance(o, str):
                    r.log("vintages %s: %s" % (s, o))
                    continue
                v = [(x["date"], x["realtime_start"], x["realtime_end"], float(x["value"])) for x in o if x["value"] != "."]
                out["vint"][s] = v
                r.log("vintages %s: %d, first known %s" % (s, len(v), min(x[1] for x in v) if v else "-"))
        for s in YAHOO:
            st, b = get(PX + "/yf-ohlc?symbol=" + urllib.parse.quote(s) + "&range=max&interval=1d")
            try:
                d = json.loads(b)
                rows = d.get("bars") or d.get("rows") or d.get("ohlc") or d.get("data") or []
                v = [(x.get("time") or x.get("t") or x.get("date"), x.get("close") if x.get("close") is not None else x.get("c")) for x in rows]
                day = lambda t: t[:10] if isinstance(t, str) else int((t / 1000 if t > 1e11 else t) // 86400)  # noqa: E731
                v = [(day(t), float("%.5g" % c) if s != "^GSPC" else round(c, 2)) for t, c in v if t is not None and c]
                out["yahoo"][s] = v
                r.log("yahoo %s: HTTP %s, %d, %s to %s" % (s, st, len(v), v[0][0] if v else "-", v[-1][0] if v else "-"))
            except Exception as e:  # noqa: BLE001
                r.log("yahoo %s: HTTP %s %s" % (s, st, type(e).__name__))
        for n, u in FREE.items():
            st, b = get(u, 180)
            try:
                if st != 200:
                    raise ValueError("HTTP %s" % st)
                if n == "gsw":
                    t = b.decode("latin-1").splitlines()
                    i = next(i for i, x in enumerate(t) if x.startswith("Date"))
                    c = t[i].split(",")
                    w = [c.index(x) for x in ("Date", "BETA0", "BETA1", "BETA2", "BETA3", "TAU1", "TAU2")]
                    v = [[x.split(",")[j] for j in w] for x in t[i + 1:] if x[:4] >= "1985"]
                    v = [[x[0]] + [float("%.6g" % float(y)) if y not in ("", "NA") else None for y in x[1:]] for x in v]
                elif n == "adsv":
                    z = zipfile.ZipFile(io.BytesIO(b))
                    v = {"names": [(q.filename, q.file_size) for q in z.infolist()][:400]}
                    r.log("ads vintages inside: %s" % str(v["names"][:4]))
                elif u.endswith("xlsx"):
                    v = xlsx(b)
                else:
                    v = b.decode("utf-8", "replace")
                out["free"][n] = v
                r.log("free %s: %d KB, %d rows, first %s, last %s" % (n, len(b) // 1024, len(v), str(v[:2])[:160], str(v[-1:])[:120] if isinstance(v, (list, str)) else ""))
            except Exception as e:  # noqa: BLE001
                r.log("free %s: %s %s" % (n, type(e).__name__, e))
        z = base64.b64encode(gzip.compress(json.dumps(out, separators=(",", ":"), default=str).encode(), 9)).decode()
        r.log("sealed %d KB" % (len(z) // 1024))
        r.lines.append("<!-- SEALED")
        r.lines.append(seal(z, CERT))
        r.lines.append("SEALED-END -->")


if __name__ == "__main__":
    main()
