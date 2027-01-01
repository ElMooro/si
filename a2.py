# read-only: daily histories of (1) the 50 metrics, (2) new candidates, (3) every row of his risk lists
import json, gzip, os, sys, time, csv, io, urllib.request, urllib.parse
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
sys.path[:0] = ["si/aws/lambdas/justhodl-risk-on-off/source", "si/aws/shared"]
import lambda_function as E, ro_metrics as M
T0 = time.time(); O = "out/d/"; os.makedirs(O, exist_ok=True)
E.put_json = lambda *a, **k: 0
s3 = E.client(); S = E.Sources(s3, datetime.now(timezone.utc)); get = S.load()
json.dump(S.rows, gzip.open(O + "src.json.gz", "wt")); print("src", len(S.rows), {k: (v[0][0] if v else None) for k, v in S.rows.items()}, S.notes, round(time.time() - T0), flush=True)
Y = "^NDX ^IXIC ^NYA ^DJI ^SP500-10 ^SP500-15 ^SP500-20 ^SP500-25 ^SP500-30 ^SP500-35 ^SP500-40 ^SP500-45 ^SP500-50 ^SP500-55 ^SP500-60 ^XBD ^XAU ^XOI ^HGX ^SKEW ^VXN ^OEX ^KS11 ^BVSP ^MXX ^STI ^TWII ^KLSE ^JKSE ^BSESN ^AORD ^MERV ^SSMI ^FCHI PL=F PA=F CL=F HG=F GC=F SI=F RSP SPLV SPHB VWEHX VEIEX FNMIX PREMX VWESX VFSTX VUSTX VFITX VGTSX VPACX VASGX VASIX VSMGX FJSCX VISGX EWH EWS EWY EWZ EWW EWJ EWA AEF DHY KF TKF XLF XLV XLP XLU HYG JNK BTC-USD ^VXEEM ^GVZ ^OVX ^TNX ^IRX ^FVX ^TYX".split()
F = "DFF DFEDTAR DFEDTARU DFEDTARL DBAA DAAA AAA10Y DGS3MO DGS1 DGS3 DGS5 DGS30 DTB6 TEDRATE T10Y2Y T10YFF DFII10 DEXJPUS DEXSZUS DEXKOUS DEXMXUS DEXBZUS DEXSIUS DEXTAUS DEXTHUS DEXMAUS DEXINUS DEXSDUS DEXNOUS DEXDNUS DEXHKUS DEXUSAL DEXUSNZ DEXUSUK DEXUSEU DEXCAUS DEXSFUS DTWEXB DTWEXBGS DTWEXM DTWEXAFEGS DTWEXO DTWEXEMEGS SOFR IORB IOER VXOCLS VXNCLS GVZCLS OVXCLS DCPN3M WRMFNS WRMFSL ICSA DGS20 WM1NS USEPUINDXD DCOILBRENTEU CPFF WCPCA COMPOUT BAMLH0A1HYBB BAMLH0A2HYB BAMLC0A4CBBB BAMLC0A1CAAA BAMLC0A3CA BAMLEMHBHYCRPIOAS BAMLHE00EHYIOAS".split()
out = {}
def one(n):
    k, i = n.split(":", 1)
    for t in range(2):
        try:
            r = S.yahoo(i) if k == "yahoo" else S.fred(i)
            if i.startswith("BAML"):
                o = S.warehouse(i); r = [x for x in o if x[0] < r[0][0]] + r
            return n, r
        except Exception as ex: err = str(ex)[:80]; time.sleep(1)
    return n, err
with ThreadPoolExecutor(6) as p:
    for n, r in p.map(one, ["yahoo:" + x for x in Y] + ["fred:" + x for x in F]):
        if isinstance(r, str) or not r: print("NO", n, r)
        else: out[n] = r
H = {"User-Agent": "Mozilla/5.0"}
for n, u in (("pc1", "https://cdn.cboe.com/resources/options/volume_and_call_put_ratios/pcratioarchive.csv"), ("pc2", "https://cdn.cboe.com/resources/options/volume_and_call_put_ratios/totalpcarchive.csv"), ("pc3", "https://cdn.cboe.com/resources/options/volume_and_call_put_ratios/totalpc.csv"), ("eq2", "https://cdn.cboe.com/resources/options/volume_and_call_put_ratios/equitypcarchive.csv")):
    try: b = urllib.request.urlopen(urllib.request.Request(u, headers=H), timeout=30).read(); open(O + n + ".csv", "wb").write(b); print(n, len(b), b[:200])
    except Exception as ex: print("NO", n, repr(ex)[:80])
json.dump(out, gzip.open(O + "new.json.gz", "wt")); print("new", {k: (v[0][0], v[-1][0], len(v)) for k, v in out.items()}, round(time.time() - T0), flush=True)
