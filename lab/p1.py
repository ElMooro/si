"""Read only: which money market documents and series exist, and how far back they go."""
import json
import os
import sys
from concurrent.futures import ThreadPoolExecutor

sys.path[:0] = [os.getcwd() + "/scripts/boom_signs", os.getcwd() + "/aws/shared"]
import store as S  # noqa: E402

O = sys.argv[1]


def sh(x, d=0, mx=5):
    if isinstance(x, dict):
        if d >= mx:
            return "{%d}" % len(x)
        k = list(x)
        return {**{q: sh(x[q], d + 1, mx) for q in k[:24]}, **({"more": len(k)} if len(k) > 24 else {})}
    if isinstance(x, list):
        return [len(x)] + [sh(q, d + 1, mx) for q in (x[:1] + x[-1:] if len(x) > 1 else x)]
    return x[:160] if isinstance(x, str) else x


KEYS = """data/money-fund-flows.json data/money-fund-flows/history.json data/sec-money-funds.json data/plumbing-gauges.json data/fed-buying/money.json data/fed-buying/loans.json data/repo-market.json data/central-banks.json data/central-banks/history.json data/crisis-scorecard-history.json data/moves/fedrepo.json data/moves/fedlend.json data/risk-on-off.json data/alarm-board.json data/funding-plumbing.json data/eurodollar-plumbing.json data/usd-funding.json data/warm/nyfed-research/gc-survey-rate.json data/repo-history/D_REPO_TARGET.json data/repo-history/GC_SURVEY.json data/hkma-monitor.json data/quant-tools/spx.json data/auction-desk.json data/world-curves.json data/library/index.json data/ici-fund-flows.json""".split()


def one(k):
    try:
        return k, sh(S.doc(k))
    except Exception as e:  # noqa: BLE001
        return k, "ERR " + str(e)[:80]


with ThreadPoolExecutor(8) as ex:
    out = dict(ex.map(one, KEYS))
json.dump(out, open(O + "/shapes.json", "w"), indent=1)
s = S.s3()
for p in ["data/warm/sec-datasets/derived/nmfp/", "data/warm/fed", "data/warm/ofr/series/", "data/warm/", "data/moves/", "data/fed-buying/"]:
    r = s.list_objects_v2(Bucket=S.BUCKET, Prefix=p, Delimiter="/", MaxKeys=1000)
    print(p, len(r.get("Contents", [])), [x["Prefix"][len(p):] for x in r.get("CommonPrefixes", [])][:300], [x["Key"].split("/")[-1] for x in r.get("Contents", [])][:500])
try:
    k = sorted(x["Key"] for x in s.list_objects_v2(Bucket=S.BUCKET, Prefix="data/warm/sec-datasets/derived/nmfp/")["Contents"])[-1]
    json.dump(sh(S.doc(k), 0, 6), open(O + "/nmfp.json", "w"), indent=1)
    print(k)
except Exception as e:  # noqa: BLE001
    print("nmfp", str(e)[:90])
F = """SOFR SOFR1 SOFR25 SOFR75 SOFR99 SOFRVOL SOFR30DAYAVG SOFR90DAYAVG EFFR EFFRVOL EFFR1 EFFR99 OBFR OBFRVOL BGCR TGCR IORB IOER RRPONTSYAWARD RRPONTSYD DFF DFEDTAR DFEDTARU DFEDTARL
DTB4WK DTB3 DTB6 DTB1YR DGS1MO DGS3MO DGS6MO DGS1 DTB6WK DTB17WK DTB8WK
DCPF1M DCPF2M DCPF3M DCPN30 DCPN2M DCPN3M RIFSPPFAAD01NB RIFSPPFAAD07NB RIFSPPFAAD15NB RIFSPPFAAD30NB RIFSPPFAAD90NB RIFSPPNAAD01NB RIFSPPNAAD07NB RIFSPPNAAD30NB RIFSPPNAAD90NB RIFSPPNA2P2D01NB RIFSPPNA2P2D07NB RIFSPPNA2P2D15NB RIFSPPNA2P2D30NB RIFSPPNA2P2D60NB RIFSPPNA2P2D90NB RIFSPPAAAD01NB RIFSPPAAAD07NB RIFSPPAAAD15NB RIFSPPAAAD30NB RIFSPPAAAD60NB RIFSPPAAAD90NB
COMPOUT FINCP NFINCP NONFINCP ABCOMP DOMFCP FORFCP DTBSPCKM COMPAPER CPFF
TEDRATE DED1 DED3 DED6 DCD90 DCD1M DCD6M CD3M CD1M CD6M IR3TCD01USM156N IR3TIB01USM156N LTDACBW027SBOG DPSACBW027SBOG H8B1058NCBCAG
WRMFNS MMMFFAQ027S WRESBAL TOTRESNS WTREGEN WLCFLPCL WLCFLL SWPT WALCL RPONTSYD RPONTTLD WLRRAL AMERIBOR AMBOR30T AMBOR90T SNDR NDR3MCD NDR12MCD MMNDR ICNDR
IR3TIB01EZM156N IR3TIB01JPM156N IR3TIB01GBM156N IR3TIB01CAM156N IR3TIB01AUM156N IR3TIB01CHM156N IR3TIB01SEM156N IR3TIB01NOM156N IR3TIB01NZM156N IR3TIB01KRM156N IR3TIB01MXM156N IR3TIB01ZAM156N IR3TIB01PLM156N IR3TIB01CZM156N IR3TIB01HUM156N IR3TIB01ILM156N IR3TIB01DKM156N IR3TIB01INM156N IR3TIB01IDM156N IR3TIB01CNM156N IR3TIB01DEM156N IRSTCI01JPM156N IRSTCI01GBM156N IRSTCI01EZM156N IRSTCI01AUM156N IRSTCI01CAM156N IRSTCI01CHM156N IRSTCI01KRM156N IRSTCI01INM156N IRSTCI01BRM156N IRSTCI01CNM156N IRSTCI01TRM156N
ECBESTRVOLWGTTRMDMNRT ECBESTRTOTVOL IUDSOIA SP500 VIXCLS USREC STLFSI4 NFCI KCFSI""".split()


def fr(i):
    try:
        m = S.fred("series", series_id=i)["seriess"][0]
        o = S.fred("series/observations", series_id=i, sort_order="desc", limit=3)["observations"]
        return [i, m["observation_start"], m["observation_end"], m["frequency_short"], m["units_short"], m["title"][:110], [(x["date"], x["value"]) for x in o]]
    except Exception as e:  # noqa: BLE001
        return [i, "ERR", str(e)[:70]]


with ThreadPoolExecutor(6) as ex:
    R = list(ex.map(fr, F))
open(O + "/fred.txt", "w").write("\n".join(json.dumps(x) for x in R))
try:
    n, L = 0, []
    while True:
        q = S.fred("release/series", release_id=86, limit=1000, offset=n)["seriess"]
        L += q
        n += 1000
        if len(q) < 1000:
            break
    open(O + "/rel86.txt", "w").write("\n".join("%s|%s|%s|%s|%s" % (x["id"], x["observation_start"], x["observation_end"], x["frequency_short"], x["title"]) for x in L))
    print("release 86", len(L))
except Exception as e:  # noqa: BLE001
    print("release 86", str(e)[:80])
