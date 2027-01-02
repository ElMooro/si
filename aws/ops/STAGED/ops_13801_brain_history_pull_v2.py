#!/usr/bin/env python3
"""ops 13801 - brain review round 2: pull the wider free monthly history the brain rules need (market data only).

Khalid, 2026-12-21: "if you read notes in my brain and analyze it and understand it. You can add all kind of info to
my different engines ... Notes about risks how to predict future etc." Round 2 of the brain check tests far more of
the notes' ideas, so it needs more series than the 34 of Dec 12.
  A. reads every series in VOCAB below through the data proxy (FRED, Yahoo month-end closes), as justhodl-brain-check
  B. stores them as one public market-data file data/brain-check/fixture-v2.json.gz (prices and rates only; no note
     text), so the rule tests can be worked out off the runner
Writes only that file.
"""
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor
import gzip
import json
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
sys.path.insert(0, str(ROOT / "aws" / "lambdas" / "justhodl-brain-check" / "source"))
sys.path.insert(0, str(ROOT / "aws" / "shared"))
NAME = "ops_13801_brain_history_pull_v2"
BUCKET = "justhodl-dashboard-live"
KEY = "data/brain-check/fixture-v2.json.gz"

# key: (source id, monthly how, publication lag in months, description)
VOCAB = {
 # --- already in brain-check
 "spx": ("YF:^GSPC","last",0,"S&P 500 index"), "spy": ("YF:SPY","last",0,"SPY fund"), "rsp": ("YF:RSP","last",0,"equal-weight S&P 500 fund (2003+)"),
 "eem": ("YF:EEM","last",0,"emerging markets fund (2003+)"), "btc": ("YF:BTC-USD","last",0,"bitcoin (2014+)"),
 "xlu": ("YF:XLU","last",0,"utilities fund"), "kre": ("YF:KRE","last",0,"regional banks fund (2006+)"), "hsi": ("YF:^HSI","last",0,"Hang Seng"),
 "gold": ("YF:GC=F","last",0,"gold futures"), "usrec": ("FRED:USREC","avg",0,"NBER recession flag (target only)"),
 "unrate": ("FRED:UNRATE","avg",1,"US unemployment rate %"), "broad": ("FRED:DTWEXBGS","avg",0,"broad trade-weighted dollar (2006+)"),
 "broad_old": ("FRED:DTWEXB","avg",0,"old broad dollar (to 2019)"), "hy": ("FRED:BAMLH0A0HYM2","avg",0,"US high-yield OAS % (1996+)"),
 "baa": ("FRED:BAA10Y","avg",0,"Baa minus 10y %"), "tb3": ("FRED:TB3MS","avg",0,"3-month bill %"), "dff": ("FRED:DFF","avg",0,"fed funds %"),
 "sofr_max": ("FRED:SOFR","max",0,"SOFR monthly max (2018+)"), "effr": ("FRED:EFFR","avg",0,"effective fed funds"),
 "jpy": ("FRED:DEXJPUS","last",0,"yen per dollar"), "t10y3m": ("FRED:T10Y3M","avg",0,"10y minus 3m %"), "dgs10": ("FRED:DGS10","avg",0,"10y Treasury %"),
 "walcl": ("FRED:WALCL","avg",0,"Fed total assets $mn (2002+)"), "tga": ("FRED:WTREGEN","avg",0,"Treasury account $mn"),
 "rrp": ("FRED:RRPONTSYD","avg",0,"reverse repo $bn"), "reserves": ("FRED:TOTRESNS","avg",1,"bank reserves $bn"),
 "margin": ("FRED:BOGZ1FL663067003Q","quarter",3,"margin debt (quarterly)"), "oil": ("FRED:WTISPLC","avg",0,"WTI $"),
 "neworder": ("FRED:NEWORDER","avg",1,"core capital goods orders"), "btp": ("FRED:IRLTLT01ITM156N","avg",1,"Italy 10y %"),
 "bund": ("FRED:IRLTLT01DEM156N","avg",1,"Germany 10y %"), "eur": ("FRED:DEXUSEU","last",0,"dollars per euro (1999+)"),
 "vix": ("FRED:VIXCLS","avg",0,"VIX monthly average"), "ea3m": ("FRED:IR3TIB01EZM156N","avg",1,"euro area 3m rate"),
 # --- markets (month-end close)
 "ndx": ("YF:^NDX","last",0,"Nasdaq 100"), "rut": ("YF:^RUT","last",0,"Russell 2000"), "dji": ("YF:^DJI","last",0,"Dow"),
 "efa": ("YF:EFA","last",0,"developed ex-US fund (2001+)"), "tlt": ("YF:TLT","last",0,"20y+ Treasury fund (2002+)"),
 "ief": ("YF:IEF","last",0,"7-10y Treasury fund (2002+)"), "lqd": ("YF:LQD","last",0,"IG corporate fund (2002+)"),
 "hyg": ("YF:HYG","last",0,"high-yield fund (2007+)"), "silver": ("YF:SI=F","last",0,"silver futures"),
 "copper": ("YF:HG=F","last",0,"copper futures"), "natgas": ("YF:NG=F","last",0,"natural gas futures"),
 "xle": ("YF:XLE","last",0,"energy stocks"), "xlf": ("YF:XLF","last",0,"financials"), "xlk": ("YF:XLK","last",0,"tech"),
 "xly": ("YF:XLY","last",0,"consumer discretionary"), "xlp": ("YF:XLP","last",0,"consumer staples"), "xlv": ("YF:XLV","last",0,"health care"),
 "xli": ("YF:XLI","last",0,"industrials"), "xlb": ("YF:XLB","last",0,"materials"), "sox": ("YF:^SOX","last",0,"semiconductor index"),
 "iwm": ("YF:IWM","last",0,"small caps fund (2000+)"), "eth": ("YF:ETH-USD","last",0,"ether (2017+)"),
 "nikkei": ("YF:^N225","last",0,"Nikkei 225"), "dax": ("YF:^GDAXI","last",0,"DAX"), "ftse": ("YF:^FTSE","last",0,"FTSE 100"),
 "sse": ("YF:000001.SS","last",0,"Shanghai composite"), "kospi": ("YF:^KS11","last",0,"KOSPI"), "bvsp": ("YF:^BVSP","last",0,"Brazil Bovespa"),
 "dxy": ("YF:DX-Y.NYB","last",0,"DXY dollar index"), "xhb": ("YF:XHB","last",0,"homebuilders (2006+)"), "xrt": ("YF:XRT","last",0,"retail stocks (2006+)"),
 "gdx": ("YF:GDX","last",0,"gold miners (2006+)"), "smh": ("YF:SMH","last",0,"semis fund"), "fxi": ("YF:FXI","last",0,"China large caps (2004+)"),
 "ewj": ("YF:EWJ","last",0,"Japan fund"), "ewz": ("YF:EWZ","last",0,"Brazil fund (2000+)"), "uup": ("YF:UUP","last",0,"dollar fund (2007+)"),
 # --- rates / spreads
 "dgs2": ("FRED:DGS2","avg",0,"2y Treasury %"), "dgs30": ("FRED:DGS30","avg",0,"30y Treasury %"), "dgs3mo": ("FRED:DGS3MO","avg",0,"3m Treasury %"),
 "t10y2y": ("FRED:T10Y2Y","avg",0,"10y minus 2y %"), "bei10": ("FRED:T10YIE","avg",0,"10y breakeven inflation (2003+)"),
 "real10": ("FRED:DFII10","avg",0,"10y TIPS real yield (2003+)"), "ig": ("FRED:BAMLC0A0CM","avg",0,"IG corporate OAS %"),
 "aaa": ("FRED:AAA10Y","avg",0,"Aaa minus 10y %"), "ccc": ("FRED:BAMLH0A3HYC","avg",0,"CCC & lower OAS %"),
 "bb": ("FRED:BAMLH0A1HYBB","avg",0,"BB OAS %"), "em_oas": ("FRED:BAMLEMCBPIOAS","avg",0,"EM corporate OAS % (1998+)"),
 "mort30": ("FRED:MORTGAGE30US","avg",0,"30y mortgage rate %"), "jgb10": ("FRED:IRLTLT01JPM156N","avg",1,"Japan 10y %"),
 "gilt10": ("FRED:IRLTLT01GBM156N","avg",1,"UK 10y %"), "spain10": ("FRED:IRLTLT01ESM156N","avg",1,"Spain 10y %"),
 "jp3m": ("FRED:IR3TIB01JPM156N","avg",1,"Japan 3m interbank %"), "nfci": ("FRED:NFCI","avg",0,"Chicago Fed financial conditions"),
 "stlfsi": ("FRED:STLFSI4","avg",0,"St. Louis financial stress"), "ted": ("FRED:TEDRATE","avg",0,"TED spread (to 2022)"),
 "move": ("YF:^MOVE","last",0,"MOVE bond volatility"), "ovx": ("FRED:OVXCLS","avg",0,"oil volatility (2007+)"),
 "gvz": ("FRED:GVZCLS","avg",0,"gold volatility (2008+)"), "vxn": ("FRED:VXNCLS","avg",0,"Nasdaq volatility"),
 # --- economy
 "cpi": ("FRED:CPIAUCSL","avg",1,"CPI index"), "core_cpi": ("FRED:CPILFESL","avg",1,"core CPI index"),
 "core_pce": ("FRED:PCEPILFE","avg",1,"core PCE index"), "ppi": ("FRED:PPIACO","avg",1,"PPI all commodities"),
 "indpro": ("FRED:INDPRO","avg",1,"industrial production"), "payems": ("FRED:PAYEMS","avg",1,"payrolls (thousands)"),
 "claims": ("FRED:ICSA","avg",0,"initial jobless claims weekly avg"), "cclaims": ("FRED:CCSA","avg",0,"continuing claims"),
 "umcsent": ("FRED:UMCSENT","avg",1,"Michigan sentiment"), "houst": ("FRED:HOUST","avg",1,"housing starts"),
 "permit": ("FRED:PERMIT","avg",1,"building permits"), "caseshiller": ("FRED:CSUSHPINSA","avg",2,"home prices"),
 "m2": ("FRED:M2SL","avg",1,"M2 money"), "mbase": ("FRED:BOGMBASE","avg",1,"monetary base"), "loans": ("FRED:TOTLL","avg",0,"bank loans"),
 "ci_loans": ("FRED:BUSLOANS","avg",1,"C&I loans"), "sloos": ("FRED:DRTSCILM","quarter",1,"banks tightening C&I standards % (quarterly)"),
 "retail": ("FRED:RSXFS","avg",1,"retail sales ex food services"), "tcu": ("FRED:TCU","avg",1,"capacity utilization %"),
 "cfnai": ("FRED:CFNAI","avg",1,"Chicago Fed activity index"), "gdp": ("FRED:GDPC1","quarter",2,"real GDP (quarterly)"),
 "profits": ("FRED:CP","quarter",3,"corporate profits (quarterly)"), "jolts": ("FRED:JTSJOL","avg",2,"job openings (2000+)"),
 "quits": ("FRED:JTSQUR","avg",2,"quits rate (2000+)"), "u6": ("FRED:U6RATE","avg",1,"U-6 rate (1994+)"),
 "black_ur": ("FRED:LNS14000006","avg",1,"Black unemployment rate"), "ca_ur": ("FRED:CAUR","avg",1,"California unemployment"),
 "nv_ur": ("FRED:NVUR","avg",1,"Nevada unemployment"), "psave": ("FRED:PSAVERT","avg",1,"saving rate"),
 "cons_credit": ("FRED:TOTALSL","avg",2,"consumer credit"), "card_delinq": ("FRED:DRCCLACBS","quarter",2,"card delinquency % (quarterly)"),
 "trade": ("FRED:BOPGSTB","avg",2,"trade balance"), "debt_gdp": ("FRED:GFDEGDQ188S","quarter",3,"federal debt % GDP"),
 "temp_help": ("FRED:TEMPHELPS","avg",1,"temp help jobs"), "hours": ("FRED:AWHMAN","avg",1,"factory weekly hours"),
 "copper_px": ("FRED:PCOPPUSDM","avg",1,"copper $/t (IMF)"), "brent": ("FRED:DCOILBRENTEU","avg",0,"Brent $"),
 "cny": ("FRED:DEXCHUS","last",0,"yuan per dollar"), "krw": ("FRED:DEXKOUS","last",0,"won per dollar"),
 "brl": ("FRED:DEXBZUS","last",0,"real per dollar"), "mxn": ("FRED:DEXMXUS","last",0,"peso per dollar"),
 "chf": ("FRED:DEXSZUS","last",0,"franc per dollar"), "aud": ("FRED:DEXUSAL","last",0,"dollars per Aussie"),
 "gbp": ("FRED:DEXUSUK","last",0,"dollars per pound"), "cad": ("FRED:DEXCAUS","last",0,"CAD per dollar"),
}


def main():
    import boto3
    from ops_report import report
    import lambda_function as E
    s3 = boto3.client("s3", region_name="us-east-1")
    with report(NAME) as r:
        data, missing = {}, []

        def one(item):
            k, (sid, how, _lag, _d) = item
            try:
                return k, E.load(sid, how), None
            except Exception as e:  # noqa: BLE001
                return k, None, str(e)[:80]
        with ThreadPoolExecutor(max_workers=6) as ex:
            for k, rows, err in ex.map(one, VOCAB.items()):
                if rows:
                    data[k] = rows
                    ks = sorted(rows)
                    r.log("%-12s %-28s %s .. %s (%d)" % (k, VOCAB[k][0], ks[0], ks[-1], len(ks)))
                else:
                    missing.append(k)
                    r.warn("missing %s (%s): %s" % (k, VOCAB[k][0], err or "empty"))
        body = gzip.compress(json.dumps({"series": data, "vocab": {k: list(v) for k, v in VOCAB.items()},
                                         "missing": missing}, separators=(",", ":")).encode())
        s3.put_object(Bucket=BUCKET, Key=KEY, Body=body, ContentType="application/json",
                      CacheControl="public, max-age=300")
        r.kv(series=len(data), missing=len(missing), bytes=len(body))
        r.ok("fixture %s written" % KEY)
    return 0


if __name__ == "__main__":
    sys.exit(main())
