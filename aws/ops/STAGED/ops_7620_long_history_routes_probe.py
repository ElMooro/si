#!/usr/bin/env python3
"""ops 7620 - read only: which long histories (back to 1996) the site's own routes serve, for the engine pages.

Khalid, 2026-12-12 18:05 UTC: "Continue with visuals for the engines . Always think if tgr best visuals to interpret the
engine data and make sure it goes at least back to 1996 and add year change to detect trends reversal"

Asks the data proxy, exactly as a page would, for every candidate series: /series?id=FRED:<id> (warehouse history) and
/yf-ohlc?symbol=<sym>&range=max&interval=1mo (monthly bars). Records first and last date, count and unit, and hands the
month-end values back as a FILE block for the page kit's tests. Nothing is written anywhere. No key is used or logged.
"""
from pathlib import Path
import base64
import gzip
import json
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
NAME = "ops_7620_long_history_routes_probe"
PROXY = "https://justhodl-data-proxy.raafouis.workers.dev"
UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0 Safari/537.36"
IDS = ['FRED:INDPRO', 'FRED:TCU', 'FRED:IPMAN', 'FRED:CFNAI', 'FRED:GDPC1', 'FRED:RSAFS', 'FRED:DGORDER', 'FRED:NEWORDER', 'FRED:AMTMNO', 'FRED:AMTMUO', 'FRED:ISRATIO', 'FRED:BUSINV', 'FRED:IPG3344S', 'FRED:IPG2211S', 'FRED:IPUTIL', 'FRED:IPMINE', 'FRED:CP', 'FRED:A053RC1Q027SBEA', 'FRED:UNRATE', 'FRED:PAYEMS', 'FRED:ICSA', 'FRED:CCSA', 'FRED:JTSJOL', 'FRED:CIVPART', 'FRED:AHETPI', 'FRED:SAHMREALTIME', 'FRED:MANEMP', 'FRED:AWHMAN', 'FRED:TEMPHELPS', 'FRED:LNS14000006', 'FRED:U6RATE', 'FRED:JTSQUR', 'FRED:JTSLDL', 'FRED:CPIAUCSL', 'FRED:CPILFESL', 'FRED:PCEPILFE', 'FRED:PPIACO', 'FRED:WPSFD4131', 'FRED:T5YIFR', 'FRED:T10YIE', 'FRED:MICH', 'FRED:CUSR0000SAH1', 'FRED:CUSR0000SASLE', 'FRED:PPIFIS', 'FRED:WPU10', 'FRED:HOUST', 'FRED:PERMIT', 'FRED:CSUSHPINSA', 'FRED:HSN1F', 'FRED:MORTGAGE30US', 'FRED:MSPUS', 'FRED:RHORUSQ156N', 'FRED:EXHOSLUSM495S', 'FRED:UMCSENT', 'FRED:PCE', 'FRED:PCEC96', 'FRED:TOTALSL', 'FRED:DRCCLACBS', 'FRED:PSAVERT', 'FRED:RRSFS', 'FRED:DSPIC96', 'FRED:REVOLSL', 'FRED:DGS10', 'FRED:DGS2', 'FRED:DGS3MO', 'FRED:DGS30', 'FRED:T10Y2Y', 'FRED:T10Y3M', 'FRED:DFF', 'FRED:TB3MS', 'FRED:DFII10', 'FRED:THREEFYTP10', 'FRED:FEDFUNDS', 'FRED:SOFR', 'FRED:IORB', 'FRED:RRPONTSYD', 'FRED:RPONTSYD', 'FRED:BAMLH0A0HYM2', 'FRED:BAMLC0A0CM', 'FRED:BAA10Y', 'FRED:AAA10Y', 'FRED:NFCI', 'FRED:STLFSI4', 'FRED:ANFCI', 'FRED:BAMLH0A3HYC', 'FRED:DRTSCILM', 'FRED:DRALACBS', 'FRED:BAMLEMCBPIOAS', 'FRED:WALCL', 'FRED:M2SL', 'FRED:WTREGEN', 'FRED:TOTRESNS', 'FRED:BOGMBASE', 'FRED:WRESBAL', 'FRED:M2V', 'FRED:WSHOSHO', 'FRED:WSHOMCB', 'FRED:TOTLL', 'FRED:BUSLOANS', 'FRED:DPSACBW027SBOG', 'FRED:CONSUMER', 'FRED:REALLN', 'FRED:H8B1023NCBCMG', 'FRED:DTWEXBGS', 'FRED:DEXUSEU', 'FRED:DEXJPUS', 'FRED:DEXCHUS', 'FRED:DEXMXUS', 'FRED:DEXUSUK', 'FRED:DEXKOUS', 'FRED:DEXTAUS', 'FRED:DEXCAUS', 'FRED:DEXBZUS', 'FRED:DEXINUS', 'FRED:DCOILWTICO', 'FRED:DCOILBRENTEU', 'FRED:DHHNGSP', 'FRED:GASREGW', 'FRED:PCOPPUSDM', 'FRED:PALUMUSDM', 'FRED:PNICKUSDM', 'FRED:PIORECRUSDM', 'FRED:PMETAINDEXM', 'FRED:PWHEAMTUSDM', 'FRED:PALLFNFINDEXM', 'FRED:PNRGINDEXM', 'FRED:VIXCLS', 'FRED:VXNCLS', 'FRED:NASDAQCOM', 'FRED:SP500', 'FRED:WILL5000INDFC', 'FRED:DJIA', 'FRED:BOPGSTB', 'FRED:IMPGS', 'FRED:EXPGS', 'FRED:RAILFRTCARLOADSD11', 'FRED:TSIFRGHT', 'FRED:FRGSHPUSM649NCIS', 'FRED:TRUCKD11', 'FRED:IMPCH', 'FRED:EXPCH', 'FRED:XTIMVA01CNM667S', 'FRED:GFDEBTN', 'FRED:FYGFDPUN', 'FRED:MTSDS133FMS', 'FRED:FDHBFIN', 'FRED:A091RC1Q027SBEA', 'FRED:FYFSD', 'FRED:RECPROUSM156N', 'FRED:USREC', 'FRED:USALOLITONOSTSAM', 'FRED:OECDLOLITONOSTSAM', 'FRED:G7LOLITONOSTSAM', 'FRED:CHNLOLITONOSTSAM', 'FRED:EA19LOLITONOSTSAM', 'FRED:JPNLOLITONOSTSAM', 'FRED:KORLOLITONOSTSAM', 'FRED:ECBDFR', 'FRED:IRLTLT01DEM156N', 'FRED:IRLTLT01JPM156N', 'FRED:IRLTLT01GBM156N', 'FRED:IRLTLT01ITM156N', 'FRED:CP0000EZ19M086NEST', 'FRED:LRHUTTTTEZM156S', 'FRED:CLVMNACSCAB1GQEA19', 'FRED:EA19PRINTO01IXOBSAM', 'FRED:PRINTO01EZQ661S', 'FRED:INTGSTJPM193N', 'FRED:LRUN64TTJPM156S', 'FRED:CHNCPIALLMINMEI', 'FRED:XTEXVA01CNM667S', 'FRED:XTEXVA01KRM667S', 'FRED:XTEXVA01TWM667S', 'FRED:EMVOVERALLEMV', 'FRED:USEPUINDXD', 'FRED:GEPUCURRENT', 'FRED:BUSAPPWNSAUS', 'FRED:MMMFFAQ027S', 'FRED:WRMFNS', 'FRED:DPCREDIT', 'YF:^GSPC', 'YF:^IXIC', 'YF:^RUT', 'YF:^DJI', 'YF:^SOX', 'YF:^VIX', 'YF:DX-Y.NYB', 'YF:GC=F', 'YF:SI=F', 'YF:HG=F', 'YF:CL=F', 'YF:BTC-USD', 'YF:ETH-USD', 'YF:^TNX', 'YF:^N225', 'YF:^GDAXI', 'YF:^FTSE', 'YF:000001.SS', 'YF:^HSI', 'YF:^KS11', 'YF:^TWII', 'YF:EEM', 'YF:XLK', 'YF:XLF', 'YF:XLE', 'YF:XLI', 'YF:XLV', 'YF:XLY', 'YF:XLP', 'YF:XLU', 'YF:XLB', 'YF:IYR', 'YF:TLT', 'YF:HYG', 'YF:LQD', 'YF:GLD', 'YF:SPY', 'YF:QQQ', 'YF:IWM', 'YF:KBE', 'YF:SMH', 'YF:ITB', 'YF:XRT', 'YF:^MOVE', 'YF:^STOXX50E', 'YF:^BVSP', 'YF:^MXX', 'YF:^GSPTSE', 'YF:^AXJO']


def get(url):
    last = None
    for i in range(3):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": UA, "Origin": "https://justhodl.ai", "Referer": "https://justhodl.ai/"})
            with urllib.request.urlopen(req, timeout=90) as r:
                raw = r.read()
                return r.status, json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
        except urllib.error.HTTPError as e:
            last = "HTTP %s" % e.code
            if e.code in (400, 404):
                break
        except Exception as e:  # noqa: BLE001
            last = type(e).__name__
        time.sleep(4 * (i + 1))
    return None, last


def month_end(pairs):
    out = {}
    for d, v in pairs:
        if v is None:
            continue
        try:
            v = float(v)
        except (TypeError, ValueError):
            continue
        out[str(d)[:7]] = v
    return [[m, float("%.6g" % out[m])] for m in sorted(out)]


def one(sid):
    prov, sym = sid.split(":", 1)
    if prov == "YF":
        st, doc = get(PROXY + "/yf-ohlc?symbol=%s&range=max&interval=1mo&nowarehouse=1" % urllib.parse.quote(sym))
        if not isinstance(doc, dict) or not doc.get("bars"):
            return sid, {"ok": False, "why": doc if isinstance(doc, str) else (doc or {}).get("error") or "no bars"}, []
        import datetime as dt
        pairs = [(dt.datetime.utcfromtimestamp(b["time"]).strftime("%Y-%m-%d"), b.get("close")) for b in doc["bars"] if b.get("time")]
        rows = month_end(pairs)
        return sid, {"ok": bool(rows), "first": rows[0][0] if rows else None, "last": rows[-1][0] if rows else None, "n": len(rows), "source": doc.get("source")}, rows
    st, doc = get(PROXY + "/series?id=" + urllib.parse.quote(sid))
    if not isinstance(doc, dict) or not isinstance(doc.get("obs"), list) or not doc["obs"]:
        return sid, {"ok": False, "why": doc if isinstance(doc, str) else (doc or {}).get("error") or "no obs"}, []
    pairs = [(o[0], o[1]) if isinstance(o, list) else (o.get("date"), o.get("value")) for o in doc["obs"]]
    rows = month_end(pairs)
    return sid, {"ok": bool(rows), "first": rows[0][0] if rows else None, "last": rows[-1][0] if rows else None, "n": len(rows),
                 "raw_n": len(doc["obs"]), "freq": doc.get("freq"), "unit": doc.get("unit"), "title": doc.get("title") or doc.get("name"),
                 "provider": doc.get("provider_name")}, rows


def block(r, name, obj):
    blob = base64.b64encode(gzip.compress(json.dumps(obj, separators=(",", ":")).encode("utf-8"), 9)).decode()
    r.lines.append("<!-- FILE %s %d characters" % (name, len(blob)))
    for i in range(0, len(blob), 3000):
        r.lines.append(blob[i:i + 3000])
    r.lines.append("FILE-END -->")
    r.log("handed back %s: %s characters" % (name, format(len(blob), ",")))


def main():
    from ops_report import report
    with report(NAME) as r:
        r.heading("ops 7620 - long histories the site's routes serve (read only)")
        with ThreadPoolExecutor(6) as ex:
            res = list(ex.map(one, IDS))
        meta, data = {}, {}
        for sid, m, rows in res:
            meta[sid] = m
            if rows:
                data[sid] = rows
            r.log("%s %s %s..%s n=%s %s %s" % (sid, "OK" if m.get("ok") else "NO", m.get("first"), m.get("last"), m.get("n"), m.get("unit") or "", m.get("why") or ""))
        ok = sum(1 for m in meta.values() if m.get("ok"))
        r.log("answered %d of %d; back to 1996 or earlier: %d" % (ok, len(IDS), sum(1 for m in meta.values() if m.get("ok") and (m.get("first") or "9999") <= "1996-01")))
        block(r, "long-history-meta.json", meta)
        block(r, "long-history-data.json", data)


if __name__ == "__main__":
    main()
