"""ops 15725 - READ-ONLY on every bank.  What JustHodl already holds, country by country, in the IMF warehouse and through the
World Bank, so the small publishers behind TradingView can be sorted into covered elsewhere and really missing.
Writes one working file for this task (data/natstats/_dev/held.json)."""
import concurrent.futures as cf
import json
import pathlib
import re
import sys
import time
import urllib.request
import zlib

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
B = "justhodl-dashboard-live"
PRE = "data/warm/imf-full/src/"
WB = ("NY.GDP.MKTP.CD NY.GDP.MKTP.KD NY.GDP.MKTP.KD.ZG NY.GDP.PCAP.CD NY.GDP.PCAP.KD NY.GDP.PCAP.PP.KD NY.GNP.MKTP.CN NY.GDP.DEFL.ZS NV.AGR.TOTL.KN NV.IND.MANF.KN NV.SRV.TOTL.KN NE.GDI.FTOT.KN "
      "NE.CON.PRVT.KN NE.CON.GOVT.KN SP.POP.TOTL SL.UEM.TOTL.ZS SL.UEM.TOTL.NE.ZS SL.UEM.1524.ZS SL.TLF.CACT.ZS SL.EMP.TOTL.SP.ZS SP.DYN.LE00.IN BX.TRF.PWKR.CD.DT BX.KLT.DINV.CD.WD DT.DOD.DECT.CD "
      "GC.DOD.TOTL.GD.ZS GC.XPN.TOTL.CN GC.REV.XGRT.CN ST.INT.ARVL ST.INT.RCPT.CD FP.CPI.TOTL FP.CPI.TOTL.ZG FR.INR.LEND FR.INR.DPST FR.INR.RINR FM.LBL.BMNY.CN FM.AST.PRVT.GD.ZS BN.CAB.XOKA.CD "
      "NE.EXP.GNFS.CD NE.IMP.GNFS.CD TT.PRI.MRCH.XD.WD MS.MIL.XPND.CD EN.GHG.CO2.MT.CE.AR5 EN.ATM.CO2E.KT SH.MED.BEDS.ZS SH.MED.PHYS.ZS AG.LND.PRCP.MM EG.USE.ELEC.KH.PC FI.RES.TOTL.CD EP.PMP.SGAS.CD "
      "SL.TLF.TOTL.IN SL.EMP.WORK.ZS SG.GEN.PARL.ZS IC.TAX.TOTL.CP.ZS").split()


def flow(s3, key, deadline):
    """{country: {"dims without country": last date}} read as a stream"""
    out, n = {}, 0
    d = zlib.decompressobj(31)
    buf, cur = "", None
    rx = re.compile(r"<(?:\w+:)?Series\b([^>]*)>|TIME_PERIOD=\"([^\"]+)\"|<(?:\w+:)?ObsDimension[^>]*value=\"([^\"]+)\"")
    body = s3.get_object(Bucket=B, Key=key)["Body"]
    for ch in body.iter_chunks(1 << 20):
        buf += d.decompress(ch).decode("utf-8", "replace")
        cut = buf.rfind(">")
        part, buf = buf[:cut + 1], buf[cut + 1:]
        for m in rx.finditer(part):
            if m.group(1) is not None:
                a = dict(re.findall(r"(\w+)=\"([^\"]*)\"", m.group(1)))
                c = a.pop("COUNTRY", None) or a.pop("REF_AREA", None) or a.pop("JURISDICTION", None) or "?"
                for k in ("SCALE", "DECIMALS_DISPLAYED", "OVERLAP", "METHODOLOGY", "METHODOLOGY_NOTES", "PUBLISHER", "DEPARTMENT", "CONTACT_POINT", "TOPIC", "TOPIC_DATASET", "KEYWORDS", "KEYWORDS_DATASET",
                          "LANGUAGE", "PUBLICATION_DATE", "UPDATE_DATE", "SHORT_SOURCE_CITATION", "FULL_SOURCE_CITATION", "LICENSE", "SUGGESTED_CITATION", "ACCESS_SHARING_LEVEL", "ACCESS_SHARING_NOTES",
                          "SECURITY_CLASSIFICATION", "SOURCE", "SERIES_NAME", "DOI", "AUTHOR", "COUNTRY_UPDATE_DATE", "COMMON_REFERENCE_PERIOD", "REFERENCE_PERIOD"):
                    a.pop(k, None)
                cur = out.setdefault(c, {})
                k = ".".join(v for v in a.values() if len(v) < 60)[:160]
                cur.setdefault(k, "")
                last = k
                n += 1
            elif cur is not None:
                t = m.group(2) or m.group(3)
                if t and t > cur[last]:
                    cur[last] = t
        if time.time() > deadline:
            return out, n, "cut"
    return out, n, "whole"


def wb(ind):
    u = "https://api.worldbank.org/v2/country/all/indicator/%s?format=json&per_page=20000&date=2014:2026" % ind
    for i in (0, 1):
        try:
            with urllib.request.urlopen(u, timeout=60) as r:
                d = json.loads(r.read())
            o = {}
            for x in d[1] or []:
                if x["value"] is not None:
                    c = x["country"]["id"]
                    o[c] = max(o.get(c, ""), x["date"])
            return ind, o
        except Exception as e:  # noqa: BLE001
            err = str(e)[:80]
            time.sleep(2)
    return ind, {"error": err}


def main():
    import boto3
    from ops_report import report
    s3 = boto3.client("s3")
    with report("ops_15725_held_country_figures") as r:
        t0 = time.time()
        keys, tok = [], None
        while True:
            q = {"Bucket": B, "Prefix": PRE}
            if tok:
                q["ContinuationToken"] = tok
            p = s3.list_objects_v2(**q)
            keys += [(o["Key"], o["Size"]) for o in p.get("Contents", [])]
            tok = p.get("NextContinuationToken")
            if not tok:
                break
        live = [(k, z) for k, z in keys if "VINTAGE" not in k]
        r.kv(files=len(keys), not_snapshots=len(live), mb=round(sum(z for _, z in live) / 1e6))
        for k, z in sorted(live, key=lambda x: -x[1]):
            r.log("%-60s %.1f MB" % (k[len(PRE):], z / 1e6))
        held = {}
        skip = re.compile(r"/(IMTS|DIP|PIP|FAS|APD|CPIS|CDIS|FSI|SRD|FM|GDD|GFS|HPD|AFRREO|APDREO|MCDREO|WHDREO|CCI|DOT)")
        small = [k for k, z in live if z < 160e6 and not skip.search(k)]
        with cf.ThreadPoolExecutor(4) as ex:
            fut = {ex.submit(flow, s3, k, time.time() + 1100): k for k in small}
            for f in cf.as_completed(fut):
                k = fut[f][len(PRE):]
                try:
                    o, n, how = f.result()
                    held[k] = o
                    r.log("%-40s %d series, %d places, %s" % (k, n, len(o), how))
                except Exception as e:  # noqa: BLE001
                    r.warn("%s: %s" % (k, str(e)[:120]))
        with cf.ThreadPoolExecutor(6) as ex:
            w = dict(ex.map(wb, WB))
        for k, v in w.items():
            r.log("World Bank %-24s %s" % (k, v.get("error") or "%d places, newest %s" % (len(v), max(v.values() or [""]))))
        s3.put_object(Bucket=B, Key="data/natstats/_dev/held.json", Body=json.dumps({"imf": held, "wb": w}, separators=(",", ":")).encode(), ContentType="application/json", CacheControl="no-store")
        r.ok("%d IMF flows and %d World Bank measures read in %ds" % (len(held), len(w), time.time() - t0))


if __name__ == "__main__":
    main()
