"""ops 10388 (watchlist mapping task, read only): blank ECONOMICS rows whose original source TradingView's own symbol search
names (ops 10381) as EIA, Eurostat, the European Commission or the ECB, tried against the exact series those agencies
publish for free (through JustHodl's own series service: eia:, eurostat:, ecb: routes).  A candidate counts only when its
latest value (after the change TradingView prints: YoY, MoM, QoQ, or week-on-week change "chg") equals TradingView's
current value; a Trading Economics value for the same month adds a second check.  Embeds pack "m88"; wiring is ops 10370
--picks after review."""
import importlib.util as iu
import json
import pathlib
import sys
import urllib.parse
from concurrent.futures import ThreadPoolExecutor

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
PROXY = "https://justhodl-data-proxy.raafouis.workers.dev"


def load(path, name):
    spec = iu.spec_from_file_location(name, ROOT / path)
    m = iu.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


M = load("aws/ops/STAGED/ops_10373_econ_free_match2.py", "m73")
A = load("aws/ops/STAGED/ops_6846_sp500_chart_route_audit.py", "embedmod")

EA = ("EA20", "EA", "EA19")
ICI = "eurostat:EI_BSSI_M_R2:M.%s.SA.%s"
C = {   # row -> [(target, transforms)]
    "ECONOMICS:USCOP": [("eia:WCRFPUS2", [None]), ("eia:PET.WCRFPUS2.W", [None])],
    "ECONOMICS:USCOSC": [("eia:WCESTUS1", ["chg"]), ("eia:PET.WCESTUS1.W", ["chg"])],
    "ECONOMICS:USGSCH": [("eia:WGTSTUS1", ["chg"]), ("eia:PET.WGTSTUS1.W", ["chg"])],
    "ECONOMICS:USCCOS": [("eia:W_EPC0_SAX_YCUOK_MBBL", [None, "chg"]), ("eia:PET.W_EPC0_SAX_YCUOK_MBBL.W", [None, "chg"])],
    "ECONOMICS:USCOI": [("eia:WCRIMUS2", [None, "chg"]), ("eia:PET.WCRIMUS2.W", [None, "chg"])],
    "ECONOMICS:USRCR": [("eia:WCRRIUS2", [None, "chg"]), ("eia:PET.WCRRIUS2.W", [None, "chg"])],
    "ECONOMICS:EUIRYY": [("eurostat:PRC_HICP_MANR:M.RCH_A.CP00.%s" % g, [None]) for g in EA],
    "ECONOMICS:EUCPIT": [("eurostat:PRC_HICP_MIDX:M.%s.CP07.%s" % (u, g), [None]) for u in ("I15", "I25", "I05") for g in EA],
    "ECONOMICS:EUUP": [("eurostat:UNE_RT_M:M.SA.TOTAL.THS_PER.T.%s" % g, [None]) for g in EA],
    "ECONOMICS:EUHPI": [("eurostat:PRC_HPI_Q:Q.TOTAL.%s.%s" % (u, g), [None]) for u in ("I15_Q", "I10_Q", "I25_Q") for g in EA],
    "ECONOMICS:EUPPIYY": [("eurostat:STS_INPPD_M:M.PRC_PRR_DOM.B-E36.NSA.%s.%s" % (u, g), [None]) for u in ("PCH_SM",) for g in EA] +
                         [("eurostat:STS_INPPD_M:M.PRC_PRR_DOM.B-E36.NSA.I21.%s" % g, ["yoy"]) for g in EA],
    "ECONOMICS:EUPPIMM": [("eurostat:STS_INPPD_M:M.PRC_PRR_DOM.B-E36.NSA.PCH_PRE.%s" % g, [None]) for g in EA] +
                         [("eurostat:STS_INPPD_M:M.PRC_PRR_DOM.B-E36.NSA.I21.%s" % g, ["mom"]) for g in EA],
    "ECONOMICS:EUCOUT": [("eurostat:STS_COPR_M:M.PRD.F.%s.PCH_SM.%s" % (a, g), [None]) for a in ("CA", "SCA", "NSA") for g in EA],
    "ECONOMICS:FICOUT": [("eurostat:STS_COPR_M:M.PRD.F.%s.PCH_SM.FI" % a, [None]) for a in ("CA", "SCA", "NSA")],
    "ECONOMICS:EUGDG": [("eurostat:GOV_10Q_GGDEBT:Q.GD.S13.PC_GDP.%s" % g, [None]) for g in EA],
    "ECONOMICS:EUGBP": [("eurostat:GOV_10DD_EDPT1:A.PC_GDP.S13.B9.%s" % g, [None]) for g in EA],
    "ECONOMICS:EUGSG": [("eurostat:GOV_10A_MAIN:A.PC_GDP.S13.TE.%s" % g, [None]) for g in EA],
    "ECONOMICS:EUFYGDPG": [("eurostat:NAMA_10_GDP:A.CLV_PCH_PRE.B1GQ.%s" % g, [None]) for g in EA],
    "ECONOMICS:EUEMC": [("eurostat:NAMQ_10_PE:Q.PCH_PRE_PER.EMP_DC.SCA.%s" % g, [None]) for g in EA] +
                       [("eurostat:NAMQ_10_PE:Q.THS_PER.EMP_DC.SCA.%s" % g, ["qoq"]) for g in EA],
    "ECONOMICS:FIEMC": [("eurostat:NAMQ_10_PE:Q.PCH_PRE_PER.EMP_DC.SCA.FI", [None]), ("eurostat:NAMQ_10_PE:Q.THS_PER.EMP_DC.SCA.FI", ["qoq"])],
    "ECONOMICS:EUIS": [(ICI % ("BS-ICI-BAL", g), [None]) for g in EA],
    "ECONOMICS:EUSS": [(ICI % ("BS-SCI-BAL", g), [None]) for g in EA],
    "ECONOMICS:EUEOI": [(ICI % ("BS-ESI-I", g), [None]) for g in EA],
    "ECONOMICS:CYBCOI": [(ICI % ("BS-ICI-BAL", "CY"), [None])],
    "ECONOMICS:HRBCOI": [(ICI % ("BS-ICI-BAL", "HR"), [None])],
    "ECONOMICS:MTBCOI": [(ICI % ("BS-ICI-BAL", "MT"), [None])],
    "ECONOMICS:EUCCPT": [("eurostat:EI_BSCO_M:M.BS-PT-NY.SA.BAL.%s" % g, [None]) for g in EA] +
                        [("eurostat:EI_BSCO_M:M.BS-PT-NY.BAL.SA.%s" % g, [None]) for g in EA],
    "ECONOMICS:EULR": [("ecb:FM:B.U2.EUR.4F.KR.MRR_FR.LEV", [None]), ("ecb:FM:D.U2.EUR.4F.KR.MRR_FR.LEV", [None])],
    "ECONOMICS:EUBLR": [("ecb:MIR:M.U2.B.A2A.A.R.A.2240.EUR.N", [None]), ("ecb:MIR:M.U2.B.A2I.AM.R.A.2240.EUR.N", [None])],
    "ECONOMICS:EULG": [("ecb:BSI:M.U2.Y.U.A20T.A.I.U2.2300.Z01.A", [None]), ("ecb:BSI:M.U2.Y.U.A20.A.I.U2.2300.Z01.A", [None])],
    "ECONOMICS:EULPS": [("ecb:BSI:M.U2.Y.U.A20T.A.1.U2.2300.Z01.E", [None]), ("ecb:BSI:M.U2.Y.U.A20.A.1.U2.2300.Z01.E", [None])],
    "ECONOMICS:EUCCR": [("ecb:BSI:M.U2.N.A.A20.A.1.U2.2250.Z01.E", [None]), ("ecb:BSI:M.U2.Y.U.A20.A.1.U2.2250.Z01.E", [None])],
    "ECONOMICS:EUCAR": [("ecb:STS:M.I9.N.CREG.PC0000.3.ABS", [None, "yoy"]), ("ecb:STS:M.I8.N.CREG.PC0000.3.ABS", [None, "yoy"])],
}
for cc, x in (("BR", "BRA"), ("CA", "CAN"), ("CN", "CHN"), ("RU", "RUS")):
    eia_cc = {"CN": "CH"}.get(cc, cc)
    C["ECONOMICS:%sCOP" % cc] = [("eia:STEO.COPR_%s.M" % eia_cc, [None]), ("eia:STEO.PAPR_%s.M" % eia_cc, [None]),
                                 ("eia:INTL.57-1-%s-TBPD.M" % x, [None]), ("eia:INTL.57-1-%s-TBPD.A" % x, [None])]


def fetch(target):
    d = json.loads(M.get(PROXY + "/series?id=" + urllib.parse.quote(target, safe=""), timeout=70))
    pts = []
    for row in d.get("ohlc") or []:
        try:
            pts.append((str(row[0])[:10], float(row[4])))
        except (IndexError, TypeError, ValueError):
            continue
    if not pts:
        for o in d.get("obs") or []:
            try:
                pts.append((str(o[0])[:10], float(o[1])))
            except (IndexError, TypeError, ValueError):
                continue
    return sorted(pts), (d.get("name") or d.get("title") or "")


def chg(pts):
    return [(pts[i][0], round(pts[i][1] - pts[i - 1][1], 6)) for i in range(1, len(pts))]


def main():
    import boto3
    from ops_report import report
    ids = sorted(C)
    s3 = boto3.client("s3")
    with report("ops_10388_named_econ_structured") as r:
        prices = json.loads(s3.get_object(Bucket="justhodl-dashboard-live", Key="data/te-feed.json")["Body"].read()).get("prices") or {}
        tv = {}
        body = json.dumps({"symbols": {"tickers": ids, "query": {"types": []}}, "columns": ["close", "description"]}).encode()
        for mk in ("economics2", "global"):
            try:
                d = json.loads(M.get("https://scanner.tradingview.com/%s/scan" % mk, data=body, headers={
                    "Origin": "https://www.tradingview.com", "Referer": "https://www.tradingview.com/", "Content-Type": "application/json"}))
                for row in d.get("data") or []:
                    tv.setdefault(row["s"], row["d"])
            except Exception:  # noqa: BLE001
                pass
        r.kv(rows=len(ids), tv_values=len(tv))

        def one(i):
            code = i.split(":")[1]
            tvv = (tv.get(i) or [None])[0]
            te = prices.get(code) or {}
            tev = M.te_full(te)
            best, notes = None, []
            for target, hows in C[i]:
                try:
                    pts, name = fetch(target)
                except Exception as ex:  # noqa: BLE001
                    notes.append("%s: %s" % (target, repr(ex)[:50]))
                    continue
                if not pts:
                    notes.append("%s: empty" % target)
                    continue
                notes.append("%s: %d obs to %s last %s" % (target, len(pts), pts[-1][0], pts[-1][1]))
                for how in hows:
                    tp0 = chg(pts) if how == "chg" else M.transform(pts, how)
                    for pre in ((1, 0.001) if target.startswith("eia:") and how in (None, "chg") else (1,)):
                        tp = [(d_, v_ * pre) for d_, v_ in tp0]
                        j = M.judge(tp, tvv, te, tev)
                        if j and (best is None or j[0] > best[0]):
                            sc = pre * j[1]
                            best = (j[0], dict({"kind": "route", "target": target, "title": name[:120]}, **({"transform": how} if how else {}),
                                               **({"scale": sc} if sc != 1 else {})), j)
            return i, {"tvv": tvv, "te": te, "best": best, "notes": notes}

        res = {}
        with ThreadPoolExecutor(max_workers=8) as ex:
            for i, v in ex.map(one, ids):
                res[i] = v
                b = v["best"]
                r.log("%s tv=%s te=%s | %s" % (i, v["tvv"], (v["te"] or {}).get("value"),
                                                ("MATCH %s %s" % (json.dumps(b[1])[:120], b[2])) if b else "no match"))
                for n in v["notes"][:4]:
                    r.log("    %s" % n[:150])
        strong = [i for i, v in res.items() if v["best"] and v["best"][0] >= 5]
        some = [i for i, v in res.items() if v["best"] and v["best"][0] >= 3]
        r.kv(strong=len(strong), tv_match=len(some))
        A.embed(r, "m88", res)
        r.ok("%d strong, %d matching TradingView, of %d rows" % (len(strong), len(some), len(ids)))


if __name__ == "__main__":
    main()
