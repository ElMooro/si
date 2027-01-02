"""families - FRED ids that carry a country and a measure in their name, spelled in the publisher's own codes. A mapping is
only a claim: ops 18025 compares every one with FRED's full history, and build_map.py takes it when the numbers are equal,
or when FRED's copy has stopped or lags and the publisher's current figures plainly carry the same series on."""
import re
from datetime import date

ISO = dict(zip("AT AU BE BR CA CH CL CN CO CR CZ DE DK EE ES EZ FI FR GB GR HU ID IE IL IN IS IT JP KR LT LU LV MX NL NO NZ PL PT RU SE SI SK TR US ZA AR TW".split(),
               "AUT AUS BEL BRA CAN CHE CHL CHN COL CRI CZE DEU DNK EST ESP EA20 FIN FRA GBR GRC HUN IDN IRL ISR IND ISL ITA JPN KOR LTU LUX LVA MEX NLD NOR NZL POL PRT RUS SWE SVN SVK TUR USA ZAF ARG TWN".split()))
C2, C3 = "([A-Z]{2})", "([A-Z]{3})"
RULES = [  # FRED's pattern, publisher's file, its key ({c} = country), power of ten to FRED's unit
    (C3 + "LOLITONOSTSAM", "oecd:CLI", "{c}.M.LI.IX._Z.NOR.IX._Z.H", 0), (C3 + "LOLITOAASTSAM", "oecd:KEI", "{c}.M.LI.IX._T.AA._Z", 0), (C3 + "LORSGPNOSTSAM", "oecd:CLI", "{c}.M.RS.IX._Z.NOR.IX._Z.H", 0),
    ("BSCICP03" + C2 + "M665S", "oecd:CLI", "{c}.M.BCICP.IX._Z.AA.IX._Z.H", 0), ("CSCICP03" + C2 + "M665S", "oecd:CLI", "{c}.M.CCICP.IX._Z.AA.IX._Z.H", 0),
    ("BSCICP02" + C2 + "M460S", "oecd:KEI", "{c}.M.BCICP.PB.C.Y._Z", 0), ("CSCICP02" + C2 + "M460S", "oecd:KEI", "{c}.M.CCICP.PB._Z.Y._Z", 0),
    ("BSFGLV02" + C2 + "M460S", "oecd:BTS", "{c}.M.FG.PB.C.Y._Z.C.N", 0), ("BSOBLV02" + C2 + "M460S", "oecd:BTS", "{c}.M.OB.PB.C.Y._Z.C.N", 0),
    (C3 + "PROINDMISMEI", "oecd:KEI", "{c}.M.PRVM.IX.BTE.Y._Z", 0), (C3 + "PRMNTO01IXOBM", "oecd:INDSERV", "{c}.M.PRVM.IX.C.N._Z._Z.N", 0),
    (C3 + "PRINTO01GYSAM", "oecd:KEI", "{c}.M.PRVM.GR.BTE.Y.GY", 0), (C3 + "PRMNTO01GYSAM", "oecd:KEI", "{c}.M.PRVM.GR.C.Y.GY", 0), (C3 + "SLRTTO01GYSAM", "oecd:KEI", "{c}.M.TOVM.GR.G47.Y.GY", 0),
    ("PRINTO01" + C2 + "Q659S", "oecd:KEI", "{c}.Q.PRVM.GR.BTE.Y.GY", 0), ("SLRTTO01" + C2 + "Q659S", "oecd:KEI", "{c}.Q.TOVM.GR.G47.Y.GY", 0), ("PRMNTO01" + C3 + "657S", "oecd:KEI", "{c}.A.PRVM.GR.C.Y.GY", 0),
    ("CPALTT01" + C2 + "M657N", "oecd:KEI", "{c}.M.CP.GR._Z._Z.G1", 0), ("CPALTT01" + C2 + "M659N", "oecd:KEI", "{c}.M.CP.GR._Z._Z.GY", 0), ("CPGRLE01" + C2 + "M659N", "oecd:CPI", "{c}.M.N.CPI.PA._TXCP01_NRG.N.GY", 0),
    ("IR3TIB01" + C2 + "M156N", "oecd:KEI", "{c}.M.IR3TIB.PA._Z._Z._Z", 0), ("IRLTLT01" + C2 + "M156N", "oecd:KEI", "{c}.M.IRLT.PA._Z._Z._Z", 0),
    ("LMUNRLTT" + C2 + "M647S", "oecd:REGUN", "{c}.REG_UNE.PS._Z.Y.S1.M", 0), ("LMUNRRTT" + C2 + "M156S", "oecd:REGUN", "{c}.REG_UNE.PS.G1.Y.S1.M", 0),
    ("MABMM301(EZ|JP)M189S", "oecd:MONAGG", "{c}.M.MABM.XDC._Z.Y._Z._Z.N", 6), ("MANMM101(EZ|JP)M189S", "oecd:MONAGG", "{c}.M.MANM.XDC._Z.Y._Z._Z.N", 6),
    ("NAEXKP01" + C2 + "Q657S", "oecd:KEI", "{c}.Q.B1GQ_Q.GR._T.Y.G1", 0),
    ("XTNTVA01" + C2 + "M667S", "oecd:IMTS", "{c}.W.TB.C.M.USD_EXC.Y.N", 9), ("XTNTVA01" + C2 + "M664S", "oecd:IMTS", "{c}.W.TB.C.M.XDC.Y.N", 9),
    ("XTEXVA01" + C2 + "M664S", "oecd:IMTS", "{c}.W.X.C.M.XDC.Y.N", 9), ("XTEXVA01" + C2 + "M667S", "oecd:IMTS", "{c}.W.X.C.M.USD_EXC.Y.N", 9), ("XTIMVA01" + C2 + "M667S", "oecd:IMTS", "{c}.W.M.C.M.USD_EXC.Y.N", 9),
    ("XTEXVA01" + C2 + "M667N", "oecd:IMTS", "{c}.W.X.C.M.USD_EXC.N.N", 9), ("XTEXVA01" + C2 + "M659S", "oecd:KEI", "{c}.M.EX.GR._T.Y.GY", 0),
    ("LRHUTTTT" + C2 + "M156S", "oecd:UNE", "{c}.UNE_LF_M.PT_LF_SUB._Z.Y._T.Y_GE15._Z.M", 0),
    ("LREM64TT" + C2 + "([MQ])156S", "oecd:LFS", "{c}.EMP_WAP.PT_WAP_SUB._Z.Y._T.Y15T64._Z.{f}", 0), ("LFEMTTTT" + C2 + "([MQ])647S", "oecd:LFS", "{c}.EMP.PS._Z.Y._T.Y_GE15._Z.{f}", 3),
    ("LRUN64TT" + C2 + "([MQ])156S", "oecd:LFS", "{c}.UNE_LF.PT_LF_SUB._Z.Y._T.Y15T64._Z.{f}", 0), ("LRUN64TT" + C3 + "156N", "oecd:LFS", "{c}.UNE_LF.PT_LF_SUB._Z.Y._T.Y15T64._Z.A", 0), ("LRUNTTTT" + C2 + "([MQ])156S", "oecd:LFS", "{c}.UNE_LF.PT_LF_SUB._Z.Y._T.Y_GE15._Z.{f}", 0),
    ("GGGDTA" + C2 + "A188N", "lib:ns-imf-gdp", "lib:ns-imf-gdp/{c}.GGXWDG_NGDP.A", 0)]
ONE = {"DDDI06USA156NWDB": ("wb:GFDD.DI.06", "GFDD.DI.06.USA", 0), "DDDM01USA156NWDB": ("wb:GFDD.DM.01", "GFDD.DM.01.USA", 0), "DDSI02USA156NWDB": ("wb:GFDD.SI.02", "GFDD.SI.02.USA", 0),
       "MKTGNIUSA646NWDB": ("wb:NY.GNP.MKTP.CD", "NY.GNP.MKTP.CD.USA", 0), "SIPOVGINIUSA": ("wb:SI.POV.GINI", "SI.POV.GINI.USA", 0), "SPPOPGROWUSA": ("wb:SP.POP.GROW", "SP.POP.GROW.USA", 0), "FPCPITOTLZGARG": ("wb:FP.CPI.TOTL.ZG", "FP.CPI.TOTL.ZG.ARG", 0),
       "FRBKCLMCIM": ("kcfed:lmci", "Sheet1|Momentum", 0), "IIPUSNETIQ": ("bea_api:IIP", "TSI_IipNetPos_QNSA", 0), "IEABC": ("bea_api:CA", "TSI_ItaBalCurrAcct_QSA", 0), "IEABCP": ("bea_api:KA", "TSI_ItaBalCapAcct_QSA", 0), "IEABCPN": ("bea_api:KAN", "TSI_ItaBalCapAcct_QNSA", 0)}


def target(sid):
    """-> (file, key, power of ten) or None."""
    if sid in ONE:
        return ONE[sid]
    for rx, f, key, k in RULES:
        g = re.fullmatch(rx, sid)
        if g:
            c = g.group(1)
            c = ISO.get(c) if len(c) == 2 else c
            return (f, key.format(c=c, f=g.group(2) if g.re.groups > 1 else ""), k) if c else None
    return None


def verdict(row):
    """equal | carried on | None, from a full comparison {n, eq, corr, raw, f1, d1}: raw = the usual gap in standard deviations."""
    if row["n"] < 5 or row["d1"] < row["f1"]:
        return None
    if row["eq"] >= 0.98 * row["n"]:
        return "equal"
    if row["n"] >= 24 and row["corr"] >= 0.97 and row["raw"] <= 0.12:
        return "carried on"
    gone = (date.fromisoformat(row["d1"]) - date.fromisoformat(row["f1"])).days > 120      # rescaled since FRED's copy stopped: the same line on a new scale
    return "carried on" if gone and row["n"] >= 24 and row["corr"] >= 0.999 and row["raw"] <= 0.25 else None
