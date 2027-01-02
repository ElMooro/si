#!/usr/bin/env python3
"""ops 14837 - READ-ONLY. For US tickers that stopped: did the company take a new ticker (FMP's own list of symbol changes, a source already
paid for)? And foreign listings asked again under Yahoo's own spelling, with the dot kept."""
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import json
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "aws" / "ops"), str(ROOT / "aws" / "shared")]
from managed_secret import managed_secret  # noqa: E402
from ops_report import report  # noqa: E402
P = "https://justhodl-data-proxy.raafouis.workers.dev"
H = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/131 Safari/537.36 jh-ops", "Origin": "https://justhodl.ai", "Referer": "https://justhodl.ai/"}
DEAD = """ABQI ADR AEMB AGOV AHI AMOM AMRK ARI ASET ASOXN AVB BANK BANKT BDEA BDEF BJK BK BKO BKSB BKX BKXTR BRK BSBE BSCE BSDE BSJKM BSJKO BSJKR BSJKS BSJKU BTOP BXEF BXM BXN BXNTU BXRC BXTW BYC CACG CAGRN CCO CEIX CHII CIL CLLR CLLZ CLTL CN COOP CPH CRV CTLT CYA DAA DATTR DDA DJS DRB DRBG DRBGN DRBGT DRBN DRBST DRBTR DUDE DUX DWAEM DWAMV DWAMY DWBM DWCC DWIDX DWTY DYNC EAOA EAOK EAOR EFS EGPT EMFM EMTL EQR ERM ESGST ESHY ETHM EUI EVZ EWGS FIBR FILL FM FMSRX FUMTR GBF GBKX GBKXN GBKXT GENY GERM GLCN GREI GVZ GXTG HDAW HGD HGX HUV HXRTR HYLD HYXU IBHY IEME ILR INZY IPG IRX.P ISDX ISZE IUTBF IWFL IWTR IXCO IXF IXFTR IXIC JNPR JPV JXY K KDX KDY KHYB KIXTR KRX KRXTR KRZ KSXTR KVUE KW LOVOL LVDAN LVDAT MATIC MCRO MDAIW MIV MMEDV MRAD MRINQ MTUL MVH MXS NAPM NCID NCPXN NCXN NDX NDXE NDXL NDXT NDXX NETR NETX NGE NGXT NPIN NQBUY NQCRD NQCZN NQDK NQDMT NQDOG NQEM NQEMT NQFI NQFIN NQFIT NQGI NQGIN NQGIT NQGM NQGS NQHK NQHKN NQHKT NQIN NQIT NQJPN NQMA NQMAN NQNAT NQTW NQUSB NQUSL NQUSM NQUSS NTQX NTTR NUSI NUTR NXTQ NXTR NYA NYDTB OET OFIN OMH OSV OSX OVX PBS PEPE PHB PIN PLAT PLTS PLW PSKY PSTG PTLT QAGR QAUTO QCLR QED QFNX QGLD QGLDI QIV QMI QNET QRVO QUSOI RCMP RGI RGLRX RMGFX RNLC RNSC ROSS RVX RXM SBTU SDEX SDM SET SFIG SHKBF SISB SISE SISIN SISM SISR SISRE SIST SISUT SISV SIXI SIXU SJIJ SKEW SMLCW SOX SPAK SPRI SPXB SRVIX STLG SUPL SVRPO SX SZNE TDEX TICK TRAN UKS USBF UTY VAEEM VBEEM VFLQ VIX VJW VMILM VMUSM VOLI VOLS VRO VVIX VWB VXD VXEEM VXFWA VXHYG VXN VXST VXTLT WBD WFHY WFIG WGRO WPEM WPS X XAI XAU XBS XCMP XHGX XII XNBI XNDXL XOSX XQC XRLV XSOX XSR XSV XTKG XTRSF XUTY XXAU YLDA""".split()
RETEST = """000013.SS 000028.SS 000050.SS 000051.SS 000057.SS 000059.SS 000061.SS 000063.SS 000070.SS 000073.SS 000074.SS 000076.SS 000079.SS 000093.SS 000115.SS 000146.SS 000148.SS 000161.SS 000806.SS 000918.SS 000942.SS 000948.SS 000971.SS 000982.SS 000984.SS 01D9.BE 0252.BE 0255.BE 025L.BE 0BYQ.BE 0E41.L 0I7N.DE 0I7N.MU 0V1I.BE 0V1I.DE 0V1J.DE 1FUC.BE 313E.BE 388.HK 399233.SZ 399370.SZ 399376.SZ 399415.SZ 399481.SZ 399983.SS 4RT6.DE 930606.SS 930928.SS 931393.SS 931479.SS 931522.SS 931593.SS 931695.SS 931802.SS ABD3.DE ABD4.DE ABD6.DE AENA.MC AEX.AS AEXEW.AS AGEB.AS AGG.NZ AGGU.L AHYE.MI AIR.AS ALASI.AS ATX.VI AW45.DE AW4E.DE AXUSC.AS B3FT.MU BANK.AS BBCK.DE BE3B.DE BEL20.AS BK0J.BE BND.TO BNEW.AS BNEWE.AS BNP.DE BRFI.L BUYB.AS BUYB.L BUYB.MI BYQG.DE BYQJ.DE C1000P.SW C8300P.SW CACEW.AS CESCPD.SS CNB.AS COMAEE.MI CORP.MI CRP.AS CRPA.L CRPE.MI CRU.VI DBZB.DE DI4A.DE DX2Z.DU DX2Z.MU DXSZ.DE E100.AS EAGG.AS ECBC.DE EF80.AS EFNL.MX EMAB.DE EMHY.MX EMSM.L ENFAM.AS ERGBP.AS EUCO.AS EUCO.MI EUHA.DE EUHI.DE EUHI.MI EUNW.DE EXXW.DE F7RE.DE F7RE.MU F7RT.DE F7RT.DU FEFZ2025.AS FEOZ2025.AS FGGE.TO FGMZ.DE FH4I.DE FH5B.DE FHQI.DE FJ25.DE FJ2B.DE FJ2F.DE FLCI.TO FM.MX FRTPR.AS G4ND.DE GCVB.SW GFEA.DE GGW2.DE GIUZ.DE GNAT.DU GOAI.MI GSY.TO H11080.SS H11081.SS H11082.SS H11083.SS H11084.SS H11085.SS H11086.SS H2Z7.DE H30531.SS HEAT.L HGVE.L HGVG.L HGVU.L HIGH.L HYLE.DE IAAA.L IBC.MC IBCQ.DE IBCS.DE IGLA.L IGLO.L IQEC.AS IRX.P ISQR.BE IUGZ.DE IX0001.TW JHSH.DE JHSX.BE JHSX.DE JHSX.MU JNKE.AS JNKE.L JPMB.MX JSGM.DE JSGN.DE JSGW.DE JSGW.DU JYJ0.DE KOSPI.KS KOSPI200.KS LYQS.DE MDAX.DE MI90.DE MI91.DE MI94.DE MI9P.DE MOOC.AS MSJK.DE MTH.AS N100.AS NBDG.L NESN.SW NIFTY.NS OD7C.DE ODEF.DE OMXC20.CO OMXC25.CO OMXH25.HE OMXS30.ST OSXF.DE OXN3.DE P3WC.BE PAP.TW PSFE.DE QCA2.MU RABO.AS RAIAD.SW RMS.AS RORA.AS RUEDIG.SW SAAA.L SC300.TW SCNY.L SENSEX.BO SEUC.AS SGLU.AS SMI.SW TAIEX.TW TDXP.DE TOPIX.T TOPIXB.T TPXLVG.T TSX.TO TXBE.TO TXEW.TO TXGE.TO TXIE.TO TXOE.TO UIMC.DE VECP.L VECP.MI VEU.MX VFEM.L VGEJ.DE VGT.MX VJPN.L VMO.TO VTCCBP.SW VTCCBT.SW VTCCBY.SW VUCP.L VUCP.MI VUG.MX VUTY.L VWO.MX VWOB.MX VWRL.AS VWRL.L WT.T WT01.DE WYD6.DE XBAE.DE XBAG.DE XBJF.DE XBLC.L XGSG.L XGSI.L XIG.TO XISB.JK XJSE.MI XR5U.BE XR5U.DE XR5U.MU XSFD.L XSFR.L XSFR.MI XU86.DE XUTD.DE YF5L.DE ZCM.TO ZLC.TO ZPJS.DE ZPRC.DE""".split()


def get(u, h=None):
    try:
        with urllib.request.urlopen(urllib.request.Request(u, headers=h or {}), timeout=60) as x:
            return json.loads(x.read())
    except urllib.error.HTTPError as e:
        return {"http": e.code}
    except Exception as e:  # noqa: BLE001
        return {"http": type(e).__name__}


def yahoo(s):
    j = get(P + "/yf-ohlc?symbol=%s&range=max&interval=1mo&nowarehouse=1" % urllib.parse.quote(s, safe=""), H)
    b = j.get("bars") or []
    d = [time.strftime("%Y-%m", time.gmtime(x["time"])) for x in (b[:1] + b[-1:])]
    return "%s,%d,%s" % (s, len(b), ",".join(d))


def main():
    with report("ops_14837_changed_tickers") as r:
        r.heading("ops 14837 - changed tickers and foreign listings")
        key = managed_secret(("FMP_KEY", "FMP_API_KEY"), ("/justhodl/fmp/api-key",))
        F = "https://financialmodelingprep.com/stable/"
        ch = get(F + "symbol-change?invalid=false&limit=10000&apikey=" + key)
        r.log("changes listed: %s" % (len(ch) if isinstance(ch, list) else ch))
        rows = sorted(ch if isinstance(ch, list) else [], key=lambda x: str(x.get("date")))
        if rows:
            r.log("from %s to %s" % (rows[0]["date"], rows[-1]["date"]))
        dead = set(DEAD)
        for x in rows:
            if x.get("oldSymbol") in dead:
                r.log("CH %s > %s | %s | %s" % (x["oldSymbol"], x["newSymbol"], x["date"], x.get("companyName")))
        got = []
        for p in range(0, 30):
            d = get(F + "delisted-companies?page=%d&limit=100&apikey=" % p + key)
            if not isinstance(d, list) or not d:
                break
            got += d
        r.log("delisted rows %d, back to %s" % (len(got), min([str(x.get("delistedDate")) for x in got] or ["-"])))
        for x in got:
            if x.get("symbol") in dead:
                r.log("DL %s | %s | %s" % (x["symbol"], x.get("companyName"), x.get("delistedDate")))
        with ThreadPoolExecutor(5) as ex:
            r.log("ROWS " + "|".join(ex.map(yahoo, RETEST)))
    return 0


if __name__ == "__main__":
    sys.exit(main())
