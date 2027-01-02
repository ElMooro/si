- `23:59:20` ✅ the engine is deployed (2026-12-21T23:57:19.000+0000)
- `23:59:20` schedule cron(20 13 * * ? *) UTC ENABLED
**Status:** success  
**Duration:** 33.9s  
**Finished:** 2026-12-21T23:59:52+00:00  

## Log
- `23:59:22` ✅ bucket schedule manifest now says cron(20 13 * * ? *)
- `23:59:22` ✅ daily at 13:20 UTC, enabled
## first log

- `23:59:37` run: {"day": "2026-12-21", "logged": "2026-12-21-1", "log_calls": 3091, "counts": {"calls": 3091, "open": 3091, "closed": 0, "graded": 0, "right": 0, "no_price": 0, "lists": 57}, "chain": {"ok": true, "broken_at": null, "checked": 1}, "headline": "3,091 calls logged. The first close after the first log has not printed yet, so nothing has a result.", "as_of": "2026-12-18", "status": {"strict_now": "empty", "best_rule": "empty"}, "n": {"best_trades": 10, "dec_buy": 1, "dec_sell": 8, "sec_buy": 3, "sec_sell": 3, "strict_now": 0, "strict_fit": 2, "lean_buy": 1335, "cs_buy": 1, "cs_sell": 35, "pm_vmq": 101, "pm_high52": 100, "pm_lowbeta": 100, "pm_def": 100, "pm_resmom": 100, "pm_indmom": 81, "pm_nsi": 100, "pm_agr": 100, "pm_magic": 68, "pm_qmj": 101, "pm_com_val": 6, "pm_com_mom": 6, "pm_country": 6, "pm_sector": 4, "pm_gem": 1, "opp": 63, "theme_hot": 5, "theme_etf": 25, "theme_stk": 40, "ap_stk": 40, "ap_ast": 5, "rb_assets": 5, "rb_sectors": 5, "rb_etfs": 5, "rb_stocks": 5, "sell_now": 12, "sell_watch": 509}, "coverage": {"symbols": 1993, "from_yahoo": 32, "yahoo": ["AVAX-USD", "BGL", "BRLUSD=X", "BTC-USD", "BZAI", "CABA", "CABO", "CNYUSD=X", "CT=F", "CYPH", "DCX", "ETH-USD", "FAMI", "HCAI", "HO=F", "INRUSD=X", "JUNS", "KC=F", "KRWUSD=X", "LVWR", "MAHMF", "MXNUSD=X", "NIVF", "NOKUSD=X", "SOL-USD", "TROO", "WFF", "WIMI", "XHG", "XRP-USD", "YSXT", "ZNB"], "problems": {"FRN": "no price (HTTPError from query1.finance.yahoo.com)"}, "bank": {"equity_read": 1976, "equity_missing": 2, "crypto_read": 0, "crypto_missing": 0, "split_months_read": 1, "fetch_heads": 3, "errors": 0}}, "notes": [], "elapsed": 14.8, "dry": false, "bytes": [30715, 17080]}
- `23:59:37` ✅ the first log part was written: 2026-12-21-1 with 3091 calls
- `23:59:51` second run: {"logged": null, "log_calls": 0, "counts": {"calls": 3091, "open": 3091, "closed": 0, "graded": 0, "right": 0, "no_price": 0, "lists": 57}, "chain": {"ok": true, "broken_at": null, "checked": 1}, "notes": [], "elapsed": 14.0, "status": {"strict_now": "empty", "best_rule": "empty"}}
- `23:59:51` ✅ the second run changed no logged call
- `23:59:51` ✅ the log is unbroken
## what was logged

- `23:59:51` log parts: ['live-scorecard-bank/log/2026-12-21-1.json.gz']
- `23:59:52` logged at 2026-12-21T23:59:22+00:00, engine 1.0.0, prev None
- `23:59:52` ap_ast         read       5 calls: BIL 12-21@91.58, XLV 12-21@178.08, UUP 12-21@29.69, KRWUSD=X 12-21@0.000751, CNYUSD=X 12-21@0.149345
- `23:59:52` ap_stk         read       40 calls: CB 12-21@355.37, UDR 12-21@37.19, HIG 12-21@125.59, CINF 12-21@177.13, MTB 12-21@188.05, ACGL 12-21@100.78, INVH 12-21@27.12, GL 12-21@140.37, TRV 12-21@379.08, PFE 12-21@26.11, AIZ 12-21@300.49, PNC 12-21@200.17, KEY 12-21@17.98, AIG 12-21@75.28
- `23:59:52` best_rule      empty      share None, in Treasury bills: the market regime reads risk off{}
- `23:59:52` best_trades    read       10 calls: UUP 12-21@29.69, VNQ 12-21@95.44, XLP 12-21@87.26, EWG 12-21@39.96, SCHD 12-21@34.19, XLV 12-21@178.08, XBI 12-21@158.12, CIBR 12-21@118.0, EOG 12-21@143.57, CF 12-21@110.9
- `23:59:52` blead          read       share 1.0, On: high beta is running while leaders go sideways
- `23:59:52` credit         read       share 0.5, Widening: spreads above their 1-year average
- `23:59:52` cs_buy         read       1 calls: UUP 12-21@29.69
- `23:59:52` cs_sell        read       35 calls: FXF 12-21@101.5, FXE 12-21@98.72, FXC 12-21@67.97, SLV 12-21@37.9, FXY 12-21@56.65, GLD 12-21@331.29, BTC-USD 12-21@44978.621094, FXB 12-21@122.835, EWH 12-21@21.48, ETH-USD 12-21@1485.619995, HYG 12-21@76.17, EMB 12-21@89.69, CPER 12-21@32.64, FXA 12-21@64.29
- `23:59:52` cusum          read       share 0.5, Downward break: hold half
- `23:59:52` dec_buy        read       1 calls: TLT 12-21@79.98
- `23:59:52` dec_sell       read       8 calls: GLD 12-21@331.29, EEM 12-21@57.54, QQQ 12-21@677.99, CPER 12-21@32.64, SPY 12-21@731.48, EFA 12-21@98.63, USO 12-21@137.94, BTC-USD 12-21@44978.621094
- `23:59:52` dec_spy        read       share 0.0, Reduce
- `23:59:52` gate           read       share 0.0, Closed: 11 of 17 market rules pass
- `23:59:52` hmm            read       share 0.5, Stressed: half exposure
- `23:59:52` lean_buy       read       1335 calls: IHS 12-21@8.51, DHC 12-21@8.26, CZR 12-21@29.5, ZIM 12-21@33.12, CURB 12-21@29.41, PRCT 12-21@30.14, RPD 12-21@20.63, COLL 12-21@25.99, OBIO 12-21@8.795, CRMD 12-21@5.95, PYXS 12-21@2.08, WDC 12-21@366.45, VTR 12-21@90.31, CSGP 12-21@33.13
- `23:59:52` lean_mkt       read       share 1.0, On: score 65.6, on from 40
- `23:59:52` liq            read       share 1.0, Rising: hold the week after a 4-week rise
- `23:59:52` macro          read       
- `23:59:52` opp            read       63 calls: KO 12-21@92.78, EWL 12-21@61.54, CVX 12-21@204.29, MA 12-21@658.99, MRK 12-21@136.08, ABBV 12-21@287.33, COST 12-21@1030.56, AAPL 12-21@342.01, SOYB 12-21@27.15, UUP 12-21@29.69, KRWUSD=X 12-21@0.000751, LLY 12-21@1314.47, XLE 12-21@60.54, LQD 12-21@102.97
- `23:59:52` pb_bl_balanced read       {"BTC-USD": 0.0155, "DBC": 0.15, "EEM": 0.1084, "EFA": 0.0853, "HYG": 0.0372, "IWM": 0.085, "QQQ": 0.0267, "SPY": 0.1866, "VNQ": 0.0745}
- `23:59:52` pb_bl_cautious read       {"DBC": 0.1413, "EEM": 0.0249, "GLD": 0.0016, "HYG": 0.1279, "IEF": 0.1014, "IWM": 0.0175, "QQQ": 0.0142, "SPY": 0.1009, "TIP": 0.1309, "VNQ": 0.0394}
- `23:59:52` pb_bl_growth   read       {"BTC-USD": 0.0286, "DBC": 0.15, "EEM": 0.1707, "EFA": 0.1512, "IWM": 0.1421, "QQQ": 0.0776, "SPY": 0.164, "VNQ": 0.1158}
- `23:59:52` pb_bl_score    read       {"DBC": 0.15, "EEM": 0.1834, "EFA": 0.0811, "IWM": 0.1032, "QQQ": 0.0115, "SPY": 0.182, "VNQ": 0.0481}
- `23:59:52` pb_erc         read       {"BTC-USD": 0.0238, "DBC": 0.1087, "EEM": 0.0509, "EFA": 0.052, "GLD": 0.071, "HYG": 0.1056, "IEF": 0.12, "IWM": 0.0429, "LQD": 0.0846, "QQQ": 0.0438, "SPY": 0.0526, "TIP": 0.1359, "TLT": 0.0633, "VNQ": 0.0448}
- `23:59:52` pb_hrp         read       {"BTC-USD": 0.0066, "DBC": 0.0704, "EEM": 0.0313, "EFA": 0.0328, "GLD": 0.0607, "HYG": 0.133, "IEF": 0.1245, "IWM": 0.0208, "LQD": 0.1076, "QQQ": 0.0394, "SPY": 0.0373, "TIP": 0.2731, "TLT": 0.0342, "VNQ": 0.0282}
- `23:59:52` pm_agr         read       100 calls: DD 12-21@150.61, FTV 12-21@64.38, ECHO 12-21@102.12, DLTR 12-21@145.5, BAX 12-21@25.76, LEN 12-21@62.88, LUV 12-21@42.2, MRNA 12-21@245.66, HAS 12-21@105.07, SBUX 12-21@103.44, ON 12-21@71.07, IFF 12-21@79.08, VTRS 12-21@19.59, GIS 12-21@30.07
- `23:59:52` pm_com_mom     read       6 calls: HO=F 12-21@3.3736, BNO 12-21@59.38, USO 12-21@137.94, UGA 12-21@116.64, CT=F 12-21@89.43, CANE 12-21@10.71
- `23:59:52` pm_com_val     read       6 calls: CT=F 12-21@89.43, WEAT 12-21@20.35, CORN 12-21@17.09, USO 12-21@137.94, UGA 12-21@116.64, SOYB 12-21@27.15
- `23:59:52` pm_country     read       6 calls: EWY 12-21@126.89, EWJ 12-21@89.44, EWA 12-21@26.48, EWL 12-21@61.54, ASHR 12-21@29.15, SPY 12-21@731.48
- `23:59:52` pm_def         read       100 calls: VRSN 12-21@332.69, EOG 12-21@143.57, REGN 12-21@1029.86, ZBH 12-21@102.88, KHC 12-21@23.54, XOM 12-21@155.9, CF 12-21@110.9, OXY 12-21@50.98, APA 12-21@40.82, CMCSA 12-21@26.23, MRK 12-21@136.08, BDX 12-21@207.25, COP 12-21@132.37, HST 12-21@23.85
- `23:59:52` pm_gem         read       1 calls: SPY 12-21@731.48
- `23:59:52` pm_high52      read       100 calls: A 12-21@186.86, AMGN 12-21@470.13, AMT 12-21@199.07, ANET 12-21@230.67, AWK 12-21@151.5, BIIB 12-21@297.38, CBOE 12-21@368.13, CDW 12-21@183.93, CSCO 12-21@131.5, DGX 12-21@268.34, EW 12-21@105.85, HUM 12-21@439.84, LH 12-21@380.49, LYV 12-21@190.85
- `23:59:52` pm_indmom      read       81 calls: APA 12-21@40.82, BKR 12-21@48.08, COP 12-21@132.37, CVX 12-21@204.29, DVN 12-21@42.06, EOG 12-21@143.57, EQT 12-21@46.35, EXE 12-21@81.83, FANG 12-21@171.13, FSLR 12-21@153.15, HAL 12-21@30.06, KMI 12-21@33.1, MPC 12-21@362.5, OKE 12-21@91.18
- `23:59:52` pm_lowbeta     read       100 calls: AKAM 12-21@119.34, PANW 12-21@493.26, OKTA 12-21@224.23, AVGO 12-21@399.79, FTNT 12-21@195.13, VRSN 12-21@332.69, CRWD 12-21@256.12, T 12-21@23.57, BIIB 12-21@297.38, FFIV 12-21@453.54, NOW 12-21@78.59, P 12-21@137.17, DDOG 12-21@204.14, TWLO 12-21@178.33
- `23:59:52` pm_magic       read       68 calls: ADBE 12-21@202.61, SNDK 12-21@91.85, CLX 12-21@104.45, FISV 12-21@48.72, IT 12-21@170.57, SOLV 12-21@87.78, FICO 12-21@614.04, BKNG 12-21@151.25, MKC 12-21@45.56, MU 12-21@800.0, BMY 12-21@55.75, ACN 12-21@218.71, INTU 12-21@276.47, NVR 12-21@4834.72
- `23:59:52` pm_nsi         read       100 calls: SKYD 12-21@8.44, APTV 12-21@37.59, GM 12-21@91.43, AIG 12-21@75.28, LUV 12-21@42.2, DVA 12-21@161.62, MGM 12-21@33.13, MPC 12-21@362.5, BALL 12-21@62.71, CF 12-21@110.9, FTV 12-21@64.38, KR 12-21@67.39, HCA 12-21@492.43, EBAY 12-21@99.05
- `23:59:52` pm_qmj         read       101 calls: INCY 12-21@116.26, BKNG 12-21@151.25, ABNB 12-21@185.18, GOOG 12-21@285.87, LULU 12-21@89.94, GOOGL 12-21@290.16, MA 12-21@658.99, DECK 12-21@75.68, ADBE 12-21@202.61, ULTA 12-21@611.43, EOG 12-21@143.57, REGN 12-21@1029.86, META 12-21@722.49, INTU 12-21@276.47
- `23:59:52` pm_resmom      read       100 calls: MRNA 12-21@245.66, TGT 12-21@159.19, MPC 12-21@362.5, PPG 12-21@115.28, PSX 12-21@248.6, OKTA 12-21@224.23, APA 12-21@40.82, VLO 12-21@360.98, HST 12-21@23.85, BDX 12-21@207.25, DOW 12-21@26.11, MDLZ 12-21@62.71, LYB 12-21@47.3, BIIB 12-21@297.38
- `23:59:52` pm_sector      read       4 calls: XLE 12-21@60.54, XLV 12-21@178.08, XLP 12-21@87.26, XLB 12-21@48.85
- `23:59:52` pm_vmq         read       101 calls: EOG 12-21@143.57, CF 12-21@110.9, APA 12-21@40.82, CMCSA 12-21@26.23, DVN 12-21@42.06, HST 12-21@23.85, VRSN 12-21@332.69, COP 12-21@132.37, HAL 12-21@30.06, MO 12-21@75.8, EG 12-21@391.17, OXY 12-21@50.98, CHTR 12-21@174.92, FDS 12-21@302.8
- `23:59:52` rb_assets      read       5 calls: VNQ 12-21@95.44, UUP 12-21@29.69, SPY 12-21@731.48, SHY 12-21@81.05, IJH 12-21@71.32
- `23:59:52` rb_etfs        read       5 calls: SCHD 12-21@34.19, XLV 12-21@178.08, DGRO 12-21@78.13, VONV 12-21@110.57, XLRE 12-21@43.94
- `23:59:52` rb_sectors     read       5 calls: XLP 12-21@87.26, XLV 12-21@178.08, XLU 12-21@42.84, XLRE 12-21@43.94, XLI 12-21@166.8
- `23:59:52` rb_stocks      read       5 calls: WEC 12-21@114.95, SO 12-21@92.14, DTE 12-21@133.11, D 12-21@65.48, ED 12-21@114.75
- `23:59:52` rv_risk        read       share 0.0, Risk off
- `23:59:52` score_spx      read       share 0.0, Sell: the S&P 500 scores in the bottom 30% of its history
- `23:59:52` sec_buy        read       3 calls: VNQ 12-21@95.44, XLV 12-21@178.08, XLP 12-21@87.26
- `23:59:52` sec_sell       read       3 calls: XLY 12-21@117.51, XLI 12-21@166.8, XLU 12-21@42.84
- `23:59:52` sell_now       read       12 calls: SLV 12-21@37.9, USO 12-21@137.94, PPLT 12-21@11.97, DBC 12-21@28.46, DBA 12-21@25.78, CPER 12-21@32.64, FXF 12-21@101.5, UNG 12-21@10.17, FXY 12-21@56.65, FXE 12-21@98.72, FXB 12-21@122.835, FXA 12-21@64.29
- `23:59:52` sell_watch     read       509 calls: SPY 12-21@731.48, AAPL 12-21@342.01, GOOGL 12-21@290.16, NVDA 12-21@141.44, MSFT 12-21@458.76, AVGO 12-21@399.79, LLY 12-21@1314.47, WMT 12-21@121.66, MU 12-21@800.0, AMD 12-21@504.94, JPM 12-21@305.93, XOM 12-21@155.9, JNJ 12-21@254.43, ABBV 12-21@287.33
- `23:59:52` strict_fit     read       2 calls: IHS 12-21@8.51, DHC 12-21@8.26
- `23:59:52` strict_now     empty      0 calls: share None, no strict buys while the market gate is closed
- `23:59:52` theme_etf      read       25 calls: BUG 12-21@60.46, HACK 12-21@150.75, CIBR 12-21@118.0, BOAT 12-21@49.2, GNOM 12-21@64.8127, IBB 12-21@220.98, PPH 12-21@115.05, PHO 12-21@75.16, IHI 12-21@56.44, FDN 12-21@283.22, VEGI 12-21@41.81, INDA 12-21@52.64, XRT 12-21@84.45, IHE 12-21@102.89
- `23:59:52` theme_hot      read       5 calls: CIBR 12-21@118.0, BOAT 12-21@49.2, XBI 12-21@158.12, PHO 12-21@75.16, IHI 12-21@56.44
- `23:59:52` theme_stk      read       40 calls: QLYS 12-21@233.96, ANF 12-21@179.61, S 12-21@34.05, OKTA 12-21@224.23, PTC 12-21@196.57, FTNT 12-21@195.13, NTSK 12-21@38.73, GKOS 12-21@275.0, PANW 12-21@493.26, CHKP 12-21@177.69, EXEL 12-21@68.01, CRWD 12-21@256.12, AMGN 12-21@470.13, INSW 12-21@103.97
- `23:59:52` trend_spx      read       share 0.0, Below its 10-month average: bills under the rule
- `23:59:52` vrp            read       share 0.0, Step out of the S&P 500 (VIX under the GARCH forecast)
- `23:59:52` vts            read       share 1.0, Normal: VIX under the 3-month VIX
- `23:59:52` macro: [{"call": "down", "h": 3, "hist": "cuts risk", "id": "risk", "label": "Risk off", "name": "Risk", "outcome": "S&P 500 return minus 3-month bills over the next 3 months", "p_up": 45.4, "score": -0.301}, {"base": {"INDPRO": ["2026-11-01", 1.841], "PAYEMS": ["2026-11-01", 0.4796]}, "call": "mixed", "h": 6, "hist": "weak edge", "id": "growth", "label": "Growth steady", "name": "Growth", "outcome": "Industrial production and payrolls growth (12-month) six months of data later", "p_up": 46.1, "score": -0.043}, {"base": {"CPIAUCSL": ["2026-11-01", 3.7325]}, "call": "down", "h": 6, "hist": "edge", "id": "inflation", "label": "Disinflation", "name": "Inflation", "outcome": "CPI inflation (12-month) six months of data later", "p_up": 15.6, "score": -0.339}, {"base": {"NFCI": ["2026-12-11", -0.433]}, "call": "down", "h": 3, "hist": "no edge", "id": "liquidity", "label": "Liquidity tightening", "name": "Liquidity", "outcome": "Chicago Fed financial conditions index three months later (lower = looser)", "p_up": 47.1, "score": -0.128}, {"base": {"BAMLH0A0HYM2": ["2026-12-18", 3.65]}, "call": "down", "h": 3, "hist": "no edge", "id": "credit", "label": "Credit stress rising", "name": "Credit", "outcome": "ICE BofA US high yield spread three months later (narrower = easing)", "p_up": 41.5, "score": -0.418}, {"base": {"DGS10": ["2026-12-18", 4.98]}, "call": "down", "h": 3, "hist": "no edge", "id": "rates", "label": "Yields falling", "name": "Rates", "outcome": "10-year Treasury yield three months later", "p_up": 45.1, "score": -0.339}, {"call": "none", "h": 3, "hist": "no tested reading", "id": "dollar", "label": "No tested reading", "name": "Dollar", "outcome": "Dollar index three months later", "p_up": null, "score": null}]
- `23:59:52` ✅ calls without a price at the log: [('lean_buy', 'FRN')]
- `23:59:52` headline: 3,091 calls logged. The first close after the first log has not printed yet, so nothing has a result.
- `23:59:52` older: {"graded": 382153, "types": 348, "beat": 138, "best": [{"id": "deep_value", "n": 255, "signals": 255, "right": 0.9098, "lead": 21.041, "first": null, "last": null, "weeks": null}, {"id": "eng:floor-audit", "n": 120, "signals": 40, "right": 0.5, "lead": 15.386, "first": null, "last": null, "weeks": null}, {"id": "smart_money", "n": 1487, "signals": 1487, "right": 0.6611, "lead": 11.013, "first": null, "last": null, "weeks": null}, {"id": "nobrainer_XLE", "n": 138, "signals": 59, "right": 0.558, "lead": 7.178, "first": null, "last": null, "weeks": null}, {"id": "nobrainer_ROBO", "n": 82, "signals": 24, "right": 0.7073, "lead": 5.037, "first": null, "last": null, "weeks": null}, {"id": "attention_distribution", "n": 4435, "signals": 1580, "right": 0.6634, "lead": 4.777, "first": null, "last": null, "weeks": null}, {"id": "attention_crowded", "n": 3127, "signals": 1084, "right": 0.6358, "lead": 4.629, "first": null, "last": null, "weeks": null}, {"id": "crisis_dfii10_vs_gld", "n": 867, "signals": 289, "right": 0.7566, "lead": 4.577, "first": null, "last": null, "weeks": null}, {"id": "nobrainer_BOTZ", "n": 76, "signals": 21, "right": 0.7237, "lead": 4.26, "first": null, "last": null, "weeks": null}, {"id": "eng:capital-return", "n": 465, "signals": 155, "right": 0.6774, "lead": 3.849, "first": null, "last": null, "weeks": null}, {"id": "hp_score", "n": 260, "signals": 141, "right": 0.5346, "lead": 3.639, "first": null, "last": null, "weeks": null}, {"id": "eng:rating-change-clust
- `23:59:52` bytes: [30715, 17080]
- `23:59:52` ✅ the private log is closed to the public (HTTP 403)
