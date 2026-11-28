# 7024 - the five other COT readers, the missing prices and the roll, 2026-11-28T23:43+00:00

**Status:** success  
**Duration:** 55.0s  
**Finished:** 2026-11-28T23:43:58+00:00  

## Data

| engines | read_only |
|---|---|
| 5 | True |

## Log
## 1. The five engines: schedules, runs, outputs

- `23:43:04` == cftc-futures-positioning-agent
- `23:43:04`    function: 512 MB, 120 s, python3.12, code changed 2026-10-26T21:19
- `23:43:04`    has a function URL (auth NONE)
- `23:43:04`    rule cftc-cot-weekly-update: cron(48 6 * * ? *) ENABLED | input [None]
- `23:43:24`    runs in 8 days: 90 (by day {'11-21': 7, '11-22': 7, '11-23': 10, '11-24': 7, '11-25': 10, '11-26': 7, '11-27': 12, '11-28': 30}) | error lines 143 | last five: ['11-28 13:31 0.2s 94MB', '11-28 15:47 0.7s 94MB', '11-28 15:48 52.5s 94MB', '11-28 16:35 42.4s 94MB', '11-28 22:08 69.0s 94MB']
- `23:43:24` == justhodl-cftc-deep-view
- `23:43:24`    function: 1024 MB, 300 s, python3.12, code changed 2026-09-09T03:27
- `23:43:25`    rule justhodl-cftc-deep-view-sched: cron(0 21 ? * FRI,SAT *) ENABLED | input [None]
- `23:43:25`    schedule justhodl-cftc-deep-view-fri (group default): cron(0 22 ? * FRI *) DISABLED tz UTC | input {}
- `23:43:29`    runs in 8 days: 3 (by day {'11-21': 1, '11-27': 1, '11-28': 1}) | error lines 0 | last five: ['11-21 21:00 0.2s 93MB', '11-27 21:00 0.3s 93MB', '11-28 21:00 0.2s 93MB']
- `23:43:29` == justhodl-cot-tracker
- `23:43:29`    function: 512 MB, 300 s, python3.12, code changed 2026-11-21T18:02
- `23:43:29`    rule justhodl-cot-tracker-weekly: cron(1 22 ? * FRI *) ENABLED | input [None]
- `23:43:29`    schedule cot-tracker-sched (group default): cron(0 22 ? * FRI *) DISABLED tz UTC | input None
- `23:43:32`    runs in 8 days: 1 (by day {'11-27': 1}) | error lines 0 | last five: ['11-27 22:01 2.0s 113MB']
- `23:43:32` == justhodl-cot-feed
- `23:43:32`    function: 512 MB, 300 s, python3.12, code changed 2026-07-31T21:12
- `23:43:32`    schedule cot-feed-daily (group default): cron(45 11 * * ? *) ENABLED tz UTC | input {}
- `23:43:37`    runs in 8 days: 8 (by day {'11-21': 1, '11-22': 1, '11-23': 1, '11-24': 1, '11-25': 1, '11-26': 1, '11-27': 1, '11-28': 1}) | error lines 0 | last five: ['11-24 11:47 123.1s 97MB', '11-25 11:46 75.4s 97MB', '11-26 11:47 114.4s 97MB', '11-27 11:48 162.9s 97MB', '11-28 11:48 155.2s 97MB']
- `23:43:37` == justhodl-crypto-cot
- `23:43:37`    function: 256 MB, 60 s, python3.12, code changed 2026-06-28T05:17
- `23:43:37`    schedule crypto-cot-sched (group default): cron(0 21 * * ? *) ENABLED tz UTC | input None
- `23:43:42`    runs in 8 days: 8 (by day {'11-21': 1, '11-22': 1, '11-23': 1, '11-24': 1, '11-25': 1, '11-26': 1, '11-27': 1, '11-28': 1}) | error lines 0 | last five: ['11-24 21:00 7.9s 94MB', '11-25 21:00 2.4s 94MB', '11-26 21:00 7.4s 94MB', '11-27 21:00 4.2s 94MB', '11-28 21:00 5.5s 94MB']
- `23:43:42` -- outputs
- `23:43:43`    data/cftc-all-cache.json           87.3 KB, written 2026-11-27 16:57 (1.3 days ago)
- `23:43:43`    data/cftc-deep-view.json           11.8 KB, written 2026-11-28 21:00 (0.1 days ago)
- `23:43:43`    data/cot-extremes.json             0.2 KB, written 2026-11-28 21:00 (0.1 days ago)
- `23:43:43`    screener/cot-latest.json           191.3 KB, written 2026-11-27 22:01 (1.1 days ago)
- `23:43:43`    data/cot-feed.json                 32.1 KB, written 2026-11-28 11:48 (0.5 days ago)
- `23:43:43`    data/crypto-cot.json               1.4 KB, written 2026-11-28 21:00 (0.1 days ago)
- `23:43:43`    data/crypto-cot-history.json       2.3 KB, written 2026-11-28 21:00 (0.1 days ago)
- `23:43:43`    data/tv-watchlists.json            491.7 KB, written 2026-08-24 19:40 (96.2 days ago)
- `23:43:43`    agent cache: cached_at 2026-11-27T16:57:31.971274Z, 29 contracts, by report {'tff': 15, 'disagg': 14}, newest report dates {'2026-11-17': 29}, weeks kept [7]
- `23:43:43`    data/cftc-deep-view.json keys: {'engine': 'cftc-deep-view', 'version': '1.0.0', 'generated_at': '2026-11-28T21:00:20.024483+00:00', 'state': 'NORMAL_POSITIONING', 'n_contracts_analyzed': 0, 'risk_appetite': None, 'n_extremes': 0, 'n_divergences': 0, 'top_divergences': 'list', 'top_extremes': 'list', 'all_contract_analyses': 'list', 'smart_money_map': 'dict', 'methodology': 'dict', 'academic_basis': 'list'}
- `23:43:43`    data/crypto-cot.json keys: {'generated_at': '2026-11-28T21:00:49Z', 'version': '1.0', 'btc': 'dict', 'eth': 'dict', 'interpretation': 'Asset managers net LONG while leveraged funds net SHORT — the ETF-era cash-and-carry footprint (institutions accumulating, hedge funds harvesting basis).', 'history_n': 22, 'duration_s': 5.5, 'sources': 'list'}
## 2. The COT tracker's vendor copy against the bank (legacy, futures only)

- `23:43:43` bank: phase STEADY, reports ['disagg', 'legacy', 'tff']
- `23:43:44` tracker document: generated 2026-11-27T22:01:34.898659+00:00, latest report 2026-11-17, 61 contracts, window {'from': '2026-05-11', 'to': '2026-11-27'}
- `23:43:44` matched to a bank market by the CFTC's own market name: 61 of 61; equal on open interest and three position columns: 61
- `23:43:44`    not matched by name: []
- `23:43:44`    map: HG=085692|METALS ZL=007601|GRAINS HRC=192651|METALS PL=076651|METALS VX=1170E1|INDICES SI=084691|METALS GC=088691|METALS NG=023651|ENERGIES
- `23:43:44`    map: ZB=020601|FINANCIALS NGI=023391|ENERGIES EURGBP=299741|CURRENCIES S6=092741|CURRENCIES MNQ=209747|INDICES CT=033661|SOFTS ZO=004603|GRAINS A6=232741|CURRENCIES
- `23:43:44`    map: ZR=039601|GRAINS PA=075651|METALS MWP=191693|METALS CL=067651|ENERGIES OJ=040701|SOFTS MES=13874U|INDICES J6=097741|CURRENCIES KE=001612|GRAINS
- `23:43:44`    map: E6=099741|CURRENCIES B6=096742|CURRENCIES GM=088695|METALS CC=073732|SOFTS M6=095741|CURRENCIES ZC=002602|GRAINS EW=33874A|INDICES BT=133741|CURRENCIES
- `23:43:44`    map: D6=090741|CURRENCIES UD=020604|FINANCIALS CLF=06765A|ENERGIES ZW=001602|GRAINS T6=122741|CURRENCIES LE=057642|MEATS KC=083731|SOFTS QR=239742|INDICES
- `23:43:44`    map: GF=061641|MEATS SB=080732|SOFTS ZS=005602|GRAINS HE=054642|MEATS ZK=025651|ENERGIES HO=022651|ENERGIES ZQ=045601|FINANCIALS DL=052641|MEATS
- `23:43:44`    map: ZN=043602|FINANCIALS N6=112741|CURRENCIES YM=124603|INDICES ZT=042601|FINANCIALS BZ=06765T|ENERGIES RB=111659|ENERGIES TN=043607|FINANCIALS NQ=209742|INDICES
- `23:43:44`    map: ZM=026603|GRAINS L6=102741|CURRENCIES ES=13874A|INDICES DX=098662|CURRENCIES ZF=044601|FINANCIALS
- `23:43:44`    names: HG|085692|METALS|High Grade Copper (HG) ;; ZL|007601|GRAINS|Soybean Oil (ZL) ;; HRC|192651|METALS|Hot Rolled Coil Steel (HRC) ;; PL|076651|METALS|Platinum (PL)
- `23:43:44`    names: VX|1170E1|INDICES|CBOE VIX (VX) ;; SI|084691|METALS|Silver (SI) ;; GC|088691|METALS|Gold (GC) ;; NG|023651|ENERGIES|Natural Gas (NG)
- `23:43:44`    names: ZB|020601|FINANCIALS|30-Year T-Bond (ZB) ;; NGI|023391|ENERGIES|Nat Gas ICE LD1 (NGI) ;; EURGBP|299741|CURRENCIES|EUR/GBP Rate (EURGBP) ;; S6|092741|CURRENCIES|Swiss Franc (S6)
- `23:43:44`    names: MNQ|209747|INDICES|Nasdaq 100 Micro E-Mini (MNQ) ;; CT|033661|SOFTS|Cotton #2 (CT) ;; ZO|004603|GRAINS|Oats (ZO) ;; A6|232741|CURRENCIES|Australian Dollar (A6)
- `23:43:44`    names: ZR|039601|GRAINS|Rough Rice (ZR) ;; PA|075651|METALS|Palladium (PA) ;; MWP|191693|METALS|Aluminum Midwest Premium (MWP) ;; CL|067651|ENERGIES|WTI Crude Oil (CL)
- `23:43:44`    names: OJ|040701|SOFTS|Orange Juice (OJ) ;; MES|13874U|INDICES|S&P 500 Micro E-Mini (MES) ;; J6|097741|CURRENCIES|Japanese Yen (J6) ;; KE|001612|GRAINS|KCBT Wheat (KE)
- `23:43:44`    names: E6|099741|CURRENCIES|Euro FX (E6) ;; B6|096742|CURRENCIES|British Pound (B6) ;; GM|088695|METALS|Gold Mini (GM) ;; CC|073732|SOFTS|Cocoa (CC)
- `23:43:44`    names: M6|095741|CURRENCIES|Mexican Peso (M6) ;; ZC|002602|GRAINS|Corn (ZC) ;; EW|33874A|INDICES|S&P Midcap E-Mini (EW) ;; BT|133741|CURRENCIES|Bitcoin CME Futures (BT)
- `23:43:44`    names: D6|090741|CURRENCIES|Canadian Dollar (D6) ;; UD|020604|FINANCIALS|Ultra T-Bond (UD) ;; CLF|06765A|ENERGIES|WTI Financial Crude (CLF) ;; ZW|001602|GRAINS|Wheat (ZW)
- `23:43:44`    names: T6|122741|CURRENCIES|South African Rand (T6) ;; LE|057642|MEATS|Live Cattle (LE) ;; KC|083731|SOFTS|Coffee (KC) ;; QR|239742|INDICES|Russell 2000 E-Mini (QR)
- `23:43:44`    names: GF|061641|MEATS|Feeder Cattle (GF) ;; SB|080732|SOFTS|Sugar #11 (SB) ;; ZS|005602|GRAINS|Soybeans (ZS) ;; HE|054642|MEATS|Lean Hogs (HE)
- `23:43:44`    names: ZK|025651|ENERGIES|Ethanol Futures (ZK) ;; HO|022651|ENERGIES|ULSD NY Harbor (HO) ;; ZQ|045601|FINANCIALS|30-Day Fed Funds (ZQ) ;; DL|052641|MEATS|Class III Milk (DL)
- `23:43:44`    names: ZN|043602|FINANCIALS|10-Year T-Note (ZN) ;; N6|112741|CURRENCIES|New Zealand Dollar (N6) ;; YM|124603|INDICES|Dow Indu 30 E-Mini (YM) ;; ZT|042601|FINANCIALS|2-Year T-Note (ZT)
- `23:43:44`    names: BZ|06765T|ENERGIES|Brent Crude Last Day (BZ) ;; RB|111659|ENERGIES|Gasoline RBOB (RB) ;; TN|043607|FINANCIALS|Ultra 10-Year T-Note (TN) ;; NQ|209742|INDICES|Nasdaq 100 E-Mini (NQ)
- `23:43:44`    names: ZM|026603|GRAINS|Soybean Meal (ZM) ;; L6|102741|CURRENCIES|Brazilian Real (L6) ;; ES|13874A|INDICES|S&P 500 E-Mini (ES) ;; DX|098662|CURRENCIES|US Dollar Index (DX)
- `23:43:44`    names: ZF|044601|FINANCIALS|5-Year T-Note (ZF)
- `23:43:44`    weeks per contract in the tracker's window: [7, 28] | history rows kept: [7, 26]
- `23:43:44` the bank's newest legacy report: 2026-11-17; the tracker's: 2026-11-17
## 3. The COT feed: futures-only against futures-and-options

- `23:43:44` feed: generated 2026-11-28T11:48:04.836642+00:00, wanted 318, resolved 259, misses 59, 155.1 s
- `23:43:44`    resolved by kind {'FO': 69, 'F': 190} | by data set {'yw9f-hn96': 53, 'gpe5-46if': 159, 'jun7-fc8e': 16, '6dca-aqww': 30, '72hh-3qpy': 1} | by report date {'2023-06-13': 57, '2026-11-17': 201, '2026-03-03': 1} | markets: 25 futures-only, 9 combined
- `23:43:44`    misses (first 12): [['132741_FO_TOR_S', 'no-column-or-market'], ['132741_F_TAM_SPREAD', 'no-column-or-market'], ['132741_F_TC_L', 'unmapped-field'], ['132741_F_TAM_L', 'no-column-or-market'], ['020601_F_TOR_SPREAD', 'no-column-or-market'], ['020604_FO_TOR_SPREAD', 'no-column-or-market'], ['020601_FO_TOR_SPREAD', 'no-column-or-market'], ['020604_F_TOR_SPREAD', 'no-column-or-market'], ['099741_F_TTR_L_OTHER', 'unmapped-field'], ['099741_FO_TC_L_OTHER', 'unmapped-field'], ['132741_F_TNC_SPREAD_OLD', 'no-column-or-market'], ['132741_F_TLM_SPREAD', 'no-column-or-market']]
- `23:43:45`    futures-only series against the bank's newest week: 156 equal, 0 differ, 34 not found | ['132741_F_TAM_S col traders_asset_mgr_short_all: no row', '132741_F_TTR_L col traders_tot_rept_long_all: no row', '132741_F_CON_NET_LE_8_L col conc_net_le_8_tdr_long_all: no row', '132741_F_CON_NET_LE_8_S col conc_net_le_8_tdr_short_all: no row', '132741_F_CON_NET_LE_4_S col conc_net_le_4_tdr_short_all: no row', '132741_F_AMP_S col asset_mgr_positions_short: no row']
- `23:43:45`    the watchlists ask for: {'F': 329, 'FO': 112} (counted with repeats)
## 4. The CFTC's combined (futures-and-options) reports

- `23:43:47` tff combined (yw9f-hn96): 90 columns (futures-only has 90; only here []; only there []) | rows 47571 from 2006-06-13 to 2026-11-17 | this year 4118 | columns the bank's check needs that are missing: []
- `23:43:49` disagg combined (kh3c-gbw2): 194 columns (futures-only has 194; only here []; only there []) | rows 193765 from 2006-06-13 to 2026-11-17 | this year 12906 | columns the bank's check needs that are missing: []
- `23:43:51` legacy combined (jun7-fc8e): 133 columns (futures-only has 133; only here []; only there []) | rows 281898 from 1995-03-21 to 2026-11-17 | this year 17031 | columns the bank's check needs that are missing: []
## 5. Prices in the warehouse that could stand for the nine leaders without one

- `23:43:51` leaders without a price: [('33874A', 'EMD', 'S&P MidCap 400'), ('244042', 'MME', 'MSCI Emerging Markets'), ('244041', 'MFS', 'MSCI EAFE'), ('240743', 'NIY', 'Nikkei 225 (yen)'), ('043607', 'TN', 'Ultra 10-Year Note'), ('020604', 'UB', 'Ultra Bond'), ('134741', 'SR3', 'SOFR 3-Month'), ('134742', 'SR1', 'SOFR 1-Month'), ('001602', 'ZW', 'Wheat')]
- `23:43:52`    ^MID     banked: 5024 closes, 2006-12-07 to 2026-11-27, last 3624.3100
- `23:43:52`    ^SP400   not banked (NoSuchKey)
- `23:43:52`    ^N225    banked: 5023 closes, 2006-05-18 to 2026-11-27, last 58711.1100
- `23:43:52`    ^NKX     not banked (NoSuchKey)
- `23:43:52`    EFA      banked: 5024 closes, 2006-12-07 to 2026-11-27, last 100.5200
- `23:43:52`    EEM      banked: 5024 closes, 2006-12-07 to 2026-11-27, last 58.1000
- `23:43:52`    IEFA     banked: 3543 closes, 2012-10-24 to 2026-11-27, last 93.6000
- `23:43:52`    IEMG     banked: 3543 closes, 2012-10-24 to 2026-11-27, last 70.8400
- `23:43:52`    MDY      banked: 5024 closes, 2006-12-07 to 2026-11-27, last 662.8100
- `23:43:53`    IJH      banked: 5024 closes, 2006-12-07 to 2026-11-27, last 72.6500
- `23:43:53`    EWJ      banked: 5024 closes, 2006-12-07 to 2026-11-27, last 89.0700
- `23:43:53`    TLT      banked: 5024 closes, 2006-12-07 to 2026-11-27, last 81.2700
- `23:43:53`    IEF      banked: 5024 closes, 2006-12-07 to 2026-11-27, last 91.6600
- `23:43:53`    SHY      banked: 5024 closes, 2006-12-07 to 2026-11-27, last 81.6200
- `23:43:53`    WEAT     banked: 3821 closes, 2011-09-19 to 2026-11-27, last 21.4900
- `23:43:53`    ZWUSX    not banked (NoSuchKey)
- `23:43:53`    ZWUSD    not banked (NoSuchKey)
- `23:43:53`    KEUSX    banked: 5029 closes, 2007-04-12 to 2026-11-27, last 636.0000
- `23:43:54`    UBUSD    not banked (NoSuchKey)
- `23:43:54`    TNUSD    not banked (NoSuchKey)
- `23:43:54`    SR3USD   not banked (NoSuchKey)
- `23:43:54`    SR1USD   not banked (NoSuchKey)
- `23:43:54`    ZTUSD    banked: 5025 closes, 2007-03-21 to 2026-11-27, last 102.0100
- `23:43:54`    ZQUSD    banked: 5024 closes, 2007-03-21 to 2026-11-27, last 96.1225
- `23:43:54`    ZBUSD    banked: 5025 closes, 2007-07-25 to 2026-11-27, last 106.9400
- `23:43:54`    ZNUSD    banked: 5025 closes, 2007-03-07 to 2026-11-27, last 106.5300
- `23:43:54`    USDJPY   banked: 5030 closes, 2008-01-01 to 2026-11-27, last 159.5660
- `23:43:54`    JPYUSD   banked: 5029 closes, 2007-12-20 to 2026-11-27, last 0.0063
- `23:43:54`    ^VIX     banked: 5024 closes, 2007-01-12 to 2026-11-27, last 23.8100
- `23:43:54`    ^TYX     banked: 5024 closes, 2006-12-04 to 2026-11-27, last 5.3300
- `23:43:55`    ^TNX     banked: 5024 closes, 2006-12-04 to 2026-11-27, last 4.9400
- `23:43:55`    ^IRX     banked: 5017 closes, 2006-12-04 to 2026-11-27, last 4.1500
- `23:43:55`    ZOUSX    banked: 5029 closes, 2007-03-15 to 2026-11-27, last 348.0000
- `23:43:55`    keys beginning ZW     ['ZWS.json.gz']
- `23:43:55`    keys beginning KE     ['KE.json.gz', 'KEAT.json.gz', 'KEEL.json.gz', 'KEEX.json.gz', 'KELYA.json.gz', 'KELYB.json.gz', 'KEMQ.json.gz', 'KEMX.json.gz', 'KEN.json.gz', 'KEO.json.gz', 'KEP.json.gz', 'KEQU.json.gz', 'KESUSD.json.gz', 'KEUSX.json.gz', 'KEX.json.gz', 'KEY-PI.json.gz', 'KEY-PJ.json.gz', 'KEY-PK.json.gz', 'KEY-PL.json.gz', 'KEY.json.gz', 'KEYG.json.gz', 'KEYS.json.gz', 'KEYX.json.gz', 'KEYY.json.gz']
- `23:43:55`    keys beginning UB     ['UBCP.json.gz', 'UBER.json.gz', 'UBEW.json.gz', 'UBIQ.json.gz', 'UBND.json.gz', 'UBOT.json.gz', 'UBR.json.gz', 'UBRL.json.gz', 'UBS.json.gz', 'UBSI.json.gz', 'UBT.json.gz', 'UBVAX.json.gz', 'UBVFX.json.gz', 'UBVLX.json.gz', 'UBVRX.json.gz', 'UBVSX.json.gz']
- `23:43:55`    keys beginning TN     ['TNA.json.gz', 'TNBIX.json.gz', 'TNBMX.json.gz', 'TNC.json.gz', 'TNDM.json.gz', 'TNDUSD.json.gz', 'TNET.json.gz', 'TNGX.json.gz', 'TNGY.json.gz', 'TNIBX.json.gz', 'TNK.json.gz', 'TNL.json.gz', 'TNMG.json.gz', 'TNON.json.gz', 'TNONW.json.gz', 'TNTIX.json.gz', 'TNUIX.json.gz', 'TNUK.json.gz', 'TNXP.json.gz', 'TNXT.json.gz', 'TNYA.json.gz']
- `23:43:55`    keys beginning SR     ['SR.json.gz', 'SRAD.json.gz', 'SRBK.json.gz', 'SRCE.json.gz', 'SRE.json.gz', 'SREA.json.gz', 'SRET.json.gz', 'SREZX.json.gz', 'SRFM.json.gz', 'SRG-PA.json.gz', 'SRG.json.gz', 'SRHQ.json.gz', 'SRHR.json.gz', 'SRI.json.gz', 'SRJN.json.gz', 'SRL.json.gz', 'SRLN.json.gz', 'SROI.json.gz', 'SRPT.json.gz', 'SRRIX.json.gz', 'SRRK.json.gz', 'SRS.json.gz', 'SRTA.json.gz', 'SRTM.json.gz']
- `23:43:55`    keys beginning ^N2    ['^N225.json.gz']
- `23:43:55`    keys beginning ^MID   ['^MID.json.gz']
- `23:43:55`    keys beginning ^SP4   []
- `23:43:55`    keys beginning ^MSCI  []
- `23:43:55`    keys beginning ^MX    ['^MXX.json.gz']
- `23:43:55`    keys beginning WEAT   ['WEAT.json.gz']
- `23:43:56`    keys beginning EFA    ['EFA.json.gz', 'EFAA.json.gz', 'EFAD.json.gz', 'EFAS.json.gz', 'EFAV.json.gz', 'EFAX.json.gz']
- `23:43:56`    keys beginning EEM    ['EEM.json.gz', 'EEMA.json.gz', 'EEMAX.json.gz', 'EEMO.json.gz', 'EEMS.json.gz', 'EEMV.json.gz', 'EEMX.json.gz']
- `23:43:56`    folders under data/warm/: ['_audit/', 'archived-fred/', 'asia-trade/', 'backlog/', 'banxico/', 'bis/', 'blackswan/', 'bls-full/', 'boe-full/', 'boe/', 'boj-full/', 'bond-warroom/', 'cds/', 'census-econ/', 'census-us/', 'cftc/', 'coinbase/', 'damodaran/', 'dol-full/', 'dtcc-fails/', 'dtcc/', 'eba-risk-dashboard/', 'ecb-mmsr/', 'ecb-sup/', 'ecb/', 'edgar-filings/', 'eia-bank/', 'eiopa/', 'epu/', 'esma-ratings/', 'etf-history/', 'eurostat/', 'factor-book/', 'fao-food-price-index/', 'fdic-bankfind/', 'fhfa-hpi/', 'finra-full/', 'fiscaldata-full/', 'fmp-bank/', 'fmp/', 'fragile-states-index/', 'frbddp-full/', 'fred-canary/', 'fred-catalog/', 'fred-scoped/', 'gdelt-full/', 'gdelt/', 'gleif/', 'history-book/', 'icma-sftr/', 'imf-full/', 'inst-public/', 'katlin/', 'nasa-power/', 'nyfed-cmdi/', 'nyfed-hhdc/', 'nyfed-markets/', 'nyfed-research/', 'nyfed/', 'oecd/']
- `23:43:56`    folders under data/warm/fmp/: ['_state/', 'actively-trading-list/', 'all-exchange-market-hours/', 'all-industry-classification/', 'analyst-estimates-annual/', 'analyst-estimates-quarter/', 'available-countries/', 'available-exchanges/', 'available-industries/', 'available-sectors/', 'batch-etf-quotes/', 'batch-exchange-quote/', 'batch-index-quotes/', 'batch-mutualfund-quotes/', 'biggest-gainers/', 'biggest-losers/', 'cik-list/', 'commitment-of-traders-analysis/', 'commitment-of-traders-list/', 'commitment-of-traders-report/', 'commodities-list/', 'crowdfunding-offerings-latest/', 'cryptocurrency-list/', 'delisted-companies/', 'dividends-calendar/', 'dowjones-constituent/', 'earning-call-transcript-dates/', 'earning-call-transcript-latest/', 'earnings-calendar/', 'earnings-transcript-list/', 'earnings/', 'economic-calendar/', 'etf-holdings/', 'etf-info/', 'etf-list/', 'financial-statement-symbol-list/', 'fmp-articles/', 'forex-list/', 'fundraising-latest/', 'grades-latest-news/', 'grades/', 'historical-chart-1min/', 'historical-dowjones-constituent/', 'historical-industry-pe/', 'historical-industry-performance/', 'historical-nasdaq-constituent/', 'historical-price-eod-full/', 'historical-sector-pe/', 'historical-sector-performance/', 'historical-sp500-constituent/', 'house-latest/', 'index-list/', 'industry-pe-snapshot/', 'industry-performance-snapshot/', 'insider-trading-latest/', 'insider-trading-search/', 'insider-trading-transaction-type/', 'institutional-ownership-late
- `23:43:56`    folders under data/warm/history-book/: ['_state/', 'balance-sheet-statement-bulk/', 'balance-sheet-statement-growth-bulk/', 'cash-flow-statement-bulk/', 'cash-flow-statement-growth-bulk/', 'dcf-bulk/', 'income-statement-bulk/', 'income-statement-growth-bulk/', 'key-metrics-bulk/', 'key-metrics-ttm-bulk/', 'peers-bulk/', 'price-target-summary-bulk/', 'profile-bulk/', 'rating-bulk/', 'ratios-bulk/', 'ratios-ttm-bulk/', 'scores-bulk/', 'snapshots/', 'upgrades-downgrades-consensus-bulk/']
- `23:43:56`    folders under data/warm/polygon-full/: ['_state/', 'eod/', 'grouped/', 'reference/']
- `23:43:56`    folders under data/warm/fred/: []
## 6. Banked prices of the priced leaders: closes at or below zero, largest one-day moves

- `23:43:57` price series loaded: 53
- `23:43:57`    VX   ^VIX    5024 closes from 2007-01-12 | at or below zero: [] | largest one-day moves: ['2018-02-05 17.16->37.32 (+117%)', '2024-12-18 15.87->27.62 (+74%)', '2026-11-05 16.61->28.18 (+70%)']
- `23:43:57`    ETH  ETH     2275 closes from 2020-09-05 | at or below zero: [] | largest one-day moves: ['2021-05-19 3376->2442 (-28%)', '2021-01-03 775.3->980.4 (+26%)', '2021-05-24 2098->2651 (+26%)']
- `23:43:57`    MET  ETH     2275 closes from 2020-09-05 | at or below zero: [] | largest one-day moves: ['2021-05-19 3376->2442 (-28%)', '2021-01-03 775.3->980.4 (+26%)', '2021-05-24 2098->2651 (+26%)']
- `23:43:57`    SOL  SOL     2101 closes from 2021-02-25 | at or below zero: [] | largest one-day moves: ['2022-11-09 24.33->13.97 (-43%)', '2021-05-19 55.9->35.18 (-37%)', '2023-01-14 18.3->24.25 (+33%)']
- `23:43:57`    XRP  XRP     2274 closes from 2020-09-05 | at or below zero: [] | largest one-day moves: ['2023-07-13 0.4716->0.8177 (+73%)', '2021-01-30 0.2832->0.4451 (+57%)', '2021-04-05 0.6349->0.9165 (+44%)']
- `23:43:57`    CL   CLUSD   5025 closes from 2007-03-06 | at or below zero: [] | largest one-day moves: ['2020-04-21 17.73->10.01 (-44%)', '2020-04-22 10.01->13.78 (+38%)', '2026-03-08 90.9->115.6 (+27%)']
- `23:43:58`    BZ   BZUSD   5025 closes from 2007-07-31 | at or below zero: [] | largest one-day moves: ['2026-03-08 92.69->115.9 (+25%)', '2020-04-21 25.57->19.33 (-24%)', '2020-03-09 45.27->34.36 (-24%)']
- `23:43:58`    NG   NGUSD   5025 closes from 2007-08-29 | at or below zero: [] | largest one-day moves: ['2022-01-27 4.277->6.265 (+46%)', '2026-01-28 6.954->3.732 (-46%)', '2009-09-29 3.73->4.875 (+31%)']
- `23:43:58`    RB   RBUSD   5025 closes from 2007-07-26 | at or below zero: [] | largest one-day moves: ['2016-02-17 0.9709->1.246 (+28%)', '2016-02-11 0.9425->1.167 (+24%)', '2020-03-16 0.8992->0.7017 (-22%)']
- `23:43:58`    SI   SIUSD   5025 closes from 2007-07-31 | at or below zero: [] | largest one-day moves: ['2026-01-30 114.4->78.53 (-31%)', '2011-09-23 36.58->30.1 (-18%)', '2009-03-19 11.94->13.52 (+13%)']
- `23:43:58`    PA   PAUSD   5025 closes from 2007-07-25 | at or below zero: [] | largest one-day moves: ['2020-03-25 1787->2248 (+26%)', '2020-03-13 1915->1509 (-21%)', '2023-12-14 969.2->1121 (+16%)']
- `23:43:58`    LBR  LBUSD   5024 closes from 2003-02-24 | at or below zero: [] | largest one-day moves: ['2020-09-15 920->612 (-33%)', '2023-01-16 404.5->538.5 (+33%)', '2021-09-15 454.4->593.9 (+31%)']
- `23:43:58`    HE   HEUSX   5024 closes from 2006-12-22 | at or below zero: [] | largest one-day moves: ['2018-04-16 53.83->68.17 (+27%)', '2009-04-16 57.35->71.88 (+25%)', '2023-08-15 102.2->78.2 (-24%)']
- `23:43:58`    DC   DCUSD   5024 closes from 2006-09-19 | at or below zero: [] | largest one-day moves: ['2020-06-04 12.14->20.21 (+66%)', '2020-12-03 23.34->15.45 (-34%)', '2009-01-02 15.14->10.8 (-29%)']
- `23:43:58` series with a close at or below zero or a one-day move over 25%: 14
- `23:43:58`    CL market document: top keys ['cls', 'code', 'detail', 'full', 'id', 'legacy', 'name', 'px', 'report_date', 'schema', 'study', 't', 'units', 'usd']
- `23:43:58`    CL study: largest figures [225.51, 201.72, 160.17, 91.99, -82.84, -77.1]
- `23:43:58`    NG market document: top keys ['cls', 'code', 'detail', 'full', 'id', 'legacy', 'name', 'px', 'report_date', 'schema', 'study', 't', 'units', 'usd']
- `23:43:58`    NG study: largest figures [154.91, 97.56, 83.84, -77.48, 77.47, -67.83]
- `23:43:58` ✅ audit read; nothing written, nothing invoked
