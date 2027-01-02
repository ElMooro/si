# ops 7446 - smart money footprints go live (apply once)

**Status:** success  
**Duration:** 303.7s  
**Finished:** 2026-12-11T19:37:42+00:00  

## Data

| status |
|---|
| GREEN |

## Log
## A. what is deployed

- `19:32:39` justhodl-campaign-scan: code of 2026-12-11T19:13:17; Active; 2048 MB, 900 s
- `19:32:39` ✅ justhodl-campaign-scan runs the repository's code byte for byte (lambda_function.py, leaders_tape.py, chart_scans.py) and is Active
- `19:32:40` justhodl-smart-money-footprints: code of 2026-12-11T19:13:31; Active; 1536 MB, 600 s
- `19:32:40` ✅ justhodl-smart-money-footprints runs the repository's code byte for byte (lambda_function.py, fp_build.py) and is Active
- `19:32:40` ✅ schedule justhodl-smart-money-footprints-daily: cron(50 22 * * ? *) UTC, ENABLED (once a day)
## B. the bucket's engine list and schedule list

- `19:32:44` ✅ the bucket's engine list is the repository's: 960 engines (previous copy backed up under 20261211T193240Z)
- `19:32:44` ✅ the bucket's schedule list now declares justhodl-smart-money-footprints-daily (489 schedules; previous copy backed up under 20261211T193240Z)
## C. retries

- `19:32:45` ✅ a failed scheduled run of justhodl-smart-money-footprints is not retried
## D. the campaign scan runs once and writes the tape table

- `19:32:45` backed up data/campaign-scan.json (2443992 bytes) under backups/smart-money-footprints-20261211T193240Z
- `19:37:13` justhodl-campaign-scan ran 268 s; function error None; answer {"statusCode": 200, "key": "data/campaign-scan.json", "bytes": 2444695, "as_of": "2026-12-10", "scanned": 6759, "accumulation": 515, "bottom": 3865, "distribution": 1284, "run_seconds": 266.5, "errors": 0}
- `19:37:14` ✅ the campaign scan (1.1.0, as of 2026-12-10) wrote 6759 tape reads, 3947 of them stocks; tape summary {"strong_accumulation": {"n": 232, "mcap": 1778307327164}, "accumulation": {"n": 580, "mcap": 10955873555948}, "neutral": {"n": 1021, "mcap": 23479817980742}, "distribution": {"n": 1081, "mcap": 27742730957126}, "strong_distribution": {"n": 1033, "mcap": 28038684582401}}
- `19:37:14`    accumulation share 20.6%, distribution share 53.6% of 3947 stocks
- `19:37:14`    NVDA: tape -66.3 STRONG DISTRIBUTION, cmf21 -0.014, ud50 0.39, obv63 -0.336, delta_21 23.0
- `19:37:14`    AAPL: tape -36.5 DISTRIBUTION, cmf21 -0.07, ud50 0.8, obv63 -0.08, delta_21 -34.7
- `19:37:14`    MSFT: tape -86.1 STRONG DISTRIBUTION, cmf21 -0.251, ud50 0.72, obv63 -0.133, delta_21 -72.7
- `19:37:14`    SPY: tape -75.0 STRONG DISTRIBUTION, cmf21 -0.093, ud50 0.69, obv63 -0.262, delta_21 15.2
- `19:37:14`    TSLA: tape -14.4 NEUTRAL, cmf21 0.072, ud50 0.84, obv63 -0.093, delta_21 -18.1
## E. the footprints: a dry run, then the first run

- `19:37:17` dry run 4 s; function error None
- `19:37:17`    source tape: used True, 0.0 days old
- `19:37:17`    source campaign: used True, 0.0 days old
- `19:37:17`    source inst13f: used True, 0.84 days old
- `19:37:17`    source inst13f_doc: used True, 0.84 days old
- `19:37:17`    source funds: used True, 10.82 days old
- `19:37:17`    source funds_doc: used True, 10.82 days old
- `19:37:17`    source etf: used True, 0.31 days old
- `19:37:17`    source etf_doc: used True, 0.31 days old
- `19:37:17`    source own: used True, 0.92 days old
- `19:37:17`    source own_doc: used True, 0.92 days old
- `19:37:17`    source dp: used True, 3.68 days old
- `19:37:17`    source dp_doc: used True, 1.68 days old
- `19:37:17`    source flows: used True, 0.47 days old
- `19:37:17`    source cot: used True, 0.89 days old
- `19:37:17`    source ftd: used True, 0.23 days old
- `19:37:17`    source congress: used True, 0.17 days old
- `19:37:17`    market {"stocks": 4097, "over_1b": 2371, "by_verdict": {"STRONG BUYING": 109, "BUYING": 555, "MIXED": 1188, "SELLING": 457, "STRONG SELLING": 62}, "buying_share_pct": 28.0, "selling_share_pct": 21.9, "mean_score": 2.3}
- `19:37:17`    top buying [['TRAX', 85.8, 4], ['GENB', 73.6, 4], ['PURR', 72.4, 4], ['MDA', 71.7, 4], ['EQPT', 68.0, 6], ['JBS', 67.6, 7], ['TENB', 65.5, 7], ['QNST', 63.5, 5], ['WEN', 62.5, 7], ['VRNS', 61.5, 5]]
- `19:37:17`    top selling [['BIDU', -66.1, 5], ['GGAL', -65.0, 5], ['SQM', -63.5, 5], ['OWL', -60.8, 6], ['WB', -59.9, 5], ['BBD', -59.0, 6], ['COLB', -56.6, 7], ['IONQ', -56.4, 6], ['DNN', -54.0, 5], ['PL', -53.8, 6]]
- `19:37:17` ✅ the dry run is sound: 4097 stocks scored, 30 signals would be logged, 2.6 s
- `19:37:40` first run 22 s; function error None; answer {"statusCode": 200, "key": "data/smart-money-footprints.json", "as_of": "2026-12-10", "stocks": 4097, "signals": 30, "bytes": 133072, "stock_files": 4097}
- `19:37:41` ✅ published: 4097 stocks as of 2026-12-10; 30 signals logged; 4097 stock files
- `19:37:41`    footprints over $1B: {"stocks": 4097, "over_1b": 2371, "by_verdict": {"STRONG BUYING": 109, "BUYING": 555, "MIXED": 1188, "SELLING": 457, "STRONG SELLING": 62}, "buying_share_pct": 28.0, "selling_share_pct": 21.9, "mean_score": 2.3}
- `19:37:41`    13F: {"period": "2026-09-30", "prior": "2026-06-30", "managers": 8903, "bought_usd": 5180807946834, "sold_usd": 4777773183190, "net_usd": 403034763629, "value_usd": 74021195492477}
- `19:37:41`    funds: {"period": {"newest": "2026q3_nport.zip", "before": "2026q2_nport.zip", "report_months": {"2026-04": 1, "2026-05": 2680, "2026-06": 7025, "2026-07": 4194}, "newest_report": "2026-07-31"}, "funds": 13900, "flow": 304432696151, "bought": 1882178945416, "sold": 1784646047622, "net": 97532897794.0}; ETFs: {"as_of": "2026-12-10", "w1": 12792962256, "w5": 42599082819, "w20": 170412717963, "in5": 1867, "out5": 1153, "aum": 15735241944149}
- `19:37:41`    insiders: {"as_of": "2026-12-04", "window_days": 45, "buys": 707.0, "sells": 3041.0, "bought": 1106793151, "sold": 8586670044, "buy_share_pct": 18.9, "stake_filings": 5691}
- `19:37:41`    dark pool: {"week": "2026-11-02", "ats_usd": 1330944389830, "otc_usd": 1627783556581, "ats_shares": 17381587672, "otc_shares": 35478900596, "all_usd": 6456038753860, "ats_pct_of_volume": 20.62, "off_exchange_pct_of_volume": 45.83, "as_of": {"T1": "2026-11-16", "T2": "2026-11-02", "OTCE": null}}; COT: [{"t": "ES", "name": "S&P 500", "date": "2026-12-01", "am": {"label": "Asset managers", "net": 931356, "d1": 14806, "d4": 2772, "pct": 44.49, "p": {"1y": 15.4, "3y": 38.5, "5y": 63.1, "10y": 81.5, "all": 91.0}, "usd": 344797304760}, "lf": {"label": "Hedge funds", "net": -248360, "d1": -15923, "d4": 123958, "pct": -11.86, "p": {"1y": 96.2, "3y": 89.1, "5y": 80.8, "10y": 42.7, "all": 47.8}, "usd": -91945355600}, "dl": {"label": "Dealers", "net": -816099, "d1": 26531, "d4": -127525, "pct": -38.99, "p": {"1y": 3.8, "3y": 12.8, "5y": 7.7, "10y": 3.8, "all": 2.2}, "usd": -302128010790}}, {"t": "NQ", "name": "Nasdaq 100", "date": "2026-12-01", "am": {"label": "Asset managers", "net": 82414, "d1": -
- `19:37:41`    board buying (60): TRAX +86, GENB +74, PURR +72, MDA +72, EQPT +68, JBS +68, TENB +66, QNST +64, WEN +62, VRNS +62, XE +61, AMC +61
- `19:37:41`    board selling (60): BIDU -66, GGAL -65, SQM -64, OWL -61, WB -60, BBD -59, COLB -57, IONQ -56, DNN -54, PL -54, HTGC -53, VTMX -52
- `19:37:41`    board confluence_buying (60): JBS +68, QLYS +47, OLLI +41, PATK +44, RRC +37, KVYO +47, BCO +41, WTM +33, HGV +55, TGLS +59, GCT +58, WTTR +52
- `19:37:41`    board insider_buying (49): GPRE -5, BHR +41, FF +27, SEI +34, GLXY -2, APC +52, BW +8, XRN +48, CTGO -4, TSM +5, ETN +5, BG +15
- `19:37:41`    board turned_buying (0): 
- `19:37:41`    sectors: Utilities 10.3, Industrials 6.8, Consumer Defensive 5.4, Real Estate 4.8, Healthcare 4.6, Technology 0.8, Consumer Cyclical 0.4, Communication Services -1.2, Basic Materials -2.2, Energy -4.1, Financial Services -10.1
- `19:37:41`    NVDA: -16.1 SELLING; tape tape read -66 (strong distribution), +23 in 21 sessions; inst13f 13F managers: 6051 hold it (+23), net bought $15.1B (+0.4% of the stake); funds Funds: 2345 hold it (+124), net bought $15.8B (+1.3% of the stake); marks marks: CLIMAX held 2026-11-20; DIST below 2026-09-18; etf ETF creations: $6.6B net over 20 sessions (+0.22% of the company); buyback share count -0.7% over the year (neutral)
- `19:37:41` ✅ a stranger can read data/smart-money-footprints.json: 200
- `19:37:41` ✅ a stranger can read data/smart-money-footprints/stocks.json: 200
- `19:37:41` ✅ a stranger can read data/smart-money-footprints/t/NVDA.json: 200
- `19:37:42` ✅ a stranger can read data/smart-money-footprints/history.json: 200
- `19:37:42` ✅ a stranger can read data/campaign-scan/tape.json: 200
## Verdict

- `19:37:42` ✅ smart money footprints are live
