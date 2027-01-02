# ops 7568 - lobbying panel 2.0.0 first run and live proof

**Status:** failure  
**Duration:** 45.8s  
**Finished:** 2026-12-12T06:46:43+00:00  

## Log
## 1. the bank

- `06:45:57` data/lobbying-bank/2025-Q3.json.gz: 25474 records of 27017 filings, complete True, next page 1082, 2,513,968 bytes, issue names 79, types [('Q3', 21122), ('Q3Y', 2541), ('3T', 692), ('3A', 589), ('3TY', 443), ('3AY', 52), ('3@', 22), ('3@Y', 13)]
- `06:45:58` data/lobbying-bank/2025-Q4.json.gz: 25899 records of 27281 filings, complete True, next page 1093, 2,546,393 bytes, issue names 79, types [('Q4', 20952), ('Q4Y', 2699), ('4T', 952), ('4A', 624), ('4TY', 574), ('4AY', 68), ('4@', 21), ('4@Y', 9)]
- `06:45:58` data/lobbying-bank/2026-Q1.json.gz: 26342 records of 28478 filings, complete True, next page 1141, 2,594,965 bytes, issue names 79, types [('Q1', 21864), ('Q1Y', 2505), ('1T', 681), ('1TY', 642), ('1A', 567), ('1AY', 52), ('1@Y', 16), ('1@', 15)]
- `06:45:58` data/lobbying-bank/2026-Q2.json.gz: 26357 records of 27894 filings, complete True, next page 1117, 2,624,427 bytes, issue names 79, types [('Q2', 22018), ('Q2Y', 2503), ('2T', 744), ('2TY', 533), ('2A', 503), ('2AY', 37), ('2@Y', 10), ('2@', 9)]
- `06:45:59` data/lobbying-bank/2026-Q3.json.gz: 26082 records of 27458 filings, complete True, next page 1100, 2,590,697 bytes, issue names 79, types [('Q3', 21905), ('Q3Y', 2638), ('3T', 621), ('3TY', 463), ('3A', 380), ('3AY', 67), ('3@Y', 5), ('3@', 3)]
- `06:45:59` function: timeout 900 s, memory 1024 MB, modified 2026-12-12T05:15:01.000+0000
## 2. engine run

- `06:46:13` status 200 error None in 15s: {"statusCode": 200, "body": "{\"ok\": true, \"version\": \"2.0.0\", \"quarter\": \"2026-Q3\", \"n_tickers\": 1277, \"n_clusters\": 69, \"n_spike_alerts\": 25, \"n_new_lobbyists\": 20, \"fetch\": {\"pages\": 2, \"changed\": 13, \"finished\": true, \"error\": null}, \"duration_s\": 13.6}"}
- `06:46:13`   START RequestId: 824745e5-4a6c-4a8b-9c72-592b2bb2e045 Version: $LATEST
- `06:46:13`   [lobbying] incremental: 2 pages, 13 records new or changed, finished=True, cursor 2026-12-10 page 1
- `06:46:13`   [lobbying] wrote 360,803B quarter 2026-Q3 tickers=1277 clusters=69 spikes=25 new=20 13.6s
- `06:46:13`   END RequestId: 824745e5-4a6c-4a8b-9c72-592b2bb2e045
- `06:46:13`   XRAY TraceId: 1-6b1ceda7-44a28ded55a5b9e37fb4903d	SegmentId: 0ff7c4665ee5cd56	Sampled: true	
- `06:46:13` ✗ engine run
## 3. data/lobbying-intel.json

- `06:46:14` version: "2.0.0"
- `06:46:14` generated_at: "2026-12-12T06:46:00+00:00"
- `06:46:14` source_status: "LIVE"
- `06:46:14` stale_cache: false
- `06:46:14` lobbying_source: "lda.gov (U.S. Senate Office of Public Records, Lobbying Disclosure Act filings)"
- `06:46:14` latest_filing_posted: "2026-12-11T15:56:51"
- `06:46:14` windows: {"recent_quarter": "2026-Q3", "baseline_quarters": ["2025-Q3", "2025-Q4", "2026-Q1", "2026-Q2"], "recent_days": 91, "baseline_days": 455, "reports_per_quarter": {"2025-Q3": 24723, "2025-Q4": 24902, "2026-Q1": 25462, "2026-Q2": 25581, "2026-Q3": 25500, "2026-Q4": 13}}
- `06:46:14` fetch: {"pages": 2, "changed": 13, "finished": true, "error": null}
- `06:46:14` n_records_total: 25500
- `06:46:14` n_public_company_reports: 3530
- `06:46:14` n_tickers: 1277
- `06:46:14` n_clusters: 69
- `06:46:14` n_spike_alerts: 25
- `06:46:14` n_new_lobbyists: 20
- `06:46:14` n_bills_tracked: 20
- `06:46:14` attribution: "Lobbying Disclosure Act filings from lda.gov, the U.S. Senate Office of Public Records. The Office of Public Records cannot vouch for the data."
- `06:46:14` top 15 by score:
- `06:46:14`   HONA   100 HONEYWELL AEROSPACE US LLC               now $890,000 avg $22,500 x39.56 new issues ['Aviation/Airlines/Airports', 'Budget/Appropriations', 'Government Issues'] new False bills ['H.R.4994', 'H.R.6222', 'H.R.7613']
- `06:46:14`   KBR     80 KBR                                      now $498,153 avg $60,000 x8.3 new issues [] new False bills ['H.R.5089', 'S.3923', 'S.613']
- `06:46:14`   AVNT    80 AVIENT CORPORATION                       now $240,000 avg $22,500 x10.67 new issues ['Government Issues'] new False bills ['H.R.8656', 'H.R.8800', 'H.R.9495']
- `06:46:14`   ROAD    75 CONSTRUCTION PARTNERS, INC.              now $50,000 avg $5,000 x10.0 new issues ['Energy/Nuclear', 'Trucking/Shipping'] new False bills ['H.R.8870']
- `06:46:14`   ROP     70 ROPER TECHNOLOGIES, INC. O/B/O DAT SOLUT now $90,000 avg $7,500 x12.0 new issues [] new False bills ['H.R.8267', 'S.3950']
- `06:46:14`   WAY     70 WAYSTAR HOLDING CORP                     now $70,000 avg $7,500 x9.33 new issues ['Health Issues', 'Science/Technology'] new False bills []
- `06:46:14`   BYRN    70 BYRNA TECHNOLOGIES INC.                  now $20,000 avg $3,250 x6.15 new issues [] new False bills ['H.R.2189', 'S.1283']
- `06:46:14`   MSTR    65 STRATEGY INC                             now $410,000 avg $75,000 x5.47 new issues [] new False bills []
- `06:46:14`   GUNN    65 GUNNISON COPPER CORP.                    now $180,000 avg $22,500 x8.0 new issues ['Energy/Nuclear'] new False bills []
- `06:46:14`   NVX     65 NOVONIX                                  now $140,000 avg $15,000 x9.33 new issues ['Trade (domestic/foreign)'] new False bills []
- `06:46:14`   AMKR    65 AMKOR TECHNOLOGY, INC.                   now $140,000 avg $22,500 x6.22 new issues ['Taxation/Internal Revenue Code'] new False bills []
- `06:46:14`   LPTH    65 CLARK STREET ASSOCIATES ON BEHALF OF LIG now $100,000 avg $17,500 x5.71 new issues [] new False bills ['H.R.9495']
- `06:46:14`   MANH    65 MANHATTAN ASSOCIATES, INC.               now $80,000 avg $15,000 x5.33 new issues [] new False bills ['H.R.9310']
- `06:46:14`   CLMT    65 CALUMET, INC.                            now $50,000 avg $11,250 x4.44 new issues ['Agriculture'] new False bills ['H.R.1346', 'S.5526', 'S.593']
- `06:46:14`   BTGO    65 BITGO, INC.                              now $50,000 avg $5,000 x10.0 new issues [] new False bills ['H.R.3633']
- `06:46:14` largest spenders (match check): META META PLATFORMS, INC. AND VAR $5.9M, AMZN AMAZON.COM SERVICES LLC $4.5M, LMT LOCKHEED MARTIN CORPORATION $4.1M, PFE PFIZER INC. $3.6M, GM GENERAL MOTORS COMPANY $3.6M, GD GENERAL DYNAMICS CORP $3.3M, GOOGL GOOGLE CLIENT SERVICES LLC $3.2M, SO SOUTHERN COMPANY $3.2M, AMGN AMGEN INC $3.1M, AAPL APPLE INC $3.1M, BMY BRISTOL-MYERS SQUIBB COMPANY $3.0M, FDX FEDEX CORPORATION $2.9M
- `06:46:14` clusters: [["Trade (domestic/foreign)", 365, 342.5, ["META", "AMZN", "LMT", "PFE", "GM"]], ["Defense", 254, 232.8, ["AMZN", "LMT", "PFE", "GM", "GD"]], ["Natural Resources", 86, 72.0, ["LMT", "ORCL", "NEE", "OXY", "F"]], ["Manufacturing", 102, 88.2, ["GM", "GD", "AAPL", "WMT", "F"]], ["Science/Technology", 131, 118.5, ["META", "AMZN", "GOOGL", "AAPL", "ORCL"]], ["Energy/Nuclear", 239, 228.0, ["META", "AMZN", "GM", "GOOGL", "SO"]], ["Computer Industry", 98, 88.8, ["META", "AMZN", "GM", "GOOGL", "AAPL"]], ["Transportation", 166, 157.0, ["AMZN", "GM", "GD", "SO", "FDX"]]]
- `06:46:14` bills: [["H.R.8800", 139, ["ACM", "ACMR", "ADM", "AEP", "AES"]], ["H.R.1", 133, ["AA", "AAL", "ABBV", "ACAD", "ACN"]], ["S.4784", 131, ["AAPL", "ABT", "ACM", "ACMR", "ADM"]], ["H.R.9495", 70, ["ALB", "AMSC", "AMTM", "AMZN", "AVAV"]], ["H.R.8870", 46, ["ACM", "ADSK", "AUR", "BC", "CAR"]], ["H.R.8845", 32, ["ABT", "ALKS", "AMTM", "BA", "BAH"]], ["H.R.9022", 32, ["AEP", "AMD", "BRK-B", "BWXT", "CF"]], ["H.R.9260", 32, ["ACXP", "AEP", "ALKS", "BRK-B", "CERS"]]]
- `06:46:14` new entrants: [["AVEX", "AEVEX CORP.", 130000.0], ["HHH", "HOWARD HUGHES MANAGEMENT CO., ", 80000.0], ["CRCL", "CIRCLE INTERNET FINANCIAL, LLC", 60000.0], ["ZHJIY", "ZHONGJI INNOLIGHT CO. LTD", 200000.0], ["UNCY", "UNICYCIVE THERAPEUTICS INC.", 130000.0], ["STI", "SOLIDION TECHNOLOGY, INC.", 120000.0], ["CAPR", "CAPRICOR THERAPEUTICS", 110000.0], ["CMP", "COMPASS MINERALS INTERNATIONAL", 100000.0], ["MFIN", "MEDALLION FINANCIAL CORP.", 90000.0], ["ENVX", "ENOVIX CORPORATION", 80000.0]]
- `06:46:14` ✅ output: version 2.0.0, rows 200, stale False
## 4. pages in a real browser

- `06:46:14` installing playwright
- `06:46:30` ✗ /lobbying.html: rows 40, marker lda.gov, errors [], failed ['401 https://justhodl-data-proxy.raafouis.workers.dev/userdata/self', '401 https://justhodl-data-proxy.raafouis.workers.dev/userdata/self', '401 https://justhodl-data-proxy.raafouis.workers.dev/userdata/self', '401 https://justhodl-data-proxy.raafouis.workers.dev/userdata/self', '401 https://justhodl-data-proxy.raafouis.workers.dev/userdata/self']
- `06:46:30`   2026-Q3 official LDA reports
- `06:46:30`   generated 2026-12-12T06:46:00+00:00 · lobbying_intel_v2_lda · source=lda.gov (U.S. Senate Office of Public Records, Lobbying Disclosure Act filings) · 2026-Q3 against 2025-Q3, 2025-Q4, 2026-Q1, 2026-Q2
- `06:46:30`   Lobbying Disclosure Act filings from lda.gov, the U.S. Senate Office of Public Records. The Office of Public Records cannot vouch for the data. Retrieved 2026-12-12.
- `06:46:30`   official orders
- `06:46:30`   Quiver lobbying cache
- `06:46:42` ✗ /political.html: rows 58, marker Lobbying, errors [], failed ['401 https://justhodl-data-proxy.raafouis.workers.dev/userdata/self', '401 https://justhodl-data-proxy.raafouis.workers.dev/userdata/self', '401 https://justhodl-data-proxy.raafouis.workers.dev/userdata/self', '401 https://justhodl-data-proxy.raafouis.workers.dev/userdata/self', '401 https://justhodl-data-proxy.raafouis.workers.dev/userdata/self', '401 https://justhodl-data-proxy.raafouis.workers.dev/userdata/self']
- `06:46:42`   generated 2026-12-11T14:00:24+00:00 · political_stocks_v1_s3cached · 90d Congress lookback
- `06:46:42`   official orders
- `06:46:42`   Quiver congress cache
- `06:46:42`   Quiver lobbying cache
