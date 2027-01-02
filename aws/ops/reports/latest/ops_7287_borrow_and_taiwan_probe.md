# ops 7287 - borrow file and Taiwan revenue feeds, probed (read only), 2026-12-07 03:54 UTC

**Status:** success  
**Duration:** 23.1s  
**Finished:** 2026-12-07T03:55:03+00:00  

## Data

| read_only |
|---|
| True |

## Log
## A. Interactive Brokers' public FTP

- `03:54:40` ftp2.interactivebrokers.com: login accepted; 52 entries: ['australia.txt', 'australia.txt.md5', 'austria.txt', 'austria.txt.md5', 'belgium.txt', 'belgium.txt.md5', 'british.txt', 'british.txt.md5', 'canada.txt', 'canada.txt.md5', 'dutch.txt', 'dutch.txt.md5', 'france.txt', 'france.txt.md5', 'germany.txt', 'germany.txt.md5', 'hongkong.txt', 'hongkong.txt.md5', 'india.txt', 'india.txt.md5', 'italy.txt', 'italy.txt.md5', 'japan.txt', 'japan.txt.md5', 'mexico.txt', 'mexico.txt.md5', 'singapore.txt', 'singapore.txt.md5', 'spain.txt', 'spain.txt.md5', 'stockmargin_final_dtls.IB-AU.dat', 'stockmargin_final_dtls.IB-AU.dat.md5', 'stockmargin_final_dtls.IB-CAN.dat', 'stockmargin_final_dtls.IB-CAN.dat.md5', 'stockmargin_final_dtls.IB-HK.dat', 'stockmargin_final_dtls.IB-HK.dat.md5', 'stockmargin_final_dtls.IB-IN.dat', 'stockmargin_final_dtls.IB-IN.dat.md5', 'stockmargin_final_dtls.IB-JP.dat', 'stockmargin_final_dtls.IB-JP.dat.md5', 'stockmargin_final_dtls.IB-SG.dat', 'stockmargin_final_dtls.IB-SG.dat.md5', 'stockmargin_final_dtls.IB-UKL.dat', 'stockmargin_final_dtls.IB-UKL.dat.md5', 'stockmargin_final_dtls.IBLLC-US.dat', 'stockmargin_final_dtls.IBLLC-US.dat.md5', 'swedish.txt', 'swedish.txt.md5', 'swiss.txt', 'swiss.txt.md5', 'usa.txt', 'usa.txt.md5']
- `03:54:40` files: australia.txt 16400 bytes, written 20261206224148; austria.txt 119484 bytes, written 20261206224148; belgium.txt 9017 bytes, written 20261206224148; british.txt 390488 bytes, written 20261206224148; canada.txt 317474 bytes, written 20261206224148; dutch.txt 387042 bytes, written 20261206224148; france.txt 262736 bytes, written 20261206224148; germany.txt 751195 bytes, written 20261206224148; hongkong.txt 66393 bytes, written 20261206224148; india.txt 93 bytes, written 20261206224148; italy.txt 124499 bytes, written 20261206224148; japan.txt 66518 bytes, written 20261206224148; mexico.txt 61392 bytes, written 20261206224148; singapore.txt 93 bytes, written 20261206224148; spain.txt 11229 bytes, written 20261206224148; swedish.txt 41111 bytes, written 20261206224150; swiss.txt 117349 bytes, written 20261206224150; usa.txt 1838123 bytes, written 20261206224150
- `03:54:40` usa.txt: 1838123 bytes, 20255 lines; lines that start with #: ['#BOF|2026.12.06|22:41:21', '#SYM|CUR|NAME|CON|ISIN|REBATERATE|FEERATE|AVAILABLE|FIGI|', '#EOF|20252', '... #EOF|20252']
- `03:54:40` columns: ['SYM', 'CUR', 'NAME', 'CON', 'ISIN', 'REBATERATE', 'FEERATE', 'AVAILABLE', 'FIGI']
- `03:54:40` data rows: 20252; fields per row: [10]
- `03:54:40` currencies: {'USD': 20000, 'CAD': 131, 'EUR': 97, 'HKD': 10, 'GBP': 9, 'CHF': 3}
- `03:54:40` fee rate (% a year): 20110 numbers, 142 not numbers; quantiles {0.5: 1.22, 0.75: 6.5026, 0.9: 18.1503, 0.95: 38.749, 0.99: 167.0754}; highest 4438.4777; over 10%: 3795, over 50%: 814, over 100%: 420
- `03:54:40` rebate rate: 20110 numbers; lowest -4434.5977, median 2.6276, highest 3.88
- `03:54:40` shares available: shapes {'number': 19472, 'capped (>N)': 780}; of the numbers: zero 0, under 10,000: 3863, median 100000
- `03:54:40` symbols: 20252, distinct 20252; with a space 430, with a dot 422; examples of odd ones ['049323AB4', '0GT1', '1JV1', '1W4', '2391358D', '2575343D', '2777456Q', '2UE', '3AT', '3LI', '44194', '44375']
- `03:54:40`    AAPL: ['AAPL', 'USD', '3.6300', '0.2500', '>10000000']
- `03:54:40`    NVDA: ['NVDA', 'USD', '3.6300', '0.2500', '>10000000']
- `03:54:40`    TSLA: ['TSLA', 'USD', '3.6300', '0.2500', '>10000000']
- `03:54:40`    GME: ['GME', 'USD', '3.4664', '0.4136', '>10000000']
- `03:54:40`    AMC: ['AMC', 'USD', '3.5999', '0.2801', '>10000000']
- `03:54:40`    SPY: ['SPY', 'USD', '3.6300', '0.2500', '6100000']
## B. Taiwan monthly revenue

- `03:54:43` listed (TWSE open data): HTTP 200, application/json, 611239 bytes, 1091 rows
- `03:54:43`    field names: ['出表日期', '資料年月', '公司代號', '公司名稱', '產業別', '營業收入-當月營收', '營業收入-上月營收', '營業收入-去年當月營收', '營業收入-上月比較增減(%)', '營業收入-去年同月增減(%)', '累計營業收入-當月累計營收', '累計營業收入-去年累計營收', '累計營業收入-前期比較增減(%)', '備註']
- `03:54:43`    the months held (ROC year + month): {'11510': 1091}
- `03:54:43`    report dates: {'1151117': 1091}
- `03:54:43`    2330: {'出表日期': '1151117', '資料年月': '11510', '公司代號': '2330', '公司名稱': '台積電', '產業別': '半導體業', '營業收入-當月營收': '586890319', '營業收入-上月營收': '511857399', '營業收入-去年當月營收': '367473051', '營業收入-上月比較增減(%)': '14.658949962741477', '營業收入-去年同月增減(%)': '59.709757600700904', '累計營業收入-當月累計營收': '4485617293', '累計營業收入-去年累計營收': '3130436902', '累計營業收入-前期比較增減(%)': '43.29045540365918', '備註': '因先進製程產品需求增加所致。'}
- `03:54:43`    2317: {'出表日期': '1151117', '資料年月': '11510', '公司代號': '2317', '公司名稱': '鴻海', '產業別': '其他電子業', '營業收入-當月營收': '1305319612', '營業收入-上月營收': '1158633235', '營業收入-去年當月營收': '895708525', '營業收入-上月比較增減(%)': '12.660294264733395', '營業收入-去年同月增減(%)': '45.730399518079835', '累計營業收入-當月累計營收': '8975092122', '累計營業收入-去年累計營收': '6392673413', '累計營業收入-前期比較增減(%)': '40.39653744470115', '備註': '-'}
- `03:54:43`    2382: {'出表日期': '1151117', '資料年月': '11510', '公司代號': '2382', '公司名稱': '廣達', '產業別': '電腦及週邊設備業', '營業收入-當月營收': '353250414', '營業收入-上月營收': '325299509', '營業收入-去年當月營收': '173195793', '營業收入-上月比較增減(%)': '8.592360033350065', '營業收入-去年同月增減(%)': '103.9601585472691', '累計營業收入-當月累計營收': '3314608702', '累計營業收入-去年累計營收': '1658247816', '累計營業收入-前期比較增減(%)': '99.88620940840123', '備註': '產品組合變更'}
- `03:54:43`    6669: {'出表日期': '1151117', '資料年月': '11510', '公司代號': '6669', '公司名稱': '緯穎', '產業別': '電腦及週邊設備業', '營業收入-當月營收': '165131828', '營業收入-上月營收': '172620352', '營業收入-去年當月營收': '91264205', '營業收入-上月比較增減(%)': '-4.338146639858549', '營業收入-去年同月增減(%)': '80.93821997353727', '累計營業收入-當月累計營收': '1154409844', '累計營業收入-去年累計營收': '749487034', '累計營業收入-前期比較增減(%)': '54.026659786085105', '備註': '主要係客戶需求強勁'}
- `03:54:43`    3661: {'出表日期': '1151117', '資料年月': '11510', '公司代號': '3661', '公司名稱': '世芯-KY', '產業別': '半導體業', '營業收入-當月營收': '10260317', '營業收入-上月營收': '9978701', '營業收入-去年當月營收': '1666156', '營業收入-上月比較增減(%)': '2.8221709418891296', '營業收入-去年同月增減(%)': '515.8077034803464', '累計營業收入-當月累計營收': '48060430', '累計營業收入-去年累計營收': '27841872', '累計營業收入-前期比較增減(%)': '72.61924772874468', '備註': '本月營收較去年同期增加，係因量產產品增加所致。'}
- `03:54:46` over the counter (TPEx open data): HTTP 200, application/json, 502825 bytes, 898 rows
- `03:54:46`    field names: ['出表日期', '資料年月', '公司代號', '公司名稱', '產業別', '營業收入-當月營收', '營業收入-上月營收', '營業收入-去年當月營收', '營業收入-上月比較增減(%)', '營業收入-去年同月增減(%)', '累計營業收入-當月累計營收', '累計營業收入-去年累計營收', '累計營業收入-前期比較增減(%)', '備註']
- `03:54:46`    the months held (ROC year + month): {'11510': 898}
- `03:54:46`    report dates: {'1151117': 898}
- `03:54:46`    5274: {'出表日期': '1151117', '資料年月': '11510', '公司代號': '5274', '公司名稱': '信驊', '產業別': '半導體業', '營業收入-當月營收': '2029553', '營業收入-上月營收': '1636326', '營業收入-去年當月營收': '730624', '營業收入-上月比較增減(%)': '24.03109160399578', '營業收入-去年同月增減(%)': '177.78351108093904', '累計營業收入-當月累計營收': '13834000', '累計營業收入-去年累計營收': '7372373', '累計營業收入-前期比較增減(%)': '87.64650133681516', '備註': '本月及本年增減百分比達50%以上者，主係伺服器晶片營收較去年同期成長所致。'}
- `03:54:48` public companies (TWSE open data): HTTP 200, application/json, 161109 bytes, 302 rows
- `03:54:48`    field names: ['出表日期', '資料年月', '公司代號', '公司名稱', '產業別', '營業收入-當月營收', '營業收入-上月營收', '營業收入-去年當月營收', '營業收入-上月比較增減(%)', '營業收入-去年同月增減(%)', '累計營業收入-當月累計營收', '累計營業收入-去年累計營收', '累計營業收入-前期比較增減(%)', '備註']
- `03:54:48`    the months held (ROC year + month): {'11510': 302}
- `03:54:48`    report dates: {'1151117': 302}
- `03:54:49` TWSE's catalogue: 143 paths; those about revenue or t187ap05: ['/opendata/t187ap05_P', '/opendata/t187ap05_L']
## B2. where the history sits (one recent month, one old month; listed and over the counter)

- `03:54:51` page, listed, 2025-10: HTTP 200, text/html, 451684 bytes, read as big5; rows that look like a company line: 996; holds 2330: True; first 160 characters: <html><script src='/nocopy.js'></script><head><style text='text/css'><!-- .tt {color:#000099;font-weight:normal;font-size:10pt} --> </style><meta http-equiv='Co
- `03:54:52` page, otc, 2025-10: HTTP 200, text/html, 393186 bytes, read as big5; rows that look like a company line: 868; holds 2330: False; first 160 characters: <html><script src='/nocopy.js'></script><head><style text='text/css'><!-- .tt {color:#000099;font-weight:normal;font-size:10pt} --> </style><meta http-equiv='Co
- `03:54:55` page, listed, 2013-01: HTTP 200, text/html, 335068 bytes, read as big5; rows that look like a company line: 803; holds 2330: True; first 160 characters: <html><script src='/nocopy.js'></script><head><style text='text/css'><!-- .tt {color:#000099;font-weight:normal;font-size:10pt} --> </style><meta http-equiv='Co
- `03:54:56` page, listed, 2010-06: HTTP 200, text/html, 487262 bytes, read as big5; rows that look like a company line: 1189; holds 2330: True; first 160 characters: <html><script src='/nocopy.js'></script><head><link rel='stylesheet' href='http://mops.tse.com.tw/ppp.css' type='text/css'><style text='text/css'><!-- .tt {colo
- `03:54:59` csv, listed, 2025-10: HTTP 200, ; charset=iso-8859-1, 202568 bytes, read as utf-8; rows that look like a company line: 0; holds 2330: True; first 160 characters: ﻿出表日期,資料年月,公司代號,公司名稱,產業別,營業收入-當月營收,營業收入-上月營收,營業收入-去年當月營收,營業收入-上月比較增減(%),營業收入-去年同月增減(%),累計營業收入-當月累計營收,累計營業收入-去年累計營收,累計營業收入-前期比較增減(%),備註 "115/12/06","114/10","11
- `03:54:59`    csv header: ﻿出表日期,資料年月,公司代號,公司名稱,產業別,營業收入-當月營收,營業收入-上月營收,營業收入-去年當月營收,營業收入-上月比較增減(%),營業收入-去年同月增減(%),累計營業收入-當月累計營收,累計營業收入-去年累計營收,累計營業收入-前期比較增減(%),備註
- `03:54:59`    csv row of 2330: 
- `03:55:01` csv, listed, 2013-01: HTTP 200, ; charset=iso-8859-1, 129490 bytes, read as utf-8; rows that look like a company line: 0; holds 2330: True; first 160 characters: ﻿出表日期,資料年月,公司代號,公司名稱,產業別,營業收入-當月營收,營業收入-上月營收,營業收入-去年當月營收,營業收入-上月比較增減(%),營業收入-去年同月增減(%),累計營業收入-當月累計營收,累計營業收入-去年累計營收,累計營業收入-前期比較增減(%),備註 "115/11/30","102/1","110
- `03:55:01`    csv header: ﻿出表日期,資料年月,公司代號,公司名稱,產業別,營業收入-當月營收,營業收入-上月營收,營業收入-去年當月營收,營業收入-上月比較增減(%),營業收入-去年同月增減(%),累計營業收入-當月累計營收,累計營業收入-去年累計營收,累計營業收入-前期比較增減(%),備註
- `03:55:01`    csv row of 2330: 
- `03:55:03` old host page, listed, 2025-10: HTTPError HTTP Error 404: 
