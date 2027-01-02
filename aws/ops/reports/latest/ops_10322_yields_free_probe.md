## Bundesbank BBSIS

**Status:** success  
**Duration:** 14.3s  
**Finished:** 2026-12-18T15:53:27+00:00  

## Data

| boe_codes | tv_values |
|---|---|
|  | {"DE01Y": 3.017, "DE03MY": 2.843, "GB01MY": 4.1021, "GB01Y": 4.3588, "GB02Y": 4.6533, "GB03MY": 4.2378, "GB06MY": 4.3935, "HK01MY": 3.3719, "HK02Y": 3.7444, "HK03Y": 3.6889, "HK10Y": 3.939, "SG02Y": 2.035, "SG10Y": 2.155, "DK02Y": 2.8144, "IT01MY": 2.73, "IT01Y": 3.179, "IT03MY": 2.806, "IT06MY": 3.0441, "JP03MY": 1.414, "AT02Y": 3.0839, "BE02Y": 3.3738, "ES02Y": 3.1404, "FR02Y": 3.4296, "CN01Y": 1.081} |
| 35 |  |

## Log
- `15:53:14` accept application/vnd.sdmx.data+csv;version=1.0.0 status 200 bytes 34995
- `15:53:14` header: ﻿DATAFLOW;BBK_STD_FREQ;BBK_SEIS_BEARER_REG;BBK_SEIS_ITEM;BBK_SEIS_VALUATION;BBK_STD_CURRENCY;BBK_SEIS_ISSUER_CLASS;BBK_SEIS_LISTED_SUB;BBK_SEIS_SECURITY_CLASS;BBK_SEIS_MATURITY;BBK_SEIS_INTEREST_TYPE;BBK_SEIS_INTEREST_RATE;BBK_SEIS_REDEMPTION;BBK_SEIS_CERTIFICATE;BBK_SEIS_COVERAGE;BBK_SEIS_RATING;TI
- `15:53:15` accept text/csv status 200 bytes 34995
- `15:53:15` header: ﻿DATAFLOW;BBK_STD_FREQ;BBK_SEIS_BEARER_REG;BBK_SEIS_ITEM;BBK_SEIS_VALUATION;BBK_STD_CURRENCY;BBK_SEIS_ISSUER_CLASS;BBK_SEIS_LISTED_SUB;BBK_SEIS_SECURITY_CLASS;BBK_SEIS_MATURITY;BBK_SEIS_INTEREST_TYPE;BBK_SEIS_INTEREST_RATE;BBK_SEIS_REDEMPTION;BBK_SEIS_CERTIFICATE;BBK_SEIS_COVERAGE;BBK_SEIS_RATING;TI
## BoE warehouse yield codes

- `15:53:15` yield-like codes: IUDBEDR IUDLNZC IUDMNZC IUDSNZC
- `15:53:15` non-series keys: 
- `15:53:15` IUDBEDR hdr=DATE,IUDBEDR first=02 Jan 1975,11.5 last=16 Dec 2026,4 n=13136
- `15:53:15` IUDLNZC hdr=DATE,IUDLNZC first=11 Feb 1992,8.6654 last=15 Dec 2026,5.5206 n=8807
- `15:53:15` IUDMNZC hdr=DATE,IUDMNZC first=04 Jan 1982,15.0632 last=15 Dec 2026,4.9752 n=11363
- `15:53:15` IUDSNZC hdr=DATE,IUDSNZC first=04 Jan 1982,15.5517 last=15 Dec 2026,4.6081 n=11363
## HKMA

- `15:53:17` apidocs links: ./documentation/bank-svf-info ./documentation/coin-cart-schedule ./documentation/financial-market-infra ./documentation/insight-articles ./documentation/market-data-and-statistics ./documentation/press-releases ./documentation/recruitment ./documentation/tender-invitations /documentation/
- `15:53:18` market-data-and-statistics/monthly-statistical-bulletin/er-ir/efbn-yield-daily -> HTTP Error 400: 
- `15:53:19` market-data-and-statistics/monthly-statistical-bulletin/er-ir/efbn-indicative-yield-daily -> HTTP Error 400: 
- `15:53:20` market-data-and-statistics/monthly-statistical-bulletin/gov-bond/instit-bond-price-yield-daily -> HTTP Error 400: 
- `15:53:21` market-data-and-statistics/monthly-statistical-bulletin/er-ir/gov-bond-yield-daily -> HTTP Error 400: 
- `15:53:22` market-data-and-statistics/daily-monetary-statistics/daily-figures-interbank-liquidity -> HTTP Error 400: 
- `15:53:23` market-data-and-statistics/monthly-statistical-bulletin/er-ir/hk-interbank-ir-daily -> 200 {"header":{"success":true,"err_code":"0000","err_msg":"No error found"},"result":{"datasize":3,"records":[{"end_of_day":"2026-11-30","ir_overnight":4.20214,"ir_1w":3.57417,"ir_1m":3.27441,"ir_3m":3.5,"ir_6m":3.61964,"ir_9m":null,"ir_12m":4.08649},{"end_of_day":"2026-11-27","ir_overnight":3.82179,"ir_1w":3.43131,"ir_1m":3.13214,"ir_3m":3.46196,"ir_6m":3.60113,"ir_9m":null,"ir_12m":4.06018},{"end_of_day":"2026-11-26","ir_overnight":3.83691,"ir_1w":2.96601,"ir_1m":2.93506,"ir_3m":3.43625,"ir_6m":3.57679,"ir_9m":null,"ir_12m":4.05071}]}}
## Statistics Denmark DNRENTD

- `15:53:24` title: Interest rates updated 2026-12-18T08:00:00
- `15:53:24` var INSTRUMENT item: ODKNAA=The Nationalbanks official rates - Discount rate (Aug. 1987-); OFONAA=The Nationalbanks official rates - Current-account deposits (Aug 1987- ); OIRNAA=The Nationalbanks official rates - Lending (Jan. 1992-); OIBNAA=The Nationalbanks official rates - Certificates of deposit (Jan 1992-); DESNAA=DESTR Reference interest rate published by Danmarks Nationalbank ; DEONAA=DESTR Turnover in DKK ; DEKNAA=DESTR Concentration measure - largest bank's share of total turn over; DEMNAA=DESTR Method, with 1 equal normal and 0 equal contingency; PDRNAA=Reference interest rate - preDESTR, rate (March 2017 - March 2022); PDONAA=Reference interest rate - preDESTR, turnover (March 2017 - March 2022)
- `15:53:24` var LAND country: DK=DK: Denmark
- `15:53:24` var OPGOER methodology: E=Daily interest rates (per cent); A=Average (per cent); T=Turnover (DKK mio
- `15:53:24` var Tid time: 1983M05D10=1983M05D10; 1983M05D11=1983M05D11; 1983M05D13=1983M05D13; 1983M05D16=1983M05D16; 1983M05D17=1983M05D17; 1983M05D18=1983M05D18; 1983M05D19=1983M05D19; 1983M05D20=1983M05D20; 1983M05D24=1983M05D24; 1983M05D25=1983M05D25; 1983M05D26=1983M05D26; 1983M05D27=1983M05D27; 1983M05D30=1983M05D30; 1983M05D31=1983M05D31; 1983M06D01=1983M06D01; 1983M06D02=1983M06D02; 1983M06D03=1983M06D03; 1983M06D06=1983M06D06; 1983M06D07=1983M06D07; 1983M06D08=1983M06D08; 1983M06D09=1983M06D09; 1983M06D10=1983M06D10; 1983M06D13=1983M06D13; 1983M06D14=1983M06D14; 1983M06D15=1983M06D15; 1983M06D16=1983M06D16; 1983M06D17=1983M06D17; 1983M06D20=1983M06D20; 1983M06D21=1983M06D21; 1983M06D22=1983M06D22; 1983M06D23=1983M06D23; 1983M06D24=1983M06D24; 1983M06D27=1983M06D27; 1983M06D28=1983M06D28; 1983M06D29=1983M06D29; 1983M06D30=1983M06D30; 1983M07D01=1983M07D01; 1983M07D04=1983M07D04; 1983M07D05=1983M07D05; 1983M07D06=1983M07D06; 1983M07D07=1983M07D07; 1983M07D08=1983M07D08; 1983M07D11=1983M07D11; 1983M07D12=1983M07D12; 1983M07D13=1983M07D13; 1983M07D14=1983M07D14; 1983M07D15=1983M07D15; 1983M07D18=1983M07D18; 1983M07D19=1983M07D19; 1983M07D20=1983M07D20; 1983M07D21=1983M07D21; 1983M07D22=1983M07D22; 1983M07D25=1983M07D25; 1983M07D26=1983M07D26; 1983M07D27=1983M07D27; 1983M07D28=1983M07D28; 1983M07D29=1983M07D29; 1983M08D01=1983M08D01; 1983M08D02=1983M08D02; 1983M08D03=1983M08D03
## MAS

- `15:53:25` https://eservices.mas.gov.sg/statistics/api/v1/bondsandbills/m/listsgsyields -> HTTP Error 404: Not Found
- `15:53:26` https://www.mas.gov.sg/api/v1/bondsandbills/m/listsgsyields -> 200 853817 <!DOCTYPE html> <html lang="en" class="no-js"> <head> <meta charset="utf-8"/> <meta http-equiv="x-ua-compatible" content="IE=edge"/> <meta name="viewport" content="width=device-width,initial-scale=1,shrink-to-fit=no"/> <title>Maintenance</title> <meta name="robots" content="noindex,nofollow"/> <meta name="description" content="Back to Home"/> <link rel="icon" type="image/png" sizes="32x32" href="data:image/png;base64,iVBORw0KGgoAAAANSUhEUgAAACAAAAAgCAYAAABzenr0AAAABGdBTUEAALGPC/xhBQAAACBjSFJN AAB6JgAAgIQAAPoAAACA6AAAdTAAAOpgAAA6mAAAF3CculE8AAAABmJLR0QA/wD/AP+gvae
- `15:53:27` https://eservices.mas.gov.sg/statistics/fdanet/BenchmarkPricesAndYields.aspx -> 200 63815  <!DOCTYPE html PUBLIC "-//W3C//DTD XHTML 1.0 Transitional//EN" "http://www.w3.org/TR/xhtml1/DTD/xhtml1-transitional.dtd"> <html xmlns="http://www.w3.org/1999/xhtml" lang="en-us"> <head id="Head1"><title> SGS Prices and Yields - Benchmark Issues </title><meta charset="utf-8" /><meta http-equiv="X-UA-Compatible" content="IE=edge" /><meta name="description" content="#{title}" /><meta name="viewport" content="width=device-width, initial-scale=1" /> <!-- icons--> <link rel="apple-touch-icon" sizes="180x180" href="MasterPage/_assets/images/_favicon/apple-touch-icon.png" /><
- `15:53:27` ✅ probe done
