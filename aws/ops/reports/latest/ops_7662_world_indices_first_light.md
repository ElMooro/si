# ops 7662 - world indices: deployed, bank filled, first reading

**Status:** success  
**Duration:** 409.4s  
**Finished:** 2026-12-13T00:44:34+00:00  

## Data

| status |
|---|
| GREEN |

## Log
## A. what is deployed

- `00:44:17` justhodl-world-indices: code of 2026-12-13T00:43:53; 1024 MB, 600 s
- `00:44:17` ✅ deployed code is the repository's
- `00:44:17` ✅ schedule justhodl-world-indices-daily: cron(55 22 * * ? *) ENABLED
## B. first run (fills the private bank from 1990)

- `00:44:32` run in 15 s
- `00:44:32`   log: START RequestId: f55bb888-be2b-4bc4-9240-662a9368e4d6 Version: $LATEST
- `00:44:32`   log: END RequestId: f55bb888-be2b-4bc4-9240-662a9368e4d6
- `00:44:32`   log: REPORT RequestId: f55bb888-be2b-4bc4-9240-662a9368e4d6	Duration: 14902.08 ms	Billed Duration: 15059 ms	Memory Size: 1024 MB	Max Memory Used: 253 MB	Init Duration: 156.11 ms	
- `00:44:32`   log: XRAY TraceId: 1-6b1dea61-53381d0b05d7d6d27adb3c1e	SegmentId: 04200979d6a5b669	Sampled: true	
- `00:44:32` answer: {"ok": true, "head": {"as_of": "2026-12-12", "world_label": "Leaning down", "world_net": -32.6, "world_a200": 39.1, "world_boom": 2, "world_dump": 17, "world_n": 46, "groups": {"developed": {"label": "Mixed", "net": 0.0, "a200": 59.1, "counts": {"DUMPING": 4, "FALLING": 5, "MIXED": 4, "RISING": 9, "BOOMING": 0}, "n": 22}, "emerging": {"label": "Broad dump", "net": -57.1, "a200": 23.8, "counts": {"DUMPING": 11, "FALLING": 5, "MIXED": 1, "RISING": 2, "BOOMING": 2}, "n": 21}, "frontier": {"label": "Broad dump", "net": -100.0, "a200": 0.0, "counts": {"DUMPING": 2, "FALLING": 1, "MIXED": 0, "RISING": 0, "BOOMING": 0}, "n": 3}, "HK": {"label": "Broad dump", "net": -100.0, "a200": 0.0, "counts": {"DUMPING": 3, "FALLING": 1, "MIXED": 0, "RISING": 0, "BOOMING": 0}, "n": 4}, "KR": {"label": "Broad dump", "net": -100.0, "a200": 0.0, "counts": {"DUMPING": 3, "FALLING": 0, "MIXED": 0, "RISING": 0, "BOOMING": 0}, "n": 3}, "JP": {"label": "Broad dump", "net": -100.0, "a200": 0.0, "counts": {"DUMPING": 2, "FALLING": 1, "MIXED": 0, "RISING": 0, "BOOMING": 0}, "n": 3}, "world": {"label": "Leaning down", "net": -32.6, "a200": 39.1, "counts": {"DUMPING": 17, "FALLING": 11, "MIXED": 5, "RISING": 11, "BOOMING": 2}, "n": 46}}}, "markets": 50, "left_out": 19, "elapsed_seconds": 14.5}
- `00:44:33` ✅ bank has files
- `00:44:33` ✅ the bank is private (world-indices-bank/%5EAEX.json.gz answers 403)
## C. the reading

- `00:44:34` ✅ data/world-indices.json is public (626703 bytes)
- `00:44:34` ✅ history.json is public
- `00:44:34` head: {"as_of": "2026-12-12", "world_label": "Leaning down", "world_net": -32.6, "world_a200": 39.1, "world_boom": 2, "world_dump": 17, "world_n": 46}
- `00:44:34`   developed: Mixed net 0.0 n 22 counts {'DUMPING': 4, 'FALLING': 5, 'MIXED': 4, 'RISING': 9, 'BOOMING': 0} a200 59.1 | 13w ago 68.2 | idx 3M -2.37 1Y 9.97 | from 1995-01-06 | rank 30
- `00:44:34`   emerging: Broad dump net -57.1 n 21 counts {'DUMPING': 11, 'FALLING': 5, 'MIXED': 1, 'RISING': 2, 'BOOMING': 2} a200 23.8 | 13w ago -19.0 | idx 3M -7.57 1Y 3.5 | from 1995-01-06 | rank 11
- `00:44:34`   frontier: Broad dump net -100.0 n 3 counts {'DUMPING': 2, 'FALLING': 1, 'MIXED': 0, 'RISING': 0, 'BOOMING': 0} a200 0.0 | 13w ago -25.0 | idx 3M -8.12 1Y -5.71 | from 1998-10-30 | rank 5
- `00:44:34`   HK: Broad dump net -100.0 n 4 counts {'DUMPING': 3, 'FALLING': 1, 'MIXED': 0, 'RISING': 0, 'BOOMING': 0} a200 0.0 | 13w ago 0.0 | idx 3M -7.19 1Y -11.42 | from 1995-01-06 | rank 23
- `00:44:34`   KR: Broad dump net -100.0 n 3 counts {'DUMPING': 3, 'FALLING': 0, 'MIXED': 0, 'RISING': 0, 'BOOMING': 0} a200 0.0 | 13w ago 0.0 | idx 3M -25.53 1Y 40.64 | from 1995-01-06 | rank 31
- `00:44:34`   JP: Broad dump net -100.0 n 3 counts {'DUMPING': 2, 'FALLING': 1, 'MIXED': 0, 'RISING': 0, 'BOOMING': 0} a200 0.0 | 13w ago 66.7 | idx 3M -9.59 1Y 11.84 | from 1995-01-06 | rank 28
- `00:44:34`   world: Leaning down net -32.6 n 46 counts {'DUMPING': 17, 'FALLING': 11, 'MIXED': 5, 'RISING': 11, 'BOOMING': 2} a200 39.1 | 13w ago 21.3 | idx 3M -5.09 1Y 5.89 | from 1995-01-06 | rank 19
- `00:44:34` ✅ the United States first
- `00:44:34`   DM US United States ^GSPC from 1990-01-02 last 2026-12-11 state FALLING 3M -7.72
- `00:44:34`   DM BE Belgium ^BFX from 1991-04-09 last 2026-12-11 state RISING 3M 7.98
- `00:44:34`   DM CH Switzerland ^SSMI from 1990-11-09 last 2026-12-11 state RISING 3M 7.94
- `00:44:34`   DM DK Denmark ^OMXC20 from 2009-05-29 last 2026-12-11 state RISING 3M 5.71
- `00:44:34`   DM NZ New Zealand ^NZ50 from 2003-01-03 last 2026-12-11 state RISING 3M 3.43
- `00:44:34`   DM PT Portugal PGAL from 2013-11-13 last 2024-02-16 state None 3M 1.73
- `00:44:34`   DM AU Australia ^AXJO from 1992-11-23 last 2026-12-11 state RISING 3M 1.53
- `00:44:34`   DM GB United Kingdom ^FTSE from 1990-01-02 last 2026-12-11 state RISING 3M 1.32
- `00:44:34`   DM SE Sweden ^OMXS30 from 1990-01-01 last 2026-12-11 state RISING 3M 1.0
- `00:44:34`   DM FR France ^FCHI from 1990-03-01 last 2026-12-11 state RISING 3M 0.62
- `00:44:34`   DM NL Netherlands ^AEX from 1992-10-12 last 2026-12-11 state RISING 3M 0.29
- `00:44:34`   DM DE Germany ^GDAXI from 1990-01-02 last 2026-12-11 state MIXED 3M -0.99
- `00:44:34`   DM IL Israel ^TA125.TA from 1992-10-08 last 2026-12-11 state FALLING 3M -1.1
- `00:44:34`   DM NO Norway ^OSEAX from 2013-03-05 last 2026-12-11 state MIXED 3M -2.69
- `00:44:34`   DM CA Canada ^GSPTSE from 1990-01-02 last 2026-12-11 state FALLING 3M -2.76
- `00:44:34`   DM ES Spain ^IBEX from 1993-07-12 last 2026-12-11 state MIXED 3M -4.01
- `00:44:34`   DM IT Italy FTSEMIB.MI from 1997-12-31 last 2026-12-11 state FALLING 3M -6.24
- `00:44:34`   DM FI Finland ^OMXH25 from 2009-05-29 last 2026-12-11 state FALLING 3M -7.35
- `00:44:34`   DM IE Ireland EIRL from 2010-05-07 last 2026-12-11 state MIXED 3M -7.48
- `00:44:34`   DM AT Austria ^ATX from 1992-11-11 last 2026-12-11 state DUMPING 3M -9.97
- `00:44:34`   DM JP Japan ^N225 from 1990-01-04 last 2026-12-11 state DUMPING 3M -10.07
- `00:44:34`   DM HK Hong Kong ^HSI from 1990-01-02 last 2026-12-11 state DUMPING 3M -10.39
- `00:44:34`   DM SG Singapore ^STI from 1990-01-02 last 2026-12-11 state DUMPING 3M -16.13
- `00:44:34`   EM AE United Arab Emirates UAE from 2014-05-01 last 2026-12-11 state BOOMING 3M 16.14
- `00:44:34`   EM IN India ^NSEI from 2007-09-17 last 2026-12-11 state BOOMING 3M 10.79
- `00:44:34`   EM MX Mexico ^MXX from 1991-11-07 last 2026-12-11 state RISING 3M 8.15
- `00:44:34`   EM QA Qatar QAT from 2014-05-01 last 2026-12-11 state RISING 3M 6.41
- `00:44:34`   EM PL Poland WIG20.WA from 1994-04-18 last 2026-12-11 state MIXED 3M -3.18
- `00:44:34`   EM KW Kuwait KWT from 2020-09-03 last 2026-12-11 state FALLING 3M -4.45
- `00:44:34`   EM CN China 000001.SS from 1990-12-19 last 2026-12-11 state FALLING 3M -6.66
- `00:44:34`   EM SA Saudi Arabia ^TASI.SR from 1990-01-01 last 2026-12-10 state FALLING 3M -7.83
- `00:44:34`   EM MY Malaysia ^KLSE from 1990-01-02 last 2026-12-11 state FALLING 3M -9.18
- `00:44:34`   EM PH Philippines EPHE from 2010-09-29 last 2026-12-11 state DUMPING 3M -10.32
- `00:44:34`   EM TH Thailand ^SET.BK from 1990-01-02 last 2026-12-11 state DUMPING 3M -10.5
- `00:44:34`   EM CL Chile ECH from 2007-11-20 last 2026-12-11 state DUMPING 3M -11.35
- `00:44:34`   EM BR Brazil ^BVSP from 1993-04-27 last 2026-12-11 state DUMPING 3M -11.77
- `00:44:34`   EM GR Greece GREK from 2011-12-08 last 2026-12-11 state DUMPING 3M -12.86
- `00:44:34`   EM ZA South Africa ^JN0U.JO from 2017-09-26 last 2026-12-11 state DUMPING 3M -13.67
- `00:44:34`   EM PE Peru EPU from 2009-06-22 last 2026-12-11 state DUMPING 3M -16.89
- `00:44:34`   EM CO Colombia COLO from 2009-02-09 last 2026-12-11 state DUMPING 3M -17.89
- `00:44:34`   EM TW Taiwan ^TWII from 1997-07-02 last 2026-12-11 state DUMPING 3M -20.29
- `00:44:34`   EM ID Indonesia ^JKSE from 1990-04-06 last 2026-12-11 state FALLING 3M -20.59
- `00:44:34`   EM TR Turkey XU100.IS from 1997-07-01 last 2026-12-11 state DUMPING 3M -25.51
- `00:44:34`   EM KR South Korea ^KS11 from 1990-01-03 last 2026-12-11 state DUMPING 3M -26.71
- `00:44:34`   EM CZ Czechia None from None last None state None 3M None
- `00:44:34`   EM HU Hungary None from None last None state None 3M None
- `00:44:34`   FM RU Russia IMOEX.ME from 1997-09-22 last 2026-12-12 state DUMPING 3M -3.02
- `00:44:34`   FM VN Vietnam VNM from 2009-08-14 last 2026-12-11 state DUMPING 3M -9.2
- `00:44:34`   FM EG Egypt ^CASE30 from 1998-01-01 last 2026-12-10 state FALLING 3M -9.87
- `00:44:34`   FM AR Argentina ^MERV from 1996-10-08 last 2026-10-16 state None 3M -10.56
- `00:44:34`   FM NG Nigeria NGE from 2013-04-03 last 2024-03-28 state None 3M -32.25
- `00:44:34`   FM KE Kenya None from None last None state None 3M None
- `00:44:34`   FM PK Pakistan PAK from 2015-04-23 last 2025-06-11 state None 3M None
- `00:44:34`   FM MA Morocco None from None last None state None 3M None
- `00:44:34`   FM RO Romania None from None last None state None 3M None
- `00:44:34`   FM KZ Kazakhstan None from None last None state None 3M None
- `00:44:34`   FM LK Sri Lanka None from None last None state None 3M None
- `00:44:34`   FM BD Bangladesh None from None last None state None 3M None
- `00:44:34`   FM HR Croatia None from None last None state None 3M None
- `00:44:34`   FM SI Slovenia None from None last None state None 3M None
- `00:44:34`   FM EE Estonia None from None last None state None 3M None
- `00:44:34`   FM LT Lithuania None from None last None state None 3M None
- `00:44:34`   FM IS Iceland None from None last None state None 3M None
- `00:44:34`   FM BH Bahrain None from None last None state None 3M None
- `00:44:34`   FM OM Oman None from None last None state None 3M None
- `00:44:34`   FM TN Tunisia None from None last None state None 3M None
- `00:44:34`   FM MU Mauritius None from None last None state None 3M None
- `00:44:34`   FM JO Jordan None from None last None state None 3M None
- `00:44:34`   FM BG Bulgaria None from None last None state None 3M None
- `00:44:34`   single HK: ^HSI DUMPING from 1990-01-02, ^HSCE DUMPING from 1993-07-15, FXI DUMPING from 2004-10-08, EWH FALLING from 1996-03-18
- `00:44:34`   single KR: ^KS11 DUMPING from 1990-01-03, KOSPI200.KS DUMPING from 1990-01-03, EWY DUMPING from 2000-05-12
- `00:44:34`   single JP: ^N225 DUMPING from 1990-01-04, ^N300 FALLING from 1998-04-06, EWJ DUMPING from 1996-03-18
- `00:44:34` ✅ weeks from 1995-01-06 to 2026-12-12 (1668)
- `00:44:34` world breadth first week 1995-01-06
- `00:44:34`     1995-01-06 net -41.7 on 24 markets
- `00:44:34`     1996-01-05 net 76.0 on 25 markets
- `00:44:34`     1997-01-03 net 72.0 on 25 markets
- `00:44:34`     1998-01-02 net -19.2 on 26 markets
- `00:44:34`     1999-01-01 net 32.3 on 31 markets
- `00:44:34`     2000-01-07 net 90.3 on 31 markets
- `00:44:34`     2001-01-05 net -58.1 on 31 markets
- `00:44:34`     2002-01-04 net 48.4 on 31 markets
- `00:44:34`     2003-01-03 net -3.2 on 31 markets
- `00:44:34`     2004-01-02 net 96.9 on 32 markets
- `00:44:34`     2005-01-07 net 81.2 on 32 markets
- `00:44:34`     2006-01-06 net 90.6 on 32 markets
- `00:44:34`     2007-01-05 net 84.4 on 32 markets
- `00:44:34`     2008-01-04 net -34.4 on 32 markets
- `00:44:34`     2009-01-02 net -97.1 on 34 markets
- `00:44:34`     2010-01-01 net 85.7 on 35 markets
- `00:44:34`     2011-01-07 net 84.6 on 39 markets
- `00:44:34`     2012-01-06 net -4.9 on 41 markets
- `00:44:34`     2013-01-04 net 97.6 on 42 markets
- `00:44:34`     2014-01-03 net 41.9 on 43 markets
- `00:44:34`     2015-01-02 net -2.2 on 45 markets
- `00:44:34`     2016-01-01 net -25.5 on 47 markets
- `00:44:34`     2017-01-06 net 56.2 on 48 markets
- `00:44:34`     2018-01-05 net 81.2 on 48 markets
- `00:44:34`     2019-01-04 net -71.4 on 49 markets
- `00:44:34`     2020-01-03 net 71.4 on 49 markets
- `00:44:34`     2021-01-01 net 93.9 on 49 markets
- `00:44:34`     2022-01-07 net 36.0 on 50 markets
- `00:44:34`     2023-01-06 net 36.0 on 50 markets
- `00:44:34`     2024-01-05 net 72.0 on 50 markets
- `00:44:34`     2025-01-03 net -4.3 on 47 markets
- `00:44:34`     2026-01-02 net 76.6 on 47 markets
- `00:44:34` ✅ world breadth now -32.6 (Leaning down) on 46 markets
- `00:44:34` test: {"world": {"13w": [{"band": "Broad dump", "weeks": 289, "avg_pct": 2.77, "up_share": 64}, {"band": "Leaning down", "weeks": 119, "avg_pct": 2.49, "up_share": 61}, {"band": "Mixed", "weeks": 203, "avg_pct": 0.73, "up_share": 57}, {"band": "Leaning up", "weeks": 235, "avg_pct": 2.13, "up_share": 71}, {"band": "Broad boom", "weeks": 809, "avg_pct": 2.86, "up_share": 71}], "26w": [{"band": "Broad dump", "weeks": 289, "avg_pct": 6.5, "up_share": 68}, {"band": "Leaning down", "weeks": 119, "avg_pct": 4.89, "up_share": 67}, {"band": "Mixed", "weeks": 203, "avg_pct": 2.0, "up_share": 55}, {"band": "Leaning up", "weeks": 232, "avg_pct": 4.42, "up_share": 70}, {"band": "Broad boom", "weeks": 799, "avg_pct": 5.5, "up_share": 77}], "52w": [{"band": "Broad dump", "weeks": 289, "avg_pct": 14.66, "up_share": 74}, {"band": "Leaning down", "weeks": 119, "avg_pct": 7.87, "up_share": 66}, {"band": "Mixed", "weeks": 200, "avg_pct": 6.4, "up_share": 52}, {"band": "Leaning up", "weeks": 224, "avg_pct": 10.05, "up_share": 67}, {"band": "Broad boom", "weeks": 784, "avg_pct": 10.02, "up_share": 78}]}, "spx": {"13w": [{"band": "Broad dump", "weeks": 289, "avg_pct": 2.47, "up_share": 64}, {"band": "Leaning down", "weeks": 119, "avg_pct": 2.2, "up_share": 59}, {"band": "Mixed", "weeks": 203, "avg_pct": 1.05, "up_share": 64}, {"band": "Leaning up", "weeks": 235, "avg_pct": 2.31, "up_share": 69}, {"band": "Broad boom", "weeks": 809, "avg_pct": 2.91, "up_share": 75}], "26w": [{"band": "Broad dump", "weeks": 289, "avg_pct": 4.78, "up_share": 63}, {"band": "Leaning down", "weeks": 119, "avg_pct": 5.16, "up_share": 63}, {"band": "Mixed", "weeks": 203, "avg_pct": 2.47, "up_share": 62}, {"band": "Leaning up", "weeks": 232, "avg_pct": 4.24, "up_share": 75}, {"band": "Broad boom", "weeks": 799, "avg_pct": 5.92, "up_share": 81}], "52w": [{"band": "Broad dump", "weeks": 289, "avg_pct": 10.75, "up_share": 73}, {"band": "Leaning down", "weeks": 119, "avg_pct": 9.56, "up_share": 79}, {"band": "Mixed", "weeks": 200, "avg_pct": 6.68, "up_share": 70}, {"band": "Leaning up", "weeks": 224, "avg_pct": 10.38, "up_share": 78}, {"band": "Broad boom", "weeks": 784, "avg_pct": 10.76, "up_share": 83}]}}
- `00:44:34` flips: [{"week": "2025-05-30", "from": "Leaning up", "to": "Broad boom"}, {"week": "2025-06-20", "from": "Broad boom", "to": "Leaning up"}, {"week": "2025-06-27", "from": "Leaning up", "to": "Broad boom"}, {"week": "2026-03-13", "from": "Broad boom", "to": "Leaning up"}, {"week": "2026-04-10", "from": "Leaning up", "to": "Broad boom"}, {"week": "2026-04-24", "from": "Broad boom", "to": "Leaning up"}, {"week": "2026-06-12", "from": "Leaning up", "to": "Broad boom"}, {"week": "2026-07-17", "from": "Broad boom", "to": "Leaning up"}, {"week": "2026-07-31", "from": "Leaning up", "to": "Broad boom"}, {"week": "2026-09-18", "from": "Broad boom", "to": "Leaning up"}, {"week": "2026-11-20", "from": "Mixed", "to": "Broad dump"}, {"week": "2026-11-27", "from": "Broad dump", "to": "Leaning down"}]
- `00:44:34` left out: Czechia, Hungary, Kenya, Morocco, Romania, Kazakhstan, Sri Lanka, Bangladesh, Croatia, Slovenia, Estonia, Lithuania, Iceland, Bahrain, Oman, Tunisia, Mauritius, Jordan, Bulgaria
- `00:44:34` notes: {"PSEI.PS": "not served", "PSI20.LS": "not served", "VNINDEX.VN": "not served", "^AMGNRLX": "not served", "^BETI": "not served", "^BHSEASI": "not served", "^BUX": "not served", "^COLCAP": "not served", "^CRBEX": "not served", "^CSE": "not served", "^DFMGI": "not served", "^DSEX": "not served", "^GNRI.QA": "not served", "^HSTECH": "not served", "^IPSA": "not served", "^ISEQ": "not served", "^J203.JO": "not served", "^KQ11": "not served", "^KSE": "not served", "^KWSE": "not served", "^KZX": "not served", "^MASI": "not served", "^MSM30": "not served", "^NGSEINDEX": "not served", "^NSE20": "not served", "^OMXIPI": "not served", "^OMXTGI": "not served", "^OMXVGI": "not served", "^PX": "not served", "^SBITOP": "not served", "^SEMDEX": "not served", "^SOFIX": "not served", "^SPBLPGPT": "not served", "^TOPX": "not served", "^TUNINDEX": "not served", "^KSE100": "not served", "^PSEI": "not served", "^PSI20": "not served", "^VNINDEX": "not served"}
