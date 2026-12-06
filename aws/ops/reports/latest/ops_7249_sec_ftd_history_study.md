# ops 7249 - the SEC's Fails-to-Deliver archive, whole (read only)

**Status:** success  
**Duration:** 11.6s  
**Finished:** 2026-12-06T15:55:56+00:00  

## Log
## 1. what the SEC advertises

- `15:55:45` index page: 422,021 B, 439 zip links
- `15:55:45` half-month files: 415 ((2009, 7, 'a') .. (2026, 11, 'a')); quarterly files: 22 ((2004, 1) .. (2009, 2)); other zip links: 2 ['https://www.sec.gov/files/data/fails-deliver-data/cnsfails201910a_0.zip', 'https://www.sec.gov/files/data/other/fails-deliver-data/cnsfails202308b_0.zip']
- `15:55:45` folders: {'/files/data/fails-deliver-data': 218, '/files/data/frequently-requested-foia-document-fails-deliver-data': 212, '/files/data/other/fails-deliver-data': 3, '/files/node/add/data_distribution': 6}
- `15:55:45` half-month sequence: 415 files, gaps [('2019-09b', '2019-10b'), ('2023-08a', '2023-09a')]
- `15:55:45` quarter sequence: 22 files, gaps []
## 2. six files across the years

- `15:55:47` cnsp_sec_fails_2004q1.zip: 526,644 B in 0.7 s
- `15:55:47`     member cnsp_sec_fails_200403.txt: 1,425,068 B, utf-8, 25,384 lines; columns [SETTLEMENT DATE|CUSIP|SYMBOL|QUANTITY (FAILS)|DESCRIPTION|PRICE]; fields a row {6: 25381}
- `15:55:47`         dates 9 (20040322 .. 20040401); rows a date min/middle/max [2751, 2814, 2947]; of 10,000 or more [2751, 2814, 2947]; rows under 10,000: 0; priced 0.0; odd quantities 0; repeated 0; parsed in 0.04 s
- `15:55:47`         lines that are not rows (last four): ['Trailer record count 25381', 'Trailer total quantity of shares 7343986170']; largest on the first date: ('PAVP', 55698566)
- `15:55:49` cnsp_sec_fails_2008q3.zip: 5,901,160 B in 1.0 s
- `15:55:49`     member cnsp_sec_fails_200809.txt: 8,809,542 B, latin-1, 145,400 lines; columns [SETTLEMENT DATE|CUSIP|SYMBOL|QUANTITY (FAILS)|DESCRIPTION|PRICE]; fields a row {6: 145399}
- `15:55:49`         dates 21 (20080902 .. 20080930); rows a date min/middle/max [2960, 8851, 11316]; of 10,000 or more [2437, 3241, 4198]; rows under 10,000: 76,712; priced 0.947; odd quantities 0; repeated 0; parsed in 0.26 s
- `15:55:49`         lines that are not rows (last four): []; largest on the first date: ('RSMI', 103854889)
- `15:55:49`     member cnsp_sec_fails_200808.txt: 4,001,272 B, utf-8, 65,062 lines; columns [SETTLEMENT DATE|CUSIP|SYMBOL|QUANTITY (FAILS)|DESCRIPTION|PRICE]; fields a row {6: 65059}
- `15:55:49`         dates 21 (20080801 .. 20080829); rows a date min/middle/max [2813, 3093, 3480]; of 10,000 or more [2813, 3093, 3480]; rows under 10,000: 0; priced 0.879; odd quantities 0; repeated 0; parsed in 0.13 s
- `15:55:49`         lines that are not rows (last four): ['Trailer record count 65059', 'Trailer total quantity of shares 21774889932']; largest on the first date: ('SWVC', 180535695)
- `15:55:49`     member cnsp_sec_fails_200807.txt: 4,609,636 B, utf-8, 74,888 lines; columns [SETTLEMENT DATE|CUSIP|SYMBOL|QUANTITY (FAILS)|DESCRIPTION|PRICE]; fields a row {6: 74885}
- `15:55:49`         dates 22 (20080701 .. 20080731); rows a date min/middle/max [3163, 3406, 3771]; of 10,000 or more [3163, 3406, 3771]; rows under 10,000: 0; priced 0.895; odd quantities 0; repeated 0; parsed in 0.13 s
- `15:55:49`         lines that are not rows (last four): ['Trailer record count 74885', 'Trailer total quantity of shares 34610583690']; largest on the first date: ('RSMI', 113885876)
- `15:55:51` cnsp_sec_fails_2009q2.zip: 5,043,605 B in 1.0 s
- `15:55:51`     member cnsp_sec_fails_200905.txt: 8,198,180 B, latin-1, 136,590 lines; columns [SETTLEMENT DATE|CUSIP|SYMBOL|QUANTITY (FAILS)|DESCRIPTION|PRICE]; fields a row {6: 136589}
- `15:55:51`         dates 20 (20090501 .. 20090529); rows a date min/middle/max [6269, 6857, 7399]; of 10,000 or more [885, 1087, 1368]; rows under 10,000: 114,809; priced 0.981; odd quantities 0; repeated 0; parsed in 0.21 s
- `15:55:51`         lines that are not rows (last four): []; largest on the first date: ('MOBL', 64740530)
- `15:55:51`     member cnsp_sec_fails_200904.txt: 8,458,077 B, utf-8, 141,216 lines; columns [SETTLEMENT DATE|CUSIP|SYMBOL|QUANTITY (FAILS)|DESCRIPTION|PRICE]; fields a row {6: 141214}
- `15:55:51`         dates 21 (20090401 .. 20090430); rows a date min/middle/max [6435, 6720, 7131]; of 10,000 or more [882, 991, 1344]; rows under 10,000: 119,766; priced 0.979; odd quantities 0; repeated 0; parsed in 0.24 s
- `15:55:51`         lines that are not rows (last four): []; largest on the first date: ('CMLT', 157830627)
- `15:55:51`     member cnsp_sec_fails_200906.txt: 8,708,837 B, utf-8, 145,092 lines; columns [SETTLEMENT DATE|CUSIP|SYMBOL|QUANTITY (FAILS)|DESCRIPTION|PRICE]; fields a row {6: 145090}
- `15:55:51`         dates 22 (20090601 .. 20090630); rows a date min/middle/max [6260, 6603, 7013]; of 10,000 or more [879, 1001, 1158]; rows under 10,000: 123,171; priced 0.981; odd quantities 0; repeated 0; parsed in 0.25 s
- `15:55:51`         lines that are not rows (last four): []; largest on the first date: ('SMWFE', 178666674)
- `15:55:53` cnsfails200907a.zip: 1,330,592 B in 0.3 s
- `15:55:53`     member cnsfails200907a.txt: 3,461,052 B, utf-8, 57,540 lines; columns [SETTLEMENT DATE|CUSIP|SYMBOL|QUANTITY (FAILS)|DESCRIPTION|PRICE]; fields a row {6: 57537}
- `15:55:53`         dates 9 (20090701 .. 20090714); rows a date min/middle/max [5949, 6424, 6774]; of 10,000 or more [802, 928, 1261]; rows under 10,000: 48,854; priced 0.939; odd quantities 0; repeated 0; parsed in 0.09 s
- `15:55:53`         lines that are not rows (last four): ['Trailer record count 57537', 'Trailer total quantity of shares 3881580156']; largest on the first date: ('SORCQ', 27216498)
- `15:55:54` cnsfails201803a.zip: 1,100,605 B in 0.2 s
- `15:55:54`     member cnsfails201803a.txt: 2,980,958 B, latin-1, 48,627 lines; columns [SETTLEMENT DATE|CUSIP|SYMBOL|QUANTITY (FAILS)|DESCRIPTION|PRICE]; fields a row {6: 48624}
- `15:55:54`         dates 10 (20180301 .. 20180314); rows a date min/middle/max [4644, 4867, 5094]; of 10,000 or more [822, 893, 963]; rows under 10,000: 39,731; priced 0.984; odd quantities 0; repeated 0; parsed in 0.08 s
- `15:55:54`         lines that are not rows (last four): ['Trailer record count 48624', 'Trailer total quantity of shares 1406989471']; largest on the first date: ('AWGI', 4209786)
- `15:55:56` cnsfails202611a.zip: 1,263,646 B in 0.3 s
- `15:55:56`     member cnsfails202611a.txt: 3,492,266 B, utf-8, 55,720 lines; columns [SETTLEMENT DATE|CUSIP|SYMBOL|QUANTITY (FAILS)|DESCRIPTION|PRICE]; fields a row {6: 55717}
- `15:55:56`         dates 9 (20261102 .. 20261113); rows a date min/middle/max [5164, 5518, 9600]; of 10,000 or more [1006, 1182, 3108]; rows under 10,000: 43,034; priced 0.994; odd quantities 0; repeated 0; parsed in 0.09 s
- `15:55:56`         lines that are not rows (last four): ['Trailer record count 55717', 'Trailer total quantity of shares 2767762164']; largest on the first date: ('BURU', 19611190)
## 3. what the warehouse keeps of these files

- `15:55:56` data/sec-ftd-research/: 1729 objects, 1,446,071,246 B, newest 2026-12-04 21:42:14
- `15:55:56` data/warm/sec-ftd/: 410 objects, 545,713,644 B, newest 2026-08-16 15:24:26
- `15:55:56` data/warm/sec-ftd-history/: 0 objects, 0 B, newest None
- `15:55:56` sec-ftd/: 0 objects, 0 B, newest None
- `15:55:56` folders under data/warm/ named for fails: ['data/warm/dtcc-fails/', 'data/warm/sec-ftd/']
