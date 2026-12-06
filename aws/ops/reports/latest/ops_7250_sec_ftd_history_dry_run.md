# ops 7250 - dry run of the SEC fails archive's bank (read only)

**Status:** failure  
**Duration:** 16.2s  
**Finished:** 2026-12-06T16:07:02+00:00  

## Data

| failures |
|---|
| 1 |

## Log
## A. the engine's own run, dry, on the record's first six archives

- `16:06:48`     [sec-ftd-history] cnsp_sec_fails_2004q2.zip repeats ['2004-04-01'] of cnsp_sec_fails_2004q1.zip: ['same']
- `16:06:49` ✗ the dry run stopped: ValueError: the file's own control lines do not match its rows (56801 rows said, 56763 read)
## B. six archives of other eras, one by one

- `16:06:52` cnsp_sec_fails_2008q3.zip: 5,901,160 B; members [('cnsp_sec_fails_200807.txt', 'matches', 'utf-8', 0, 0, 0), ('cnsp_sec_fails_200808.txt', 'matches', 'utf-8', 0, 0, 0), ('cnsp_sec_fails_200809.txt', 'absent', 'latin-1', 0, 0, 0)]; 64 dates 2008-07-01 .. 2008-09-30; read and counted in 1.2 s
- `16:06:52`     a middle date: all 3307, of 10,000 or more 3246, of 100,000 958, of a million 130; shares 1,129,039,666; dollars 7,884,804,018 (priced 2924, set aside 22); still failing on the last date: 2437 securities
- `16:06:52`     around 2008-09-16, all listed: 3357 -> 11316; of 10,000 or more: 3357 -> 3450
- `16:06:52` ✅ the day before 2008-09-16 only balances of 10,000 or more are listed, from it every balance
- `16:06:52` ✅ cnsp_sec_fails_2008q3.zip reads whole
- `16:06:55` cnsp_sec_fails_2009q2.zip: 5,043,605 B; members [('cnsp_sec_fails_200904.txt', 'absent', 'utf-8', 0, 0, 0), ('cnsp_sec_fails_200905.txt', 'absent', 'latin-1', 0, 0, 0), ('cnsp_sec_fails_200906.txt', 'absent', 'utf-8', 0, 0, 0)]; 63 dates 2009-04-01 .. 2009-06-30; read and counted in 1.8 s
- `16:06:55`     a middle date: all 6698, of 10,000 or more 1015, of 100,000 225, of a million 38; shares 302,914,145; dollars 1,379,566,356 (priced 6559, set aside 11); still failing on the last date: 944 securities
- `16:06:55` ✅ cnsp_sec_fails_2009q2.zip reads whole
- `16:06:57` cnsfails200907a.zip: 1,330,592 B; members [('cnsfails200907a.txt', 'matches', 'utf-8', 0, 0, 0)]; 9 dates 2009-07-01 .. 2009-07-14; read and counted in 0.3 s
- `16:06:57`     a middle date: all 6424, of 10,000 or more 928, of 100,000 196, of a million 40; shares 442,179,080; dollars 1,161,238,362 (priced 6040, set aside 3); still failing on the last date: 802 securities
- `16:06:57` ✅ cnsfails200907a.zip reads whole
- `16:06:58` cnsfails201910a_0.zip: 776,219 B; members [('cnsfails201910a.txt', 'matches', 'latin-1', 0, 0, 0)]; 9 dates 2019-10-01 .. 2019-10-11; read and counted in 0.1 s
- `16:06:58`     a middle date: all 3861, of 10,000 or more 776, of 100,000 153, of a million 11; shares 89,327,093; dollars 1,640,356,806 (priced 3808, set aside 1); still failing on the last date: 752 securities
- `16:06:58` ✅ cnsfails201910a_0.zip reads whole
- `16:07:00` cnsfails202308b_0.zip: 1,811,310 B; members [('cnsfails202308b.txt', 'matches', 'utf-8', 0, 0, 0)]; 13 dates 2023-08-15 .. 2023-08-31; read and counted in 0.3 s
- `16:07:00`     a middle date: all 5878, of 10,000 or more 843, of 100,000 161, of a million 18; shares 142,301,204; dollars 2,174,397,381 (priced 5829, set aside 2); still failing on the last date: 749 securities
- `16:07:00` ✅ cnsfails202308b_0.zip reads whole
- `16:07:01` cnsfails202611a.zip: 1,263,646 B; members [('cnsfails202611a.txt', 'matches', 'utf-8', 0, 0, 0)]; 9 dates 2026-11-02 .. 2026-11-13; read and counted in 0.3 s
- `16:07:01`     a middle date: all 5518, of 10,000 or more 1182, of 100,000 321, of a million 43; shares 236,468,163; dollars 6,256,287,851 (priced 5478, set aside 3); still failing on the last date: 1491 securities
- `16:07:01` ✅ cnsfails202611a.zip reads whole
## C. may the engine's role write where the bank keeps its files

- `16:07:02` simulation: {'allowed': 2}
- `16:07:02` ✅ the role may read and write all five places
- `16:07:02` list the bucket (a missing file then answers 'no such key', not 'denied'): ['allowed']
## D. the older folder data/warm/sec-ftd/ (not read by the bank)

- `16:07:02` 410 objects, 545,713,644 B; first [('_manifest.json', 84868, '2026-08-16'), ('cnsfails200907a.csv.gz', 1329669, '2026-08-16')]; last [('cnsfails202606b.csv.gz', 1588064, '2026-08-16'), ('cnsfails202607a.csv.gz', 1237538, '2026-08-16')]
