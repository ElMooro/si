# 7097 - Schedule 13D and 13G filings since 2026-07-01, read once

**Status:** success  
**Duration:** 1780.7s  
**Finished:** 2026-11-30T17:17:42+00:00  

## Data

| failed_checks | filings | left | read_now |
|---|---|---|---|
| 0 | 14179 | 0 | 14179 |

## Log
- `17:17:42` form index 2026 Q3: 7844 stake filings filed since 2026-07-01
- `17:17:42` form index 2026 Q4: 6335 stake filings filed since 2026-07-01
- `17:17:42` result: {"ok": true, "engine": "justhodl-stakes-harvest", "version": "1.0.0", "schema": "stakes-harvest.v1", "generated_at": "2026-11-30T17:17:42+00:00", "through": "2026-11-27", "read_now": 14179, "left": 0, "errors": {}, "filings": 14179, "run_seconds": 1780.0, "dry_run": false, "since": "2026-07-01", "listed": 14179, "bytes_written": 1065390}
- `17:17:42` ✅ the run ended in 1780 s: 14179 filings read now, 0 left, not read {}
- `17:17:42`   2026-07: 2531 filings {'SCHEDULE 13D/A': 285, 'SCHEDULE 13G/A': 1300, 'SCHEDULE 13G': 874, 'SCHEDULE 13D': 72}
- `17:17:42`   2026-08: 4466 filings {'SCHEDULE 13D/A': 383, 'SCHEDULE 13G/A': 2524, 'SCHEDULE 13G': 1452, 'SCHEDULE 13D': 107}
- `17:17:42`   2026-09: 847 filings {'SCHEDULE 13G': 235, 'SCHEDULE 13D/A': 308, 'SCHEDULE 13G/A': 213, 'SCHEDULE 13D': 91}
- `17:17:42`   2026-10: 2090 filings {'SCHEDULE 13D/A': 281, 'SCHEDULE 13G/A': 1126, 'SCHEDULE 13G': 590, 'SCHEDULE 13D': 93}
- `17:17:42`   2026-11: 4245 filings {'SCHEDULE 13G': 1271, 'SCHEDULE 13D/A': 364, 'SCHEDULE 13G/A': 2514, 'SCHEDULE 13D': 96}
- `17:17:42` ✅ 14179 filings are kept across 5 months
# A month read back

- `17:17:42` 2026-11: 4245 rows; columns ['accession', 'form', 'filed', 'issuer_cik', 'issuer', 'class', 'event', 'amendment', 'filer', 'filer_cik', 'filer_type', 'persons', 'shares', 'pct', 'group', 'below_5', 'funds', 'purpose', 'names']
- `17:17:42`   new 13D filed 2026-11-05: Third Point LLC took 100.0% of Third Point Private Capital Income Fund (161,000 shares); Delticus acquired the securities reported herein for investment purposes, subject to the following: The information in Items 3, 5 and 6 of t
- `17:17:42`   new 13D filed 2026-11-09: LAU Michael Kwok Yan took 98.9% of Energys Group Ltd (10,805,370 shares); The Reporting Persons hold the Class B Ordinary Shares of the Issuer for investment purposes.
- `17:17:42`   new 13D filed 2026-11-06: AMTD Group Inc. took 95.7% of The Generation Essentials Group (236,386,667 shares); The information set forth in Item 3 is hereby incorporated by reference in its entirety. Except as set forth in this Statement or in the tra
- `17:17:42`   new 13D filed 2026-11-18: Dragonstone Metals Ltd took 86.4% of Stateside Critical Minerals Corp. (195,357,000 shares); The Reporting Persons acquired the securities in connection with the Issuer's acquisition of 80% of Apex North LLC, which resulted in a chan
- `17:17:42`   new 13D filed 2026-11-04: Universities Superannuation Scheme Ltd a took 63.6% of Constitution Capital Access Fund, LLC (42,437,240 shares); The Reporting Person acquired the Class I Shares subject to this Schedule 13D for investment purposes. Subject and pursuant to the terms of 
- `17:17:42`   new 13D filed 2026-11-06: Magnus Management Limited took 56.12% of AIFU INC. (34,333,332 shares); The information set forth in Item 5 is hereby incorporated by reference into this Item 4. The Reporting Persons acquired beneficial ownershi
- `17:17:42`   new 13D filed 2026-11-02: Narragansett Financial Corporation took 55.0% of Narragansett Bancorp, Inc. (11,638,000 shares); While the Reporting Person intends to exercise its rights as majority stockholder of the Issuer, neither the Reporting Person nor any of the
- `17:17:42`   new 13D filed 2026-11-06: Manieu Alexandre Weinstein took 50.0% of GAUZY LTD (2,383,279 shares); The information set forth in Items 3, 5 and 6 of this Schedule 13D is incorporated herein by reference. The Reporting Persons acquired the O
- `17:17:42`   new 13D filed 2026-11-06: Dr. Bo Niclas Adler took 48.8% of VISIUM TECHNOLOGIES, INC. (620,000,003 shares); The Reporting Persons review their investment in the Issuer on a regular and continuing basis. As of the date of this statement, the Reporti
- `17:17:42`   new 13D filed 2026-11-06: Mangrove Coast Investment Limited took 47.97% of X Financial (110,866,701 shares); On November 6, 2026, Mangrove Coast Investment Limited ("Mangrove") submitted a preliminary, non-binding letter (the "Proposal", incorporate
- `17:17:42`   new 13D filed 2026-11-05: MJG Polo LLC took 45.23% of Stark Focus Group, Inc. (8,300,000 shares); The purpose of the transaction is to allow the Reporting Persons to control the Issuer in order to change the line of business of the Issuer
- `17:17:42`   new 13D filed 2026-11-16: Teck Lim Chia took 41.5% of CBL International Ltd (1,193,462 shares); The Reporting Person acquired the Restricted Shares as compensation for his services as a director and officer of the Issuer. The Reporting 
- `17:17:42` identifier-shaped words in the month (nine characters, three digits or more): 0
- `17:17:42` ✅ no identifier column, and no more than a stray word shaped like one in 4245 rows
- `17:17:42` ✅ 4225 of 4245 rows carry shares and percent
- `17:17:42` filer types: {'IA': 1807, 'HC': 1017, 'IN': 424, 'CO': 288, 'PN': 234, 'OO': 230, 'FI': 137, 'BD': 61}; groups 56; below 5% (13G) 1199
