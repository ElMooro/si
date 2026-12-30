- `15:40:41` not deployed yet (ResourceNotFoundException)
- `15:41:01` not deployed yet (ResourceNotFoundException)
**Status:** failure  
**Duration:** 2280.9s  
**Finished:** 2026-12-30T16:18:41+00:00  

## Error

```
SystemExit: 1
```

## Log
- `15:55:04` log: 1997-05: only 0 districts readable, kept for the next run
- `15:55:04` log: 1997-03: only 0 districts readable, kept for the next run
- `15:55:04` log: 1997-01: only 0 districts readable, kept for the next run
- `15:55:04` log: 1996-12: only 0 districts readable, kept for the next run
- `15:55:04` log: banked now 194, in all 194 of 488
- `15:55:04` log: recession months 695, S&P 500 months 239 (from 2007-02)
- `15:55:04` log: wrote 18013 bytes in 822.6 s
- `15:55:04` log: REPORT RequestId: c44430ee-b139-49b9-a011-009842064623	Duration: 822628.01 ms	Billed Duration: 822792 ms	Memory Size: 1024 MB	Max Memory Used: 117 MB	Init Duration: 163.80 ms	
- `15:55:04` run 1 in 823 s: {"engine": "justhodl-beige-book", "version": "1.0.0", "ok": true, "known": 488, "scored": 194, "read_now": 194, "left": 294, "doc_bytes": 18013, "elapsed_seconds": 822.6}
- `16:09:20` log: 1996-12: only 0 districts readable, kept for the next run
- `16:09:20` log: 1996-10: only 0 districts readable, kept for the next run
- `16:09:20` log: 1996-03: only 8 districts readable, kept for the next run
- `16:09:20` log: 1996-01: only 1 districts readable, kept for the next run
- `16:09:20` log: banked now 208, in all 402 of 488
- `16:09:20` log: recession months 695, S&P 500 months 239 (from 2007-02)
- `16:09:20` log: wrote 33666 bytes in 855.9 s
- `16:09:20` log: REPORT RequestId: 1a05e54a-c599-4493-a71f-7201ec59befa	Duration: 855939.69 ms	Billed Duration: 855940 ms	Memory Size: 1024 MB	Max Memory Used: 120 MB	
- `16:09:20` run 2 in 856 s: {"engine": "justhodl-beige-book", "version": "1.0.0", "ok": true, "known": 488, "scored": 402, "read_now": 208, "left": 86, "doc_bytes": 33666, "elapsed_seconds": 855.9}
- `16:15:00` log: 1996-12: only 0 districts readable, kept for the next run
- `16:15:00` log: 1996-10: only 0 districts readable, kept for the next run
- `16:15:00` log: 1996-03: only 8 districts readable, kept for the next run
- `16:15:00` log: 1996-01: only 1 districts readable, kept for the next run
- `16:15:00` log: banked now 38, in all 440 of 488
- `16:15:00` log: recession months 695, S&P 500 months 239 (from 2007-02)
- `16:15:00` log: wrote 36331 bytes in 339.5 s
- `16:15:00` log: REPORT RequestId: 583824a0-e649-4514-99ab-b55014bc506a	Duration: 339551.84 ms	Billed Duration: 339552 ms	Memory Size: 1024 MB	Max Memory Used: 122 MB	
- `16:15:00` run 3 in 340 s: {"engine": "justhodl-beige-book", "version": "1.0.0", "ok": true, "known": 488, "scored": 440, "read_now": 38, "left": 48, "doc_bytes": 36331, "elapsed_seconds": 339.5}
- `16:18:41` log: 1996-12: only 0 districts readable, kept for the next run
- `16:18:41` log: 1996-10: only 0 districts readable, kept for the next run
- `16:18:41` log: 1996-03: only 8 districts readable, kept for the next run
- `16:18:41` log: 1996-01: only 1 districts readable, kept for the next run
- `16:18:41` log: banked now 0, in all 440 of 488
- `16:18:41` log: recession months 695, S&P 500 months 239 (from 2007-02)
- `16:18:41` log: wrote 36328 bytes in 221.1 s
- `16:18:41` log: REPORT RequestId: 6c907950-7a90-4918-b3cb-8e737c98493d	Duration: 221097.62 ms	Billed Duration: 221098 ms	Memory Size: 1024 MB	Max Memory Used: 122 MB	
- `16:18:41` run 4 in 221 s: {"engine": "justhodl-beige-book", "version": "1.0.0", "ok": true, "known": 488, "scored": 440, "read_now": 0, "left": 48, "doc_bytes": 36328, "elapsed_seconds": 221.1}
- `16:18:41` read: The November 2026 Beige Book reads middling: tone +38.6 on a scale of -100 to +100, warmer than 53% of the reports before it since 1970, +29.4 on a year. Since 2006, a recession began within a year after 6% of the weakest fifth of reports, against 11% after the rest.
- `16:18:41` latest {'m': '2026-11', 'label': 'November 2026', 'tone': 38.6, 'pct': 53.3, 'chg_1y': 29.4, 'topics': {'labor': 62.3, 'prices': 49.8, 'consumer': 36.0, 'manufacturing': 48.0, 'realestate': -18.9, 'banking': 27.6, 'energy': 23.4}, 'recession': 0, 'uncertain': 37, 'summary': 63.0, 'n': 12}
- `16:18:41` coverage {'reports_known': 488, 'reports_scored': 440, 'first': '1970-05', 'last': '2026-11', 'read_now': 0, 'left_to_read': 48}
- `16:18:41` test {"early": {"from": "1971-03", "to": "2005-11", "low_reports": 49, "other_reports": 215, "recession_after_low": 67, "recession_after_other": 12, "spx6_after_low": null, "spx6_up_after_low": null, "spx6_after_other": null, "spx6_up_after_other": null, "spx_n_low": 0, "spx_n_other": 0}, "late": {"from": "2006-01", "to": "2026-11", "low_reports": 29, "other_reports": 137, "recession_after_low": 6, "recession_after_other": 11, "spx6_after_low": 4.2, "spx6_up_after_low": 72, "spx6_after_other": 5.2, "spx6_up_after_other": 75, "spx_n_low": 29, "spx_n_other": 124}, "warns_of_recession": false, "low_beats_for_stocks": false}
- `16:18:41` district ['bo', 'Boston', 22.5, -12.5, -12.5, 29.8]
- `16:18:41` district ['ny', 'New York', 41.0, -7.5, 34.3, 64.5]
- `16:18:41` district ['ph', 'Philadelphia', 42.4, -3.3, 49.5, 47.6]
- `16:18:41` district ['cl', 'Cleveland', 58.2, -1.2, 41.8, 78.0]
- `16:18:41` district ['ri', 'Richmond', 45.1, -4.9, 15.9, 54.8]
- `16:18:41` district ['at', 'Atlanta', 52.0, -2.5, 37.7, 69.0]
- `16:18:41` district ['ch', 'Chicago', 29.4, -11.0, -7.4, 42.0]
- `16:18:41` district ['sl', 'St. Louis', 44.6, -2.1, 46.6, 62.9]
- `16:18:41` district ['mi', 'Minneapolis', 46.4, 17.6, 32.1, 68.0]
- `16:18:41` district ['kc', 'Kansas City', 27.6, -4.5, 27.6, 33.1]
- `16:18:41` district ['da', 'Dallas', 37.3, -6.0, 68.4, 54.7]
- `16:18:41` district ['sf', 'San Francisco', 16.3, 41.9, 18.6, 32.3]
- `16:18:41` series 440: first [['1970-05', -0.8, None, None, 13, 4, 32.0, 4.2, -43.3, -16.7, 30.0, -0.7, 25.0], ['1970-06', -9.5, None, None, 6, 7, -11.9, 1.0, -13.0, -34.4, -39.4, -20.0, 50.0]]
- `16:18:41` weakest reports [('1980-05', -43.9), ('2009-01', -43.0), ('2009-03', -42.3), ('2020-04', -41.2), ('2008-12', -40.8), ('2020-05', -35.5), ('2009-04', -28.0), ('2008-10', -27.7), ('1981-12', -23.9), ('1974-12', -21.9), ('1981-11', -20.6), ('1980-04', -20.2)]
- `16:18:41` strongest reports [('2021-06', 76.0), ('1973-01', 73.4), ('1972-08', 73.3), ('2021-04', 72.8), ('2021-07', 72.7), ('1972-11', 72.4), ('2021-12', 71.2), ('2004-06', 70.6)]
- `16:18:41` last 10 [('2025-10', 18.6, 22.8), ('2025-11', 9.2, 15.3), ('2026-01', 20.9, 25.7), ('2026-03', 30.0, 37.9), ('2026-04', 42.6, 62.4), ('2026-06', 44.1, 66.2), ('2026-07', 46.7, 70.2), ('2026-09', 45.3, 68.2), ('2026-10', 38.2, 52.7), ('2026-11', 38.6, 53.3)]
- `16:18:41` ✗ beige book: 440 reports scored, 48 left
