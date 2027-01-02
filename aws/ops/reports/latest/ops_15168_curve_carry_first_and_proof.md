- `20:37:52` log: curve days 16347, 1961-06-14 to 2026-12-24
- `20:37:52` log: 2 s; The 10-year Treasury yields 5.07% and, if the curve holds still, earns +0.80% a year more than three-month money from carry and roll-down; yields can rise 2 basis points in three months before that is lost. Per year of duration the 10-year pays most. Picking the maturity with the most carry and
**Status:** success  
**Duration:** 20.8s  
**Finished:** 2026-12-31T20:38:10+00:00  

## Log
- `20:37:52` log: wrote 9679 bytes
- `20:37:52` log: REPORT RequestId: b6f6f88d-61a0-43e4-99f8-4f1af78ea5eb	Duration: 1791.27 ms	Billed Duration: 1905 ms	Memory Size: 1024 MB	Max Memory Used: 215 MB	Init Duration: 113.49 ms	
- `20:37:52` run in 2 s: {"engine": "justhodl-curve-carry", "version": "1.0.0", "at": "2026-12-31T20:37:51+00:00", "stamp": "437b4d5696a99b51", "day": "2026-12-24", "doc_bytes": 9679, "elapsed_seconds": 1.8, "ok": true}
- `20:37:52` read: The 10-year Treasury yields 5.07% and, if the curve holds still, earns +0.80% a year more than three-month money from carry and roll-down; yields can rise 2 basis points in three months before that is lost. Per year of duration the 10-year pays most. Picking the maturity with the most carry and roll-down did not reliably beat an equal mix.
- `20:37:52` now [{"n": 1, "yield": 4.76, "carry_roll": -0.016, "breakeven_bp": -0.5, "per_duration": -0.021}, {"n": 2, "yield": 4.761, "carry_roll": 0.001, "breakeven_bp": 0.0, "per_duration": 0.001}, {"n": 3, "yield": 4.775, "carry_roll": 0.055, "breakeven_bp": 0.5, "per_duration": 0.02}, {"n": 5, "yield": 4.832, "carry_roll": 0.231, "breakeven_bp": 1.2, "per_duration": 0.049}, {"n": 7, "yield": 4.916, "carry_roll": 0.456, "breakeven_bp": 1.7, "per_duration": 0.068}, {"n": 10, "yield": 5.065, "carry_roll": 0.798, "breakeven_bp": 2.0, "per_duration": 0.082}, {"n": 20, "yield": 5.496, "carry_roll": 1.299, "breakeven_bp": 1.6, "per_duration": 0.066}, {"n": 30, "yield": 5.606, "carry_roll": 0.682, "breakeven_bp": 0.6, "per_duration": 0.023}]
- `20:37:52` test {"maturity": {"2": {"early": {"months_hi": 144, "hi": 2.93, "rest": 0.37}}, "3": {"early": {"months_hi": 165, "hi": 3.77, "rest": 0.38}}, "5": {"early": {"months_hi": 199, "hi": 4.3, "rest": 0.58}, "late": {"months_hi": 15, "hi": 6.8, "rest": -0.36}, "verdict": "held up in both periods"}, "7": {"early": {"months_hi": 219, "hi": 4.36, "rest": 0.94}, "late": {"months_hi": 19, "hi": 9.5, "rest": -0.44}, "verdict": "held up in both periods"}, "10": {"early": {"months_hi": 230, "hi": 5.33, "rest": 0.49}, "late": {"months_hi": 27, "hi": 13.43, "rest": -1.15}, "verdict": "held up in both periods"}, "20": {"early": {"months_hi": 49, "hi": 9.44, "rest": 2.28}}, "30": {"early": {"months_hi": 39, "hi": 5.39, "rest": 3.89}, "late": {"months_hi": 36, "hi": 33.9, "rest": -7.05}, "verdict": "held up in both periods"}}, "pick": {"early": {"months": 468, "best": 13.7, "mix": 11.2, "won": 53}, "late": {"months": 189, "best": -1.7, "mix": 0.1, "won": 42}, "verdict": "no edge"}, "rule": {"horizon_months": 3, "top": "fifth of its own past, from 10 years of history", "split": "2011", "since": "1961-06"}, "held": ["5", "7", "10", "30"]}
- `20:37:52` hist last ['2026-12', 0.001, 0.798, 0.682, 0.304] first ['1972-01', 2.454, 3.112, None, 1.233]
- `20:37:52` ✅ curve carry read back: 660 months, curve of 2026-12-24
- `20:37:52` installing playwright
- `20:38:07` desktop {"rows":8,"lines":3,"test":7,"read":"The 10-year Treasury yields 5.07% and, if the curve holds still, earns +0.80% a year more than three-month money from carry and roll-down; yields can rise 2 basis points in three months before that is lost. Per year of duration the 10-year pays most. Picking the maturity with the most carry and roll-down did not reliably beat an equal mix.","nan":false,"wide":0}
- `20:38:07` ✅ desktop: 8 years, None
- `20:38:07` ✅ desktop: lines and tables drawn
- `20:38:10` phone {"rows":8,"lines":3,"test":7,"read":"The 10-year Treasury yields 5.07% and, if the curve holds still, earns +0.80% a year more than three-month money from carry and roll-down; yields can rise 2 basis points in three months before that is lost. Per year of duration the 10-year pays most. Picking the maturity with the most carry and roll-down did not reliably beat an equal mix.","nan":false,"wide":0}
- `20:38:10` ✅ phone: 8 years, None
- `20:38:10` ✅ phone: lines and tables drawn
- `20:38:10` ✅ curve carry live
