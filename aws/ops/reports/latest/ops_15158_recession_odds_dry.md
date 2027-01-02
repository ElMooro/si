- `17:50:56` months 790, 3 s; The yield curve (10-year less 3-month 0.85 points) gives a 14% chance of a US recession within 12 months on the New York Fed's model; the jobless rate's Sahm gap is -0.03 points (0.50 signals a recession under way); JustHodl's model on both says 24%.
- `17:50:56` read: The yield curve (10-year less 3-month 0.85 points) gives a 14% chance of a US recession within 12 months on the New York Fed's model; the jobless rate's Sahm gap is -0.03 points (0.50 signals a recession under way); JustHodl's model on both says 24%.
**Status:** success  
**Duration:** 2.9s  
**Finished:** 2026-12-31T17:50:56+00:00  

## Log
- `17:50:56` now {"month": "2026-11", "spread": 0.85, "sahm": -0.03, "nyfed": 14.2, "own": 24.0, "recession": 0}
- `17:50:56` score {"nyfed": {"early": {"months": 300, "share_ahead": 22, "brier": 0.135, "brier_base": 0.17, "skill": 20, "warned": 13, "false": 0}, "late": {"months": 309, "share_ahead": 20, "brier": 0.169, "brier_base": 0.158, "skill": -7, "warned": 0, "false": 17}}, "own": {"early": {"months": 300, "share_ahead": 22, "brier": 0.107, "brier_base": 0.17, "skill": 37, "warned": 29, "false": 7}, "late": {"months": 309, "share_ahead": 20, "brier": 0.191, "brier_base": 0.158, "skill": -21, "warned": 20, "false": 47}}, "sahm": {"early": {"months": 300, "share_ahead": 22, "brier": 0.24, "brier_base": 0.17, "skill": -41, "warned": 33, "false": 40}, "late": {"months": 309, "share_ahead": 20, "brier": 0.265, "brier_base": 0.158, "skill": -67, "warned": 21, "false": 42}}}
- `17:50:56` own model {"terms": ["constant", "10-year less 3-month spread", "Sahm gap"], "coef": [-0.303, -0.463, 0.255]}
- `17:50:56` lead {"start": "1970-01", "end": "1970-11", "nyfed": null, "own": null, "sahm": 2}
- `17:50:56` lead {"start": "1973-12", "end": "1975-03", "nyfed": -5, "own": null, "sahm": null}
- `17:50:56` lead {"start": "1980-02", "end": "1980-07", "nyfed": -5, "own": -14, "sahm": 0}
- `17:50:56` lead {"start": "1981-08", "end": "1982-11", "nyfed": -23, "own": -24, "sahm": -18}
- `17:50:56` lead {"start": "1990-08", "end": "1991-03", "nyfed": null, "own": null, "sahm": 2}
- `17:50:56` lead {"start": "2001-04", "end": "2001-11", "nyfed": null, "own": -8, "sahm": 2}
- `17:50:56` lead {"start": "2008-01", "end": "2009-06", "nyfed": null, "own": -17, "sahm": 1}
- `17:50:56` lead {"start": "2020-03", "end": "2020-04", "nyfed": null, "own": -9, "sahm": 1}
- `17:50:56` ✅ dry done
