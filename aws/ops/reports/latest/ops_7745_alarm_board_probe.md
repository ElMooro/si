# ops 7745 - alarm board probe (read-only)

**Status:** failure  
**Duration:** 63.5s  
**Finished:** 2026-12-13T21:14:40+00:00  

## Log
## A. auction bank

- `21:13:38` ✅ data/warm/treasury-auctions/history-full.json.gz dict keys ['version', 'rows', 'as_of', 'n', 'first', 'last', 'population_coverage', 'last_capture', 'coverage_note']
- `21:13:38` ✅ data/warm/treasury-auctions/history-full.json.gz rows 8551
- `21:13:38` ✗ data/warm/treasury-auctions/history-full.json.gz: 0
- `21:13:38` ✅ data/warm/treasury-auctions/history.json.gz dict keys ['version', 'records', 'as_of', 'n']
- `21:13:38` ✅ data/warm/treasury-auctions/history.json.gz rows 1433
- `21:13:38` ✗ data/warm/treasury-auctions/history.json.gz: 0
## B. FRED series via the resolver

- `21:14:01` ✅ WSHOSHO: 1252 obs, first ['2002-12-18', 629407.0], last ['2026-12-09', 6474223.0]
- `21:14:02` ✅ WALCL: 1252 obs, first ['2002-12-18', 719542.0], last ['2026-12-09', 6743107.0]
- `21:14:02` ✅ WRESBAL: 2241 obs, first ['1984-01-04', 22.305], last ['2026-12-09', 2992295.0]
- `21:14:03` ✅ RRPONTSYD: 3384 obs, first ['2003-02-07', 2.5], last ['2026-12-09', 0.281]
- `21:14:04` ✅ WTREGEN: 1252 obs, first ['2002-12-18', 5959.0], last ['2026-12-09', 867519.0]
- `21:14:05` ✅ WSHOTSL: 1252 obs, first ['2002-12-18', 629397.0], last ['2026-12-09', 4602286.0]
- `21:14:06` ✅ WSHOMCB: 1252 obs, first ['2002-12-18', 0.0], last ['2026-12-09', 1869590.0]
- `21:14:07` ✅ TREAST: 1252 obs, first ['2002-12-18', 629397.0], last ['2026-12-09', 4602286.0]
- `21:14:08` ✅ BAMLH0A0HYM2: 7819 obs, first ['1996-12-31', 3.13], last ['2026-12-10', 3.76]
- `21:14:09` ✅ BAMLH0A0HYM2SYTW: 7817 obs, first ['1996-12-31', 9.39], last ['2026-12-10', 8.72]
- `21:14:10` ✅ BAMLH0A3HYC: 7819 obs, first ['1996-12-31', 7.38], last ['2026-12-10', 13.81]
- `21:14:11` ✅ BAMLH0A3HYCSYTW: 7737 obs, first ['1996-12-31', 14.19], last ['2026-12-10', 18.49]
- `21:14:33` ✅ BAMLC0A0CM: 7818 obs, first ['1996-12-31', 0.6], last ['2026-12-10', 0.97]
- `21:14:34` ✅ BAMLC0A0CMSYTW: 7819 obs, first ['1996-12-31', 7.01], last ['2026-12-10', 5.9]
- `21:14:34` ✅ BAMLC0A4CBBB: 7819 obs, first ['1996-12-31', 0.83], last ['2026-12-10', 1.21]
- `21:14:35` ✅ STLFSI4: 1719 obs, first ['1993-12-31', -0.2903], last ['2026-12-04', -0.4519]
- `21:14:35` ✅ NFCI: 2918 obs, first ['1971-01-08', 0.599], last ['2026-12-04', -0.422]
- `21:14:36` ✅ VIXCLS: 9336 obs, first ['1990-01-02', 17.24], last ['2026-12-10', 26.23]
- `21:14:37` ✅ T10Y3M: 11238 obs, first ['1982-01-04', 2.32], last ['2026-12-11', 0.51]
- `21:14:37` ✅ SOFR: 2170 obs, first ['2018-04-03', 1.83], last ['2026-12-10', 4.15]
- `21:14:38` ✅ IORB: 1965 obs, first ['2021-07-29', 0.15], last ['2026-12-14', 4.15]
- `21:14:38` ✅ DFF: 26461 obs, first ['1954-07-01', 1.13], last ['2026-12-10', 4.14]
- `21:14:39` ✅ DTB3: 18226 obs, first ['1954-01-04', 1.33], last ['2026-12-10', 4.25]
- `21:14:39` ✅ TEDRATE: 8853 obs, first ['1986-01-02', 0.9], last ['2022-01-21', 0.09]
- `21:14:39` ✅ BAMLEMCBPIOAS: 7300 obs, first ['1998-12-31', 9.08], last ['2026-12-10', 1.94]
## C. documents

- `21:14:40` ✅ plumbing headline {"counts": {"normal": 15, "elevated": 6, "high": 2, "extreme": 0}, "worst": "high", "above_normal": [{"id": "dlod_peak", "name": "Intraday overdrafts, peak", "level": "high"}, {"id": "hf_leverage", "name": "Hedge-fund leverage", "level": "high"}, {"id": "rde", "name": "Reserve scarcity", "level": "elevated"}, {"id": "curve_fit", "name": "Curve dislocation", "level": "elevated"}, {"id": "bill4w", "name": "4-week bill spike", "level": "elevated"}, {"id": "dxy", "name": "Dollar index (DXY)", "level": "elevated"}, {"id": "ccc_ytw", "name": "CCC yield to worst", "level": "elevated"}, {"id": "hf_repo", "name": "Hedge-fund repo borrowing", "level": "elevated"}], "late": [], "newest": "2026-12-11"}
- `21:14:40` ✅ plumbing levels ["normal", "elevated", "high", "extreme"]
- `21:14:40` ✅ plumbing combined {"months": ["1991-03", "1991-04", "1991-05", "1991-06", "1991-07", "1991-08", "1991-09", "1991-10", "1991-11", "1991-12", "1992-01", "1992-02", "1992-03", "1992-04", "1992-05", "1992-06", "1992-07", "1992-08", "1992-09", "1992-10", "1992-11", "1992-12", "1993-01", "1993-02", "1993-03", "1993-04", "1993-05", "1993-06", "1993-07", "1993-08", "1993-09", "1993-10", "1993-11", "1993-12", "1994-01", "1994-02", "1994-03", "1994-04", "1994-05", "1994-06", "1994-07", "1994-08", "1994-09", "1994-10", "1994-11", "1994-12", "1995-01", "1995-02", "1995-03", "1995-04", "1995-05", "1995-06", "1995-07", "1995-08", "1995-09", "1995-10", "1995-11", "1995-12", "1996-01", "1996-02", "1996-03", "1996-04", "1996-05", "1996-06", "1996-07", "1996-08", "1996-09", "1996-10", "1996-11", "1996-12", "1997-01", "1997-02", "1997-03", "1997-04", "1997-05", "1997-06", "1997-07", "1997-08", "1997-09", "1997-10", "1997-11
- `21:14:40` ✅ gauge[0] {"id": "rde", "group": "reserves", "name": "Reserve demand elasticity", "short": "Reserve scarcity", "unit": "", "places": 2, "freq": "w", "publisher": "Federal Reserve Bank of New York", "url": "https://www.newyorkfed.org/research/reserve-demand-elasticity", "attribution": "(c) Federal Reserve Bank of New York. Content from the New York Fed subject to the Terms of Use at newyorkfed.org.", "what": "How far the federal funds rate moves when reserves change, as the New York Fed estimates it. Near zero, banks have reserves to spare; the further below zero, the scarcer reserves are.", "how": "Elevated once two thirds of the New York Fed's estimates lie below zero, high once nineteen twentieths do, extreme once the middle estimate is below -1.", "published": "about three estimates a month, released monthly", "stress": "lower", "first": "2010-01-20", "last": "2026-11-16", "n": 725, "dates": ["2010-01-20", "2010-01-27", "2010-02-08", "2010-02-16", "2010-02-23", "2010-03-05", "2010-03-12", "2010-03-19", "2010-03-26", "2010-04-07", "2010-04-14", "2010-04-21", "2010-04-28", "2010-05-10", "2010-05-17", "2010-05-24", "2010-06-04", "2010-06-11", "2010-06-18", "2010-06-25", "2010-07-08", "2010-07-15", "2010-07-22", "2010-08-03", "2010-08-10", "2010-08-17", "2010-08-24", "2010-09-03", "2010-09-13", "2010-09-20", "2010-09-27", "2010-10-07", "2010-10-15", "2010-10-22", "2010-11-03", "2010-11-10", "2010-11-18", "2010-11-26", "2010-12-08", "2010-12-15", "2010-12-22", "2010-12-29", "2011-01-10",
- `21:14:40` ✅ countries type list len 30 sample {"area": "AT", "country": "Austria", "euro": true, "ids": {"ciss": "CISS_AT", "clifs": "CLIFS_AT", "debt": "DEBT_AT", "deficit": "DEF_AT", "interest": "INT_AT", "primary": "PRIM_AT", "sovciss": "SOV_AT", "spread": "S10_AT", "target": "TGT_AT", "yield": "Y10_AT"}}
- `21:14:40` ✅ euro_area ["EA_SOV_GDP", "EA_SOV_EQ", "EA_SOV_RANGE", "EA_CURVE_10Y", "EA_CURVE_2Y", "EA_ALL_10Y", "EA_AAA_10Y", "Y10_U2", "EA_TGT_DEBT", "EA_CISS", "EA_CON_BMN"]
- `21:14:40` ✅ episodes [{"from": "1987-10-14", "id": "crash1987", "name": "October 1987 crash", "to": "1987-12-31"}, {"from": "1992-09-01", "id": "erm1992", "name": "ERM crisis", "to": "1993-08-31"}, {"from": "1998-08-17", "id": "ltcm1998", "name": "Russia default and LTCM", "to": "1998-10-31"}, {"from": "2001-09-11", "id": "sept2001", "name": "11 September 2001", "to": "2001-10-31"}, {"from": "2002-06-01", "id": "bear2002", "name": "WorldCom and the 2002 lows", "to": "2002-10-31"}, {"from": "2008-09-15", "id": "gfc2008", "name": "Lehman and the global crisis", "to": "2009-03-31"}, {"from": "2010-04-23", "id": "gree
- `21:14:40` ✅ world_ciss ["CISS_US", "CISS_CN", "CISS_GB"]
- `21:14:40` ✅ flags [{"section": "bank-funding", "level": "warn", "text": "7 US bank failures in the last 12 months against 2 the year before"}, {"section": "oil-flows", "level": "warn", "text": "Crude exports from reporting countries are down 8.57% on the year (2026-09): supply is tightening", "credit": "Source: JODI Oil World Database (jodidata.org)"}, {"section": "machinery-orders", "level": "boom", "text": "Japan's core machinery orders are up 15.01% on the year: a capital-spending upswing about six months out", "credit": "Source: Economic and Social Research Institute, Cabinet Office, Government of Japan (Machinery Orders)"}, {"section": "machinery-orders", "level": "boom", "text": "Overseas orders for Japanese machinery are up 47.51% on the year: the world's capex cycle is turning up", "credit": "Source: Economic and Social Research Institute, Cabinet Office, Government of Japan (Machinery Orders)"}, {"section": "machinery-orders", "level": "boom", "text": "Japanese orders for electronic and communication equipment are up 58.03% on the year (unusually fast)", "credit": "Source: Economic and Social Research Institute, Cabinet Office, Government of Japan (Machinery Orders)"}, {"section": "private-
- `21:14:40` ✅ counts {"alert": 0, "warn": 2, "boom": 5}
- `21:14:40` ✅ master {"early_warning_0_100": 27.1, "band": "WATCH", "n_firing": 133, "n_canaries": 268, "n_divergences": 1, "n_mechanisms_voting": 9, "n_mechanisms_watched": 12, "headline": "133 of 268 canaries firing across 9 voting mechanisms (12 watched); early-warning 27.1 (WATCH). 1 cross-mechanism divergence."}
- `21:14:40` ✅ firing [{"mechanism": "macro_grid", "mech_label": "Macro Leads", "key": "acwi_tape", "id": "macro_grid:acwi_tape", "name": "Global equity tape (MSCI ACWI)", "stress": 100.0, "band": "CRITICAL", "lead_months": 0.5, "sub": "global_risk", "value": -7.72, "unit": "%3m", "detail": "The MSCI All-Country World index is in a 3-month downtrend -- the global equity tape itself has turned.", "firing": true, "record": {"verdict": "no record", "why": "its series is not in the warehouse, or its kept history is too short to test"}}, {"mechanism": "macro_grid", "mech_label": "Macro Leads", "key": "fallen_angels_rs", "id": "macro_grid:fallen_angels_rs", "name": "Fallen angels vs broad HY (ANGL/HYG)", "stress": 100.0, "band": "CRITICAL", "lead_months": 1, "sub": "global_risk", "value": -3.1, "unit": "%3m", "detail": "Fallen angels are lagging broad high-yield -- the quality seam inside junk is tearing, an early 
