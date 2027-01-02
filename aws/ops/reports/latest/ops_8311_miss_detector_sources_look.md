# ops 8311 - miss detector: whole-market day files held

**Status:** success  
**Duration:** 2.8s  
**Finished:** 2026-12-16T10:03:37+00:00  

## Log
## 2026-12-11

- `10:03:35` warehouse     12659 rows written 2026-12-12T02:29:56+00:00 status=DELAYED stand_in=None keys=['T', 'c', 'h', 'l', 'n', 'o', 't', 'v', 'vw']
- `10:03:35` us-eod        12626 rows written 2026-12-12T02:44:42+00:00 status=OK stand_in={"schema": "us-eod.v1", "version": "1.0.1", "session": "2026-12-11", "pulled_at": "2026-12-12T02:44:32+00:00", "source": "FMP /stable/eod-bulk, the whole-market keys=['T', 'c', 'h', 'l', 'o', 't', 'v']
- `10:03:35` sharadar-sep  not held (NoSuchKey)
- `10:03:35` sharadar-sfp  not held (NoSuchKey)
## 2026-12-14

- `10:03:35` warehouse     12675 rows written 2026-12-15T02:44:41+00:00 status=OK stand_in={"schema": "us-eod.v1", "version": "1.0.1", "session": "2026-12-14", "pulled_at": "2026-12-15T02:44:32+00:00", "source": "FMP /stable/eod-bulk, the whole-market keys=['T', 'c', 'h', 'l', 'o', 't', 'v']
- `10:03:35` us-eod        12675 rows written 2026-12-15T02:44:41+00:00 status=OK stand_in={"schema": "us-eod.v1", "version": "1.0.1", "session": "2026-12-14", "pulled_at": "2026-12-15T02:44:32+00:00", "source": "FMP /stable/eod-bulk, the whole-market keys=['T', 'c', 'h', 'l', 'o', 't', 'v']
- `10:03:35` sharadar-sep  not held (NoSuchKey)
- `10:03:35` sharadar-sfp  not held (NoSuchKey)
## 2026-12-15

- `10:03:35` warehouse     12780 rows written 2026-12-16T02:29:56+00:00 status=DELAYED stand_in=None keys=['T', 'c', 'h', 'l', 'n', 'o', 't', 'v', 'vw']
- `10:03:36` us-eod        12699 rows written 2026-12-16T02:44:37+00:00 status=OK stand_in={"schema": "us-eod.v1", "version": "1.0.1", "session": "2026-12-15", "pulled_at": "2026-12-16T02:44:32+00:00", "source": "FMP /stable/eod-bulk, the whole-market keys=['T', 'c', 'h', 'l', 'o', 't', 'v']
- `10:03:36` sharadar-sep  not held (NoSuchKey)
- `10:03:36` sharadar-sfp  not held (NoSuchKey)
## 2026-12-16

- `10:03:36` warehouse     not held (NoSuchKey)
- `10:03:36` us-eod        not held (NoSuchKey)
- `10:03:36` sharadar-sep  not held (NoSuchKey)
- `10:03:36` sharadar-sfp  not held (NoSuchKey)
## forming bar

- `10:03:36` today.json.gz written 2026-12-15T21:55:33+00:00 session=2026-12-15 as_of=2026-12-15T21:02:58+00:00 n=12689 stand_in={"for": "Massive's all-tickers snapshot", "why": "RuntimeError", "source": "fmp-batch-exchange-quote", "exchanges": ["NASDAQ", "NYSE", "AMEX", "CBOE"], "no": ["vw"]}
- `10:03:36` us-eod manifest written 2026-12-16T02:44:37+00:00 sessions(last 6)=905, "close_within_0_1_pct": 98.98, "close_within_1_pct": 99.98, "ohlc_within_0_2_pct": 97.74, "volume_ratio_median": 0.9999, "same_stamp": false, "missing": 259, "missing_most_traded": ["ET", "DDS", "BApA", "CFR", "ORCLpD", "IBTG", "TXCP", "SUN", "IBOC", "IBDR", "CECO", "SUNC"], "only_mine": 178}}} no_session={"2026-11-26": "FMP's file holds 1 US rows of this date: not a session (a holiday)"}
## forming bar of 2026-12-15 against the session's whole-market files (the night run's rung 4)

- `10:03:36` vs warehouse: 12518 names in both; close within 0.1% on 11017 (88.0%); volume ratio median 0.999; movers >=5% forming 379, file 378, common 377
- `10:03:36` vs us-eod: 12683 names in both; close within 0.1% on 11077 (87.3%); volume ratio median 1.000; movers >=5% forming 379, file 378, common 377
## sharadar bank layout

- `10:03:37` sharadar-bank/sep/ dirs=[] files=[]
- `10:03:37` sharadar-bank/sfp/ dirs=[] files=[]
- `10:03:37` sharadar-bank/ dirs=[] files=['sharadar-bank/_state.json']
- `10:03:37` state written 2026-12-16T02:52:15+00:00 keys=['key_check', 'key_first_open', 'updated_at'] access=None
- `10:03:37` state (no figures): {"key_first_open": {}, "key_check": {"at": "2026-12-16T02:51:43+00:00", "sharadar": "none", "retail_tracker": "account locked", "account_locked": true}, "updated_at": "2026-12-16T02:52:14+00:00"}
- `10:03:37` sep 2026 day files: 0, newest []
- `10:03:37` data/miss-summary.json written 2026-12-14T01:00:10+00:00 generated_at=2026-12-14T01:00:08.328243+00:00
- `10:03:37` data/misses/2026-12-11.json written 2026-12-14T01:00:09+00:00 generated_at=2026-12-14T01:00:05.000311+00:00
- `10:03:37` ✅ read only
