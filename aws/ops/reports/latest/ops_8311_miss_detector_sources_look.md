# ops 8311 - miss detector: whole-market day files held

**Status:** failure  
**Duration:** 0.9s  
**Finished:** 2026-12-16T10:01:53+00:00  

## Error

```
Traceback (most recent call last):
  File "/home/runner/work/si/si/aws/ops/ops_report.py", line 110, in report
    yield r
  File "/home/runner/work/si/si/aws/ops/STAGED/ops_8311_miss_detector_sources_look.py", line 61, in main
    at, [s.get("date") if isinstance(s, dict) else s for s in (man.get("sessions") or [])][-6:], (man.get("no_session") or [])[-4:]))
                                                                                                 ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~^^^^^
KeyError: slice(-4, None, None)

```

## Log
## 2026-12-11

- `10:01:52` warehouse     12659 rows written 2026-12-12T02:29:56+00:00 status=DELAYED stand_in=None keys=['T', 'c', 'h', 'l', 'n', 'o', 't', 'v', 'vw']
- `10:01:52` us-eod        12626 rows written 2026-12-12T02:44:42+00:00 status=OK stand_in={"schema": "us-eod.v1", "version": "1.0.1", "session": "2026-12-11", "pulled_at": "2026-12-12T02:44:32+00:00", "source": "FMP /stable/eod-bulk, the whole-market keys=['T', 'c', 'h', 'l', 'o', 't', 'v']
- `10:01:52` sharadar-sep  not held (NoSuchKey)
- `10:01:52` sharadar-sfp  not held (NoSuchKey)
## 2026-12-12

- `10:01:52` warehouse     not held (NoSuchKey)
- `10:01:52` us-eod        not held (NoSuchKey)
- `10:01:52` sharadar-sep  not held (NoSuchKey)
- `10:01:52` sharadar-sfp  not held (NoSuchKey)
## 2026-12-14

- `10:01:53` warehouse     12675 rows written 2026-12-15T02:44:41+00:00 status=OK stand_in={"schema": "us-eod.v1", "version": "1.0.1", "session": "2026-12-14", "pulled_at": "2026-12-15T02:44:32+00:00", "source": "FMP /stable/eod-bulk, the whole-market keys=['T', 'c', 'h', 'l', 'o', 't', 'v']
- `10:01:53` us-eod        12675 rows written 2026-12-15T02:44:41+00:00 status=OK stand_in={"schema": "us-eod.v1", "version": "1.0.1", "session": "2026-12-14", "pulled_at": "2026-12-15T02:44:32+00:00", "source": "FMP /stable/eod-bulk, the whole-market keys=['T', 'c', 'h', 'l', 'o', 't', 'v']
- `10:01:53` sharadar-sep  not held (NoSuchKey)
- `10:01:53` sharadar-sfp  not held (NoSuchKey)
## 2026-12-15

- `10:01:53` warehouse     12780 rows written 2026-12-16T02:29:56+00:00 status=DELAYED stand_in=None keys=['T', 'c', 'h', 'l', 'n', 'o', 't', 'v', 'vw']
- `10:01:53` us-eod        12699 rows written 2026-12-16T02:44:37+00:00 status=OK stand_in={"schema": "us-eod.v1", "version": "1.0.1", "session": "2026-12-15", "pulled_at": "2026-12-16T02:44:32+00:00", "source": "FMP /stable/eod-bulk, the whole-market keys=['T', 'c', 'h', 'l', 'o', 't', 'v']
- `10:01:53` sharadar-sep  not held (NoSuchKey)
- `10:01:53` sharadar-sfp  not held (NoSuchKey)
## 2026-12-16

- `10:01:53` warehouse     not held (NoSuchKey)
- `10:01:53` us-eod        not held (NoSuchKey)
- `10:01:53` sharadar-sep  not held (NoSuchKey)
- `10:01:53` sharadar-sfp  not held (NoSuchKey)
## forming bar

- `10:01:53` today.json.gz written 2026-12-15T21:55:33+00:00 session=2026-12-15 as_of=2026-12-15T21:02:58+00:00 n=12689 stand_in={"for": "Massive's all-tickers snapshot", "why": "RuntimeError", "source": "fmp-batch-exchange-quote", "exchanges": ["NASDAQ", "NYSE", "AMEX", "CBOE"], "no": ["vw"]}
