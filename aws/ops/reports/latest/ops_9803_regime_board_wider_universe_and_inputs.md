# ops 9803 - regime board: wider universe and a copy of its inputs

**Status:** failure  
**Duration:** 138.8s  
**Finished:** 2026-12-17T08:43:24+00:00  

## Error

```
SystemExit: 1
```

## Log
## 1. deploy

- `08:41:06` deployed 2026-12-17T08:41:00.000+0000 (1.1.0)
## 2. long-lived funds on FMP (first and last month served)

- `08:41:06` VEIEX  not served
- `08:41:07` VEMAX  2006-06-23 to 2008-12-31 (636 days)
- `08:41:07` FEMKX  1990-10-31 to 2008-12-31 (4580 days)
- `08:41:07` PRMSX  1995-03-31 to 2008-12-31 (3464 days)
- `08:41:08` VEURX  not served
- `08:41:08` VEUSX  2001-08-13 to 2008-12-31 (1857 days)
- `08:41:08` FIEUX  1989-03-06 to 2008-12-31 (5000 days)
- `08:41:09` PRESX  1990-02-28 to 2008-12-31 (4751 days)
- `08:41:09` VGSIX  not served
- `08:41:09` VGSLX  2001-11-12 to 2008-12-31 (1797 days)
- `08:41:10` FRESX  1989-03-06 to 2008-12-31 (5000 days)
- `08:41:10` CSRSX  1991-07-01 to 2008-12-31 (4413 days)
- `08:41:11` NAESX  1989-03-06 to 2008-12-31 (5000 days)
- `08:41:11` VTMGX  1999-08-17 to 2008-12-31 (2359 days)
- `08:41:11` VFISX  1991-10-28 to 2008-12-31 (4330 days)
- `08:41:12` VFITX  1991-10-28 to 2008-12-31 (4330 days)
- `08:41:12` VUSTX  1989-03-06 to 2008-12-31 (5000 days)
- `08:41:12` VIPSX  2000-06-29 to 2008-12-31 (2139 days)
- `08:41:13` VFICX  1993-10-29 to 2008-12-31 (3822 days)
- `08:41:13` VWEHX  1989-03-06 to 2008-12-31 (5000 days)
- `08:41:14` PCRIX  2002-07-01 to 2008-12-31 (1639 days)
## 3. inputs copy

- `08:41:37` invoke {"dump": true}: 24 s, function error: None
- `08:41:37` {"ok": true, "dump": "regime-board-bank/v1/inputs.json.gz", "coverage": {"assets": 25, "sectors": 11, "industries": 12, "etfs": 133, "stocks": 785}, "notes": {"VEIEX": "not served", "VEURX": "not served", "VGSIX": "not served"}, "priced_share_by_year": {"2001": 0.707, "2002": 0.721, "2003": 0.745, "2004": 0.758, "2005": 0.755, "2006": 0.786, "2007": 0.806, "2008": 0.822, "2009": 0.844, "2010": 0.862, "2011": 0.874, "2012": 0.892, "2013": 0.906, "2014": 0.914, "2015": 0.93, "2016": 0.956, "2017": 0.964, "2018": 0.972, "2019": 0.984, "2020": 0.99, "2021": 0.992, "2022": 0.994, "2023": 0.994, "2024": 0.99, "2025": 0.99, "2026": 0.982}, "elapsed": 23.2}
- `08:41:38` copied 9803-regime-inputs.json.gz: 1.5 MB
- `08:41:39` ✅ stocks 785 (current members plus former members with prices)
- `08:41:39` ✅ ETFs 133
- `08:41:39` ✅ industries 12
## 4. the real run

- `08:43:24` invoke {}: 105 s, function error: Unhandled
- `08:43:24` ✗ {"errorMessage": "'wdd'", "errorType": "KeyError", "requestId": "56733f8f-e5d1-4c11-9899-bbf29345ab5b", "stackTrace": ["  File \"/var/task/lambda_function.py\", line 798, in lambda_handler\n    return run(event, context)\n", "  File \"/var/task/lambda_function.py\", line 780, in run\n    \"wdd\": h and h[\"wdd\"], \"rec\": r.get(\"rec\")})\n"]}
- `08:43:24` ol size: 10
[WARNING]	2026-12-17T08:42:00.432Z	56733f8f-e5d1-4c11-9899-bbf29345ab5b	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
[WARNING]	2026-12-17T08:42:00.437Z	56733f8f-e5d1-4c11-9899-bbf29345ab5b	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
[WARNING]	2026-12-17T08:42:00.437Z	56733f8f-e5d1-4c11-9899-bbf29345ab5b	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
[WARNING]	2026-12-17T08:42:00.440Z	56733f8f-e5d1-4c11-9899-bbf29345ab5b	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 9
[WARNING]	2026-12-17T08:42:00.444Z	56733f8f-e5d1-4c11-9899-bbf29345ab5b	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 9
[WARNING]	2026-12-17T08:42:00.456Z	56733f8f-e5d1-4c11-9899-bbf29345ab5b	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
[WARNING]	2026-12-17T08:42:00.459Z	56733f8f-e5d1-4c11-9899-bbf29345ab5b	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
[WARNING]	2026-12-17T08:42:00.466Z	56733f8f-e5d1-4c11-9899-bbf29345ab5b	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
[WARNING]	2026-12-17T08:42:00.467Z	56733f8f-e5d1-4c11-9899-bbf29345ab5b	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
[WARNING]	2026-12-17T08:42:00.468Z	56733f8f-e5d1-4c11-9899-bbf29345ab5b	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
[WARNING]	2026-12-17T08:42:00.470Z	56733f8f-e5d1-4c11-9899-bbf29345ab5b	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
[WARNING]	2026-12-17T08:42:00.475Z	56733f8f-e5d1-4c11-9899-bbf29345ab5b	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
[WARNING]	2026-12-17T08:42:00.480Z	56733f8f-e5d1-4c11-9899-bbf29345ab5b	Connection pool is full, discarding connection: justhodl-dashboard-live.s3.amazonaws.com. Connection pool size: 10
[ERROR] KeyError: 'wdd'
Traceback (most recent call last):
  File "/var/task/lambda_function.py", line 798, in lambda_handler
    return run(event, context)
  File "/var/task/lambda_function.py", line 780, in run
    "wdd": h and h["wdd"], "rec": r.get("rec")})
END RequestId: 56733f8f-e5d1-4c11-9899-bbf29345ab5b
REPORT RequestId: 56733f8f-e5d1-4c11-9899-bbf29345ab5b	Duration: 105435.40 ms	Billed Duration: 105436 ms	Memory Size: 3008 MB	Max Memory Used: 1525 MB	
XRAY TraceId: 1-6b23a043-386143cf2b066da10493c8bc	SegmentId: de3d278c7462dc30	Sampled: true	

