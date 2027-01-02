# 1. function

**Status:** success  
**Duration:** 2920.7s  
**Finished:** 2026-12-14T06:38:54+00:00  

## Data

| as_of | memory | modified | months | reading | schedule | state | timeout |
|---|---|---|---|---|---|---|---|
|  | 2048 | 2026-12-14T05:50:12.000+0000 |  |  |  |  | 900 |
|  |  |  |  |  | cron(25 23 * * ? *) | ENABLED |  |
| 2026-12-11 |  |  | 324 | Insider buying is about normal for the last 90 days (rank 43 of 100 since 2006). |  |  |  |

## Log
# 2. why the first run stopped (last log lines)

- `05:50:14`    INIT_START Runtime Version: python:3.12.mainlinev2.v86	Runtime Version ARN: arn:aws:lambda:us-east-1::runtime:9d15a516fef11563a8c452bd8d3fe5a5a120b73013e74783e925235557467534
- `05:50:14`    START RequestId: afdf166b-68b6-4664-87a8-a063162edc32 Version: $LATEST
- `05:50:14`    END RequestId: afdf166b-68b6-4664-87a8-a063162edc32
- `05:50:14`    REPORT RequestId: afdf166b-68b6-4664-87a8-a063162edc32	Duration: 900000.00 ms	Billed Duration: 900143 ms	Memory Size: 2048 MB	Max Memory Used: 2048 MB	Init Duration: 142.22 ms	Status: timeout
XRAY TraceId: 1-6b1f7ee3-291979c16d1280f17c2c560f	SegmentId: 78eebc14f0bc2503	Sampled: true
- `05:50:14`    START RequestId: afdf166b-68b6-4664-87a8-a063162edc32 Version: $LATEST
# 3. run until published

- `06:06:17` ✅ run 1 published=False quarters cached=83 company files=0 updated None
- `06:22:19` ✅ run 2 published=False quarters cached=83 company files=0 updated None
- `06:38:21` ✅ run 3 published=False quarters cached=83 company files=0 updated None
- `06:38:52` ✅ run 4 published=True quarters cached=83 company files=0 updated None
# 4. activist-13d

- `06:38:54` activist invoke error None: {"statusCode": 200, "body": "{\"state\": \"FRESH_TIER_A\", \"n_setups\": 6, \"n_fresh_tier_a\": 3, \"signal\": 60}"}
- `06:38:54` ✅ activist-13d 2.0.0 state FRESH_TIER_A setups 6 other new 13Ds 76 rows read 349
- `06:38:54`   setup {"activist_name": "Icahn Enterprises", "target_ticker": "CTRI", "target_name": "Centuri Holdings, Inc.", "filing_date": "2026-12-11", "tier": "A", "pct_owned": 6.28}
- `06:38:54`   setup {"activist_name": "Icahn Enterprises", "target_ticker": "CTRI", "target_name": "Centuri Holdings, Inc.", "filing_date": "2026-12-08", "tier": "A", "pct_owned": 8.06}
- `06:38:54`   setup {"activist_name": "Icahn Enterprises", "target_ticker": "MNRO", "target_name": "MONRO, INC.", "filing_date": "2026-12-08", "tier": "A", "pct_owned": 7.27}
- `06:38:54`   setup {"activist_name": "Icahn Enterprises", "target_ticker": "CTRI", "target_name": "Centuri Holdings, Inc.", "filing_date": "2026-12-02", "tier": "A", "pct_owned": 9.45}
- `06:38:54`   setup {"activist_name": "Starboard Value", "target_ticker": "BILL", "target_name": "BILL Holdings, Inc.", "filing_date": "2026-11-23", "tier": "A", "pct_owned": 10.0}
- `06:38:54`   setup {"activist_name": "ValueAct Capital", "target_ticker": "WIX", "target_name": "Wix.com Ltd.", "filing_date": "2026-11-23", "tier": "A", "pct_owned": 7.0}
# 3. published

- `06:38:54` ✅ coverage {"quarters_listed": 83, "quarters_read": 83, "failed": [], "first_quarter": "2006q1", "last_quarter": "2026q3", "last_quarter_end": "2026-09-30", "feed": {"after": "2026-09-30", "days_banked": 69, "first_day": "2026-10-01", "last_day": "2026-12-11", "lines": 21773}, "companies": 15333, "sp500_members": 486}
- `06:38:54` ✅ last_90_days {"days": 90, "from": "2026-09-15", "buy_usd": 8669586007, "sell_usd": 51252039887, "buyers": 2125, "sellers": 4701, "buyer_share": 0.3113, "buyer_share_pct_rank_since_2006": 42.7, "buyer_share_median_since_2006": 0.3282}
- `06:38:54` ✅ last_30_days {"days": 30, "from": "2026-11-14", "buy_usd": 4893543027, "sell_usd": 23852969840, "buyers": 1083, "sellers": 2394, "buyer_share": 0.3115, "buyer_share_pct_rank_since_2006": 43.0, "buyer_share_median_since_2006": 0.3282}
- `06:38:54` ✅ year_change {"month": "2026-11", "vs": "2025-11", "buyers_pct": 10.5, "sellers_pct": 2.7, "buy_usd_pct": 239.6, "sell_usd_pct": -18.9}
- `06:38:54` ✅ month ["2000-01", 421190, 53450, 12, 1, 16, 1, 11, 1, 5, 2, 3, 0, 0.9231, null]
- `06:38:54` ✅ month ["2000-02", 2285140, 212371, 5, 3, 16, 7, 4, 3, 0, 2, 1, 1, 0.625, null]
- `06:38:54` ✅ month ["2000-03", 2618168, 459198, 5, 2, 14, 4, 4, 2, 0, 1, 4, 0, 0.7143, null]
- `06:38:54` ✅ month ["2026-07", 2499226473, 9661134632, 494, 1746, 1045, 6317, 301, 907, 83, 185, 98, 459, 0.2205, 0.4284]
- `06:38:54` ✅ month ["2026-08", 2345575917, 24056290846, 979, 3358, 1996, 10900, 589, 1477, 231, 431, 107, 739, 0.2257, 0.3817]
- `06:38:54` ✅ month ["2026-09", 2722753734, 14489878093, 825, 2311, 1936, 7638, 512, 1198, 202, 337, 102, 548, 0.2631, 0.3237]
- `06:38:54` ✅ month ["2026-10", 1420482293, 11608396182, 417, 1420, 1024, 4899, 282, 765, 84, 176, 77, 373, 0.227, null]
- `06:38:54` ✅ month ["2026-11", 5308691629, 19601666009, 1254, 2667, 2775, 8204, 718, 1269, 343, 603, 87, 590, 0.3198, null]
- `06:38:54` ✅ month ["2026-12", 412681654, 10845355811, 436, 1260, 870, 3019, 314, 746, 112, 194, 44, 305, 0.2571, null]
- `06:38:54` ✅ most buying ["2000-01", 0.9231]
- `06:38:54` ✅ most buying ["2000-02", 0.8095]
- `06:38:54` ✅ most buying ["2001-01", 0.7872]
- `06:38:54` ✅ most buying ["2000-03", 0.7857]
- `06:38:54` ✅ most buying ["2000-12", 0.7857]
- `06:38:54` ✅ most buying ["2002-01", 0.7778]
- `06:38:54` ✅ buy {"ticker": "S&P 500", "name": "S&P 500 companies, all insider buys", "buy_usd": 1044900765, "sell_usd": 13426619096, "net_usd": -12381718331, "buyers": 90, "sellers": 985, "ceo_cfo_buyers": 9, "companies": 356, "aggregate": true}
- `06:38:54` ✅ buy {"ticker": "LOOP", "name": "Loop Industries, Inc.", "cik": "1504678", "buy_usd": 3229837695, "sell_usd": 54933, "net_usd": 3229782762, "buyers": 2, "sellers": 1, "ceo_cfo_buyers": 0, "last_buy": "2026-11-30", "last_sell": "2026-12-03", "sp500": false}
- `06:38:54` ✅ buy {"ticker": "KYMR", "name": "Kymera Therapeutics, Inc.", "cik": "1815442", "buy_usd": 624999973, "sell_usd": 138365735, "net_usd": 486634238, "buyers": 1, "sellers": 3, "ceo_cfo_buyers": 0, "last_buy": "2026-11-25", "last_sell": "2026-12-02", "sp500": false}
- `06:38:54` ✅ buy {"ticker": "LEN", "name": "LENNAR CORP /NEW/", "cik": "920760", "buy_usd": 595294962, "sell_usd": 0, "net_usd": 595294962, "buyers": 2, "sellers": 0, "ceo_cfo_buyers": 0, "last_buy": "2026-10-02", "last_sell": null, "sp500": true}
- `06:38:54` ✅ buy {"ticker": "CRBG", "name": "Corebridge Financial, Inc.", "cik": "1889539", "buy_usd": 348897486, "sell_usd": 276629793, "net_usd": 72267693, "buyers": 1, "sellers": 1, "ceo_cfo_buyers": 0, "last_buy": "2026-11-03", "last_sell": "2026-12-07", "sp500": false}
- `06:38:54` ✅ buy {"ticker": "KOD", "name": "Kodiak Sciences Inc.", "cik": "1468748", "buy_usd": 181330139, "sell_usd": 2700322, "net_usd": 178629817, "buyers": 4, "sellers": 1, "ceo_cfo_buyers": 0, "last_buy": "2026-11-05", "last_sell": "2026-10-21", "sp500": false}
- `06:38:54` ✅ sp500 ["2026Q1", 981577039, 19564493172, 139, 1435, 0.0883]
- `06:38:54` ✅ sp500 ["2026Q2", 441788935, 13493911563, 141, 1038, 0.1196]
- `06:38:54` ✅ sp500 ["2026Q3", 1914323440, 14098818852, 95, 1031, 0.0844]
- `06:38:54` ✅ sp500 ["2026Q4", 615235813, 7710181992, 65, 920, 0.066]
- `06:38:54` ✅ AAPL quarters 81 first 2006Q1 last12 {"buy_usd": 0, "sell_usd": 283601486, "buyers": 0, "sellers": 8} tx 56
