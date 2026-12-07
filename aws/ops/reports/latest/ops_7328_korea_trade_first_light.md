# ops 7328 - the Korea trade bank: deployed, and its first reading (apply once)

**Status:** success  
**Duration:** 158.0s  
**Finished:** 2026-12-07T16:23:57+00:00  

## Data

| hand_runs | status |
|---|---|
| 1 | GREEN |

## Log
## A. what is deployed

- `16:21:19` justhodl-korea-trade: code of 2026-12-07T16:19:34; state Active; 512 MB, 900 s; handler lambda_function.lambda_handler
- `16:21:19` ✅ the deployed code is the repository's, byte for byte (lambda_function.py, hangul_docs.py, korea_release.py, korea_trade.py)
- `16:21:19` ✅ its schedule justhodl-korea-trade-daily: cron(20 3 * * ? *) UTC, ENABLED (once a day)
## B. the bucket's engine list

- `16:21:21` ✅ the bucket's engine list is the repository's: 956 engines (previous copy backed up privately under 20261207T162119Z)
## C. the first reading, once

- `16:21:21` before: a stranger gets 403 for the reading; 0 objects under the bank's folder
- `16:23:56` justhodl-korea-trade ran 154 s; status 200; function error None
- `16:23:56` its answer: {"ok": true, "version": "1.0.0", "month": "2026-11", "months": 10, "read_this_run": ["2026-11", "2026-10", "2026-09", "2026-07", "2026-06", "2026-05", "2026-04", "2026-03", "2026-02", "2026-01"], "requests": 25, "problems": 0, "written": 13, "headline": "Korea exported $121.6bn in 2026-11, +100.2% on the year; semiconductors $63.0bn, +264.9%, 51.8% of the total"}
- `16:23:56` ✅ the bank read the ministry's releases in one run: Korea exported $121.6bn in 2026-11, +100.2% on the year; semiconductors $63.0bn, +264.9%, 51.8% of the total
- `16:23:56` ✅ the reading: month 2026-11, 1 month(s) behind; chips {"usd_bn": 62.98, "yoy_pct": 264.9, "rounded": false, "share_pct": 51.78, "month": "2026-11", "yoy_3m_ago_pct": null, "trend": null, "share_year_ago_pct": 28.41, "usd_bn_year_ago": 17.26, "less_chips_yoy_pct": 34.85}
- `16:23:56`    exports {"usd_bn": 121.64, "yoy_pct": 100.2, "yoy_3m_ago_pct": null, "trend": null}; imports {"usd_bn": 73.03, "yoy_pct": 42.4}; balance 48.61; items 20; regions 9; memory ['dram', 'nand']
- `16:23:56`    record: 10 months 2026-01 .. 2026-11; read ['2026-01', '2026-02', '2026-03', '2026-04', '2026-05', '2026-06', '2026-07', '2026-09', '2026-10', '2026-11']; listed and not read yet 29
- `16:23:56` ✅ the releases as served are kept outside the published folder (10 objects) and a stranger is refused them
- `16:23:57` ✅ a stranger can read the reading (figures with their source): 200
- `16:23:57`    state: {"at": "2026-12-07T16:21:23Z", "version": "1.0.0", "requests": 25, "months": 10, "newest": "2026-11"}
## Verdict

- `16:23:57` ✅ the Korea trade bank is live with its first reading
