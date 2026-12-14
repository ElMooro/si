# ops 7942 - activist-13d schedule + run, fast-filings off, manifest, fund-owners/fundamental-census

**Status:** failure  
**Duration:** 10.0s  
**Finished:** 2026-12-14T05:47:06+00:00  

## Data

| doctrine | last_update | memory | modified | other_new_13d | reserved | setups | source_rows_read | state | timeout | version | written |
|---|---|---|---|---|---|---|---|---|---|---|---|
|  |  |  |  | 0 |  | 0 | None | QUIET |  | 1.0 | 2026-08-10T22:01:35+00:00 |
| ['This manifest is the SOURCE OF TRUTH for every scheduled invocation in the account.', 'To add, change or remove a schedule: edit this file, upload it to s3://justhodl-dashboard-live/config/schedule-manifest.json, then run the reconciler in enforce mode. Do NOT call put_rule from ops scripts — that |  |  |  |  |  |  |  |  |  |  |  |
|  | Successful | 4096 | 2026-12-07T21:37:00.000+0000 |  | None |  |  | Active | 900 |  |  |
|  | Successful | 1536 | 2026-11-03T05:52:13.000+0000 |  | None |  |  | Active | 900 |  |  |

## Log
- `05:46:58` schedule created
- `05:46:58` ✅ schedule justhodl-activist-13d-daily ENABLED cron(20 11 * * ? *) -> justhodl-activist-13d
- `05:47:00` invoked in 2 s, error Unhandled: {"errorMessage": "unsupported format string passed to NoneType.__format__", "errorType": "TypeError", "requestId": "1e948748-e017-410b-8d1f-698e6010c0e1", "stackTrace": ["  File \"/var/task/lambda_function.py\", line 530, in lambda_handler\n    s[\"why_now_explainer\"] = build_why_now(s, priors)\n", "  File \"/var/task/lambda_function.py\", line 451, in build_why_now\n    s += f\"(mcap ${md.get('mcap',0)/1e9:.1f}B, today {md.get('change_pct',0):+.2f}%)\\n\"\n"]}
- `05:47:00` ✗ activist-13d.json is version 1.0
- `05:47:01` backed up rule (ENABLED, cron(0 12 * * ? *)) and 1 targets to s3://justhodl-ops-private-857687956942/backups/retire-2026-12-14/
- `05:47:01` ✅ fast-filings-daily now DISABLED
- `05:47:01` data/fast-filings.json kept in place, copy backed up
- `05:47:03` ✅ bucket manifest: fast-filings-daily DISABLED, added justhodl-insider-history-daily, added justhodl-activist-13d-daily (backup in private bucket)
# justhodl-fund-owners

- `05:47:03` schedule justhodl-fund-owners-daily ENABLED
- `05:47:04` stream 2026/12/13/[$LATEST]c3a640c1bb3a4e12919c71ecca69d743 last 2026-12-13 23:52:04.202000
- `05:47:04`    INIT_START Runtime Version: python:3.12.mainlinev2.v86	Runtime Version ARN: arn:aws:lambda:us-east-1::runtime:9d15a516fef11563a8c452bd8d3fe5a5a120b73013e74783e925235557467534
- `05:47:04`    START RequestId: fd6b1f2f-a00a-4a36-bfd4-08e48fbe9cc4 Version: $LATEST
- `05:47:04`    {"ok": true, "version": "1.0.1", "archives": ["2026q3_nport.zip", "2026q2_nport.zip"], "dry_run": false, "notes": [], "rebuilt": false, "reason": "no new archive since the last build", "seconds": 0.4}
- `05:47:04`    END RequestId: fd6b1f2f-a00a-4a36-bfd4-08e48fbe9cc4
- `05:47:04`    REPORT RequestId: fd6b1f2f-a00a-4a36-bfd4-08e48fbe9cc4	Duration: 437.51 ms	Billed Duration: 801 ms	Memory Size: 4096 MB	Max Memory Used: 96 MB	Init Duration: 362.76 ms	
XRAY TraceId: 1-6b1f2fa3-2bd142211618ccf6049be1d1	SegmentId: beb35457b056b196	Sampled: true
- `05:47:05` stream 2026/12/12/[$LATEST]2bcb446065694296b1ddedbeb00a9601 last 2026-12-12 23:52:04.173000
- `05:47:05`    INIT_START Runtime Version: python:3.12.mainlinev2.v86	Runtime Version ARN: arn:aws:lambda:us-east-1::runtime:9d15a516fef11563a8c452bd8d3fe5a5a120b73013e74783e925235557467534
- `05:47:05`    START RequestId: fd6b1dde-200a-4a36-bfd4-08e48fbe9cc4 Version: $LATEST
- `05:47:05`    {"ok": true, "version": "1.0.1", "archives": ["2026q3_nport.zip", "2026q2_nport.zip"], "dry_run": false, "notes": [], "rebuilt": false, "reason": "no new archive since the last build", "seconds": 0.4}
- `05:47:05`    END RequestId: fd6b1dde-200a-4a36-bfd4-08e48fbe9cc4
- `05:47:05`    REPORT RequestId: fd6b1dde-200a-4a36-bfd4-08e48fbe9cc4	Duration: 422.86 ms	Billed Duration: 786 ms	Memory Size: 4096 MB	Max Memory Used: 96 MB	Init Duration: 363.06 ms	
XRAY TraceId: 1-6b1dde23-047b061f0184d1686bc32a21	SegmentId: 98978947c90064c4	Sampled: true
# justhodl-fundamental-census

- `05:47:06` stream 2026/12/01/[$LATEST]062e2aaf264341efbcf4736ffe4f4c3b last 2026-12-01 06:41:48.663000
- `05:47:06`    [census] warm@376 status=200 err=None
- `05:47:06`    [census] warm@384 status=200 err=None
- `05:47:06`    [census] warm@392 status=200 err=None
- `05:47:06`    [census] warm@400 status=200 err=None
- `05:47:06`    [census] warm@408 status=200 err=None
- `05:47:06`    [census] warm@416 status=200 err=None
- `05:47:06`    [census] warm@424 status=200 err=None
- `05:47:06`    [census] warm@432 status=200 err=None
- `05:47:06`    [census] warm@440 status=200 err=None
- `05:47:06`    [census] warm@448 status=200 err=None
- `05:47:06`    [census] warm@456 status=200 err=None
- `05:47:06`    [census] warm@464 status=200 err=None
- `05:47:06`    [census] warm@472 status=200 err=None
- `05:47:06`    [census] warm@480 status=200 err=None
- `05:47:06`    [census] warm@488 status=200 err=None
- `05:47:06`    [census] warm@496 status=200 err=None
- `05:47:06`    [census] walk complete at 504; aggregate fired
- `05:47:06`    END RequestId: ceb87240-fc9d-48aa-a571-3c203d464ecc
- `05:47:06`    REPORT RequestId: ceb87240-fc9d-48aa-a571-3c203d464ecc	Duration: 570680.89 ms	Billed Duration: 570681 ms	Memory Size: 1536 MB	Max Memory Used: 110 MB	
XRAY TraceId: 1-6b0e627c-3005ad637bbca6fd5fb4df9d	SegmentId: 059add858d166ebc	Sampled: true
- `05:47:06`    START RequestId: 3ef48e20-3e19-4dc5-8893-a23a2e9bd2b3 Version: $LATEST
- `05:47:06`    [census] board piotroski skipped — coverage 0
- `05:47:06`    [joins] finviz insider fields: ['insider_own_pct', 'insider_trans_pct']
- `05:47:06`    {"scored": 487, "top3": ["APP", "DECK", "FIX"], "n_flagged": 177}
- `05:47:06`    END RequestId: 3ef48e20-3e19-4dc5-8893-a23a2e9bd2b3
- `05:47:06`    REPORT RequestId: 3ef48e20-3e19-4dc5-8893-a23a2e9bd2b3	Duration: 319383.95 ms	Billed Duration: 319384 ms	Memory Size: 1536 MB	Max Memory Used: 196 MB	
XRAY TraceId: 1-6b0e627c-3005ad637bbca6fd5fb4df9d	SegmentId: 6daf9d0d01b599d9	Sampled: true
- `05:47:06` stream 2026/11/15/[$LATEST]0e44670973a24545b0a03cce9e6cccb4 last 2026-11-15 07:33:51.219000
