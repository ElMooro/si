- `21:12:30` function last modified 2026-12-17T20:40:04.000+0000, code size 1407506
- `21:12:30` reserved concurrency: None
**Status:** success  
**Duration:** 198.8s  
**Finished:** 2026-12-17T21:15:48+00:00  

## Log
- `21:12:31` log lines in the last hour: 5
- `21:12:31`   INIT_START Runtime Version: python:3.12.mainlinev2.v88	Runtime Version ARN: arn:aws:lambda:us-east-1::runtime:c559a5e0257dabe85f1b7074e33b24bd98079da6b7f49a199748340fcba88509
- `21:12:31`   START RequestId: ead3b8cd-f455-4371-b7a2-61f445c5abd1 Version: $LATEST
- `21:12:31`   {"ok": true, "dry_run": false, "as_of": "2026-12-16", "funds": 6016, "stocks": 6873, "sources": {"funds": {"copy": 3419, "etfg": 1274, "issuer": 1254, "fmp": 69}, "aum_usd": {"copy": 2914942743297, "issuer": 7450421671841, "fmp": 7682900599}, "holdings": {"FMP holdings file": 3989, "none": 133, "Dir
- `21:12:31`   END RequestId: ead3b8cd-f455-4371-b7a2-61f445c5abd1
- `21:12:31`   REPORT RequestId: ead3b8cd-f455-4371-b7a2-61f445c5abd1	Duration: 157002.75 ms	Billed Duration: 157343 ms	Memory Size: 3008 MB	Max Memory Used: 2755 MB	Init Duration: 339.37 ms	
XRAY TraceId: 1-6b244896-00ffb01d61b0577e561a7ffe	SegmentId: 0fba65843d9497d3	Sampled: true
- `21:15:41` run took 190s, function error None
- `21:15:41` result keys: ['as_of', 'bytes_changed', 'documents', 'documents_changed', 'dry_run', 'funds', 'notes', 'ok', 'seconds', 'sources', 'stocks', 'totals']
- `21:15:41` ok: true
- `21:15:41` funds: 6016
- `21:15:41` stocks: 6873
- `21:15:46` SPY generated 2026-12-17T21:12:31+00:00: w5 -13339468346 w20 -21528146801 w60 -82943843 w126 6678347074 w252 -11157999533
- `21:15:47` IVV generated 2026-12-17T21:12:31+00:00: w5 -10129547131 w20 -22522586679 w60 7894505950 w126 20016671724 w252 95563703141
- `21:15:47` VOO generated 2026-12-17T21:12:31+00:00: w5 17182615195 w20 51278894228 w60 None w126 None w252 None
- `21:15:47` GLD generated 2026-12-17T21:12:31+00:00: w5 -673317704 w20 -2349687917 w60 -3220000629 w126 3061884239 w252 -2393486643
- `21:15:47` IBIT generated 2026-12-17T21:12:31+00:00: w5 -263468429 w20 -4528965422 w60 -4741298324 w126 -2387301412 w252 -2827884229
- `21:15:47` QQQ generated 2026-12-17T21:12:31+00:00: w5 -657331360 w20 1595904831 w60 22513627636 w126 19450723625 w252 29208581052
- `21:15:48` TLT generated 2026-12-17T21:12:31+00:00: w5 1243292843 w20 3636122364 w60 5502272266 w126 12516771004 w252 6559944728
- `21:15:48` AAPL stock: ['1d', '1w', '1m', '1q', '6m', '1y'] [898585011, -282590237, -295616629, 9614588812, 12358071524, 23120537311]
- `21:15:48` NVDA stock: ['1d', '1w', '1m', '1q', '6m', '1y'] [615524360, 304482116, 251654171, 6550111679, 7848464811, 15289382760]
- `21:15:48` MSFT stock: ['1d', '1w', '1m', '1q', '6m', '1y'] [633552297, -93438255, -82647434, 6427106422, 8095204095, 15613727889]
- `21:15:48` ✅ engine run recorded
