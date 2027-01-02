## 1a. etf-universe before

**Status:** success  
**Duration:** 210.9s  
**Finished:** 2026-12-17T09:19:18+00:00  

## Log
- `09:15:47` generated 2026-12-16T12:12:17+00:00; 105 funds with a 5-day flow under $10,000 but not zero, e.g. ['IEFA', 'IEMG', 'IXUS', 'EFV', 'EEM', 'EMXC', 'SCHR', 'IGF', 'URTH', 'EZU', 'IDV', 'VWOB']
## 1b. code + run

- `09:15:48` timeout 900 s, memory 3008 MB
- `09:15:54` ✅ justhodl-etf-universe code 1330281 bytes
- `09:19:12` answer in 198 s: {"ok": true, "dry_run": false, "as_of": "2026-12-15", "funds": 6016, "stocks": 6871, "sources": {"funds": {"etfg": 4785, "copy": 50, "issuer": 1111, "fmp": 70}, "aum_usd": {"etfg": 8166511171369, "copy": 17180522660, "issuer": 7317307422344, "fmp": 8792574036}, "holdings": {"FMP holdings file": 3989, "none": 133, "Direxion daily file": 138, "Innovator holdings file": 179, "iShares fund download": 482, "Global X full holdings file": 116, "ProShares daily holdings file": 160, "First Trust holdings
- `09:19:12` ✅ etf-universe run ok
- `09:19:13` generated 2026-12-17T09:15:54+00:00
- `09:19:13` IEFA as of 2026-12-15 src issuer: 1d 0, 5d 0, 20d 1184438612
- `09:19:13` IEMG as of 2026-12-15 src issuer: 1d 0, 5d 0, 20d 1098276888
- `09:19:13` IXUS as of 2026-12-15 src issuer: 1d 0, 5d 0, 20d 1442200825
- `09:19:13` IVV as of 2026-12-15 src issuer: 1d -2444966627, 5d -25794001592, 20d -31881504451
- `09:19:13` AGG as of 2026-12-15 src issuer: 1d 164003231, 5d 702854233, 20d 579079703
- `09:19:13` SPY as of 2026-12-15 src issuer: 1d 29975316, 5d -13061706084, 20d -12921092683
- `09:19:13` ✅ 34 funds with a 5-day flow under $10,000 but not zero: ['SCHR', 'VWOB', 'BSCR', 'QGRO', 'SDOG', 'BSJS', 'GMOI', 'EWX', 'UTWO', 'IBD', 'TBFC', 'PSDM', 'WTMF', 'YJUN', 'HECA']
## 2. short-interest list (read only)

- `09:19:13` data/short-interest-tickers.json: ClientError
- `09:19:13` data/finra-short.json: 536700 bytes, written 2026-12-17 01:03:23+00:00
- `09:19:13` justhodl-short-interest modified 2026-10-26T20:58:29.000+0000, timeout 600
- `09:19:13` 12-04 07:18 [tickers-layer] skipped: ValueError
- `09:19:13` 12-04 07:18 REPORT RequestId: 196b1268-7459-437b-baf7-d4672f25fafa	Duration: 185112.22 ms	Billed Duration: 185382 ms	Memory Size: 1024 MB	Max Memory Used: 389 MB	Init Duration: 268.87 ms	
XRAY TraceId: 1-6b126899-19f39af82953547e256279ff	SegmentId: 4e210c90f05170b6	Sampled: true
- `09:19:14` 12-05 07:18 [tickers-layer] skipped: ValueError
- `09:19:14` 12-05 07:18 REPORT RequestId: 196b13b9-f459-437b-baf7-d4672f25fafa	Duration: 179046.05 ms	Billed Duration: 179381 ms	Memory Size: 1024 MB	Max Memory Used: 389 MB	Init Duration: 334.68 ms	
XRAY TraceId: 1-6b13ba19-1394666753772e652dad367c	SegmentId: f8c7f26487515e7a	Sampled: true
- `09:19:14` 12-06 07:18 [tickers-layer] skipped: ValueError
- `09:19:14` 12-06 07:18 REPORT RequestId: 196b150b-7459-437b-baf7-d4672f25fafa	Duration: 179077.89 ms	Billed Duration: 179434 ms	Memory Size: 1024 MB	Max Memory Used: 388 MB	Init Duration: 355.36 ms	
XRAY TraceId: 1-6b150b99-06bb649152cbe9af73393970	SegmentId: 19d27b2411a80968	Sampled: true
- `09:19:15` 12-07 07:18 [tickers-layer] skipped: ValueError
- `09:19:15` 12-07 07:18 REPORT RequestId: 196b165c-f459-437b-baf7-d4672f25fafa	Duration: 185662.23 ms	Billed Duration: 186040 ms	Memory Size: 1024 MB	Max Memory Used: 389 MB	Init Duration: 377.62 ms	
XRAY TraceId: 1-6b165d19-7c54b60739969a3151d60e85	SegmentId: 6cde414942f0bc71	Sampled: true
- `09:19:15` 12-08 07:18 [tickers-layer] skipped: ValueError
- `09:19:15` 12-08 07:18 REPORT RequestId: 196b17ae-7459-437b-baf7-d4672f25fafa	Duration: 180181.07 ms	Billed Duration: 180555 ms	Memory Size: 1024 MB	Max Memory Used: 389 MB	Init Duration: 373.15 ms	
XRAY TraceId: 1-6b17ae99-338472082b1ef1b836d26226	SegmentId: 4e1357eb5d77fb54	Sampled: true
- `09:19:16` 12-09 07:18 [tickers-layer] skipped: ValueError
- `09:19:16` 12-09 07:18 REPORT RequestId: 196b18ff-f459-437b-baf7-d4672f25fafa	Duration: 189915.31 ms	Billed Duration: 190300 ms	Memory Size: 1024 MB	Max Memory Used: 389 MB	Init Duration: 383.88 ms	
XRAY TraceId: 1-6b190019-3642287767698f985222870d	SegmentId: 577582318b18db8d	Sampled: true
- `09:19:16` 12-10 07:18 [tickers-layer] skipped: ValueError
- `09:19:16` 12-10 07:18 REPORT RequestId: 196b1a51-7459-437b-baf7-d4672f25fafa	Duration: 167291.27 ms	Billed Duration: 167644 ms	Memory Size: 1024 MB	Max Memory Used: 383 MB	Init Duration: 352.58 ms	
XRAY TraceId: 1-6b1a5199-5d8f3fe13841167f05b5ca0d	SegmentId: 8d6c4496d51ff5cf	Sampled: true
- `09:19:16` 12-10 12:23 [tickers-layer] skipped: ValueError
- `09:19:16` 12-10 12:23 REPORT RequestId: ebbba16f-54df-4199-85bd-1fe8d1d2c6ea	Duration: 180974.33 ms	Billed Duration: 181407 ms	Memory Size: 1024 MB	Max Memory Used: 383 MB	Init Duration: 431.92 ms	
XRAY TraceId: 1-6b1a98fa-674155e36d28290a464ed962	SegmentId: 5f7c61c38d7b711f	Sampled: true
- `09:19:17` 12-11 07:18 [tickers-layer] skipped: ValueError
- `09:19:17` 12-11 07:18 REPORT RequestId: 196b1ba2-f459-437b-baf7-d4672f25fafa	Duration: 180979.31 ms	Billed Duration: 181336 ms	Memory Size: 1024 MB	Max Memory Used: 382 MB	Init Duration: 356.01 ms	
XRAY TraceId: 1-6b1ba319-578c49bf1b95dce34289e4d1	SegmentId: affa1c54362dad80	Sampled: true
- `09:19:17` 12-11 12:23 [tickers-layer] skipped: ValueError
- `09:19:17` 12-11 12:23 REPORT RequestId: ab0c886b-8dcd-4289-a453-515e86410bca	Duration: 184253.12 ms	Billed Duration: 184649 ms	Memory Size: 1024 MB	Max Memory Used: 382 MB	Init Duration: 395.43 ms	
XRAY TraceId: 1-6b1bea7a-13b2fdd612a455e94086c619	SegmentId: 4cff95eea91d7339	Sampled: true
- `09:19:18` 12-12 07:18 [tickers-layer] skipped: ValueError
- `09:19:18` 12-12 07:18 REPORT RequestId: 196b1cf4-7459-437b-baf7-d4672f25fafa	Duration: 180849.30 ms	Billed Duration: 181228 ms	Memory Size: 1024 MB	Max Memory Used: 382 MB	Init Duration: 378.62 ms	
XRAY TraceId: 1-6b1cf499-4e164dfb0d52e253349853f7	SegmentId: 7b95358c9bc75798	Sampled: true
- `09:19:18` 22 log lines
- `09:19:18` checked at 2026-12-17T09:19:18+00:00
