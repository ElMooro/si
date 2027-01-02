# ops 7088 - the three provider errors of accounting refresh run 46408312075 (journals only; read-only)

**Status:** success  
**Duration:** 1.1s  
**Finished:** 2026-11-30T11:31:23+00:00  

## Log
## A. the refresh journal

- `11:31:22` status failed | started 2026-11-30T11:20:30.016755+00:00 | error_type ValueError | captures 480 | source_errors 3
## B. the errored source journals (host + path, status, rate-limit headers)

- `11:31:22` financialmodelingprep.com/stable/balance-sheet-statement -> RuntimeError | status 429 | journal status failed | requested 2026-11-30T11:26:27.994528+00:00 received 2026-11-30T11:26:28.295901+00:00 | ratelimit limit None remaining None reset None | bytes 150
- `11:31:22`   body: {   "Error Message": "Limit Reach . Please upgrade your plan or visit our documentation for more details at https://site.financialmodelingprep.com/" }
- `11:31:22` financialmodelingprep.com/stable/cash-flow-statement -> RuntimeError | status 429 | journal status failed | requested 2026-11-30T11:26:28.394600+00:00 received 2026-11-30T11:26:28.670194+00:00 | ratelimit limit None remaining None reset None | bytes 150
- `11:31:22`   body: {   "Error Message": "Limit Reach . Please upgrade your plan or visit our documentation for more details at https://site.financialmodelingprep.com/" }
- `11:31:23` financialmodelingprep.com/stable/income-statement -> RuntimeError | status 429 | journal status failed | requested 2026-11-30T11:26:27.291178+00:00 received 2026-11-30T11:26:27.567493+00:00 | ratelimit limit None remaining None reset None | bytes 150
- `11:31:23`   body: {   "Error Message": "Limit Reach . Please upgrade your plan or visit our documentation for more details at https://site.financialmodelingprep.com/" }
- `11:31:23` verdict: all three were HTTP 429 - the provider's rate limit; a daytime dispatch shares the FMP key with the walkers, the nightly slot does not
- `11:31:23` ✅ read-only; nothing requested from the provider, nothing written
