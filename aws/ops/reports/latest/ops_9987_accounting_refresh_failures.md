# ops 9987 - accounting refresh failed requests

**Status:** success  
**Duration:** 0.3s  
**Finished:** 2026-12-19T09:59:20+00:00  

## Log
## scheduled-accounting-source:50144718848

- `09:59:20` status failed, captures 1664, errors 1
- `09:59:20` https://financialmodelingprep.com/stable/cash-flow-statement?symbol=LHX&period=annual&limit=5 -> RuntimeError; http 502; headers {"content-length": "150", "content-type": "text/html", "date": "Thu, 17 Dec 2026 20:14:50 GMT"}; journal status failed
## scheduled-accounting-source:50472598362

- `09:59:20` status failed, captures 615, errors 3
- `09:59:20` https://financialmodelingprep.com/stable/balance-sheet-statement?symbol=COHR&period=quarter&limit=9 -> RuntimeError; http 429; headers {"content-length": "150", "content-type": "application/json; charset=utf-8", "date": "Sat, 19 Dec 2026 09:52:45 GMT", "etag": "W/\"96-Sev+E0I9HSpCHRKGHzSx6mGyfSM\""}; journal status failed
- `09:59:20` https://financialmodelingprep.com/stable/cash-flow-statement?symbol=COHR&period=quarter&limit=9 -> RuntimeError; http 429; headers {"content-length": "150", "content-type": "application/json; charset=utf-8", "date": "Sat, 19 Dec 2026 09:52:45 GMT", "etag": "W/\"96-Sev+E0I9HSpCHRKGHzSx6mGyfSM\""}; journal status failed
- `09:59:20` https://financialmodelingprep.com/stable/income-statement?symbol=COHR&period=quarter&limit=9 -> RuntimeError; http 429; headers {"content-length": "150", "content-type": "application/json; charset=utf-8", "date": "Sat, 19 Dec 2026 09:52:45 GMT", "etag": "W/\"96-Sev+E0I9HSpCHRKGHzSx6mGyfSM\""}; journal status failed
- `09:59:20` ✅ probe done
