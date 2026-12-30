- `10:40:52` 52729874652: status failed, started 2026-12-30T10:22:34.100645+00:00, error ValueError, captures 0, source errors {'https://financialmodelingprep.com/stable/balance-sheet-statement?symbol=A&period=annual&limit=5': 'RuntimeError', 'https://financialmodelingprep.com/stable/cash-flow-statement?symbol=A&period=annual&limit=5': 'RuntimeError', 'https://financialmodelingprep.com/stable/income-statement?symbol=A&period=annual&limit=5': 'RuntimeError'}
- `10:40:52`   A balance-sheet-statement annual: status failed, http 429, error ValueError, headers {'content-length': '150', 'content-type': 'application/json; charset=utf-8', 'date': 'Wed, 30 Dec 2026 10:22:42 GMT', 'etag': 'W/"96-Sev+E0I9HSpCHRKGHzSx6mGyfSM"'}, bytes 150
**Status:** success  
**Duration:** 0.7s  
**Finished:** 2026-12-30T10:40:53+00:00  

## Log
- `10:40:52`     body: {
  "Error Message": "Limit Reach . Please upgrade your plan or visit our documentation for more details at https://site.<redacted>.com/"
}
- `10:40:52`   A cash-flow-statement annual: status failed, http 429, error ValueError, headers {'content-length': '150', 'content-type': 'application/json; charset=utf-8', 'date': 'Wed, 30 Dec 2026 10:22:41 GMT', 'etag': 'W/"96-Sev+E0I9HSpCHRKGHzSx6mGyfSM"'}, bytes 150
- `10:40:53`     body: {
  "Error Message": "Limit Reach . Please upgrade your plan or visit our documentation for more details at https://site.<redacted>.com/"
}
- `10:40:53`   A income-statement annual: status failed, http 429, error ValueError, headers {'content-length': '150', 'content-type': 'application/json; charset=utf-8', 'date': 'Wed, 30 Dec 2026 10:22:41 GMT', 'etag': 'W/"96-Sev+E0I9HSpCHRKGHzSx6mGyfSM"'}, bytes 150
- `10:40:53`     body: {
  "Error Message": "Limit Reach . Please upgrade your plan or visit our documentation for more details at https://site.<redacted>.com/"
}
- `10:40:53` 52622227850: status complete, started 2026-12-29T21:56:41.839070+00:00, error None, captures 3000, source errors {}
- `10:40:53` ✅ journal read
