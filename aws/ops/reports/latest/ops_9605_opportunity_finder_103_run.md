# Put 1.0.3 live

**Status:** success  
**Duration:** 128.2s  
**Finished:** 2026-12-17T10:11:55+00:00  

## Data

| as_of | cash_like | memory | passed | scored | timeout | update | version | zip_kb |
|---|---|---|---|---|---|---|---|---|
|  |  | 3008 |  |  | 900 | Successful |  | 1297 |
| 2026-12-16 | 4 |  | analog,cheap_opt,ml,trend | 173 |  |  | 1.0.3 |  |

## Log
# Run once

- `10:09:54` started at 10:09:54; state before: version 1.0.0 at 2026-12-17T09:35:48+00:00
- `10:11:54` ✅ state written after 120 s: {"version": "1.0.3", "at": "2026-12-17T10:11:33+00:00", "as_of": "2026-12-16", "run_seconds": 99.0, "scored": 173, "passed": ["analog", "cheap_opt", "ml", "trend"]}
# What it wrote

- `10:11:55` cash-like left out: SGOV 0.2%, BIL 0.2%, SHY 1.2%, USDCNY 1.8%
- `10:11:55` ✅ T-bill funds listed, not scored
- `10:11:55` feed first rows: ['^GSPC', 'AAPL', 'KO', 'BRK-B', 'MRK', 'MA']
- `10:11:55` ✅ a/_GSPC.json: 372 month-ends, first 1996-01-31
