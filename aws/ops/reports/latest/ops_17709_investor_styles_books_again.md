- `20:30:09` live from 2026-12-23, saved day 2026-12-23, ledgers ['investor-styles-bank/v1/ledger/2026-12-23.json']
- `20:30:46` calendar to 2026-12-23, 45 funds and lines, 36 s
**Status:** failure  
**Duration:** 119.8s  
**Finished:** 2026-12-24T20:32:08+00:00  

## Error

```
Traceback (most recent call last):
  File "/home/runner/work/si/si/aws/ops/ops_report.py", line 116, in report
    yield r
  File "/home/runner/work/si/si/aws/ops/STAGED/ops_17709_investor_styles_books_again.py", line 41, in main
    a, b = ({h["t"]: h["w"] for h in d["styles"][i]["holdings"]} for d in (old, doc))
    ^^^^
  File "/home/runner/work/si/si/aws/ops/STAGED/ops_17709_investor_styles_books_again.py", line 41, in <genexpr>
    a, b = ({h["t"]: h["w"] for h in d["styles"][i]["holdings"]} for d in (old, doc))
                     ~^^^^^
KeyError: 'w'

```

## Log
- `20:31:48` companies read 2732 of 2750, 98 s
- `20:32:04` ranked: [1500, 1500, 1500] companies a month, 114 s
- `20:32:05` rebuilt 2022-12-30 to 2026-12-23
- `20:32:08` trades 56463 bytes
- `20:32:08` page document 29791 bytes
