# Opportunity finder document

**Status:** failure  
**Duration:** 0.7s  
**Finished:** 2026-12-17T09:59:02+00:00  

## Error

```
Traceback (most recent call last):
  File "/home/runner/work/si/si/aws/ops/ops_report.py", line 110, in report
    yield r
  File "/home/runner/work/si/si/aws/ops/staged/ops_9604_opportunity_finder_read.py", line 49, in main
    r.log("   years %d: %s" % (len(yrs), json.dumps(yrs[-4:])[:400]))
                                                    ~~~^^^^^
KeyError: slice(-4, None, None)

```

## Log
- `09:59:02` as_of 2026-12-16, version 1.0.0, run 339.1s, generated 2026-12-17T09:35:48+00:00
- `09:59:02` coverage {"assets": 177, "scored": 177, "price_sources": {"fmp": 103, "yahoo adjusted + fmp": 74}, "side": {"ivx": 23, "cot": 39, "carry": 16, "mood": 124, "val": 8}}
- `09:59:02` left out []
- `09:59:02` passed ['analog', 'cheap_opt', 'ml', 'trend'], analog line 0.5
- `09:59:02` base in {"n": 18751, "hit": 15.3, "stop": 31.3, "time": 53.4, "ev": 0.27, "win": 54.9}
- `09:59:02` base out {"n": 31430, "hit": 15.4, "stop": 32.5, "time": 52.1, "ev": 0.269, "win": 55.5}
## Methods

- `09:59:02` cheap_opt | in {"n": 48, "hit": 18.8, "stop": 35.4, "time": 45.8, "ev": 0.336, "win": 58.3} | out {"n": 257, "hit": 14.8, "stop": 23.7, "time": 61.5, "ev": 0.442, "win": 61.5} | base_out {"n": 3376, "hit": 16.4, "stop": 32.5, "time": 51.1, "ev": 0.323, "win": 57.1} | edge in 0.019 out 0.119 | passed True | on now 1 ['TLT']
