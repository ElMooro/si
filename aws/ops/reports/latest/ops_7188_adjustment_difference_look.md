# 7188 - where the warehouse's closes and Massive's part (read-only), 2026-12-03T00:51+00:00

**Status:** failure  
**Duration:** 1.4s  
**Finished:** 2026-12-03T00:51:34+00:00  

## Error

```
Traceback (most recent call last):
  File "/home/runner/work/si/si/aws/ops/ops_report.py", line 98, in report
    yield r
  File "/home/runner/work/si/si/aws/ops/STAGED/ops_7188_adjustment_difference_look.py", line 65, in main
    say("splits the shelf keeps for it: %s" % json.dumps(sp)[:300])
                                              ^^^^^^^^^^^^^^
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/json/__init__.py", line 231, in dumps
    return _default_encoder.encode(obj)
           ^^^^^^^^^^^^^^^^^^^^^^^^^^^^
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/json/encoder.py", line 200, in encode
    chunks = self.iterencode(o, _one_shot=True)
             ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/json/encoder.py", line 258, in iterencode
    return _iterencode(o, 0)
           ^^^^^^^^^^^^^^^^^
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/json/encoder.py", line 180, in default
    raise TypeError(f'Object of type {o.__class__.__name__} '
TypeError: Object of type datetime is not JSON serializable

```

## Log
## FDX

- `00:51:34` Massive 276 sessions, the warehouse 276, both 276 (2025-10-27 .. 2026-12-01); files: fmp-price-bank
- `00:51:34` warehouse close over Massive close: first 0.8052 (2025-10-27: 199.17 / 247.34), last 1.0000 (2026-12-01: 322.5 / 322.5), least 0.8052, most 1.0000
- `00:51:34` steps of more than 0.4% in that ratio (1): ['2026-06-01: warehouse/Massive 0.8052 -> 1.0000']
- `00:51:34` sessions more than 0.1% apart: 148 of 276; the newest five: [('2026-05-22', 317.43, 394.2), ('2026-05-26', 322.1, 400), ('2026-05-27', 331.59, 411.78), ('2026-05-28', 331.28, 411.4), ('2026-05-29', 331.56, 411.75)]
