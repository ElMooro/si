
**Status:** failure  
**Duration:** 0.0s  
**Finished:** 2026-12-15T17:10:34+00:00  

## Error

```
Traceback (most recent call last):
  File "/home/runner/work/si/si/aws/ops/ops_report.py", line 98, in report
    yield r
  File "/home/runner/work/si/si/aws/ops/STAGED/ops_7986_econ_value_match.py", line 157, in main
    tv = unpack(ROOT / "aws/ops/reports/latest/ops_7985_free_equivalents_probe.md", "tv")
         ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
  File "/home/runner/work/si/si/aws/ops/STAGED/ops_7986_econ_value_match.py", line 120, in unpack
    return json.loads(gzip.decompress(base64.b64decode(m.group(1).replace("\n", ""))))
                                                       ^^^^^^^
AttributeError: 'NoneType' object has no attribute 'group'

```

## Log

