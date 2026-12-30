- `22:52:50` justhodl-best-trades: code of 2026-12-30T22:51
**Status:** failure  
**Duration:** 0.6s  
**Finished:** 2026-12-30T22:52:50+00:00  

## Error

```
Traceback (most recent call last):
  File "/home/runner/work/si/si/aws/ops/ops_report.py", line 124, in report
    yield r
  File "/home/runner/work/si/si/aws/ops/STAGED/ops_19734_boom_signs_in_engines.py", line 36, in main
    if fn.endswith("best-trades") and doc(key).get("version") == "1.3.0":
                                      ^^^^^^^^
  File "/home/runner/work/si/si/aws/ops/STAGED/ops_19734_boom_signs_in_engines.py", line 26, in <lambda>
    doc = lambda k: json.loads(s3.get_object(Bucket=BUCKET, Key=REDACTED"Body"].read())  # noqa: E731
                    ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/json/__init__.py", line 341, in loads
    s = s.decode(detect_encoding(s), 'surrogatepass')
        ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
UnicodeDecodeError: 'utf-8' codec can't decode byte 0x8b in position 1: invalid start byte

```

## Log

