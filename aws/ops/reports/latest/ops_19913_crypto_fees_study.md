
**Status:** failure  
**Duration:** 0.9s  
**Finished:** 2026-12-31T22:49:57+00:00  

## Error

```
Traceback (most recent call last):
  File "/home/runner/work/si/si/aws/ops/ops_report.py", line 124, in report
    yield r
  File "/home/runner/work/si/si/aws/ops/STAGED/ops_19913_crypto_fees_study.py", line 51, in main
    doc = json.loads(s3.get_object(Bucket=B_, Key="data/crypto-fees.json")["Body"].read())
          ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/json/__init__.py", line 341, in loads
    s = s.decode(detect_encoding(s), 'surrogatepass')
        ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
UnicodeDecodeError: 'utf-8' codec can't decode byte 0x8b in position 1: invalid start byte

```

## Log

