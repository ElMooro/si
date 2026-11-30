# 1. The run (in memory)

**Status:** failure  
**Duration:** 45.6s  
**Finished:** 2026-11-30T04:33:00+00:00  

## Error

```
Traceback (most recent call last):
  File "/home/runner/work/si/si/aws/ops/ops_report.py", line 98, in report
    yield r
  File "/home/runner/work/si/si/aws/ops/STAGED/ops_7077_etf_universe_dry_run.py", line 63, in main
    out = L.run({"dry_run": True, "keep": True}, None)
          ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
  File "/home/runner/work/si/si/aws/lambdas/justhodl-etf-universe/source/lambda_function.py", line 368, in run
    res = build(event, log, generated)
          ^^^^^^^^^^^^^^^^^^^^^^^^^^^^
  File "/home/runner/work/si/si/aws/lambdas/justhodl-etf-universe/source/lambda_function.py", line 303, in build
    blobs["%s/f/%s.json" % (OUT, safe(t))] = pack(doc)
                                             ^^^^^^^^^
  File "/home/runner/work/si/si/aws/lambdas/justhodl-etf-universe/source/lambda_function.py", line 79, in pack
    body = json.dumps(doc, separators=(",", ":"), allow_nan=False).encode("utf-8")
           ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/json/__init__.py", line 238, in dumps
    **kw).encode(obj)
          ^^^^^^^^^^^
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/json/encoder.py", line 200, in encode
    chunks = self.iterencode(o, _one_shot=True)
             ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/json/encoder.py", line 258, in iterencode
    return _iterencode(o, 0)
           ^^^^^^^^^^^^^^^^^
ValueError: Out of range float values are not JSON compliant: nan

```

## Log

