# ops 7327 - five releases' own wording (read only)

**Status:** failure  
**Duration:** 19.5s  
**Finished:** 2026-12-07T15:51:57+00:00  

## Error

```
Traceback (most recent call last):
  File "/home/runner/work/si/si/aws/ops/ops_report.py", line 98, in report
    yield r
  File "/home/runner/work/si/si/aws/ops/STAGED/ops_7327_korea_release_lines_look.py", line 42, in main
    for number, title, href in engine.rows_of(engine.ask(engine.board_url(index))):
                                              ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
  File "/home/runner/work/si/si/aws/lambdas/justhodl-korea-trade/source/lambda_function.py", line 67, in ask
    raise Refused(type(exc).__name__) from None
lambda_function.Refused: RemoteDisconnected

```

## Log

