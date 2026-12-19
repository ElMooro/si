# Combined score inputs: FMP earnings surprise history, notice topic

**Status:** failure  
**Duration:** 14.7s  
**Finished:** 2026-12-19T14:11:41+00:00  

## Error

```
Traceback (most recent call last):
  File "/home/runner/work/si/si/aws/ops/ops_report.py", line 110, in report
    yield r
  File "/home/runner/work/si/si/aws/ops/pending/ops_11800_combined_inputs.py", line 113, in main
    for sym, rows, how in ex.map(one, syms):
                          ^^^^^^^^^^^^^^^^^
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/concurrent/futures/_base.py", line 619, in result_iterator
    yield _result_or_cancel(fs.pop())
          ^^^^^^^^^^^^^^^^^^^^^^^^^^^
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/concurrent/futures/_base.py", line 317, in _result_or_cancel
    return fut.result(timeout)
           ^^^^^^^^^^^^^^^^^^^
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/concurrent/futures/_base.py", line 456, in result
    return self.__get_result()
           ^^^^^^^^^^^^^^^^^^^
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/concurrent/futures/_base.py", line 401, in __get_result
    raise self._exception
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/concurrent/futures/thread.py", line 59, in run
    result = self.fn(*self.args, **self.kwargs)
             ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
  File "/home/runner/work/si/si/aws/ops/pending/ops_11800_combined_inputs.py", line 110, in one
    return earnings(s, key)
           ^^^^^^^^^^^^^^^^
  File "/home/runner/work/si/si/aws/ops/pending/ops_11800_combined_inputs.py", line 69, in earnings
    rows.sort()
TypeError: '<' not supported between instances of 'NoneType' and 'float'

```

## Data

| kinds | symbols | topic_subscriptions |
|---|---|---|
| {"email/confirmed": 1, "lambda/confirmed": 1} |  | 2 |
|  | 1629 |  |

## Log

