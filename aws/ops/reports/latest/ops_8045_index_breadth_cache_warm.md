- `23:43:27` series INDEX:DIFD failed TooManyRequestsException
- `23:43:27` series INDEX:DIFI failed TooManyRequestsException
**Status:** failure  
**Duration:** 78.8s  
**Finished:** 2026-12-15T23:44:45+00:00  

## Error

```
Traceback (most recent call last):
  File "/home/runner/work/si/si/aws/ops/ops_report.py", line 98, in report
    yield r
  File "/home/runner/work/si/si/aws/ops/STAGED/ops_8045_index_breadth_cache_warm.py", line 56, in main
    st, b = call(lam, {"mode": "quote", "ids": ",".join(part), "queryStringParameters": {"ids": ",".join(part)}})
            ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
  File "/home/runner/work/si/si/aws/ops/STAGED/ops_8045_index_breadth_cache_warm.py", line 22, in call
    out = lam.invoke(FunctionName="justhodl-symdir", Payload=json.dumps(ev).encode())
          ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/site-packages/botocore/client.py", line 658, in _api_call
    return self._make_api_call(operation_name, kwargs)
           ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/site-packages/botocore/context.py", line 123, in wrapper
    return func(*args, **kwargs)
           ^^^^^^^^^^^^^^^^^^^^^
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/site-packages/botocore/client.py", line 1146, in _make_api_call
    raise error_class(parsed_response, operation_name)
botocore.errorfactory.TooManyRequestsException: An error occurred (TooManyRequestsException) when calling the Invoke operation (reached max retries: 0): Rate Exceeded.

```

## Data

| ids | series_without_data |
|---|---|
| 141 |  |
|  | 141 |

## Log
- `23:43:28` series INDEX:DIOF failed TooManyRequestsException
- `23:43:28` series INDEX:DIOH failed TooManyRequestsException
- `23:43:29` series INDEX:DITH failed TooManyRequestsException
- `23:43:29` series INDEX:DITW failed TooManyRequestsException
- `23:43:30` series INDEX:ESFD failed TooManyRequestsException
- `23:43:31` series INDEX:ESFI failed TooManyRequestsException
- `23:43:31` series INDEX:ESOF failed TooManyRequestsException
- `23:43:32` series INDEX:ESOH failed TooManyRequestsException
- `23:43:32` series INDEX:ESTH failed TooManyRequestsException
- `23:43:33` series INDEX:ESTW failed TooManyRequestsException
- `23:43:33` series INDEX:NDFD failed TooManyRequestsException
- `23:43:34` series INDEX:NDFI failed TooManyRequestsException
- `23:43:34` series INDEX:NDOF failed TooManyRequestsException
- `23:43:35` series INDEX:NDOH failed TooManyRequestsException
- `23:43:36` series INDEX:NDTH failed TooManyRequestsException
- `23:43:36` series INDEX:NDTW failed TooManyRequestsException
- `23:43:37` series INDEX:R1FD failed TooManyRequestsException
- `23:43:37` series INDEX:R1FI failed TooManyRequestsException
- `23:43:38` series INDEX:R1OF failed TooManyRequestsException
- `23:43:38` series INDEX:R1OH failed TooManyRequestsException
- `23:43:39` series INDEX:R1TH failed TooManyRequestsException
- `23:43:39` series INDEX:R1TW failed TooManyRequestsException
- `23:43:40` series INDEX:R2FD failed TooManyRequestsException
- `23:43:41` series INDEX:R2FI failed TooManyRequestsException
- `23:43:41` series INDEX:R2OF failed TooManyRequestsException
- `23:43:42` series INDEX:R2OH failed TooManyRequestsException
- `23:43:42` series INDEX:R2TH failed TooManyRequestsException
- `23:43:43` series INDEX:R2TW failed TooManyRequestsException
- `23:43:43` series INDEX:R3FD failed TooManyRequestsException
- `23:43:44` series INDEX:R3FI failed TooManyRequestsException
- `23:43:44` series INDEX:R3OF failed TooManyRequestsException
- `23:43:45` series INDEX:R3OH failed TooManyRequestsException
- `23:43:46` series INDEX:R3TH failed TooManyRequestsException
- `23:43:46` series INDEX:R3TW failed TooManyRequestsException
- `23:43:47` series INDEX:S1FD failed TooManyRequestsException
- `23:43:47` series INDEX:S1FI failed TooManyRequestsException
- `23:43:48` series INDEX:S1OF failed TooManyRequestsException
- `23:43:48` series INDEX:S1OH failed TooManyRequestsException
- `23:43:49` series INDEX:S1TH failed TooManyRequestsException
- `23:43:49` series INDEX:S1TW failed TooManyRequestsException
- `23:43:50` series INDEX:S4FD failed TooManyRequestsException
- `23:43:51` series INDEX:S4FI failed TooManyRequestsException
- `23:43:51` series INDEX:S4OF failed TooManyRequestsException
- `23:43:52` series INDEX:S4OH failed TooManyRequestsException
- `23:43:52` series INDEX:S4TH failed TooManyRequestsException
- `23:43:53` series INDEX:S4TW failed TooManyRequestsException
- `23:43:53` series INDEX:S5FD failed TooManyRequestsException
- `23:43:54` series INDEX:S5FI failed TooManyRequestsException
- `23:43:54` series INDEX:S5OF failed TooManyRequestsException
- `23:43:55` series INDEX:S5OH failed TooManyRequestsException
- `23:43:56` series INDEX:S5TH failed TooManyRequestsException
- `23:43:56` series INDEX:S5TW failed TooManyRequestsException
- `23:43:57` series INDEX:S6FD failed TooManyRequestsException
- `23:43:57` series INDEX:S6FI failed TooManyRequestsException
- `23:43:58` series INDEX:S6OF failed TooManyRequestsException
- `23:43:58` series INDEX:S6OH failed TooManyRequestsException
- `23:43:59` series INDEX:S6TH failed TooManyRequestsException
- `23:43:59` series INDEX:S6TW failed TooManyRequestsException
- `23:44:00` series INDEX:SBFD failed TooManyRequestsException
- `23:44:01` series INDEX:SBFI failed TooManyRequestsException
- `23:44:01` series INDEX:SBOF failed TooManyRequestsException
- `23:44:02` series INDEX:SBOH failed TooManyRequestsException
- `23:44:02` series INDEX:SBTH failed TooManyRequestsException
- `23:44:03` series INDEX:SBTW failed TooManyRequestsException
- `23:44:03` series INDEX:SEFD failed TooManyRequestsException
- `23:44:04` series INDEX:SEFI failed TooManyRequestsException
- `23:44:04` series INDEX:SEOF failed TooManyRequestsException
- `23:44:05` series INDEX:SEOH failed TooManyRequestsException
- `23:44:06` series INDEX:SETH failed TooManyRequestsException
- `23:44:06` series INDEX:SETW failed TooManyRequestsException
- `23:44:07` series INDEX:SFFD failed TooManyRequestsException
- `23:44:07` series INDEX:SFFI failed TooManyRequestsException
- `23:44:08` series INDEX:SFOF failed TooManyRequestsException
- `23:44:08` series INDEX:SFOH failed TooManyRequestsException
- `23:44:09` series INDEX:SFTH failed TooManyRequestsException
- `23:44:09` series INDEX:SFTW failed TooManyRequestsException
- `23:44:10` series INDEX:SIFD failed TooManyRequestsException
- `23:44:11` series INDEX:SIFI failed TooManyRequestsException
- `23:44:11` series INDEX:SIOF failed TooManyRequestsException
- `23:44:12` series INDEX:SIOH failed TooManyRequestsException
- `23:44:12` series INDEX:SITH failed TooManyRequestsException
- `23:44:13` series INDEX:SITW failed TooManyRequestsException
- `23:44:13` series INDEX:SKFD failed TooManyRequestsException
- `23:44:14` series INDEX:SKFI failed TooManyRequestsException
- `23:44:14` series INDEX:SKOF failed TooManyRequestsException
- `23:44:15` series INDEX:SKOH failed TooManyRequestsException
- `23:44:16` series INDEX:SKTH failed TooManyRequestsException
- `23:44:16` series INDEX:SKTW failed TooManyRequestsException
- `23:44:17` series INDEX:SLFD failed TooManyRequestsException
- `23:44:17` series INDEX:SLFI failed TooManyRequestsException
- `23:44:18` series INDEX:SLOF failed TooManyRequestsException
- `23:44:18` series INDEX:SLOH failed TooManyRequestsException
- `23:44:19` series INDEX:SLTH failed TooManyRequestsException
- `23:44:19` series INDEX:SLTW failed TooManyRequestsException
- `23:44:20` series INDEX:SPFD failed TooManyRequestsException
- `23:44:21` series INDEX:SPFI failed TooManyRequestsException
- `23:44:21` series INDEX:SPOF failed TooManyRequestsException
- `23:44:22` series INDEX:SPOH failed TooManyRequestsException
- `23:44:22` series INDEX:SPTH failed TooManyRequestsException
- `23:44:23` series INDEX:SPTW failed TooManyRequestsException
- `23:44:23` series INDEX:SSFD failed TooManyRequestsException
- `23:44:24` series INDEX:SSFI failed TooManyRequestsException
- `23:44:24` series INDEX:SSOF failed TooManyRequestsException
- `23:44:25` series INDEX:SSOH failed TooManyRequestsException
- `23:44:26` series INDEX:SSTH failed TooManyRequestsException
- `23:44:26` series INDEX:SSTW failed TooManyRequestsException
- `23:44:27` series INDEX:SUFD failed TooManyRequestsException
- `23:44:27` series INDEX:SUFI failed TooManyRequestsException
- `23:44:28` series INDEX:SUOF failed TooManyRequestsException
- `23:44:28` series INDEX:SUOH failed TooManyRequestsException
- `23:44:29` series INDEX:SUTH failed TooManyRequestsException
- `23:44:29` series INDEX:SUTW failed TooManyRequestsException
- `23:44:30` series INDEX:SVFD failed TooManyRequestsException
- `23:44:31` series INDEX:SVFI failed TooManyRequestsException
- `23:44:31` series INDEX:SVOF failed TooManyRequestsException
- `23:44:32` series INDEX:SVOH failed TooManyRequestsException
- `23:44:32` series INDEX:SVTH failed TooManyRequestsException
- `23:44:33` series INDEX:SVTW failed TooManyRequestsException
- `23:44:33` series INDEX:SWFD failed TooManyRequestsException
- `23:44:34` series INDEX:SWFI failed TooManyRequestsException
- `23:44:34` series INDEX:SWOF failed TooManyRequestsException
- `23:44:35` series INDEX:SWOH failed TooManyRequestsException
- `23:44:36` series INDEX:SWTH failed TooManyRequestsException
- `23:44:36` series INDEX:SWTW failed TooManyRequestsException
- `23:44:37` series INDEX:SYFD failed TooManyRequestsException
- `23:44:37` series INDEX:SYFI failed TooManyRequestsException
- `23:44:38` series INDEX:SYOF failed TooManyRequestsException
- `23:44:38` series INDEX:SYOH failed TooManyRequestsException
- `23:44:39` series INDEX:SYTH failed TooManyRequestsException
- `23:44:39` series INDEX:SYTW failed TooManyRequestsException
- `23:44:40` series INDEX:SZFD failed TooManyRequestsException
- `23:44:41` series INDEX:SZFI failed TooManyRequestsException
- `23:44:41` series INDEX:SZOF failed TooManyRequestsException
- `23:44:42` series INDEX:SZOH failed TooManyRequestsException
- `23:44:42` series INDEX:SZTH failed TooManyRequestsException
- `23:44:43` series INDEX:SZTW failed TooManyRequestsException
- `23:44:43` series INDEX:MNTH failed TooManyRequestsException
- `23:44:44` series INDEX:MOTH failed TooManyRequestsException
- `23:44:44` series INDEX:MPTH failed TooManyRequestsException
