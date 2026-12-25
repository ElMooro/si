# ops 17259 - who asked for the owner's sign-in

**Status:** failure  
**Duration:** 0.0s  
**Finished:** 2026-12-25T22:54:45+00:00  

## Error

```
Traceback (most recent call last):
  File "/home/runner/work/si/si/aws/ops/ops_report.py", line 124, in report
    yield r
  File "/home/runner/work/si/si/aws/ops/STAGED/ops_17259_who_asked_for_a_sign_in.py", line 28, in main
    req = urllib.request.Request("https://api.cloudflare.com/client/v4/accounts/%s/workers/observability/telemetry/query" % os.environ["CLOUDFLARE_ACCOUNT_ID"], data=json.dumps(q).encode(), method="POST",
                                                                                                                            ~~~~~~~~~~^^^^^^^^^^^^^^^^^^^^^^^^^
  File "<frozen os>", line 715, in __getitem__
KeyError: 'CLOUDFLARE_ACCOUNT_ID'

```

## Log

