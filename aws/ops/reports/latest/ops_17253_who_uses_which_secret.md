# ops 17253 - what each secret opens and who uses the second

**Status:** failure  
**Duration:** 1.4s  
**Finished:** 2026-12-25T22:55:42+00:00  

## Error

```
Traceback (most recent call last):
  File "/home/runner/work/si/si/aws/ops/ops_report.py", line 124, in report
    yield r
  File "/home/runner/work/si/si/aws/ops/STAGED/ops_17253_who_uses_which_secret.py", line 26, in main
    every = s.uses()
            ^^^^^^^^
  File "/home/runner/work/si/si/aws/ops/checks/service_secret.py", line 192, in uses
    names = kv_keys("door:second:")
            ^^^^^^^^^^^^^^^^^^^^^^^
  File "/home/runner/work/si/si/aws/ops/checks/service_secret.py", line 179, in kv_keys
    d = json.loads(cf("/keys?prefix=%s&limit=1000%s" % (urllib.parse.quote(prefix, safe=""), "&cursor=" + cursor if cursor else "")))
                   ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
  File "/home/runner/work/si/si/aws/ops/checks/service_secret.py", line 171, in cf
    q = urllib.request.Request(KV % os.environ["CLOUDFLARE_ACCOUNT_ID"] + path, method=method, data=body, headers={"Authorization": "Bearer " + os.environ["CLOUDFLARE_API_TOKEN"]})
                                    ~~~~~~~~~~^^^^^^^^^^^^^^^^^^^^^^^^^
  File "<frozen os>", line 715, in __getitem__
KeyError: 'CLOUDFLARE_ACCOUNT_ID'

```

## Log

