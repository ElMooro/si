# ops 7351 - internet outages wired to the owner's Cloudflare token (read only)

**Status:** success  
**Duration:** 3.0s  
**Finished:** 2026-12-10T21:44:40+00:00  

## Data

| status | token_exists |
|---|---|
| GREEN | False |

## Log
## A. what is deployed

- `21:44:38` ✅ the deployed code is the repository's 1.1.0, byte for byte (lambda_function.py, ew_common.py, ew_money.py, ew_industry.py, ew_hazards.py, managed_secret.py)
## B. the engine's role may read the parameter

- `21:44:39` ✅ lambda-execution-role and ssm:GetParameter on /justhodl/cloudflare-radar-token: allowed
## C. does the token exist yet

- `21:44:39` /justhodl/cloudflare-radar-token does not exist yet: the reading stays switched off
## D. a dry run of that one reading

- `21:44:40` answer: {"waiting": ["internet-outages"], "ok": false, "engine": "justhodl-early-warning", "version": "1.1.0", "dry_run": true, "at": "2026-12-10T21:44:40Z", "sections_ok": 0, "sections": 1, "flags": {"alert": 0, "warn": 2, "boom": 4}, "problems": [], "requests": 0, "written": 0, "seconds": 0.2}
- `21:44:40` ✅ the reading waits quietly for the token: no request, nothing written, no problem reported
## Verdict

- `21:44:40` ✅ internet outages switch on by themselves once the token is stored
