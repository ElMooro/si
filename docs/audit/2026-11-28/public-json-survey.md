# What a stranger could read in the bucket, and what was closed (2026-11-28)

Khalid, 2026-11-28 10:20 CT: "I trust your call for 3. Do whats best for all 3" - the third: survey the other
`.json` files that might have been meant to stay private.

## Why it was asked

ops 7011 read the bucket policy: its public-read statement lists `*.json` and `*.html` beside 28 whole folders, and
`*` runs across slashes. Every key ending `.json` or `.html` is readable by anyone who asks for it by name, wherever
it is kept, unless another statement refuses outsiders (the audit of 2026-09-09 added four such statements,
144 patterns). The data proxy hands through whatever the bucket serves. Listing the bucket is not public.

## What was read (all read-only)

- ops 7013: every top-level folder but `data/` (published by design): 83 folders, 80,383 keys counted, 35,708
  readable from outside in 161 folders (2.1 GB); 13,852 more match a public pattern and are refused by the audit's
  statements. 160 keys were asked for from outside without credentials: the policy answers as read.
- ops 7014: the bucket's root and 24 operational folders (errors, cached model answers, ops reports, backups,
  configuration, health, portfolio, signals...): 5,023 files, each read whole, for the shape of a secret (keys,
  tokens, private keys, bearer tokens, key-carrying addresses) and of personal data. Only a field's name, a host,
  or an e-mail domain is ever printed - never a value.

## What was found

| Finding | Where | What was done |
|---|---|---|
| A FRED API key in a copy of one function's settings (2026-08-01), with an OpenSearch address and a dump of that domain beside it | `backups/` (3 files) | Closed to outsiders (ops 7016). The key is the one the fleet uses today (494 functions): **Khalid rotates it**. |
| The company map (22 minutes, earlier the same day) | `damodaran/derived/` | Already moved to a name the bucket does not serve; the folder is now closed by rule as well. |
| IAM role names in two April audit files | `_audit/` | Left: the same names are in this public repository. |
| A gmail address in the old homepage copy | bucket root `index.html` (2026-05-06) | Left: the site publishes a contact address on contact.html, privacy.html and terms.html. |
| Nothing secret-shaped | 2,500 cached model answers, 2,250 error records, ops reports, configuration, health, signals, portfolio, every root file | Left as they are. |

## The change (ops 7016, dry run first)

One statement added to the bucket policy, in the shape of the audit's own:
`Deny s3:GetObject, s3:GetObjectVersion on backups/* and damodaran/* unless aws:PrincipalAccount is this account`.
Before: no page, site script, worker or published contract reads either folder; the policy as it was is kept at
`backups/bucket-policy/<time>-before-JustHodlEnginesOnly20261128.policy`. After: all six probes refused (403) at the
bucket and at the data proxy (two were served from the proxy's edge cache for a few minutes more); read from inside
as before; the engines' reader still loads the company map; seven published documents served exactly as before.
Nothing was deleted or moved.

The policy is now 18,847 of the 20,480 bytes a bucket policy may be: 1,633 bytes are left.

## For Khalid

1. **Rotate the FRED key.** Make a new key in the FRED account, put it in the parameter `/justhodl/fred/api-key` in
   the AWS console (never in chat), and say "rotated": the staged fan-out (`aws/ops/staged/ops_5226_rotate_provider_keys.py`,
   from the September audit) checks the new key against FRED, updates every function that carries the old one, and
   the worker's secret is re-attached. Then the old key is revoked in the FRED account.
2. **The policy has little room left.** A future private folder costs about 70 bytes; the cleaner remedy is to
   replace `*.json` / `*.html` with the folders that are meant to be published - a larger change, not made here.
