# 7435 - SEC filing engines: why they stopped publishing (read-only)

**Status:** success  
**Duration:** 11.2s  
**Finished:** 2026-12-11T15:35:11+00:00  

## Log
## justhodl-sec-10kq

- `15:35:00` data/10kq-filings.json last written 2026-11-16 05:08:14+00:00
- `15:35:11` handler returned {'statusCode': 503, 'body': '{"ok": false, "error": "Filing publication failed; retained evidence available for diagnosis."}'}
- `15:35:11` FINDING: ValueError: No successfully parsed current feed; preserve last publication
- `15:35:11` traceback:
Traceback (most recent call last):
  File "/home/runner/work/si/si/aws/ops/pending/ops_7435_sec_filing_engines_diagnosis.py", line 55, in wrapped
    return original_run(*a, **kw)
           ^^^^^^^^^^^^^^^^^^^^^^
  File "/home/runner/work/si/si/aws/shared/sec_atom_store.py", line 172, in run
    output = model.build(inputs, read)
             ^^^^^^^^^^^^^^^^^^^^^^^^^
  File "/home/runner/work/si/si/aws/shared/sec_atom_model.py", line 203, in build
    raise ValueError('No successfully parsed current feed; preserve last publication')
ValueError: No successfully parsed current feed; preserve last publication

## justhodl-sec-8k

- `15:35:11` data/8k-filings.json last written 2026-10-16 22:33:47+00:00
- `15:35:11` handler returned {'statusCode': 503, 'body': '{"ok": false, "error": "Filing publication failed; retained evidence available for diagnosis."}'}
- `15:35:11` FINDING: ValueError: No successfully parsed current feed; preserve last publication
- `15:35:11` traceback:
Traceback (most recent call last):
  File "/home/runner/work/si/si/aws/ops/pending/ops_7435_sec_filing_engines_diagnosis.py", line 55, in wrapped
    return original_run(*a, **kw)
           ^^^^^^^^^^^^^^^^^^^^^^
  File "/home/runner/work/si/si/aws/shared/sec_atom_store.py", line 172, in run
    output = model.build(inputs, read)
             ^^^^^^^^^^^^^^^^^^^^^^^^^
  File "/home/runner/work/si/si/aws/shared/sec_atom_model.py", line 203, in build
    raise ValueError('No successfully parsed current feed; preserve last publication')
ValueError: No successfully parsed current feed; preserve last publication

