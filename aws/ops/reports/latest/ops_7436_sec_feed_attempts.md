# 7436 - SEC filing engines: what each feed request got back (read-only)

**Status:** success  
**Duration:** 11.8s  
**Finished:** 2026-12-11T15:43:33+00:00  

## Log
## justhodl-sec-10kq

- `15:43:21` data/10kq-filings.json last written 2026-11-16 05:08:14+00:00
- `15:43:31` handler returned {'statusCode': 503, 'body': '{"ok": false, "error": "Filing publication failed; retained evidence available for diagnosis."}'}
- `15:43:31` feed 10-K: status=http_response http=400 headers={"Content-Encoding": null, "Content-Length": null, "Content-Type": "text/html; charset=utf-8", "Date": "Fri, 11 Dec 2026 15:43:26 GMT", "ETag": null, "Last-Modified": null, "Retry-After": null}
- `15:43:31`   body (96 bytes) starts: Invalid count, Received: 200,Count must be one of: 10, 20, 30, 40, 50, 60, 70, 80, 90, 100, 500.
- `15:43:31`   parser error ParseError: syntax error: line 1, column 0
- `15:43:31` feed 10-Q: status=http_response http=400 headers={"Content-Encoding": null, "Content-Length": null, "Content-Type": "text/html; charset=utf-8", "Date": "Fri, 11 Dec 2026 15:43:30 GMT", "ETag": null, "Last-Modified": null, "Retry-After": null}
- `15:43:31`   body (96 bytes) starts: Invalid count, Received: 200,Count must be one of: 10, 20, 30, 40, 50, 60, 70, 80, 90, 100, 500.
- `15:43:31`   parser error ParseError: syntax error: line 1, column 0
- `15:43:31` feed 10-K/A: status=http_response http=400 headers={"Content-Encoding": null, "Content-Length": null, "Content-Type": "text/html; charset=utf-8", "Date": "Fri, 11 Dec 2026 15:43:30 GMT", "ETag": null, "Last-Modified": null, "Retry-After": null}
- `15:43:31`   body (96 bytes) starts: Invalid count, Received: 200,Count must be one of: 10, 20, 30, 40, 50, 60, 70, 80, 90, 100, 500.
- `15:43:31`   parser error ParseError: syntax error: line 1, column 0
- `15:43:31` feed 10-Q/A: status=http_response http=400 headers={"Content-Encoding": null, "Content-Length": null, "Content-Type": "text/html; charset=utf-8", "Date": "Fri, 11 Dec 2026 15:43:31 GMT", "ETag": null, "Last-Modified": null, "Retry-After": null}
- `15:43:31`   body (96 bytes) starts: Invalid count, Received: 200,Count must be one of: 10, 20, 30, 40, 50, 60, 70, 80, 90, 100, 500.
- `15:43:31`   parser error ParseError: syntax error: line 1, column 0
- `15:43:31` FINDING: ValueError: No successfully parsed current feed; preserve last publication
- `15:43:31` traceback:
Traceback (most recent call last):
  File "/home/runner/work/si/si/aws/ops/pending/ops_7436_sec_feed_attempts.py", line 56, in wrapped
    return original_run(*a, **kw)
           ^^^^^^^^^^^^^^^^^^^^^^
  File "/home/runner/work/si/si/aws/shared/sec_atom_store.py", line 172, in run
    output = model.build(inputs, read)
             ^^^^^^^^^^^^^^^^^^^^^^^^^
  File "/home/runner/work/si/si/aws/shared/sec_atom_model.py", line 203, in build
    raise ValueError('No successfully parsed current feed; preserve last publication')
ValueError: No successfully parsed current feed; preserve last publication

## justhodl-sec-8k

- `15:43:31` data/8k-filings.json last written 2026-10-16 22:33:47+00:00
- `15:43:33` handler returned {'statusCode': 503, 'body': '{"ok": false, "error": "Filing publication failed; retained evidence available for diagnosis."}'}
- `15:43:33` feed 8-K: status=http_response http=400 headers={"Content-Encoding": null, "Content-Length": null, "Content-Type": "text/html; charset=utf-8", "Date": "Fri, 11 Dec 2026 15:43:33 GMT", "ETag": null, "Last-Modified": null, "Retry-After": null}
- `15:43:33`   body (96 bytes) starts: Invalid count, Received: 200,Count must be one of: 10, 20, 30, 40, 50, 60, 70, 80, 90, 100, 500.
- `15:43:33`   parser error ParseError: syntax error: line 1, column 0
- `15:43:33` FINDING: ValueError: No successfully parsed current feed; preserve last publication
- `15:43:33` traceback:
Traceback (most recent call last):
  File "/home/runner/work/si/si/aws/ops/pending/ops_7436_sec_feed_attempts.py", line 56, in wrapped
    return original_run(*a, **kw)
           ^^^^^^^^^^^^^^^^^^^^^^
  File "/home/runner/work/si/si/aws/shared/sec_atom_store.py", line 172, in run
    output = model.build(inputs, read)
             ^^^^^^^^^^^^^^^^^^^^^^^^^
  File "/home/runner/work/si/si/aws/shared/sec_atom_model.py", line 203, in build
    raise ValueError('No successfully parsed current feed; preserve last publication')
ValueError: No successfully parsed current feed; preserve last publication

