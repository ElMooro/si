- `03:24:11` in the folder: [('_fred_now.json.gz', 13732781, '2026-12-25 00:25'), ('_match_us.json.gz', 29403, '2026-12-25 00:27'), ('_match_us2.json.gz', 35173, '2026-12-25 00:35'), ('_match_us3.json.gz', 7605, '2026-12-25 00:40'), ('_match_us4.json.gz', 1790, '2026-12-25 00:44'), ('_match_us5.json.gz', 1379, '2026-12-25 00:58'), ('_match_world.json.gz', 28488, '2026-12-25 00:32'), ('_survey.json.gz', 148455, '2026-12-24 23:47')]
- `03:24:11` staying: []
**Status:** failure  
**Duration:** 0.3s  
**Finished:** 2026-12-25T03:24:11+00:00  

## Error

```
Traceback (most recent call last):
  File "/home/runner/work/si/si/aws/ops/ops_report.py", line 116, in report
    yield r
  File "/home/runner/work/si/si/aws/ops/STAGED/ops_18019_direct_working_files.py", line 24, in main
    assert len(mine) <= 40 and all(str(o["LastModified"]) >= "2026-12-25" or "_match_" in o["Key"] or "_fred_now" in o["Key"] for o in mine)
           ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
AssertionError

```

## Log

