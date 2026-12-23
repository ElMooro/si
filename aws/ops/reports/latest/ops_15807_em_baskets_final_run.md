- `06:27:04` ✅ justhodl-em-baskets 1.2.1 is deployed
- `06:27:26` ✅ the run finished: {"ok": true, "as_of": "2026-12-22", "bonds_as_of": "2026-12-21", "read": ["Emerging market currencies are down 5.0% against the dollar on a year and frontier ones down 3.6%. 17 of 20 emerging currencies fell.", "Dollar bonds with interest: emerging -1.7%, frontier +2.1% on a year.", "The middle emerging government pays 1.29 points over US Treasuries and the middle frontier one 3.23, with 1 frontier country in distress."], "head": {"EMFX": [26.4725, {"1D": -0.2047, "1W": -0.109, "1M": -0.5546, "3M": -4.72, "6M": -4.471, "YTD": -5.299, "1Y": -4.971}], "EMUSD": [1238.84, {"1D": -0.03344, "1W": 0.05753, "1M": 0.747, "3M": -2.497, "6M": -4.242, "YTD": -1.673, "1Y": -1.663}], "FMFX": [19.9354, {"1D": 0.08409, "1W": -0.1459, "1M": -1.543, "3M": -3.232, "6M": -2.198, "YTD": -3.811, "1Y": -3.617}], "FMUSD": [290.667, {"1D": 0.1758, "1W": 0.4014, "1M": 0.8856, "3M": -3.534, "6M": -3.869, "YTD": 1.
**Status:** failure  
**Duration:** 21.9s  
**Finished:** 2026-12-23T06:27:26+00:00  

## Error

```
Traceback (most recent call last):
  File "/home/runner/work/si/si/aws/ops/ops_report.py", line 110, in report
    yield r
  File "/home/runner/work/si/si/aws/ops/STAGED/ops_15807_em_baskets_final_run.py", line 46, in main
    d = doc("data/em-baskets.json")
        ^^^^^^^^^^^^^^^^^^^^^^^^^^^
  File "/home/runner/work/si/si/aws/ops/STAGED/ops_15807_em_baskets_final_run.py", line 36, in doc
    return json.loads(s3.get_object(Bucket=B, Key=REDACTED"Body"].read())
           ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
  File "/opt/hostedtoolcache/Python/3.12.16/x64/lib/python3.12/json/__init__.py", line 341, in loads
    s = s.decode(detect_encoding(s), 'surrogatepass')
        ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
UnicodeDecodeError: 'utf-8' codec can't decode byte 0x8b in position 1: invalid start byte

```

## Log

