# Code lists

**Status:** failure  
**Duration:** 0.9s  
**Finished:** 2026-12-30T20:37:51+00:00  

## Error

```
Traceback (most recent call last):
  File "/home/runner/work/si/si/aws/ops/ops_report.py", line 124, in report
    yield r
  File "/home/runner/work/si/si/aws/ops/STAGED/ops_19721_boom_signs_codes.py", line 23, in <module>
    y = (q[2] if len(q) > 1 else ln[len(k):]).split()[0]
        ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~^^^
IndexError: list index out of range

```

## Log
- `20:37:51` ip_sa first lines: "B50001: Total index" || "B50001"        1919       4.8115    4.5988    4.4659    4.5457    4.5722    4.8647    5.1571    5.2368    5.1305    5.0773    4.9976    5.0773 || "B50001"        1920       5.5558    5.5558    5.4495    5.1571    5.2900    5.3431    5.2102    5.2368    5.0507    4.8381    4.4393    4.1735 || "B50001"        1921       3.9343    3.8545    3.7482    3.7482    3.8545    3.8279    3.8013    3.9343    3.9608    4.2001    4.1469    4.1203 ... "TB56100"       2026     105.4543  107.0875  107.5959  106.6387  107.6698  106.9246  106.8170  107.5563  107.5364  106.7404  107.4110
