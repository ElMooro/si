# Grading loop fix: backups before any change

**Status:** success  
**Duration:** 5.4s  
**Finished:** 2026-12-11T02:15:14+00:00  

## Log
## DynamoDB on-demand backups

- `02:15:09` ✅ justhodl-signals backup 01796955309668-36b2f6db status=CREATING bytes=170860011
- `02:15:09` ⚠ justhodl-signals PITR read failed: Report.kv() takes 1 positional argument but 3 were given
- `02:15:09` ✅ justhodl-outcomes backup 01796955309814-aa02fbaf status=CREATING bytes=105139672
- `02:15:09` ⚠ justhodl-outcomes PITR read failed: Report.kv() takes 1 positional argument but 3 were given
## S3 outputs

- `02:15:10` ✅ calibration/weights.json -> data/backups/grading-loop-20261211/s3/calibration/weights.json (41564 bytes)
- `02:15:10` ✅ calibration/latest.json -> data/backups/grading-loop-20261211/s3/calibration/latest.json (756936 bytes)
- `02:15:10` ✅ data/signal-scorecard.json -> data/backups/grading-loop-20261211/s3/data/signal-scorecard.json (837755 bytes)
- `02:15:11` ✅ data/engine-alpha.json -> data/backups/grading-loop-20261211/s3/data/engine-alpha.json (203 bytes)
## SSM /justhodl/calibration/

- `02:15:11` ✅ 23 parameters -> data/backups/grading-loop-20261211/ssm/calibration-params.json (/justhodl/calibration/accuracy, /justhodl/calibration/alpha, /justhodl/calibration/miss_recurring_tickers, /justhodl/calibration/miss_threshold_proposals, /justhodl/calibration/report, /justhodl/calibration/scorecard, /justhodl/calibration/strategy-weights, /justhodl/calibration/weights, /justhodl/calibration/weights/day_3, /justhodl/calibration/weights/day_30, /justhodl/calibration/weights/day_1, /justhodl/calibration/weights/day_14, /justhodl/calibration/weights/day_20, /justhodl/calibration/weights/day_28, /justhodl/calibration/weights/day_42, /justhodl/calibration/weights/day_5, /justhodl/calibration/weights/day_56, /justhodl/calibration/weights/day_60, /justhodl/calibration/weights/day_63, /justhodl/calibration/weights/day_7, /justhodl/calibration/weights/day_10, /justhodl/calibration/weights/day_21, /justhodl/calibration/weights/day_90)
## Live Lambda code and configuration

- `02:15:12` ✅ justhodl-outcome-checker code 1322706 bytes sha=iuzatEZBGsycN7+zwcFpWMK5pztk7F1r0tLHmA64CfA= mem=1024 timeout=900 arch=['arm64'] modified=2026-12-07T22:00:08.000+0000
- `02:15:13` ✅ justhodl-signal-scorecard code 1328150 bytes sha=ZgZSvvKt5K/SBk1RdoCK8ZM23kjVzviiGVz231WKOco= mem=1536 timeout=600 arch=['x86_64'] modified=2026-12-07T22:16:52.000+0000
- `02:15:14` ✅ justhodl-calibrator code 1237366 bytes sha=OD204NXIimTWnWUioUZ6s0NAWsnpwI2Ex6EPah4vH2g= mem=2048 timeout=900 arch=['arm64'] modified=2026-11-03T05:46:49.000+0000
## Schedules that start these functions

- `02:15:14` ⚠ justhodl-outcome-checker rule listing failed: Report.kv() takes 1 positional argument but 3 were given
- `02:15:14` ⚠ justhodl-signal-scorecard rule listing failed: Report.kv() takes 1 positional argument but 3 were given
- `02:15:14` ⚠ justhodl-calibrator rule listing failed: Report.kv() takes 1 positional argument but 3 were given
