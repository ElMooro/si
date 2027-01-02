# 7149 - hour bars over a long window: oldest-first against newest-first (read-only), 2026-12-02T03:41+00:00

**Status:** success  
**Duration:** 9.0s  
**Finished:** 2026-12-02T03:42:03+00:00  

## Log
- `03:41:56` AAPL 1 hour, 730 days, asc: 1076 bars; first row 2024-12-02T09:00+00:00, last row 2025-03-12T16:00+00:00; oldest 2024-12-02T09:00+00:00, newest 2025-03-12T16:00+00:00; more pages: True
- `03:41:57` AAPL 1 hour, 730 days, desc: 966 bars; first row 2026-12-02T00:00+00:00, last row 2026-09-04T15:00+00:00; oldest 2026-09-04T15:00+00:00, newest 2026-12-02T00:00+00:00; more pages: True
- `03:41:57`    AAPL 1 hour, 730 days: oldest-first ends 629 days ago, newest-first ends 0.2 days ago; the same bars both ways: False; newest-first turned round is in time order: True
- `03:41:58` AAPL 4 hours, 730 days, asc: 273 bars; first row 2024-12-02T09:00+00:00, last row 2025-03-12T13:00+00:00; oldest 2024-12-02T09:00+00:00, newest 2025-03-12T13:00+00:00; more pages: True
- `03:41:59` AAPL 4 hours, 730 days, desc: 281 bars; first row 2026-12-01T21:00+00:00, last row 2026-09-04T17:00+00:00; oldest 2026-09-04T17:00+00:00, newest 2026-12-01T21:00+00:00; more pages: True
- `03:41:59`    AAPL 4 hours, 730 days: oldest-first ends 630 days ago, newest-first ends 0.3 days ago; the same bars both ways: False; newest-first turned round is in time order: True
- `03:42:00` AAPL 30 minutes, 365 days, asc: 2271 bars; first row 2025-12-02T09:00+00:00, last row 2026-03-17T14:00+00:00; oldest 2025-12-02T09:00+00:00, newest 2026-03-17T14:00+00:00; more pages: True
- `03:42:01` AAPL 30 minutes, 365 days, desc: 1932 bars; first row 2026-12-02T00:30+00:00, last row 2026-09-04T15:00+00:00; oldest 2026-09-04T15:00+00:00, newest 2026-12-02T00:30+00:00; more pages: True
- `03:42:01`    AAPL 30 minutes, 365 days: oldest-first ends 260 days ago, newest-first ends 0.1 days ago; the same bars both ways: False; newest-first turned round is in time order: True
- `03:42:02` AAPL 5 minutes, 30 days, asc: 3992 bars; first row 2026-11-02T09:00+00:00, last row 2026-12-02T00:55+00:00; oldest 2026-11-02T09:00+00:00, newest 2026-12-02T00:55+00:00; more pages: False
- `03:42:03` AAPL 5 minutes, 30 days, desc: 3992 bars; first row 2026-12-02T00:55+00:00, last row 2026-11-02T09:00+00:00; oldest 2026-11-02T09:00+00:00, newest 2026-12-02T00:55+00:00; more pages: False
- `03:42:03`    AAPL 5 minutes, 30 days: oldest-first ends 0 days ago, newest-first ends 0.1 days ago; the same bars both ways: True; newest-first turned round is in time order: True
- `03:42:03` ✅ the defect is there: the 1h window asked oldest-first ends 629 days ago
- `03:42:03` ✅ asked newest-first the same window ends 0.2 days ago (966 bars)
- `03:42:03` ✅ a window that fits is the same bars either way (3992 and 3992)
