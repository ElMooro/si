#!/usr/bin/env python3
"""look - which inputs are missing or late today. Prints names and dates only; writes nothing."""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import series as Q  # noqa: E402
import sources  # noqa: E402
import store as S  # noqa: E402

ser, px, notes = sources.load(lambda *a: None)
print(len(ser), "series; missing:", notes)
today = Q.dn(max(p[-1][0] for p in px.values()))
late = sorted(((today - int(s.t[-1]), k) for k, s in ser.items() if today - s.t[-1] > 20), reverse=True)
print("late:", len(late), late[:60])
print("prices:", {a: p[-1][0] for a, p in px.items()})
try:
    x = sources.warehouse("BAMLH0A0HYM2")
    print("ice", len(x), x[:1], x[-1:])
except Exception as ex:  # noqa: BLE001
    print("ice", repr(ex)[:300])
