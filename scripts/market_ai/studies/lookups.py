#!/usr/bin/env python3
"""study lookups - keep gathering how often each company is looked up on Wikipedia, largest companies first."""
import sys
from pathlib import Path

import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import attention as W  # noqa: E402
import stocks as K  # noqa: E402
import store as S  # noqa: E402

st = S.get(K.SH + "_state.json")
day, raw = K.day_file("daily", st["sep_last_day"])
big = sorted((t for t in raw if raw[t] and raw[t][0]), key=lambda t: -raw[t][0])[:int(sys.argv[1] if len(sys.argv) > 1 else 1500)]
k = W.load(big, K.shift(day[:7], -1), S.get(W.KEPT, S.PRIVATE), budget=float(sys.argv[2] if len(sys.argv) > 2 else 40))
S.put(W.KEPT, k, S.PRIVATE)
print("companies with a history", len([1 for v in k["v"].values() if len(v) > 24]), "of the largest 500", len([1 for t in big[:500] if len(k["v"].get(t) or {}) > 24]))
