#!/usr/bin/env python3
"""own_check - do JustHodl's own long histories arrive for the ideas that need them? Prints first month, last month and how many."""
import pathlib
import sys

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
import book as K  # noqa: E402
import brain as B  # noqa: E402

m = B.monthly()
print("series", len(m), "missing", sorted(set(K.R2.VOCAB) - set(m)))
for k in K.MORE:
    v = m.get(k) or {}
    print("%-12s %4d %s %s %s" % (k, len(v), min(v, default=None), max(v, default=None), "" if k in ("breadth200", "ustfails") else round(v[max(v)], 2) if v else None))
