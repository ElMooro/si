#!/usr/bin/env python3
"""brain_copies - are the ideas his notes repeat most really written that often, or do near copies of one note count again and again?
Counts only; an idea is named by its rank, because this log can be read by anyone."""
from collections import Counter
import pathlib
import re
import statistics as st
import sys

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
import absorb as A  # noqa: E402
import store as S  # noqa: E402

mat, _ = A.material()
now = {m[0]: m for m in mat}
notes = dict((S.get(A.STATE, S.PRIVATE) or {}).get("notes") or {})
for i in range(8):
    notes.update({k: v for k, v in ((S.get(A.PART % i, S.PRIVATE) or {}).get("notes") or {}).items() if k in now and now[k][4] == v[0]})
notes = {k: v for k, v in notes.items() if k in now}


def shingles(t):
    w = re.findall(r"[a-z]+", t.lower())
    return {" ".join(w[i:i + 4]) for i in range(len(w) - 3)}


by = {}
for k, v in notes.items():
    for x in v[2]:
        by.setdefault(x, []).append(k)
for rank, (x, ks) in enumerate(sorted(by.items(), key=lambda z: -len(z[1]))[:25], 1):
    sh = [shingles(now[k][3]) for k in ks]
    groups = []
    for s in sh:
        for g in groups:
            if len(s & g[0]) >= .5 * min(len(s), len(g[0]) or 1):
                g[1] += 1
                break
        else:
            groups.append([s, 1])
    lead = Counter(" ".join(re.findall(r"[a-z]+", now[k][3].lower())[:4]) for k in ks).most_common(1)[0][1]
    print("idea", rank, "notes", len(ks), "signs", x.count("&") + 1, "families", len(groups), "largest", max(g[1] for g in groups), "same first four words", lead, "days", len({now[k][1] for k in ks}), "words", round(st.median(len(now[k][3].split()) for k in ks)))
