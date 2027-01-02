"""Double bottoms (Khalid, Jan 2 2027: "Also for double bottom in khalid engine thst would give you higher conviction in that setup").

The rule is the one Fallen giants uses (justhodl-fallen-giants fg_core.double_bottoms), on closes: after a fall of 20%, two lows within 5% of each
other, 6 to 52 bars apart, a rise of 12% between them; forming until a close over the high between the lows finishes it, and gone with a close
under both lows.  A bar is a week, and for the long bases also a month.  A finished one counts for 26 bars.  It raises the conviction of a name and
never opens a buy the Copp switch keeps shut."""
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", "aws", "lambdas", "justhodl-fallen-giants", "source"))
import numpy as np  # noqa: E402

import fg_core as F  # noqa: E402

FORMING, DONE = 1.0, 2.0


def at(found, i):
    """what stood at bar i, from what was known at bar i: (1 forming | 2 done, the double bottom) or (0, None)"""
    for r in reversed(found):
        if r["form"] > i or (r["fail"] is not None and r["fail"] <= i):
            continue
        done = r["done"] if r["done"] is not None and r["done"] <= i else None
        if done is not None and i - done <= F.DB_KEEP:
            return DONE, r
        if done is None and i - r["b"] <= F.DB_WAIT:
            return FORMING, r
    return 0.0, None


def months(num, closes, m):
    """one name's days (day numbers since 1970, closes, month of each) -> its weekly and its monthly reading at the end of every month"""
    e = np.r_[np.nonzero(np.diff(m))[0], len(m) - 1]
    week = (num + 719162) // 7
    w = np.r_[np.nonzero(np.diff(week))[0], len(num) - 1]
    c = closes[w].tolist()
    found = F.double_bottoms(c)
    k = np.searchsorted(w, e, side="right") - 1                  # the newest week that was over by the month's last session
    k = np.where(w[np.clip(k, 0, None)] == e, np.where((num[e] + 3) % 7 >= 4, k, k - 1), k)      # the running week only once its Friday is in
    dw = np.array([at(found, int(i))[0] if i >= 12 else np.nan for i in k])
    c = closes[e].tolist()
    found = F.double_bottoms(c)
    return dw, np.array([at(found, i)[0] if i >= 12 else np.nan for i in range(len(c))])


def now(rows):
    """[(ISO day, close)] oldest first -> what stands today: {s: forming | done, a, b: [day, close] of the two lows, top: the close to beat, day: when done}"""
    c = [v for _, v in rows]
    if len(c) < 13:
        return None
    s, r = at(F.double_bottoms(c), len(c) - 1)
    if not s:
        return None
    return {"s": "done" if s == DONE else "forming", "a": [rows[r["a"]][0], c[r["a"]]], "b": [rows[r["b"]][0], c[r["b"]]], "top": c[r["top"]], "day": rows[r["done"]][0] if s == DONE else None}
