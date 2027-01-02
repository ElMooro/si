"""The weekly closes the Copp switch starts from, made whole from the private packed bank of every US stock and fund (explosive-bank/v1/,
rebuilt once a month): five years of weekly closes of every name that trades now, in today's share count. Private: copp-gate-bank/v1/weekly.json.gz.
Prints counts only."""
import gzip
import io
import json
import os
import sys

import numpy as np

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path[:0] = [os.path.join(HERE, "..", "..", "aws", "shared"), os.path.join(HERE, "..", "..", "aws", "lambdas", "justhodl-copp-gate", "source"), os.path.join(HERE, "..", "explosive")]
import cg_build as B  # noqa: E402
import copp_gate as G  # noqa: E402
from bank import ROOT, SHARDS, put, raw  # noqa: E402


def main():
    days = json.loads(raw(ROOT + "meta.json"))["days"]
    num = np.array([G.day_number(d) for d in days])
    mon = num - (num + 3) % 7
    last = np.flatnonzero(np.append(mon[1:] != mon[:-1], True))          # the last session of every week
    last = last[-B.KEEP_WEEKS:]
    weeks = list(range(int(mon[last[0]]), int(mon[last[-1]]) + 1, 7))
    place = {m: i for i, m in enumerate(weeks)}
    names = {}
    for kind, count in SHARDS.items():
        for k in range(count):
            z = np.load(io.BytesIO(raw(ROOT + "px-%s-%02d.npz" % (kind, k))))
            C, at = z["c"], np.concatenate([[0], np.cumsum(z["n"])])
            for j, t in enumerate(z["names"]):
                s, e, g = int(at[j]), int(at[j + 1]), int(z["i0"][j])
                if g + e - s < len(days) - 8:                            # not trading now
                    continue
                c = C[s:e]
                row = [None] * len(weeks)
                for q in last:
                    i = q - g
                    if i >= 0:
                        row[place[int(mon[q])]] = B.sig(float(c[min(i, len(c) - 1)]))
                first = next((i for i, v in enumerate(row) if v is not None), None)
                if first is not None:
                    names.setdefault(str(t), [first, row[first:]])
    body = gzip.compress(json.dumps({"day": days[-1], "weeks": weeks, "names": names}, separators=(",", ":")).encode(), 6)
    put("copp-gate-bank/v1/weekly.json.gz", body)
    print("names", len(names), "weeks", len(weeks), "to", days[-1], "MB", round(len(body) / 1e6, 1))


if __name__ == "__main__":
    main()
