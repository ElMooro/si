"""Lab only: the stored line and the second source's line of a list of names, sealed for this session."""
import base64
import json
import zlib
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import numpy as np

import run as R


def main():
    names = Path(__file__).with_name("names.txt").read_text().split()
    days, pack, acts = R.packed()
    ix = {d: i for i, d in enumerate(days)}

    def one(a):
        st, s = a.split(":")
        return a, R.js(R.STORES[st] + s + ".json.gz")
    head, blob = {}, []
    spy = R.line(days, pack["SPY"])
    with ThreadPoolExecutor(30) as ex:
        for a, doc in ex.map(one, names):
            t = a.split(":")[1].replace("-", ".")
            if t not in pack:
                continue
            ln, rows = R.line(days, pack[t]), R.lines(doc)[0]
            o = np.full(len(days), np.nan, "f4")
            for d, v in rows:
                if d in ix:
                    o[ix[d]] = v
            w = np.array([ln.get(d, np.nan) for d in days], "f4")
            head[a] = {"old": sum(d < days[0] for d, _ in rows), "ev": {d: sorted(e) for d, e in acts.get(t, {}).items()}}
            blob += [o, w]
    m = np.array([spy.get(d, np.nan) for d in days], "f4")
    raw = json.dumps({"days": days, "head": head}).encode()
    body = len(raw).to_bytes(4, "big") + raw + np.concatenate([m] + blob).tobytes()
    print("names", len(head), "bytes", len(body), flush=True)
    print(R.seal(base64.b64encode(zlib.compress(body, 9)).decode(), R.CERT))


if __name__ == "__main__":
    main()
