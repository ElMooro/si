"""Lab only: a third source, independent of both (Alpha Vantage monthly adjusted), on the names with the largest repairs."""
import base64
import json
import math
import sys
import time
import urllib.request
import zlib

import run as R
from managed_secret import managed_secret

SAY = "https://www.alphavantage.co/query?function=TIME_SERIES_MONTHLY_ADJUSTED&symbol=%s&apikey=%s"


def months(rows):
    m = {}
    for r in rows:
        m[r[0][:7]] = r[1]
    return m


def grow(m, a, b):
    n = (int(b[:4]) - int(a[:4])) + (int(b[5:7]) - int(a[5:7])) / 12
    return 100 * ((m[b] / m[a]) ** (1 / n) - 1)


def main(stamp, names):
    if stamp == "last":
        stamp = json.loads(R.s3().get_object(Bucket=R.PRIVATE, Key="price-truth/last.json")["Body"].read())["at"]
        print("copies of", stamp)
    key = managed_secret(("AV_KEY", "ALPHAVANTAGE_KEY", "ALPHA_VANTAGE_API_KEY", "ALPHAVANTAGE_API_KEY"), ("/justhodl/alphavantage/api-key",))
    days, pack, _ = R.packed()
    out, good = {}, 0
    for i, n in enumerate(names):
        if i:
            time.sleep(13)
        try:
            d = json.loads(urllib.request.urlopen(SAY % (n, key), timeout=40).read())
            av = {k[:7]: float(v["5. adjusted close"]) for k, v in d.get("Monthly Adjusted Time Series", {}).items()}
        except Exception as e:  # noqa: BLE001
            print(n, "no answer", type(e).__name__)
            continue
        if not av:
            print(n, "nothing served", sorted(k[:12] for k in d)[:2])
            continue
        k = "risk-engine-bank/v1/%s.json.gz" % n
        new = months(R.js(k)["rows"])
        b = R.s3().get_object(Bucket=R.PRIVATE, Key="backups/price-truth-%s/%s" % (stamp, k))["Body"].read()
        import gzip
        old = months(json.loads(gzip.decompress(b))["rows"])
        sec = months(sorted(R.line(days, pack[n.replace("-", ".")]).items()))
        c = sorted(set(new) & set(old) & set(sec) & set(av))[:-1]
        c = [x for x in c if av[x] > 0]
        mv = lambda m: [math.log(m[y] / m[x]) for x, y in zip(c, c[1:])]  # noqa: E731
        A, O, N, S = mv(av), mv(old), mv(new), mv(sec)
        far = lambda X: sum(abs(a - b) > .01 for a, b in zip(A, X))  # noqa: E731
        out[n] = {"from": c[0], "to": c[-1], "third": grow(av, c[0], c[-1]), "old": grow(old, c[0], c[-1]), "new": grow(new, c[0], c[-1]), "second": grow(sec, c[0], c[-1]), "months": len(A), "far": [far(O), far(N), far(S)],
                  "where": [[c[j + 1], round(100 * A[j], 1), round(100 * O[j], 1), round(100 * N[j], 1), round(100 * S[j], 1)] for j in range(len(A)) if abs(A[j] - N[j]) > .02 or abs(A[j] - O[j]) > .02][:40]}
        good += abs(out[n]["new"] - out[n]["third"]) < abs(out[n]["old"] - out[n]["third"])
        print("read", n, flush=True)
    print("names", len(out), "closer to the third source after the repair:", good)
    print(R.seal(base64.b64encode(zlib.compress(json.dumps(out).encode(), 9)).decode(), R.CERT))


if __name__ == "__main__":
    main(sys.argv[1], sys.argv[2:])
