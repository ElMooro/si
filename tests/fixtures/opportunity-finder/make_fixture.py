"""Makes the page test fixture: runs justhodl-opportunity-finder on random-walk prices (no network, no AWS).
python3 tests/fixtures/opportunity-finder/make_fixture.py"""
import gzip
import json
import os
import sys

R = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", ".."))
L = os.path.join(R, "aws", "lambdas", "justhodl-opportunity-finder")
sys.path[:0] = [os.path.join(L, "source"), os.path.join(L, "tests"), os.path.join(R, "aws", "shared")]
import test_of_build as T  # noqa: E402


class MP:
    def setattr(self, mod, name, val):
        setattr(mod, name, val)


def main():
    LF, _, puts = T.run_local(MP())
    out = os.path.dirname(__file__)
    for key, name in ((LF.DOCUMENT, "doc"), (LF.HISTORY, "history"), (LF.DETAIL % "%5EGSPC", "asset-GSPC")):
        with gzip.open(os.path.join(out, name + ".json.gz"), "wt") as f:
            json.dump(puts[key], f, separators=(",", ":"))
    print("ok", len(puts))


if __name__ == "__main__":
    main()
