"""Offline tests for justhodl-activist-13d 2.0: the stakes-bank reader and the activist matcher."""
import datetime as dt
import gzip
import json
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "source"))
sys.path.insert(0, os.path.join(HERE, "..", "..", "..", "shared"))
os.environ.setdefault("AWS_DEFAULT_REGION", "us-east-1")
import lambda_function as lf  # noqa: E402


class FakeS3:
    def __init__(self, docs):
        self.docs = docs

    def get_object(self, Bucket, Key):
        if Key not in self.docs:
            raise KeyError(Key)
        body = gzip.compress(json.dumps(self.docs[Key]).encode())
        return {"Body": type("B", (), {"read": lambda s, b=body: b})()}


def test_bank_rows_and_matcher():
    today = dt.date(2026, 12, 14)
    rows = [
        {"accession": "0001-26-1", "form": "SCHEDULE 13D", "filed": "2026-12-10", "issuer": "CENTURI HOLDINGS", "issuer_cik": "1977", "filer": "Icahn Carl C", "names": []},
        {"accession": "0001-26-2", "form": "SCHEDULE 13G", "filed": "2026-12-11", "issuer": "X CORP", "issuer_cik": "5", "filer": "Vanguard", "names": []},
        {"accession": "0001-26-3", "form": "SCHEDULE 13D", "filed": "2026-10-01", "issuer": "OLD CO", "issuer_cik": "6", "filer": "Starboard Value LP", "names": []},
        {"accession": "0001-26-4", "form": "SCHEDULE 13D/A", "filed": "2026-12-12", "issuer": "ICAHN ENTERPRISES L.P.", "issuer_cik": "813762", "filer": "Icahn Carl C", "names": []},
    ]
    lf.s3 = FakeS3({lf.STAKES_MONTH % "2026-12": {"rows": rows}})
    got = lf.bank_rows(14, today)
    assert [r["accession"] for r in got] == ["0001-26-4", "0001-26-1"], got
    assert lf.activist_of(got[1])["name"] == "Icahn Enterprises"
    assert lf.activist_of(got[0]) is None            # the activist's own listed company is not a target
    lf.s3 = FakeS3({})
    assert lf.bank_rows(14, today) is None


if __name__ == "__main__":
    test_bank_rows_and_matcher()
    print("activist-13d tests passed: 1")
