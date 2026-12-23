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


def run(rows, older=()):
    """The handler on a bank of `rows` (filed so many days ago); returns the document it writes."""
    today, docs, writes = dt.date.today(), {}, []
    for i, (days, issuer, form, amendment, pct, shares) in enumerate(list(rows) + list(older)):
        filed = (today - dt.timedelta(days=days)).isoformat()
        docs.setdefault(lf.STAKES_MONTH % filed[:7], {"rows": []})["rows"].append(
            {"accession": "0001-26-%d" % i, "form": form, "filed": filed, "issuer": issuer, "issuer_cik": issuer, "amendment": amendment,
             "pct": pct, "shares": shares, "filer": "Icahn Enterprises L.P.", "names": []})
    fake = FakeS3(docs)
    fake.put_object = lambda **kw: writes.append(kw)
    lf.s3, lf.http_get_json, lf.fetch_fmp_quote = fake, (lambda url, timeout=20: None), (lambda ticker: None)
    assert lf.lambda_handler({}, None)["statusCode"] == 200
    return json.loads(writes[0]["Body"])


def test_a_falling_stake_is_never_a_buy_and_a_position_counts_once():
    amended, first = "SCHEDULE 13D/A", "SCHEDULE 13D"
    d = run([(2, "SOLD", amended, 5, 4.53, 450), (8, "SOLD", amended, 4, 6.28, 620), (15, "SOLD", amended, 3, 9.45, 940),
             (2, "GONE", amended, 3, 0.0, 0), (9, "GONE", amended, 2, 7.27, 227),
             (3, "THINNED", amended, 42, 58.0, 712), (3, "UNSEEN", amended, 7, 8.0, 80),
             (3, "RAISED", amended, 2, 9.0, 90), (10, "RAISED", amended, 1, 8.0, 80), (3, "HELD", amended, 2, 6.0, 60), (4, "NEW", first, None, 7.3, 73)],
            older=[(60, "THINNED", amended, 41, 64.1, 712), (60, "HELD", "SCHEDULE 13G", None, 6.0, 60)])
    scored = {s["target_name"]: s for s in d["all_setups"]}
    apart = {s["target_name"]: s for s in d["stakes_not_scored"]}
    assert sorted(scored) == ["HELD", "NEW", "RAISED"] and len(d["all_setups"]) == 3, scored
    assert {k: v["stake_direction"] for k, v in apart.items()} == {"SOLD": "down", "GONE": "down", "THINNED": "diluted", "UNSEEN": "unknown"}
    assert all(s["composite_score"] is None and "recommended_trade" not in s and "forward_priors" not in s for s in apart.values())
    assert (apart["SOLD"]["pct_owned"], apart["SOLD"]["pct_owned_previous"], apart["SOLD"]["pct_owned_first_in_window"]) == (4.53, 6.28, 9.45)
    assert d["summary"]["n_total_setups"] == 3 and d["summary"]["n_stakes_cut"] == 2
    d = run([(2, "SOLD", amended, 5, 4.53, 450), (8, "SOLD", amended, 4, 6.28, 620)])
    assert d["state"] == "QUIET" and d["signal_strength"] == 0 and d["summary"]["n_fresh_tier_a"] == 0


if __name__ == "__main__":
    test_bank_rows_and_matcher()
    test_a_falling_stake_is_never_a_buy_and_a_position_counts_once()
    print("activist-13d tests passed: 2")
