"""census-us 1.1.6: each banked dataset's variable labels are kept beside its rows (once, renewed monthly, a few per run)."""
import gzip
import json
import sys
import types
from pathlib import Path

HERE = Path(__file__).resolve().parent
STORE = {}


class _Body:
    def __init__(self, b):
        self.b = b

    def read(self):
        return self.b


class _S3:
    def get_object(self, Bucket, Key):
        if Key not in STORE:
            raise KeyError(Key)
        return {"Body": _Body(STORE[Key])}

    def put_object(self, Body, Bucket, Key, **kw):
        STORE[Key] = Body


def _engine():
    boto3 = types.ModuleType("boto3")
    boto3.client = lambda *a, **k: _S3()
    sys.modules["boto3"] = boto3
    sys.path.insert(0, str(HERE.parent / "source"))
    sys.path.insert(0, str(HERE.parents[2] / "shared"))
    sys.modules.pop("lambda_function", None)
    import lambda_function as L
    return L


class Ctx:
    def get_remaining_time_in_millis(self):
        return 600_000


def test_labels_saved_once_for_banked_datasets():
    L = _engine()
    asked = []
    variables = {"variables": {"AMOUNT": {"label": "Amount (thousands of dollars)"},
                               "AGG_DESC": {"label": "Description", "values": {"item": {"LF0001": "Total revenue"}}},
                               "for": {"label": "Census API FIPS 'for' clause"}}}

    def fake_get(url, timeout=45, tries=2):
        asked.append(url)
        return 200, json.dumps(variables)
    L.http_get = fake_get
    state = {"catalog": {"govslocalfin": {"url": "https://api.census.gov/data/timeseries/govs"}, "empty": {"url": "https://x/empty"}},
             "datasets": {"govslocalfin": {"rows": 10}, "empty": {"rows": 0}}}
    assert L.save_labels(state, Ctx()) == 1
    doc = json.loads(gzip.decompress(STORE["data/warm/census-us/govslocalfin/variables.json.gz"]))
    assert doc["variables"]["AGG_DESC"]["values"] == {"LF0001": "Total revenue"} and "for" not in doc["variables"]
    assert doc["variables"]["AMOUNT"]["label"].startswith("Amount")
    assert asked == ["https://api.census.gov/data/timeseries/govs/variables.json"]
    assert L.save_labels(state, Ctx()) == 0                       # renewed only after a month
    assert "data/warm/census-us/empty/variables.json.gz" not in STORE
