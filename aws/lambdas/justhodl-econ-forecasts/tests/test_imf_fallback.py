import gzip
import io
import json

import lambda_function as L


class FakeS3:
    def __init__(self, objs=None):
        self.objs = dict(objs or {})

    def get_object(self, Bucket, Key):
        if Key not in self.objs:
            raise KeyError(Key)
        return {"Body": io.BytesIO(self.objs[Key])}

    def put_object(self, Bucket, Key, Body, **kw):
        self.objs[Key] = Body


def wh(ind):
    return json.dumps({"updated": "2026-04-14", "periods": ["2025", "2026", "2027"],
                       "rows": {"USA": [2.0, 1.8, 2.1], "CHN": [5.0, 4.5, 4.2]},
                       "others": {"G001": [3.2, 3.1, 3.0], "G119": [1.5, 1.4, 1.5]},
                       "names": {"G001": "World", "G119": "Major advanced economies (G7)"}}).encode()


def test_warehouse_when_imf_and_kept_copy_fail(monkeypatch):
    def boom(*a, **k):
        raise OSError("refused")
    monkeypatch.setattr(L, "http", boom)
    monkeypatch.setattr(L.time, "sleep", lambda s: None)
    objs = {L.WAREHOUSE + i + ".json": wh(i) for i, _, _ in L.C.IMF_INDICATORS + [(L.C.SIZE_IND, "", "")]}
    objs["data/unemployment.json"] = json.dumps({"world": [{"iso": "USA", "name": "United States"}, {"iso": "CHN", "name": "China"}]}).encode()
    notes = []
    vals, labels, groups, size, src = L.read_imf(FakeS3(objs), notes)
    assert src["kind"] == "warehouse" and src["outlook"] == "2026-04-14"
    rows = L.C.imf_rows(vals, labels, groups, size, 2026)
    assert [r["id"] for r in rows][:3] == ["USA", "G001", "G119"]
    assert rows[0]["v"]["NGDP_RPCH"]["now"] == 1.8


def test_kept_copy_used_when_imf_fails(monkeypatch):
    def boom(*a, **k):
        raise OSError("refused")
    monkeypatch.setattr(L, "http", boom)
    monkeypatch.setattr(L.time, "sleep", lambda s: None)
    objs = {}
    for i, _, _ in L.C.IMF_INDICATORS + [(L.C.SIZE_IND, "", "")]:
        objs[L.IMF_KEPT + i + ".json.gz"] = gzip.compress(json.dumps({"values": {i: {"USA": {"2026": 1.0}}}}).encode())
    objs[L.IMF_KEPT + "countries.json.gz"] = gzip.compress(json.dumps({"countries": {"USA": {"label": "United States"}}}).encode())
    notes = []
    vals, labels, groups, size, src = L.read_imf(FakeS3(objs), notes)
    assert src["kind"] == "imf"
    assert src["status"]["NGDP_RPCH"].startswith("kept copy")
    assert vals["NGDP_RPCH"]["USA"]["2026"] == 1.0
