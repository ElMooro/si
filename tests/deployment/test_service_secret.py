"""Changing the service secret: add, swap, back again, drop - with made-up engines and a made-up store."""
from pathlib import Path
import json
import sys

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "aws/ops/checks"))
import door_bucket as b  # noqa: E402
import service_secret as s  # noqa: E402


class Store:
    class exceptions:
        class ParameterNotFound(Exception):
            pass

    def __init__(self):
        self.v = {s.FIRST: ["old"]}

    def get_parameter(self, Name, WithDecryption=False):
        if Name not in self.v:
            raise self.exceptions.ParameterNotFound()
        return {"Parameter": {"Value": self.v[Name][-1]}}

    def describe_parameters(self, ParameterFilters):
        return {"Parameters": [{"Name": s.FIRST, "KeyId": "alias/x"}]}

    def put_parameter(self, Name, Value, Type, Overwrite, KeyId):
        assert (Type, KeyId) == ("SecureString", "alias/x")
        self.v.setdefault(Name, []).append(Value)

    def delete_parameter(self, Name):
        del self.v[Name]

    def get_paginator(self, _):
        me = self

        class P:
            def paginate(self, Name, WithDecryption):
                return [{"Parameters": [{"Version": i, "Value": v} for i, v in enumerate(me.v[Name])]}]
        return P()


class Engines:
    def __init__(self):
        self.f = {"justhodl-ask": {"Description": "asks", "Environment": {"Variables": {s.SETTING: "old", "KEEP": "1"}}},
                  "justhodl-watchlist": {"Description": "w" * 256}, "somebody-else": {"Description": "x"}}
        self.calls, self.bad = [], 1
        self.versions, self.aliases = {("justhodl-ask", "1"): {"Environment": {"Variables": {s.SETTING: "old", "KEEP": "1"}}}}, {"justhodl-ask": {"live": "1"}}

    def get_paginator(self, _):
        me = self

        class P:
            def paginate(self):
                return [{"Functions": [dict(v, FunctionName=k) for k, v in me.f.items()]}]
        return P()

    def get_function_configuration(self, FunctionName, Qualifier=None):
        if Qualifier:
            return json.loads(json.dumps(self.versions[(FunctionName, Qualifier)]))
        return dict(self.f[FunctionName], RevisionId="r")

    def list_aliases(self, FunctionName):
        return {"Aliases": [{"Name": n, "FunctionVersion": v} for n, v in self.aliases.get(FunctionName, {}).items()]}

    def publish_version(self, FunctionName, Description):
        number = str(1 + max(int(v) for f, v in self.versions if f == FunctionName))
        self.versions[(FunctionName, number)] = {"Environment": json.loads(json.dumps(self.f[FunctionName]["Environment"]))}
        return {"Version": number}

    def update_alias(self, FunctionName, Name, FunctionVersion):
        self.aliases[FunctionName][Name] = FunctionVersion

    def update_function_configuration(self, FunctionName, RevisionId, **new):
        if self.bad and FunctionName == "justhodl-watchlist":                 # a deploy at the same moment
            self.bad -= 1
            raise RuntimeError("busy")
        assert len(new.get("Description", "")) <= 256
        self.calls.append((FunctionName, sorted(new)))
        self.f[FunctionName].update(new)


class Bucket:
    def __init__(self):
        self.p = json.dumps(b.closed({"Statement": [{"Sid": b.SID, "Effect": "Allow", "Principal": "*", "Action": "s3:GetObject", "Resource": "x"}]}, b.made("old")))

    def get_bucket_policy(self, Bucket):
        return {"Policy": self.p}

    def put_object(self, **_):
        pass

    def put_bucket_policy(self, Bucket, Policy):
        self.p = Policy

    def words(self):
        return json.loads(self.p)["Statement"][0]["Condition"]["StringEquals"]["aws:Referer"]


def test_the_whole_change_and_the_way_back(monkeypatch):
    monkeypatch.setattr(s.time, "sleep", lambda _: None)
    monkeypatch.setattr(s, "named", lambda: {"justhodl-ask", "justhodl-watchlist", "justhodl-not-live"})
    c = {"ssm": Store(), "lambda": Engines(), "s3": Bucket()}
    assert s.add(c) == "answers 2 words"
    new = s.value(c["ssm"], s.SECOND)
    assert len(new) == 64 and s.value(c["ssm"]) == "old" and c["s3"].words() == sorted([b.made("old"), b.made(new)])
    try:
        s.add(c)
        raise RuntimeError("a third secret")
    except SystemExit:
        pass
    before = json.loads(json.dumps(c["lambda"].f))
    did = s.swap(c, workers=1)
    assert did == {"engines": 2, "in a setting": ["justhodl-ask"], "aliases moved": 1, "failed": [], "did": {"again": 1, "setting": 1}}
    live = c["lambda"].aliases["justhodl-ask"]["live"]
    assert live == "2" and c["lambda"].versions[("justhodl-ask", live)]["Environment"]["Variables"][s.SETTING] == new, "an alias follows"
    assert s.value(c["ssm"]) == new and s.value(c["ssm"], s.SECOND) == "old" and s.earlier(c["ssm"]) == "old"
    assert c["lambda"].f["justhodl-ask"]["Environment"]["Variables"] == {s.SETTING: new, "KEEP": "1"}
    assert c["lambda"].f["justhodl-watchlist"] == before["justhodl-watchlist"] and not any(n == "somebody-else" for n, _ in c["lambda"].calls)
    assert s.swap(c, workers=1)["failed"] == [] and s.value(c["ssm"]) == "old" and c["lambda"].f == before, "the way back"
    s.swap(c, workers=1)
    assert s.drop(c) == "answers 1 word" and c["s3"].words() == b.made(new) and b.second(c["ssm"]) == ""
    assert s.earlier(c["ssm"]) == "old"


def test_nothing_here_prints_a_value():
    text = (ROOT / "aws/ops/checks/service_secret.py").read_text()
    assert "print(" not in text and "log(" not in text
