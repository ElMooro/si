"""The backstop outside AWS (scripts/spend_backstop.py), rehearsed on made-up readings: no AWS, no real spend."""
import importlib.util
import json
import sys
import types
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
spec = importlib.util.spec_from_file_location("spend_backstop", ROOT / "scripts" / "spend_backstop.py")
bs = importlib.util.module_from_spec(spec)
sys.modules["spend_backstop"] = bs
spec.loader.exec_module(bs)
T0 = datetime(2026, 12, 24, 14, 26, tzinfo=timezone.utc)
OPEN = {"BlockPublicAcls": False, "IgnorePublicAcls": False, "BlockPublicPolicy": False, "RestrictPublicBuckets": False}
POLICY = {"Version": "2012-10-17", "Statement": [{"Sid": "PublicReadMergedV1", "Effect": "Allow", "Principal": "*", "Action": "s3:GetObject", "Resource": "x"}]}


class Err(Exception):
    def __init__(self, code):
        super().__init__(code)
        self.response = {"Error": {"Code": code}}


class World:
    """One account: a private bucket, the live bucket's doors, functions per region."""
    def __init__(self, tick_age_h=0.3, mode="enforce", governor_answers=True):
        self.objects, self.block, self.policy, self.sent = {}, dict(OPEN), json.loads(json.dumps(POLICY)), []
        self.fns = {"us-east-1": {bs.GOVERNOR: 1}}
        self.answers, self.asked, self.outside = governor_answers, 0, 0
        self.doc("state.json", {"updated_at": (T0 - timedelta(hours=tick_age_h)).isoformat()})
        self.doc("control.json", {"mode": mode})

    def doc(self, key, value=None):
        if value is None:
            return json.loads(self.objects[bs.PREFIX + key])
        self.objects[bs.PREFIX + key] = json.dumps(value).encode()

    def events(self):
        return [json.loads(v) for k, v in sorted(self.objects.items()) if "/events/" in k]

    def make(self, name, region="us-east-1"):
        w = self

        class C:
            def get_object(self, Bucket, Key):
                if Key not in w.objects:
                    raise Err("NoSuchKey")
                return {"Body": types.SimpleNamespace(read=lambda: w.objects[Key])}

            def put_object(self, Bucket, Key, Body, **k):
                w.objects[Key] = Body

            def get_bucket_policy(self, Bucket):
                return {"Policy": json.dumps(w.policy)}

            def put_bucket_policy(self, Bucket, Policy):
                w.policy = json.loads(Policy)

            def get_public_access_block(self, Bucket):
                return {"PublicAccessBlockConfiguration": dict(w.block)}

            def put_public_access_block(self, Bucket, PublicAccessBlockConfiguration):
                w.block = dict(PublicAccessBlockConfiguration)

            def get_schedule(self, Name):
                return {"State": "ENABLED"}

            def publish(self, **k):
                w.sent.append(k)

            def get_function_concurrency(self, FunctionName):
                r = w.fns.get(region, {}).get(FunctionName)
                return {} if r is None else {"ReservedConcurrentExecutions": r}

            def put_function_concurrency(self, FunctionName, ReservedConcurrentExecutions):
                w.fns[region][FunctionName] = ReservedConcurrentExecutions

            def invoke(self, **k):
                w.asked += 1
                if w.answers:
                    w.doc("state.json", {"updated_at": T0.isoformat()})

            def get_paginator(self, _):
                return types.SimpleNamespace(paginate=lambda: [{"Functions": [{"FunctionName": n} for n in w.fns.get(region, {})]}])
        return C()

    def run(self, hours=0.0, look=False):
        def outside():
            self.outside += 1
        return bs.Run(T0 + timedelta(hours=hours), look=look, make=self.make, tick_here=outside, wait_s=0)


def reading(gb, hours=1.0, top=0.2):
    return {"ok": True, "gb_out": gb, "gb_public": gb, "hours": hours, "usd_out": gb * 0.09, "log_files": 900, "read": 400,
            "top_ips": [("203.0.113.9", gb * top), ("203.0.113.10", gb * 0.1)]}


def hour(w, h, gb, top=0.2):
    r = w.run(h)
    out = r.downloads(reading(gb, top=top))
    r.put("backstop.json", r.state)
    return out


def test_an_ordinary_hour_changes_nothing():
    w = World()
    assert [hour(w, h, gb) for h, gb in enumerate((1, 6, 12, 2))] == ["normal"] * 4
    assert w.block == OPEN and w.policy == POLICY and not w.sent


def test_one_address_pulling_a_terabyte_is_refused_and_let_back_after_six_hours():
    w = World()
    assert hour(w, 0, 1000, top=0.95) == "closed"
    s = [x for x in w.policy["Statement"] if x["Sid"] == bs.SID]
    assert s and s[0]["Effect"] == "Deny" and s[0]["Condition"]["IpAddress"]["aws:SourceIp"] == ["203.0.113.9"]
    assert w.policy["Statement"][0] == POLICY["Statement"][0] and w.block == OPEN, "everybody else still reads"
    assert w.events()[0]["kind"] == "download-fuse" and "203.0.113" not in json.dumps(w.events()), "the record becomes a public issue: no address"
    hour(w, 1, 3)
    assert len(w.policy["Statement"]) == 2
    hour(w, 6.5, 3)
    assert w.policy == POLICY and w.doc("backstop.json").get("denied") is None


def test_many_addresses_or_a_second_wave_close_public_reads_and_the_third_time_stays():
    w = World()
    assert hour(w, 0, 400) == "closed"
    assert w.block == dict(OPEN, RestrictPublicBuckets=True)
    assert hour(w, 1, 400) == "closed" and w.doc("backstop.json")["closures"] == 1, "already closed: late log lines do not count twice"
    assert hour(w, 7, 2) == "normal" and w.block == OPEN, "open again after the cooldown"
    hour(w, 8, 400)
    hour(w, 15, 2)
    hour(w, 16, 400)
    assert w.doc("backstop.json")["until"] is None
    hour(w, 40, 1)
    assert w.block["RestrictPublicBuckets"] is True, "the third closure of the month waits for a hand"
    assert w.run(41).reopen("opened by hand") and w.block == OPEN


def test_a_slow_leak_needs_two_looks():
    w = World()
    assert hour(w, 0, 45) == "watch" and w.block == OPEN
    assert hour(w, 1, 45) == "closed"


def test_the_first_address_refused_and_it_goes_on_from_others():
    w = World()
    hour(w, 0, 500, top=0.9)
    assert w.block == OPEN
    hour(w, 1, 500, top=0.9)                                   # the same address again: refusing it was not enough
    assert w.block["RestrictPublicBuckets"] is True


def test_a_silent_governor_is_asked_and_then_run_from_outside():
    w = World(tick_age_h=1.0)
    assert w.run().governor() == "alive" and not w.asked
    w = World(tick_age_h=5.0)
    assert w.run().governor() == "asked to run" and w.asked == 1 and w.outside == 0
    w = World(tick_age_h=5.0, governor_answers=False)
    assert w.run().governor() == "run from outside" and w.outside == 1
    assert w.events()[0]["kind"] == "backstop-governor"


def test_a_governor_that_only_watches_or_is_off_is_reported_once_a_day():
    w = World(mode="monitor")
    w.fns["us-east-1"][bs.GOVERNOR] = 0
    r = w.run()
    r.governor()
    r.governor()
    assert len(w.sent) == 1 and len(w.events()[0]["problems"]) == 2


def test_engines_in_another_region_are_stopped():
    w = World()
    w.fns["eu-west-1"] = {"miner-1": None, "miner-2": 50}
    assert w.run().regions() == {"eu-west-1": ["miner-1", "miner-2"]}
    assert w.fns["eu-west-1"] == {"miner-1": 0, "miner-2": 0} and w.fns["us-east-1"][bs.GOVERNOR] == 1


def test_a_database_storm_freezes_the_fleet_and_a_busy_hour_only_reports():
    w, r = World(), None
    asked = []
    make = w.make

    def spy(name, region="us-east-1"):
        c = make(name, region)
        c.invoke = lambda **k: asked.append(json.loads(k["Payload"]))
        return c
    r = bs.Run(T0, make=spy)
    assert r.database({"a": 0.02}) == "normal" and not w.sent
    assert r.database({"a": 3.0}) == "normal" and len(w.sent) == 1 and not asked       # said once, nothing stopped
    assert r.database({"a": 3.0}) == "normal" and len(w.sent) == 1
    assert r.database({"a": 11.0}) == "watch" and not asked
    r.now = T0 + timedelta(hours=1)
    assert r.database({"a": 11.0}) == "trip" and [a["stage"] for a in asked] == ["FREEZE"] and asked[0]["confirm"] == "FREEZE"
    assert r.database({"a": 90.0}) == "trip" and len(asked) == 1                        # one freeze a day is enough
    quiet = bs.Run(T0, make=spy, look=True)
    assert quiet.database({"a": 90.0}) == "trip" and len(asked) == 1


def test_a_look_changes_nothing():
    w = World(tick_age_h=9, mode="monitor")
    w.fns["eu-west-1"] = {"miner-1": None}
    before = dict(w.objects)
    r = w.run(look=True)
    r.governor(), r.regions()
    assert r.downloads(reading(900)) == "trip"
    assert w.objects == before and w.block == OPEN and w.policy == POLICY and w.fns["eu-west-1"]["miner-1"] is None and not w.sent and not w.asked


def test_the_workflow_runs_hourly_with_read_only_repo_rights():
    y = (ROOT / ".github/workflows/spend-backstop.yml").read_text(encoding="utf-8")
    assert "cron: '11,26,41,56 * * * *'" in y and "contents: read" in y and "write" not in y.split("jobs:")[0]
    relay = (ROOT / ".github/workflows/governor-alerts.yml").read_text(encoding="utf-8")
    for kind in ("download-fuse", "download-fuse-open", "download-flood", "download-flood-over", "backstop-governor", "backstop-region", "backstop-database"):
        assert '"%s"' % kind in relay, kind


def test_the_engine_inside_aws_is_the_same_file_and_may_run_hourly():
    lam = ROOT / "aws/lambdas/justhodl-spend-backstop"
    gov = ROOT / "aws/lambdas/justhodl-spend-governor/source"
    for name, first in (("spend_backstop.py", ROOT / "scripts/spend_backstop.py"), ("s3_live.py", gov / "s3_live.py"), ("storage_writers.py", gov / "storage_writers.py")):
        assert (lam / "source" / name).read_bytes() == first.read_bytes(), "copy %s again" % name
    cfg = json.loads((lam / "config.json").read_text(encoding="utf-8"))
    assert cfg["function_name"] == bs.INSIDE and cfg["eventbridge_scheduler"]["cron"] == "cron(37 * * * ? *)"
    floor = json.loads((ROOT / "config/cadence-floor.json").read_text(encoding="utf-8"))
    assert cfg["eventbridge_scheduler"]["schedule_name"] in [x["name"] for x in floor["exempt_triggers"]]


def outside(w, monkey_now=T0):
    """The GitHub run on this world: (exit code, what it did)."""
    kept = bs.Run, bs.utc_now, sys.argv
    bs.Run = lambda now, look=False, make=None, tick_here=None, wait_s=0, key=bs.STATE: kept[0](now, look=look, make=w.make, tick_here=tick_here, wait_s=0, key=key)
    bs.utc_now, sys.argv, did = (lambda: monkey_now), ["spend_backstop.py"], []
    steps = kept[0].downloads, kept[0].database, kept[0].regions
    kept[0].downloads = lambda self, reading=None: did.append("downloads")
    kept[0].database = lambda self, usd=None: did.append("database")
    kept[0].regions = lambda self: did.append("regions")
    try:
        return bs.main(), did
    finally:
        bs.Run, bs.utc_now, sys.argv = kept
        kept[0].downloads, kept[0].database, kept[0].regions = steps


def test_from_outside_the_hourly_checks_run_only_when_the_engine_is_late():
    w = World()
    w.doc("backstop-flow.json", {"month": "2026-12", "checked_at": (T0 - timedelta(hours=1)).isoformat()})
    assert outside(w) == (0, ["regions"]) and not w.sent
    w.doc("backstop-flow.json", {"month": "2026-12", "checked_at": (T0 - timedelta(hours=5)).isoformat()})
    assert outside(w)[1] == ["regions", "downloads", "database"] and len(w.sent) == 1
    w.doc("backstop-flow.json", {"month": "2026-12", "checked_at": (T0 - timedelta(hours=5)).isoformat()})
    assert len(w.sent) == 1 and outside(w)[1][-1] == "database" and len(w.sent) == 1             # said once a day


def test_the_engine_asks_and_only_the_run_outside_closes():
    w = World()
    eng = bs.Run(T0, make=w.make, key=bs.FLOW, hands=False)
    assert eng.downloads(reading(300)) == "asked" and w.policy == POLICY and len(w.sent) == 1 and "block_before" not in eng.state
    assert eng.downloads(reading(300)) == "asked" and len(w.sent) == 1                                # told once, not every hour
    w.doc("backstop-flow.json", dict(eng.state, month="2026-12", checked_at=T0.isoformat()))
    assert outside(w)[1] == ["regions", "downloads"]                                                  # though the engine looked just now
    out = bs.Run(T0 + timedelta(minutes=10), make=w.make, key=bs.FLOW)
    assert out.downloads(reading(40)) == "closed" and out.state.get("block_before") is not None and "asked" not in out.state
    w.doc("backstop-flow.json", dict(eng.state, month="2026-12", checked_at=T0.isoformat()))
    calm = bs.Run(T0 + timedelta(minutes=10), make=w.make, key=bs.FLOW)
    assert calm.downloads(reading(1)) == "normal" and "block_before" not in calm.state and "asked" not in calm.state     # it ended by itself


def test_the_engine_never_reopens_and_the_run_outside_does():
    w = World()
    w.doc("backstop-flow.json", {"month": "2026-12", "checked_at": T0.isoformat(), "until": (T0 - timedelta(minutes=1)).isoformat(), "denied": ["192.0.2.1"]})
    eng = bs.Run(T0, make=w.make, key=bs.FLOW, hands=False)
    eng.downloads(reading(1))
    assert eng.state["denied"] and outside(w)[1] == ["regions", "downloads"]
    out = bs.Run(T0, make=w.make, key=bs.FLOW)
    out.downloads(reading(1))
    assert "denied" not in out.state and "until" not in out.state


def with_measures(first, second, body):
    """The quick look says `first` GB, the whole log `second` (None: it cannot be read).  -> which looks were made."""
    asked, real = [], bs.sl.measure

    def measure(*a, whole=False, **k):
        asked.append(whole)
        gb = second if whole else first
        return {"ok": False, "reason": "not read in time"} if gb is None else reading(gb)
    bs.sl.measure = measure
    try:
        body()
    finally:
        bs.sl.measure = real
    return asked


def test_a_high_figure_counts_only_when_the_whole_log_says_so():
    for first, second, want, looks in ((81, 2, "normal", [False, True]), (81, 90, "closed", [False, True]), (81, None, "closed", [False, True]), (35, 3, "normal", [False, True]), (5, 500, "normal", [False])):
        w = World()
        r, got = w.run(0), []
        assert with_measures(first, second, lambda: got.append(r.downloads())) == looks and got == [want], (first, second)
        assert (w.block == OPEN) == (want == "normal") and bool(w.events()) == (want != "normal")
        assert not r.state["suspects"]


def test_an_alarm_that_was_nothing_is_called_off():
    w = World()
    r = w.run(0)
    r.state["asked"] = T0.isoformat()
    with_measures(4, 4, r.downloads)
    assert [e["kind"] for e in w.events()] == ["download-flood-over"] and w.block == OPEN and "asked" not in r.state
