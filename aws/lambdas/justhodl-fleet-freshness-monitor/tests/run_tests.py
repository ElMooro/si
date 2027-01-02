"""justhodl-fleet-freshness-monitor -- audit 2026-09-08 INST-13 tests (fake S3, no AWS).

3.1.0 (2026-12-03) was also run whole against the real bucket before its deploy, every write and notice caught
in memory: aws/ops/STAGED/ops_7203_freshness_monitor_rehearsal.py.
"""
from __future__ import annotations

import importlib.util
import json
import sys
import types
from datetime import datetime, timedelta, timezone
from pathlib import Path

HERE = Path(__file__).resolve().parent
SRC = HERE.parent / "source" / "lambda_function.py"
sys.path.insert(0, str(HERE.parents[2] / "shared"))


class _S3:
    def __init__(self, objects):
        self.objects = dict(objects)   # key -> bytes
        self.reads = []
        self.writes = []

    def get_object(self, Bucket, Key, Range=None):
        self.reads.append(Key)
        if Key not in self.objects:
            raise Exception("NoSuchKey " + Key)
        b = self.objects[Key]
        if Range:
            lo, hi = Range.replace("bytes=", "").split("-")
            b = b[int(lo):int(hi) + 1]
        return {"Body": types.SimpleNamespace(read=lambda: b), "LastModified": datetime.now(timezone.utc)}

    def put_object(self, **kw):
        self.writes.append(kw["Key"])
        self.objects[kw["Key"]] = kw["Body"]

    def get_paginator(self, name):
        objs = self.objects

        class P:
            def paginate(self, Bucket, Prefix, Delimiter=None):
                items = [{"Key": k, "Size": len(v), "LastModified": datetime.now(timezone.utc)} for k, v in sorted(objs.items())
                         if k.startswith(Prefix) and (not Delimiter or Delimiter not in k[len(Prefix):])]
                for i in range(0, max(1, len(items)), 2):
                    yield {"Contents": items[i:i + 2]}
        return P()


def _load(objects, max_keys=None):
    fake = types.ModuleType("boto3")
    s3 = _S3(objects)
    fake.client = lambda svc, *a, **k: s3 if svc == "s3" else types.SimpleNamespace(publish=lambda **k: None)
    sys.modules["boto3"] = fake
    bc = types.ModuleType("botocore"); bce = types.ModuleType("botocore.exceptions"); bce.ClientError = Exception
    bc.exceptions = bce; sys.modules["botocore"] = bc; sys.modules["botocore.exceptions"] = bce
    import os
    os.environ["MAX_KEYS_PER_RULE"] = str(max_keys or 10000)
    spec = importlib.util.spec_from_file_location("fm_under_test", SRC)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod, s3


def _iso(hours_ago):
    return (datetime.now(timezone.utc) - timedelta(hours=hours_ago)).isoformat()


def test_zero_byte_and_invalid_json_are_not_fresh():
    mod, s3 = _load({"data/a.json": b"", "data/b.json": b"{not json", "data/c.json": b"{}"})
    assert mod.validate_body("data/a.json", 0, 26)["content_status"] == "EMPTY"
    assert mod.validate_body("data/b.json", 9, 26)["content_status"] == "INVALID"
    assert mod.validate_body("data/c.json", 2, 26)["content_status"] == "EMPTY"


def test_fresh_wrapper_with_old_source_timestamp_is_source_stale_and_future_is_invalid():
    mod, s3 = _load({"data/x.json": json.dumps({"generated_at": _iso(200), "rows": [1]}).encode(),
                     "data/y.json": json.dumps({"generated_at": _iso(-6), "rows": [1]}).encode(),
                     "data/z.json": json.dumps({"as_of": _iso(1), "rows": [1]}).encode()})
    x = mod.validate_body("data/x.json", 60, 26)
    assert x["content_status"] == "SOURCE_STALE" and x["source_age_h"] > 190, x
    y = mod.validate_body("data/y.json", 60, 26)
    assert y["content_status"] == "INVALID" and "future" in y["reason"], y
    z = mod.validate_body("data/z.json", 60, 26)
    assert z["content_status"] == "OK" and z["source_ts_field"] == "as_of", z


def test_large_object_uses_a_head_range_read_for_the_timestamp():
    big = ('{"generated_at": "%s", "payload": "%s"}' % (_iso(300), "x" * 100)).encode()
    mod, s3 = _load({"data/big.json": big})
    mod.VALIDATE_MAX_BYTES = 10
    r = mod.validate_body("data/big.json", len(big), 26)
    assert r["content_status"] == "SOURCE_STALE" and "head-only" in r.get("note", ""), r


def test_enumeration_reports_truncation_instead_of_silently_stopping():
    mod, s3 = _load({"data/%d.json" % i: b"{\"a\":1}" for i in range(7)}, max_keys=4)
    keys, truncated = mod.list_keys_under_rule({"prefix": "data/"})
    assert truncated is True and len(keys) == 4
    mod2, _ = _load({"data/%d.json" % i: b"{\"a\":1}" for i in range(3)}, max_keys=400)
    keys, truncated = mod2.list_keys_under_rule({"prefix": "data/"})
    assert truncated is False and len(keys) == 3


def test_data_rule_lists_depth_one_by_default_and_recursive_on_request():
    objs = {"data/a.json": b"{\"a\":1}", "data/warm/deep/b.json": b"{\"a\":1}"}
    mod, _ = _load(dict(objs), max_keys=400)
    keys, _t = mod.list_keys_under_rule({"prefix": "data/"})
    assert [k["Key"] for k in keys] == ["data/a.json"], "the warehouse must not be walked by default"
    keys, _t = mod.list_keys_under_rule({"prefix": "data/", "recursive": True})
    assert len(keys) == 2


def test_scoped_keys_are_depth_one_feeds_and_overrides():
    mod, _ = _load({})
    manifest = {"key_overrides": {"data/warm/special/feed.json": {"max_age_h": 48}}}
    assert mod.scoped_key("data/katlin.json", manifest)
    assert not mod.scoped_key("data/warm/katlin/shares/x.json", manifest)
    assert mod.scoped_key("data/warm/special/feed.json", manifest)


def test_real_evaluator_propagates_unknown_and_nested_empty():
    mod,_=_load({"data/a.json":b'{"generated_at":"garbage","rows":[1]}',"data/nested/empty.json":b''})
    def obj(key,size): return {"Key":key,"Size":size,"LastModified":datetime.now(timezone.utc)}
    rule={"default_max_age_h":26}
    assert mod.evaluate_key(obj("data/a.json",40),rule,{})["status"]=="UNKNOWN"
    assert mod.evaluate_key(obj("data/unreadable.json",40),rule,{})["status"]=="UNKNOWN"
    assert mod.evaluate_key(obj("data/nested/empty.json",0),rule,{})["status"]=="EMPTY"
    assert mod.validate_body("data/a.json",40,26,schema={"required_fields":["score"]})["content_status"]=="INVALID"


def test_actual_handler_validates_expected_nested_feeds_and_reports_missing():
    manifest={"rules":[{"prefix":"data/","default_max_age_h":26}]}
    engine_manifest={"engines":[{"engine":"fixture","keys":["portfolio/deep.json","portfolio/missing.json"]}]}
    objects={"data/_freshness-manifest.json":json.dumps(manifest).encode(),
             "data/engine-manifest.json":json.dumps(engine_manifest).encode(),
             "portfolio/deep.json":b''}
    mod,s3=_load(objects)
    class Absent(Exception): response={"Error":{"Code":"404"}}
    def head(**kw):
        if kw["Key"] not in s3.objects: raise Absent()
        return {"ContentLength":len(s3.objects[kw["Key"]]),"LastModified":datetime.now(timezone.utc)}
    s3.head_object=head
    mod.send_telegram=lambda *_:False; mod.publish_sns=lambda *_:False
    mod.lambda_handler()
    payload=json.loads(s3.objects["data/_freshness-monitor.json"])
    assert payload["status"]=="DEGRADED",payload
    assert payload["n_missing"]==1 and payload["n_invalid_or_empty"]>=1,payload
    assert any(r["key"]=="portfolio/deep.json" for r in payload["invalid_or_empty"])
    assert payload["coverage"]["expected_keys_checked"]==2


def test_actual_handler_missing_registry_publishes_unknown():
    mod,s3=_load({"data/_freshness-manifest.json":json.dumps({"rules":[{"prefix":"data/"}]}).encode()})
    mod.send_telegram=lambda *_:False; mod.publish_sns=lambda *_:False
    result=mod.lambda_handler()
    assert result["statusCode"]==503
    state=json.loads(s3.objects["data/_freshness-monitor.json"])
    assert state["status"]=="UNKNOWN" and state["full_expected_coverage"] is False


def _handler_fixture(count=1):
    manifest = {"rules": [{"prefix": "data/", "default_max_age_h": 26, "note": "SYNTHETIC_PRIVATE_DIAGNOSTIC"}]}
    expected = {"engines": [{"engine": "fixture", "keys": ["data/feed-%03d.json" % i for i in range(count)]}]}
    return {"data/_freshness-manifest.json": json.dumps(manifest).encode(),
            "data/engine-manifest.json": json.dumps(expected).encode(),
            **{"data/feed-%03d.json" % i: json.dumps({"generated_at": _iso(200), "private_canary": "SYNTHETIC_PRIVATE_DIAGNOSTIC"}).encode() for i in range(count)}}


def test_actual_handler_quiet_refresh_preserves_all_rows_and_never_notifies_or_updates_history():
    mod, s3 = _load(_handler_fixture(125))
    def denied(*a, **k): raise AssertionError("quiet refresh must not notify")
    mod.send_telegram = denied; mod.publish_sns = denied
    result = mod.lambda_handler({"mode": "quiet_refresh"})
    state = json.loads(s3.objects["data/_freshness-monitor.json"])
    assert state["status"] == "DEGRADED"
    assert state["n_source_stale"] == len(state["source_stale"]) == 125
    assert len(state["source_stale_top_50"]) == 50 and state["summary_limits"]["complete_results_field"] == "results"
    assert state["n_keys_tracked"] == len(state["results"]) == state["coverage"]["results_returned"]
    assert len(state["stale"]) >= 125 and state["coverage"]["results_complete"] is True
    assert s3.writes == ["data/_freshness-monitor.json"]
    assert "data/_freshness-alert-history.json" not in s3.reads
    assert state["notifications_suppressed"] is True and state["n_alerts_raised"] == 0
    assert "SYNTHETIC_PRIVATE_DIAGNOSTIC" not in json.dumps(state)
    checker_path = HERE.parents[2] / "ops/checks/audit_20260909_accounting.py"
    spec = importlib.util.spec_from_file_location("freshness_release_checker", checker_path)
    checker = importlib.util.module_from_spec(spec); spec.loader.exec_module(checker)
    assert checker.inspect_payload("data/_freshness-monitor.json", state) == []


def test_actual_handler_complete_unknown_invalid_and_missing_groups_exceed_legacy_caps():
    objects = _handler_fixture(180)
    for i in range(110):
        objects["data/feed-%03d.json" % i] = b'{"rows":[1]}'
    for i in range(110, 180):
        objects["data/feed-%03d.json" % i] = b''
    expected = json.loads(objects["data/engine-manifest.json"])
    expected["engines"][0]["keys"].extend("public/missing-%03d.json" % i for i in range(60))
    objects["data/engine-manifest.json"] = json.dumps(expected).encode()
    mod, s3 = _load(objects)
    class Missing(Exception):
        response = {"Error": {"Code": "404"}}
    s3.head_object = lambda **kw: (_ for _ in ()).throw(Missing())
    mod.lambda_handler({"mode": "quiet_refresh"})
    state = json.loads(s3.objects["data/_freshness-monitor.json"])
    assert state["n_unknown"] == len(state["unknown"]) >= 110
    assert state["n_invalid_or_empty"] == len(state["invalid_or_empty"]) == 70
    assert state["n_missing"] == len(state["missing"]) == 60
    assert state["n_keys_tracked"] == len(state["results"]) == 241
    assert state["status"] == "DEGRADED" and state["full_expected_coverage"] is False


def test_actual_handler_validate_only_computes_without_any_writes_and_preserves_normal_alerts():
    mod, s3 = _load(_handler_fixture())
    def denied(*a, **k): raise AssertionError("validation must not notify")
    mod.send_telegram = denied; mod.publish_sns = denied
    result = mod.lambda_handler({"mode": "validate_only"})
    assert result["ok"] is True and result["validation_only"] is True
    assert result["schema_version"] == "audit-freshness-1.0" and result["artifact_size_bytes"] > 0
    assert result["report_status"] == "DEGRADED" and s3.writes == []
    assert "data/feed-000.json" in s3.reads
    calls = []
    mod.send_telegram = lambda *a: calls.append("telegram") or True
    mod.publish_sns = lambda *a: calls.append("sns") or True
    mod.lambda_handler()
    assert "telegram" in calls and "sns" in calls
    assert "data/_freshness-seen-keys.json" in s3.writes and "data/_freshness-alert-history.json" in s3.writes


def test_actual_handler_private_key_guards_precede_any_body_or_expected_head_read():
    objects = _handler_fixture()
    private_keys = ["data/brain.json", "portfolio/snapshot.json", "data/vol-regime-private.json", "backtest/ledger/versions/private.json"]
    for key in private_keys: objects[key] = b'{"generated_at":"2000-01-01T00:00:00Z","canary":"SYNTHETIC_PRIVATE_DIAGNOSTIC"}'
    expected = json.loads(objects["data/engine-manifest.json"])
    expected["engines"][0]["keys"].extend(private_keys)
    objects["data/engine-manifest.json"] = json.dumps(expected).encode()
    mod, s3 = _load(objects)
    s3.head_object = lambda **kw: (_ for _ in ()).throw(AssertionError("private HEAD not permitted"))
    mod.lambda_handler({"mode": "quiet_refresh"})
    state = json.loads(s3.objects["data/_freshness-monitor.json"])
    assert not set(private_keys) & set(s3.reads)
    assert all(row["key"] not in private_keys for row in state["results"])
    assert state["coverage"]["expected_private_sources_excluded"] == len(private_keys)
    for key in private_keys:
        assert mod.validate_body(key, 100, 26)["reason_code"] == "PRIVATE_SOURCE_EXCLUDED"
    assert not set(private_keys) & set(s3.reads)


def test_actual_handler_exception_canary_and_incomplete_scan_fail_safely():
    import contextlib, io
    canary = "SYNTHETIC_PRIVATE_DIAGNOSTIC"
    mod, s3 = _load(_handler_fixture())
    original = s3.get_object
    def fail_body(**kw):
        if kw["Key"] == "data/feed-000.json": raise RuntimeError(canary)
        return original(**kw)
    s3.get_object = fail_body
    logs = io.StringIO()
    with contextlib.redirect_stdout(logs):
        mod.lambda_handler({"mode": "quiet_refresh"})
    state = json.loads(s3.objects["data/_freshness-monitor.json"])
    assert canary not in json.dumps(state) + logs.getvalue()
    row = next(row for row in state["results"] if row["key"] == "data/feed-000.json")
    assert row["status"] == "UNKNOWN" and row["reason_code"] == "CONTENT_READ_FAILED"
    mod.list_keys_under_rule = lambda *a: (_ for _ in ()).throw(RuntimeError(canary))
    mod.lambda_handler({"mode": "quiet_refresh"})
    state = json.loads(s3.objects["data/_freshness-monitor.json"])
    assert state["status"] == "UNKNOWN" and state["reason_code"] == "FEED_ENUMERATION_FAILED"
    assert state["coverage"]["enumeration_complete"] is False and canary not in json.dumps(state)
    s3.writes.clear()
    result = mod.lambda_handler({"mode": "validate_only"})
    assert result["ok"] is False and result["status"] == "BLOCKED" and not s3.writes


def test_actual_handler_http_spoof_denied_before_all_reads_and_writes():
    mod, s3 = _load(_handler_fixture())
    response = mod.lambda_handler({"headers": {}, "mode": "quiet_refresh", "source": "aws.events"})
    assert response["statusCode"] == 405 and not s3.reads and not s3.writes


def test_projection_whitelists_diagnostics_and_withholds_unmarked_legacy():
    from public_brain_projection import PUBLIC_FRESHNESS_REPORT, sanitize_public
    canary = "SYNTHETIC_PRIVATE_DIAGNOSTIC"
    old = sanitize_public("data/_freshness-monitor.json", {"reason": canary, "source_stale_top_50": [{"reason": canary}]})
    assert old["status"] == "UNKNOWN" and old["coverage"]["results_complete"] is False and canary not in json.dumps(old)
    assert sanitize_public("data/_freshness-monitor.json", old) == old
    doc = {"publication": PUBLIC_FRESHNESS_REPORT, "schema_version": "fleet-freshness-monitor.v3", "status": "DEGRADED", "reason": canary,
           "results": [{"key": "data/a.json", "status": "UNKNOWN", "reason": canary, "reason_code": "CONTENT_READ_FAILED", "error": canary, "zero": 0},
                       {"key": "portfolio/snapshot.json", "status": "FRESH", "reason": canary}],
           "manifest_rules": [{"prefix": "data/", "note": canary}], "extra": canary}
    safe = sanitize_public("data/_freshness-monitor.json", doc)
    assert canary not in json.dumps(safe) and len(safe["results"]) == 1
    assert safe["results"][0]["reason"] == "Content inspection unavailable."
    assert sanitize_public("data/_freshness-monitor.json", safe) == safe

# ── v3.1.0: packed documents, each engine's own schedule, a notice of what changed ──────────────────────────────
def _gz(doc):
    import gzip
    return gzip.compress(json.dumps(doc).encode())


def test_packed_document_is_unpacked_before_it_is_read():
    packed = _gz({"generated_at": _iso(1), "rows": [1, 2, 3]})
    old = _gz({"generated_at": _iso(300), "rows": [1]})
    broken = b"\x1f\x8b" + b"not a gzip stream at all"
    mod, s3 = _load({"data/p.json": packed, "data/o.json": old, "data/x.json": broken, "data/e.json": _gz({})})
    ok = mod.validate_body("data/p.json", len(packed), 26)
    assert ok["content_status"] == "OK" and ok["validated"] is True and ok["n_top_level"] == 2, ok
    assert mod.validate_body("data/o.json", len(old), 26)["content_status"] == "SOURCE_STALE"
    assert mod.validate_body("data/x.json", len(broken), 26)["content_status"] == "INVALID"
    assert mod.validate_body("data/e.json", 20, 26)["content_status"] == "EMPTY"
    # a packed document too large to read whole: the head of the UNPACKED text is searched, not the packed bytes
    mod.VALIDATE_MAX_BYTES = 10
    head = mod.validate_body("data/p.json", len(packed), 26)
    assert head["content_status"] == "UNKNOWN" and head["source_ts_field"] == "generated_at" and head["partial_validation"], head
    assert mod.validate_body("data/o.json", len(old), 26)["content_status"] == "SOURCE_STALE"
    mod.VALIDATE_MAX_BYTES = 10 ** 9
    mod.UNPACK_MAX_BYTES = 8          # larger than the cap once unpacked -> head only, never a false "invalid"
    capped = mod.validate_body("data/p.json", len(packed), 26)
    assert capped.get("partial_validation") and capped["content_status"] in ("UNKNOWN", "SOURCE_STALE"), capped
    assert mod._unpack(b'{"a":1}') == (b'{"a":1}', True)


def test_schedule_calendar_walks_the_real_pause():
    mod, _ = _load({})
    utc = timezone.utc
    fri = datetime(2026, 12, 4, 21, 30, tzinfo=utc)          # a Friday, after the 21:25 run
    def nxt(expr, t, tz=None):
        return mod.next_run_after(mod.parse_schedule(expr, tz), t)
    assert nxt("cron(25 21 ? * MON-FRI *)", fri) == datetime(2026, 12, 7, 21, 25, tzinfo=utc)      # Monday
    assert nxt("cron(57 7 * * ? *)", fri) == datetime(2026, 12, 5, 7, 57, tzinfo=utc)
    assert nxt("cron(0 9 ? * SUN *)", fri) == datetime(2026, 12, 6, 9, 0, tzinfo=utc)
    assert nxt("cron(0 9 ? * 1 *)", fri) == datetime(2026, 12, 6, 9, 0, tzinfo=utc)               # 1 = Sunday at AWS
    assert nxt("cron(30 13 ? * TUE-SAT *)", fri) == datetime(2026, 12, 5, 13, 30, tzinfo=utc)
    assert nxt("cron(0 6 1 * ? *)", fri) == datetime(2027, 1, 1, 6, 0, tzinfo=utc)
    assert nxt("cron(0 12 L * ? *)", fri) == datetime(2026, 12, 31, 12, 0, tzinfo=utc)
    assert nxt("cron(15 * * * ? *)", fri) == datetime(2026, 12, 4, 22, 15, tzinfo=utc)
    assert nxt("cron(0 0/6 * * ? *)", fri) == datetime(2026, 12, 5, 0, 0, tzinfo=utc)
    assert nxt("rate(7 days)", fri) == fri + timedelta(days=7)
    assert nxt("cron(0 9 ? * * *)", datetime(2026, 12, 4, 9, 0, tzinfo=utc)) == datetime(2026, 12, 5, 9, 0, tzinfo=utc), "strictly after"
    for unknown in ("cron(0 8 ? * 2#1 *)", "cron(0 8 15W * ? *)", "cron(61 8 * * ? *)", "every day", "", None, "cron(0 8)"):
        assert mod.parse_schedule(unknown) is None, unknown
    ny = nxt("cron(30 16 ? * MON-FRI *)", fri, "America/New_York")       # 16:30 New York on Friday = 21:30 UTC
    assert ny == datetime(2026, 12, 7, 21, 30, tzinfo=utc), ny


def test_a_document_is_held_to_its_own_engines_schedule_and_never_tighter_than_the_flat_limit():
    mod, _ = _load({})
    now = datetime.now(timezone.utc)
    flat = 26 * mod.ALERT_RATIO
    weekly = mod.Rhythm([("rate(7 days)", None)])
    hourly = mod.Rhythm([("rate(1 hour)", None)])
    t = now - timedelta(hours=60)
    assert mod.allowed_age_h(t, flat, [weekly]) == 7 * 24 + mod.GRACE_H
    assert mod.allowed_age_h(t, flat, [hourly]) == flat, "an engine that runs more often never tightens the flat limit"
    assert mod.allowed_age_h(t, flat, [weekly, hourly]) == flat, "several writers: the soonest run decides"
    assert mod.allowed_age_h(t, flat, []) == flat and mod.allowed_age_h(t, flat, None) == flat
    assert mod.allowed_age_h(t, flat, [mod.Rhythm([("cron(0 8 ? * 2#1 *)", None)])]) == flat, "not understood -> flat"
    daily = mod.Rhythm([("rate(1 day)", None)])
    assert mod.allowed_age_h(t, flat, [daily]) == flat == 24 + mod.GRACE_H, "the flat limit IS one missed daily run and 15 hours"

    body = lambda hours: json.dumps({"generated_at": _iso(hours), "rows": [1]}).encode()
    mod, s3 = _load({"data/w.json": body(60), "data/late.json": body(200)})
    obj = lambda key, hours: {"Key": key, "Size": 60, "LastModified": datetime.now(timezone.utc) - timedelta(hours=hours)}
    rule = {"default_max_age_h": 26}
    weekly = [mod.Rhythm([("rate(7 days)", None)])]
    flat_row = mod.evaluate_key(obj("data/w.json", 60), rule, {})
    assert flat_row["status"] == "SOURCE_STALE" and flat_row["max_age_h"] == 26, flat_row
    row = mod.evaluate_key(obj("data/w.json", 60), rule, {}, weekly, "justhodl-weekly")
    assert row["status"] == "FRESH" and row["engine"] == "justhodl-weekly", row
    assert abs(row["max_age_h"] * mod.ALERT_RATIO - (168 + mod.GRACE_H)) < 0.02, row
    late = mod.evaluate_key(obj("data/late.json", 200), rule, {}, weekly)
    assert late["status"] == "SOURCE_STALE" and "engine" not in late, late       # a missed weekly run and 15 h
    undated = {"Key": "data/none.json", "Size": 9, "LastModified": datetime.now(timezone.utc) - timedelta(hours=200)}
    s3.objects["data/none.json"] = b'{"rows":[1]}'
    u = mod.evaluate_key(undated, rule, {}, weekly)
    assert u["status"] == "UNKNOWN" and mod.overdue(u) is True, "undated AND written too long ago is a finding"
    undated["LastModified"] = datetime.now(timezone.utc) - timedelta(hours=60)
    u = mod.evaluate_key(undated, rule, {}, weekly)
    assert u["status"] == "UNKNOWN" and mod.overdue(u) is False, "undated but inside its limit is only unverified"


def _registry(hours_ago=2, **engines):
    return json.dumps({"generated_at": _iso(hours_ago), "engines": engines}).encode()


def test_schedules_come_from_the_live_engine_directory_and_lengthen_a_hand_set_limit_too():
    rec = lambda expr, state="ENABLED", outs=(): {"schedules": [{"kind": "scheduler", "state": state, "expr": expr, "tz": "UTC"}], "outs": list(outs)}
    reg = _registry(2, **{"justhodl-weekly": rec("cron(0 9 ? * SUN *)", outs=["data/w.json"]),
                         "justhodl-off": rec("cron(0 9 ? * SUN *)", "DISABLED", ["data/off.json"]),
                         "justhodl-blank": {"schedules": [{"kind": "scheduler", "state": "ENABLED", "expr": None}], "outs": ["data/b.json"]},
                         "justhodl-odd": rec("cron(0 8 ? * 2#1 *)", outs=["data/odd.json"])})
    mod, s3 = _load({"data/engine-registry.json": reg})
    writers = {"data/w.json": {"justhodl-other"}}
    rhythms = mod.load_rhythms(datetime.now(timezone.utc), writers)
    assert set(rhythms) == {"justhodl-weekly"}, rhythms
    assert writers["data/w.json"] == {"justhodl-other", "justhodl-weekly"} and writers["data/off.json"] == {"justhodl-off"}
    assert len(mod.rhythms_for("data/w.json", writers, rhythms)) == 1
    assert mod.rhythms_for("data/off.json", writers, rhythms) == [] and mod.rhythms_for("data/unknown.json", writers, rhythms) == []
    assert mod.rhythms_for("data/w.json", writers, {}) == []
    # a limit set by hand when the engine ran every 30 minutes (2 h) is a floor, like the flat limit
    s3.objects["data/w.json"] = json.dumps({"generated_at": _iso(20), "rows": [1]}).encode()
    obj = {"Key": "data/w.json", "Size": 60, "LastModified": datetime.now(timezone.utc) - timedelta(hours=20)}
    by_hand = {"key_overrides": {"data/w.json": 2.0}}
    assert mod.evaluate_key(obj, {"default_max_age_h": 26}, by_hand)["status"] == "SOURCE_STALE"
    held = mod.evaluate_key(obj, {"default_max_age_h": 26}, by_hand, mod.rhythms_for("data/w.json", writers, rhythms))
    assert held["status"] == "FRESH" and held["max_age_h"] > 2.0, held
    long_by_hand = {"key_overrides": {"data/w.json": 2000}}
    assert mod.evaluate_key(obj, {"default_max_age_h": 26}, long_by_hand, mod.rhythms_for("data/w.json", writers, rhythms))["max_age_h"] == 2000
    # several engines declare one document: the one named for it decides
    many = {"data/fund-owners.json": {"justhodl-fund-owners", "justhodl-credit-before-equity"}, "data/x.json": {"justhodl-a", "justhodl-b"}}
    assert mod.writers_of("data/fund-owners.json", many) == ["justhodl-fund-owners"]
    assert mod.writers_of("data/x.json", many) == ["justhodl-a", "justhodl-b"] and mod.writers_of("data/none.json", many) == []
    for bad in (_registry(200, **{"justhodl-weekly": rec("rate(7 days)")}), b"not json", _gz({"generated_at": "garbage"})):
        mod, s3 = _load({"data/engine-registry.json": bad})
        assert mod.load_rhythms(datetime.now(timezone.utc), {}) == {}, "an old or unreadable directory keeps the flat limit"
    mod, s3 = _load({})
    assert mod.load_rhythms(datetime.now(timezone.utc), {}) == {}
    mod, s3 = _load({"data/engine-registry.json": __import__("gzip").compress(_registry(2, **{"justhodl-weekly": rec("rate(7 days)")}))})
    assert set(mod.load_rhythms(datetime.now(timezone.utc), {})) == {"justhodl-weekly"}, "a packed directory is read too"


def _notice_fixture(feeds, registry=None, previous=None, history=None):
    manifest = {"rules": [{"prefix": "data/", "default_max_age_h": 26}]}
    expected = {"engines": [{"engine": "justhodl-" + name, "keys": ["data/%s.json" % name]} for name in feeds]}
    objects = {"data/_freshness-manifest.json": json.dumps(manifest).encode(),
               "data/engine-manifest.json": json.dumps(expected).encode(),
               **{"data/%s.json" % name: json.dumps({"generated_at": _iso(hours), "rows": [1]}).encode() for name, hours in feeds.items()}}
    if registry is not None:
        objects["data/engine-registry.json"] = registry
    if previous is not None:
        objects["data/_freshness-monitor.json"] = json.dumps(previous).encode()
    if history is not None:
        objects["data/_freshness-alert-history.json"] = json.dumps(history).encode()
    mod, s3 = _load(objects)
    sent = []
    mod.send_telegram = lambda text: sent.append(("telegram", text)) or True
    mod.publish_sns = lambda subject, text: sent.append(("sns", subject, text)) or True
    return mod, s3, sent


def _report(mod, s3):
    return json.loads(s3.objects["data/_freshness-monitor.json"])


def test_the_notice_names_only_what_became_overdue_since_the_run_before():
    now_ts = datetime.now(timezone.utc).timestamp()
    recent = {"_standing": now_ts - 3600}
    # run 1: nothing to compare with -> everything overdue is named once
    mod, s3, sent = _notice_fixture({"old": 300, "good": 1})
    mod.lambda_handler()
    first = _report(mod, s3)
    subject = [x for x in sent if x[0] == "sns"][0][1]
    assert subject == "Freshness: 1 new, 1 open", subject
    assert "no earlier run to compare with" in sent[0][1] and "data/old.json" in sent[0][1] and "data/good.json" not in sent[0][1]
    # run 2: the same standing finding, the reminder not yet due -> silence (it was 640 lines every morning)
    mod, s3, sent = _notice_fixture({"old": 300, "good": 1}, previous=first, history=recent)
    mod.lambda_handler()
    assert sent == [], sent
    state = _report(mod, s3)
    assert state["n_alerts_raised"] == 0 and state["status"] == "DEGRADED"
    assert state["n_stale"] == 2, "the standing finding and the undated engine manifest stay in the report"
    # run 3: another document goes overdue, one clears -> only the new one is named, with the open total
    mod, s3, sent = _notice_fixture({"old": 1, "good": 300, "also": 300}, previous={**first, "results": first["results"] + [
        {"key": "data/also.json", "status": "SOURCE_STALE", "artifact_age_h": 0.0, "max_age_h": 26}]}, history=recent)
    mod.lambda_handler()
    sns = [x for x in sent if x[0] == "sns"]
    assert len(sns) == 1 and sns[0][1] == "Freshness: 1 new, 2 open, 1 cleared", sns
    text = sns[0][2]
    assert "1 newly overdue since the last run, 1 cleared" in text and "data/good.json" in text and "<- justhodl-good" in text
    assert "data/also.json" not in text and "Still open" not in text, text
    history = json.loads(s3.objects["data/_freshness-alert-history.json"])
    assert "data/good.json" in history and "data/also.json" not in history and history["_standing"] == recent["_standing"]
    # run 4: nothing new, the weekly reminder is due -> one notice listing what is still open
    mod, s3, sent = _notice_fixture({"old": 300, "good": 1}, previous=first, history={"_standing": now_ts - 8 * 86400})
    mod.lambda_handler()
    sns = [x for x in sent if x[0] == "sns"]
    assert len(sns) == 1 and sns[0][1] == "Freshness: 0 new, 1 open", sns
    assert "nothing new since the last run" in sns[0][2] and "Still open (weekly reminder)" in sns[0][2] and "data/old.json" in sns[0][2]
    assert json.loads(s3.objects["data/_freshness-alert-history.json"])["_standing"] > now_ts - 60
    # a quiet run never reads the report before, never notifies
    mod, s3, sent = _notice_fixture({"old": 300}, previous=first)
    s3.reads.clear()
    mod.lambda_handler({"mode": "quiet_refresh"})
    assert sent == [] and "data/_freshness-monitor.json" not in s3.reads


def test_a_weekly_engines_document_is_not_announced_two_days_after_its_run():
    weekly = {"schedules": [{"kind": "events", "state": "ENABLED", "expr": "rate(7 days)"}], "outs": []}
    reg = _registry(2, **{"justhodl-slow": weekly})
    mod, s3, sent = _notice_fixture({"slow": 60, "daily": 60}, registry=reg)
    mod.lambda_handler()
    state = _report(mod, s3)
    rows = {r["key"]: r for r in state["results"]}
    assert rows["data/slow.json"]["status"] == "FRESH" and rows["data/slow.json"]["max_age_h"] > 100, rows["data/slow.json"]
    assert rows["data/daily.json"]["status"] == "SOURCE_STALE" and rows["data/daily.json"]["max_age_h"] == 26
    text = [x for x in sent if x[0] == "sns"][0][2]
    assert "data/daily.json" in text and "data/slow.json" not in text
    assert "(0 of them written by an engine with a live schedule)" in text, text
    checker_path = HERE.parents[2] / "ops/checks/audit_20260909_accounting.py"
    spec = importlib.util.spec_from_file_location("freshness_release_checker_31", checker_path)
    checker = importlib.util.module_from_spec(spec); spec.loader.exec_module(checker)
    assert checker.inspect_payload("data/_freshness-monitor.json", state) == []


def test_notice_lines_and_ranking_are_plain_and_complete():
    mod, _ = _load({})
    rows = [{"key": "data/a.json", "status": "SOURCE_STALE", "source_age_h": 90.4, "artifact_age_h": 2.0, "max_age_h": 26, "engine": "justhodl-a"},
            {"key": "data/m.json", "status": "MISSING", "max_age_h": 26, "age_h": None},
            {"key": "data/u.json", "status": "UNKNOWN", "artifact_age_h": 500.0, "max_age_h": 26}]
    assert all(mod.overdue(r) for r in rows)
    assert not mod.overdue({"key": "data/f.json", "status": "FRESH", "artifact_age_h": 1.0, "max_age_h": 26})
    assert not mod.overdue({"key": "data/n.json", "status": "UNKNOWN", "artifact_age_h": None, "max_age_h": None})
    a = mod.notice_line(rows[0])
    assert "its own date is 90 h old; written 2 h ago (limit 39 h)" in a and "<- justhodl-a" in a and a.startswith("🟡"), a
    assert "the expected document is absent" in mod.notice_line(rows[1]) and mod.notice_line(rows[1]).startswith("🔴")
    assert "written 500 h ago (limit 39 h)" in mod.notice_line(rows[2]) and mod.notice_line(rows[2]).startswith("🔴")
    many = [dict(rows[0], key="data/k%02d.json" % i) for i in range(15)]
    subject, text = mod.compose_notice(many, None, {"open": 40, "scheduled": 7, "unverified": 300, "tracked": 1583, "cleared": 0})
    assert subject == "Freshness: 15 new, 40 open" and "+3 more" in text and text.count("`data/k") == 12
    assert "Open in all: 40 of 1583 tracked documents (7 of them written by an engine with a live schedule). 300 more" in text
    assert "\x40" not in text


def _cloudwatch(mod, counts, calls=None, fail=False):
    """A stand-in for CloudWatch: counts = engine -> (runs, failed runs), split over two pages and two days."""
    class CW:
        def get_metric_data(self, **kw):
            if fail:
                raise RuntimeError("AccessDenied SYNTHETIC_PRIVATE_DIAGNOSTIC")
            if calls is not None:
                calls.append(kw)
            rows = []
            for q in kw["MetricDataQueries"]:
                fn = q["MetricStat"]["Metric"]["Dimensions"][0]["Value"]
                n = counts.get(fn, (0, 0))[0 if q["MetricStat"]["Metric"]["MetricName"] == "Invocations" else 1]
                rows.append({"Id": q["Id"], "Values": [n - n // 2, n // 2] if not kw.get("NextToken") else []})
            return {"MetricDataResults": rows, **({} if kw.get("NextToken") else {"NextToken": "more"})}
    mod.boto3.client = lambda svc, *a, **k: CW()


def test_engine_runs_come_from_cloudwatch_counts_and_never_break_the_notice():
    mod, _ = _load({})
    calls = []
    _cloudwatch(mod, {"justhodl-a": (9, 9), "justhodl-b": (3, 0), "justhodl-c": (7, 6)}, calls)
    runs = mod.engine_runs(["justhodl-a", "justhodl-b", "justhodl-c", "justhodl-idle", None, "justhodl-a", "bad name!"])
    assert runs == {"justhodl-a": (9, 9), "justhodl-b": (3, 0), "justhodl-c": (7, 6), "justhodl-idle": (0, 0)}, runs
    assert len(calls) == 2 and len(calls[0]["MetricDataQueries"]) == 8, "one request (and its second page) for all engines"
    assert (calls[0]["EndTime"] - calls[0]["StartTime"]).total_seconds() == mod.RUNS_HOURS * 3600
    assert mod.engine_runs([]) == {} and mod.engine_runs([None]) == {}
    many = ["justhodl-e%03d" % i for i in range(300)]
    calls.clear()
    assert len(mod.engine_runs(many)) == 300 and [len(c["MetricDataQueries"]) for c in calls] == [500, 500, 100, 100]
    import contextlib, io
    _cloudwatch(mod, {}, fail=True)
    out = io.StringIO()
    with contextlib.redirect_stdout(out):
        assert mod.engine_runs(["justhodl-a"]) == {}
    assert "ENGINE_RUNS_UNAVAILABLE" in out.getvalue() and "SYNTHETIC_PRIVATE_DIAGNOSTIC" not in out.getvalue()

    # an engine silent for three days is in trouble only when a run was due in those days
    rhythms = {"justhodl-idle": mod.Rhythm([("rate(1 day)", None)]), "justhodl-weekly": mod.Rhythm([("rate(30 days)", None)])}
    kept = mod.drop_not_due({**runs, "justhodl-weekly": (0, 0), "justhodl-unknown-schedule": (0, 0)}, rhythms)
    assert kept == runs, kept
    assert mod.drop_not_due({}, rhythms) == {} and mod.drop_not_due(None, None) == {}
    row = lambda engine: {"key": "data/%s.json" % engine, "status": "SOURCE_STALE", "source_age_h": 50.0, "artifact_age_h": 50.0, "max_age_h": 26, "engine": "justhodl-" + engine}
    line = lambda engine: mod.notice_line(row(engine), runs)
    assert "its engine FAILED every run (9 of 9 in 3 days)" in line("a") and line("a").startswith("🔴")
    assert "its engine ran without error - the document was not rewritten" in line("b") and line("b").startswith("🟡")
    assert "its engine failed 6 of 7 runs in 3 days" in line("c") and line("c").startswith("🔴")
    assert "its engine has not run in 3 days" in line("idle") and line("idle").startswith("🔴")
    assert "its engine" not in line("unknown") and "its engine" not in mod.notice_line(row("a"))
    assert [mod.engine_trouble(row(e), runs) for e in ("a", "b", "c", "idle", "unknown")] == [True, False, True, True, False]
    subject, text = mod.compose_notice([row("a"), row("b")], [row("c")], {"open": 9, "scheduled": 4, "unverified": 2, "tracked": 50, "cleared": 3}, runs=runs)
    assert subject == "Freshness: 2 new (1 with a failing engine), 9 open, 3 cleared", subject
    assert "failing engines first" in text and text.index("data/a.json") < text.index("data/b.json") < text.index("data/c.json")


def test_the_notice_puts_failing_engines_first_and_asks_only_for_scheduled_writers():
    daily = lambda: {"schedules": [{"kind": "events", "state": "ENABLED", "expr": "rate(1 day)"}], "outs": []}
    reg = _registry(2, **{"justhodl-quiet": daily(), "justhodl-broken": daily()})
    mod, s3, sent = _notice_fixture({"quiet": 300, "broken": 200, "orphan": 300}, registry=reg)
    calls = []
    _cloudwatch(mod, {"justhodl-quiet": (3, 0), "justhodl-broken": (9, 9)}, calls)
    mod.sns = types.SimpleNamespace(publish=lambda **k: None)
    mod.lambda_handler()
    asked = sorted({q["MetricStat"]["Metric"]["Dimensions"][0]["Value"] for q in calls[0]["MetricDataQueries"]})
    assert asked == ["justhodl-broken", "justhodl-quiet"], "an engine with no live schedule is not asked about"
    subject, text = [x for x in sent if x[0] == "sns"][0][1:]
    assert subject == "Freshness: 3 new (1 with a failing engine), 3 open", subject
    assert text.index("data/broken.json") < text.index("data/quiet.json") and text.index("data/broken.json") < text.index("data/orphan.json")
    assert "(2 of them written by an engine with a live schedule)" in text
    assert "FAILED every run (9 of 9 in 3 days)" in text and "ran without error - the document was not rewritten" in text
    # a quiet run asks CloudWatch nothing
    mod, s3, sent = _notice_fixture({"broken": 200}, registry=reg)
    mod.boto3.client = lambda *a, **k: (_ for _ in ()).throw(AssertionError("a quiet run must not ask CloudWatch"))
    mod.lambda_handler({"mode": "quiet_refresh"})
    mod.lambda_handler({"mode": "validate_only"})
    assert sent == []


if __name__ == "__main__":
    tests = [(k, v) for k, v in sorted(globals().items()) if k.startswith("test_") and callable(v)]
    for name, fn in tests:
        fn()
        print("ok", name)
    print("freshness-monitor tests passed: %d" % len(tests))
