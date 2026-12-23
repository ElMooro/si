"""The sign-in door at an engine's own address (Khalid, 2026-12-23: "Yes, add a sign-in")."""
import json
import os
import sys
import types

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, os.path.join(ROOT, "aws", "shared"))
import door_guard  # noqa: E402
import jh_pass  # noqa: E402

URL = {"requestContext": {"http": {"method": "GET"}}, "headers": {}}
REST = {"requestContext": {"httpMethod": "GET"}, "httpMethod": "GET", "headers": None}


def setup_function(_):
    jh_pass._secret = "a-test-secret"
    door_guard._mode.update({"at": 9e12, "is": "on"})
    m = types.ModuleType("an_engine")
    m.lambda_handler = lambda event, context: {"statusCode": 200, "event": event}
    sys.modules["an_engine"] = m


def teardown_function(_):
    jh_pass._secret = None
    door_guard._mode.update({"at": 0.0, "is": None})


def ask(event):
    return door_guard.an_engine(event, None)["statusCode"]


def test_a_stranger_is_refused_and_ours_are_answered():
    assert ask(URL) == 401 and ask(REST) == 401
    for name, use in (("X-JH-Door", "key"), ("x-jh-pass", "pass")):
        assert ask({**URL, "headers": {name: jh_pass.value(use)}}) == 200
        assert ask({**URL, "headers": {name: jh_pass.value(use) + "x"}}) == 401
        assert ask({**URL, "headers": {name: ""}}) == 401
    assert ask({**URL, "headers": {"x-jh-service-token": "a-test-secret"}}) == 200
    assert ask({**URL, "headers": {"x-jh-pass": jh_pass.value("key")}}) == 401


def test_runs_from_inside_aws_are_never_asked():
    for event in ({}, None, {"source": "aws.events"}, {"Records": []}, {"action": "warm"}, []):
        assert ask(event) == 200


def test_off_and_watch_answer_everybody():
    for m in ("off", "watch"):
        door_guard._mode["is"] = m
        assert ask(URL) == 200


def test_without_the_secret_nobody_from_the_web_gets_in():
    jh_pass._secret = ""
    os.environ.pop("JH_SERVICE_TOKEN", None)
    jh_pass._secret, kept = "", jh_pass._service_secret
    jh_pass._service_secret = lambda: ""
    try:
        assert ask({**URL, "headers": {"x-jh-pass": "", "x-jh-door": "anything"}}) == 401
    finally:
        jh_pass._service_secret = kept


def test_an_unreadable_mode_shuts():
    door_guard._mode.update({"at": 0.0, "is": None})
    kept = sys.modules.get("boto3")
    sys.modules["boto3"] = types.SimpleNamespace(client=lambda *a, **k: (_ for _ in ()).throw(RuntimeError("down")))
    try:
        assert door_guard.mode(now=100.0) == "on"
    finally:
        if kept is None:
            sys.modules.pop("boto3")
        else:
            sys.modules["boto3"] = kept
    assert json.loads(door_guard.refused()["body"])["error"] == "sign in"
