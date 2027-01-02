"""The sign-in door at an engine's own address (Khalid, 2026-12-23: "Yes, add a sign-in")."""
import contextlib
import json
import os
import re
import sys
import types

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, os.path.join(ROOT, "aws", "shared"))
import door_guard  # noqa: E402
import jh_pass  # noqa: E402

URL = {"requestContext": {"http": {"method": "GET"}}, "headers": {}}
REST = {"requestContext": {"httpMethod": "GET"}, "httpMethod": "GET", "headers": None}


@contextlib.contextmanager
def door(mode="on", secret="a-test-secret"):
    kept = (jh_pass._secret, dict(door_guard._mode), sys.modules.get("an_engine"))
    engine = types.ModuleType("an_engine")
    engine.lambda_handler = lambda event, context: {"statusCode": 200, "event": event}
    jh_pass._secret, sys.modules["an_engine"] = secret, engine
    door_guard._mode.update({"at": 9e12, "is": mode})
    try:
        yield
    finally:
        jh_pass._secret = kept[0]
        door_guard._mode.update(kept[1])
        sys.modules.pop("an_engine", None)


def ask(event):
    return door_guard.an_engine(event, None)["statusCode"]


def test_a_stranger_is_refused_and_ours_are_answered():
    with door():
        assert ask(URL) == 401 and ask(REST) == 401
        for name, use in (("X-JH-Door", "key"), ("x-jh-pass", "pass")):
            assert ask({**URL, "headers": {name: jh_pass.value(use)}}) == 200
            assert ask({**URL, "headers": {name: jh_pass.value(use) + "x"}}) == 401
            assert ask({**URL, "headers": {name: ""}}) == 401
        assert ask({**URL, "headers": {"x-jh-service-token": "a-test-secret"}}) == 200
        assert ask({**URL, "headers": {"x-jh-pass": jh_pass.value("key")}}) == 401


def test_runs_from_inside_aws_are_never_asked():
    with door():
        assert ask({"requestContext": {"eventType": "CONNECT", "routeKey": "$connect"}, "headers": {}}) == 401
        for kind in ("MESSAGE", "DISCONNECT"):                                # no headers after the opening, and none needed
            assert ask({"requestContext": {"eventType": kind, "routeKey": "$default"}}) == 200
        for event in ({}, None, {"source": "aws.events"}, {"Records": []}, {"action": "warm"}, []):
            assert ask(event) == 200


def test_off_and_watch_answer_everybody():
    for m in ("off", "watch"):
        with door(m):
            assert ask(URL) == 200


def test_without_the_secret_nobody_from_the_web_gets_in():
    kept, jh_pass._service_secret = jh_pass._service_secret, lambda: ""
    try:
        with door(secret=""):
            assert ask({**URL, "headers": {"x-jh-pass": "", "x-jh-door": "anything"}}) == 401
    finally:
        jh_pass._service_secret = kept


def test_an_unreadable_mode_only_watches_until_the_door_is_switched_on():
    """The site's own switch decides: once cloudflare's DEFAULT_MODE is "on", an engine that cannot read the mode shuts too."""
    front = re.search(r"DEFAULT_MODE = '(\w+)'", open(os.path.join(ROOT, "cloudflare/workers/justhodl-door/src/door-pass.js")).read())[1]
    assert door_guard.UNREAD == ("on" if front == "on" else "watch")
    kept = sys.modules.get("boto3")
    with door():
        door_guard._mode.update({"at": 0.0, "is": None})
        sys.modules["boto3"] = types.SimpleNamespace(client=lambda *a, **k: (_ for _ in ()).throw(RuntimeError("down")))
        try:
            assert door_guard.mode(now=100.0) == door_guard.UNREAD
        finally:
            sys.modules.pop("boto3")
            if kept is not None:
                sys.modules["boto3"] = kept
    assert json.loads(door_guard.refused()["body"])["error"] == "sign in"
