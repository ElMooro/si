"""The sign-in door at an engine's own web address (Khalid, 2026-12-23: "Yes, add a sign-in").

Some engines answer at an address of their own (a Function URL or an API gateway), which anybody could ask. With this
module as the entry point, a request from the web is handed to the engine only when it says who it is, the same way as
at the proxies: X-JH-Door (one of our Workers), X-JH-Pass (one of our engines) or X-JH-Service-Token. A run started
inside AWS (a schedule, another engine, a test) never comes through the web and is handed on as it is.

config.json:  "handler": "door_guard.lambda_function"      the engine's own lambda_function.lambda_handler answers
              "handler": "door_guard.massive_door"         an engine that already starts through another module

The mode is SSM /justhodl/door/mode (off / watch / on), read at most once a minute and written by the "Site sign-in
door" workflow together with the Workers' own switch. Unreadable: the last mode this copy saw, else UNREAD, which only
watches for as long as the site's door is off and becomes "on" when the door is switched on.
To take it out: the handler in config.json back to what it was."""
import hmac
import importlib
import json
import os
import re
import time

import jh_pass

MODE_PARAM = "/justhodl/door/mode"
UNREAD = "watch"
_mode = {"at": 0.0, "is": None}


def mode(now=None):
    now = time.time() if now is None else now
    if _mode["is"] and now - _mode["at"] < 60:
        return _mode["is"]
    try:
        import boto3
        got = boto3.client("ssm", region_name="us-east-1").get_parameter(Name=MODE_PARAM)["Parameter"]["Value"].strip()
        _mode.update({"at": now, "is": got if got in ("off", "watch", "on") else UNREAD})
    except Exception as exc:  # noqa: BLE001
        print("[door] mode not read: %s" % type(exc).__name__)
        _mode["at"] = now - 50
        _mode["is"] = _mode["is"] or UNREAD
    return _mode["is"]


def from_the_web(event):
    if not isinstance(event, dict):
        return False
    ctx = event.get("requestContext")
    if isinstance(ctx, dict) and ctx.get("eventType"):                       # a push channel: asked once, when it opens
        return ctx["eventType"] == "CONNECT"
    return isinstance(ctx, dict) and ("http" in ctx or "httpMethod" in ctx or "httpMethod" in event or "routeKey" in event)


def known(event):
    given = {str(k).lower(): str(v) for k, v in (event.get("headers") or {}).items()}
    for name, use in (("x-jh-door", "key"), ("x-jh-pass", "pass"), ("x-jh-service-token", None)):
        if given.get(name):
            want = jh_pass.value(use) if use else jh_pass._service_secret()
            if want and hmac.compare_digest(given[name].encode(), want.encode()):
                return True
    return False


def caller(event):
    """What kind of caller, for the log while watching: the site it says it comes from and its program, never an address."""
    given = {str(k).lower(): str(v) for k, v in (event.get("headers") or {}).items()}
    return "%s | %s" % (re.sub(r"^https?://", "", given.get("origin") or given.get("referer") or "-")[:40], re.sub(r"[\d.]+", "#", given.get("user-agent") or "-")[:60])


def refused():
    return {"statusCode": 401, "headers": {"Content-Type": "application/json", "Cache-Control": "no-store"},
            "body": json.dumps({"error": "sign in", "reason": "This is a personal website for personal use."})}


def _entry(module):
    def handler(event, context):
        if from_the_web(event) and not known(event):
            now = mode()
            if now == "on":
                return refused()
            if now == "watch":
                print("[door] would be refused: " + caller(event))
        return importlib.import_module(module).lambda_handler(event, context)
    return handler


def __getattr__(name):
    if name.startswith("_"):
        raise AttributeError(name)
    return _entry(name)


# Import the engine while the copy starts, as Lambda itself would.
_inner = os.environ.get("_HANDLER", "").partition("door_guard.")[2]
if _inner:
    importlib.import_module(_inner)
