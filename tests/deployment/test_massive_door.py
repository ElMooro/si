"""The door: engines whose own file is another lane's get Massive's stand-in through their entry point.

Seven engines ask Massive with urllib and were left without the stand-in because their lambda_function.py is held byte
for byte by other lanes' ledgers.  Their config.json names massive_door.lambda_handler instead: one small module, the
same in every one of them, that puts the stand-in in place and hands the event to the engine's own handler.
"""
import glob
import hashlib
import importlib.util
import json
import os
import sys
import types
import urllib.request

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, os.path.join(ROOT, "aws", "shared"))
import massive_standin as ms          # noqa: E402

DOORED = ["justhodl-accumulation-radar", "justhodl-ai-chat", "justhodl-daily-report-v3", "justhodl-financial-secretary",
          "justhodl-stock-analyzer", "justhodl-symbol-dictionary", "justhodl-tape-reader"]
# asked Massive without the stand-in on 2026-12-02 and deliberately NOT given the door:
#   justhodl-portfolio-snapshot, justhodl-polygon-daily-snapshot   file what comes back as the provider's own bytes
#   justhodl-katlin            keeps coin bars in a bank of its own under Massive's name (a stand-in bar's volume is not Massive's)
#   justhodl-symdir            its own entry module, source/lists_door.py (the OTC list and no age limit on a list of names are
#                              its settings alone; tests/deployment/test_symdir_lists_door.py)
#   justhodl-signal-logger     already falls back to FMP
NOT_DOORED = ["justhodl-portfolio-snapshot", "justhodl-polygon-daily-snapshot", "justhodl-katlin", "justhodl-symdir", "justhodl-signal-logger"]


def door_path(engine):
    return os.path.join(ROOT, "aws", "lambdas", engine, "source", "massive_door.py")


def load(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def test_the_door_is_in_these_engines_and_no_other():
    found = sorted(p.split(os.sep)[-3] for p in glob.glob(os.path.join(ROOT, "aws", "lambdas", "*", "source", "massive_door.py")))
    assert found == DOORED, found
    for engine in NOT_DOORED:
        assert not os.path.exists(door_path(engine)), engine


def test_it_is_the_same_small_module_everywhere():
    bodies = {engine: open(door_path(engine), "rb").read() for engine in DOORED}
    assert len({hashlib.sha256(b).hexdigest() for b in bodies.values()}) == 1, "one door, copied: a change is made to all of them"
    src = bodies[DOORED[0]].decode("utf-8")
    assert "\x40" not in src and len(src.splitlines()) < 25
    assert "import massive_standin\n    massive_standin.install()\nexcept Exception" in src, "a door that cannot be put in place never stops the engine"
    assert "import lambda_function" in src and "return lambda_function.lambda_handler(event, context)" in src
    for word in ("urlopen", "boto3", "apiKey", "polygon_bankfirst", "os.environ"):
        assert word not in src, word


def test_each_engines_config_names_the_door_and_its_own_file_is_untouched():
    for engine in DOORED:
        folder = os.path.join(ROOT, "aws", "lambdas", engine)
        cfg = json.load(open(os.path.join(folder, "config.json"), encoding="utf-8"))
        # door_guard (2026-12-23, the site's sign-in) asks who is calling, then hands on to this same door
        assert cfg.get("handler") in ("massive_door.lambda_handler", "door_guard.massive_door") and cfg.get("update_handler") is True, engine
        own = open(os.path.join(folder, "source", "lambda_function.py"), encoding="utf-8", errors="replace").read()
        assert "\ndef lambda_handler(" in own, engine
        assert "massive_standin" not in own and "polygon_bankfirst" not in own, "%s: the door is the only way in" % engine
        assert engine not in ms.NEVER_INSTALL_IN, engine


def test_a_config_another_lanes_ledger_holds_is_reversed_exactly_for_that_ledger():
    """financial-secretary's config.json is in tests/fixtures/crypto-sentiment/edits.json: the older gate must still see
    the bytes it reviewed, through the recorded transition and nothing looser."""
    sys.path.insert(0, os.path.join(ROOT, "tests"))
    import massive_door_preservation as door
    import research_network_preservation as chain
    import sign_in_door_preservation as signed_in
    plans = json.load(open(os.path.join(ROOT, "tests", "fixtures", "massive-door", "transition.json"), encoding="utf-8"))["sources"]
    assert sorted(plans) == ["aws/lambdas/justhodl-financial-secretary/config.json"], "only a ledger-held config is recorded"
    for rel, plan in plans.items():
        now = signed_in.preceding_source(rel, open(os.path.join(ROOT, rel), encoding="utf-8").read())
        before = door.preceding_source(rel, now)
        assert hashlib.sha256(now.encode()).hexdigest() == plan["after_sha256"] and hashlib.sha256(before.encode()).hexdigest() == plan["before_sha256"]
        assert '"handler": "lambda_function.lambda_handler"' in before and "update_handler" not in before and "massive_door" not in before
        assert chain.preceding_source(rel) == before, "the older gates' chain reverses the door first"
        try:
            door.preceding_source(rel, now.replace('"update_handler": true', '"update_handler": true ', 1))
            raise AssertionError("an edit that is not the recorded one was let through")
        except AssertionError as exc:
            assert "let through" not in str(exc)
    other = os.path.join("aws", "lambdas", "justhodl-ai-chat", "config.json")
    assert door.preceding_source(other) == open(os.path.join(ROOT, other), encoding="utf-8").read(), "a file not recorded is left as it is"


def test_the_daily_reports_evidence_requests_are_left_to_massive():
    assert ms.LEAVE_IN == {"justhodl-daily-report-v3": ms.evidence_request}
    store = open(os.path.join(ROOT, "aws", "lambdas", "justhodl-daily-report-v3", "source", "daily_market_store.py"), encoding="utf-8").read()
    assert "{'Authorization': 'Bearer '+polygon_key}" in store, "the research lane asks with a header: that is what the rule reads"
    legacy = open(os.path.join(ROOT, "aws", "lambdas", "justhodl-daily-report-v3", "source", "lambda_function.py"), encoding="utf-8", errors="replace").read()
    assert "&apiKey={POLY_KEY}" in legacy and "Authorization" not in legacy, "the report's own numbers ask with the key in the address"


def test_it_puts_the_stand_in_in_place_and_hands_the_event_on():
    true_open = urllib.request.OpenerDirector.open
    kept = {k: sys.modules.get(k) for k in ("lambda_function", "massive_standin")}
    old = os.environ.get("AWS_LAMBDA_FUNCTION_NAME")
    try:
        ms.uninstall()
        engine = types.ModuleType("lambda_function")
        engine.lambda_handler = lambda event, context: {"engine": "answered", "event": event, "context": context}
        sys.modules["lambda_function"], sys.modules["massive_standin"] = engine, ms
        for fn, rule in (("justhodl-ai-chat", None), ("justhodl-daily-report-v3", ms.evidence_request)):
            os.environ["AWS_LAMBDA_FUNCTION_NAME"] = fn
            door = load("massive_door_under_test", door_path(fn))
            assert urllib.request.OpenerDirector.open is ms._open and ms._installed["done"] and ms._installed["leave"] is rule, fn
            assert door.lambda_handler({"q": 1}, "ctx") == {"engine": "answered", "event": {"q": 1}, "context": "ctx"}
            ms.uninstall()
            assert urllib.request.OpenerDirector.open is true_open
        sys.modules["massive_standin"] = None                      # the import fails: the engine still answers
        door = load("massive_door_under_test", door_path(DOORED[0]))
        assert urllib.request.OpenerDirector.open is true_open and door.lambda_handler({}, None)["engine"] == "answered"
    finally:
        ms.uninstall()
        urllib.request.OpenerDirector.open = true_open
        for k, v in kept.items():
            if v is None:
                sys.modules.pop(k, None)
            else:
                sys.modules[k] = v
        if old is None:
            os.environ.pop("AWS_LAMBDA_FUNCTION_NAME", None)
        else:
            os.environ["AWS_LAMBDA_FUNCTION_NAME"] = old


if __name__ == "__main__":
    tests = [v for k, v in sorted(globals().items()) if k.startswith("test_") and callable(v)]
    for fn in tests:
        fn()
    print("%d tests passed" % len(tests))
