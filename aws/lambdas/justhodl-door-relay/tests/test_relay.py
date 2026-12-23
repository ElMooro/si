import json
import sys
import types
from pathlib import Path

ROOT = Path(__file__).resolve().parents[4]
sys.path[:0] = [str(ROOT / "aws/shared"), str(ROOT / "aws/lambdas/justhodl-door-relay/source")]
import os
os.environ["JH_SERVICE_TOKEN"] = "test-admin-secret-0123456789"


class Sns:
    def __init__(self):
        self.sent, self.subs = [], [{"SubscriptionArn": "arn:x", "Protocol": "email"}]

    def get_paginator(self, _):
        return types.SimpleNamespace(paginate=lambda **k: [{"Subscriptions": self.subs}])

    def publish(self, **k):
        self.sent.append(k)


import boto3  # noqa: E402
fake = Sns()
boto3.client = lambda *a, **k: fake
import lambda_function as fn  # noqa: E402
import jh_pass  # noqa: E402


def ask(body, key=None):
    return fn.lambda_handler({"requestContext": {}, "headers": {"X-JH-Door": jh_pass.value("key") if key is None else key}, "body": json.dumps(body)}, None)


def test_only_the_worker_may_ask():
    fake.sent.clear()
    assert ask({"op": "code", "code": "ABCD-EFGH"}, key="")["statusCode"] == 403
    assert ask({"op": "code", "code": "ABCD-EFGH"}, key=jh_pass.value("pass"))["statusCode"] == 403
    assert not fake.sent


def test_code_goes_out_once_and_only_as_a_code():
    fake.sent.clear()
    assert ask({"op": "code", "code": "http://x"})["statusCode"] == 400
    assert ask({"op": "code", "code": "ABCD-EFGH"})["statusCode"] == 200
    assert len(fake.sent) == 1 and "ABCD-EFGH" in fake.sent[0]["Message"]


def test_no_code_when_anybody_else_reads_the_topic():
    fake.sent.clear()
    fake.subs.append({"SubscriptionArn": "arn:y", "Protocol": "email"})
    try:
        assert ask({"op": "code", "code": "ABCD-EFGH"})["statusCode"] == 503
        assert fn.lambda_handler({"ping": True}, None)["can_send"] is False
    finally:
        fake.subs.pop()
    assert not fake.sent


def test_pass_only_to_our_own_addresses():
    for url in ("https://justhodl.ai/data/x.json", "https://justhodl-data-proxy.raafouis.workers.dev/series?id=a", "https://api.justhodl.ai/agent/bea"):
        assert list(jh_pass.headers(url)) == ["X-JH-Pass"]
    assert list(jh_pass.headers("https://justhodl-dashboard-live.s3.amazonaws.com/data/x.json")) == ["Referer"]
    for url in ("https://justhodl.ai.evil.example/", "https://example.com/?u=https://justhodl.ai/", "http://justhodl.ai/", "https://evil-justhodl.ai/", "https://other.s3.amazonaws.com/x"):
        assert jh_pass.headers(url) == {}


def test_every_opener_carries_it_and_a_redirect_does_not():
    import urllib.request
    got = {}

    class Catch(urllib.request.BaseHandler):
        handler_order = 1

        def https_open(self, req):
            got.update(dict(req.header_items()))
            raise OSError("stop")
    op = urllib.request.build_opener(Catch)
    for target in ("https://justhodl.ai/data/x.json", urllib.request.Request("https://justhodl.ai/data/x.json", headers={"User-Agent": "e"})):
        got.clear()
        try:
            op.open(target)
        except OSError:
            pass
        assert got.get("X-jh-pass") == jh_pass.value("pass")
    r = urllib.request.Request("https://justhodl.ai/a")
    try:
        op.open(r)
    except OSError:
        pass
    assert "X-jh-pass" not in r.headers and "X-jh-pass" in r.unredirected_hdrs


def test_same_values_as_the_workers():
    import subprocess
    js = ("import(process.argv[1]).then(async m=>{const k=await m.doorKeys({ADMIN_TOKEN:'test-admin-secret-0123456789'});console.log(JSON.stringify(k))})")
    src = (ROOT / "cloudflare/workers/justhodl-data-proxy/src/door-pass.js").read_bytes()
    import base64
    out = subprocess.run(["node", "-e", js, "data:text/javascript;base64," + base64.b64encode(src).decode()], capture_output=True, text=True, check=True).stdout
    assert json.loads(out) == {k: jh_pass.value(k) for k in ("key", "pass", "bucket")}
