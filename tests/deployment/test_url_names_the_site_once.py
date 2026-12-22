"""Khalid, Dec 22 2026: "Check my system for bugs and mistakes and stale data and fix them".

The tax plan, wealth plan and options flow pages got no answer from their engines: the engine's address and its code both named the
site that may read it, and a browser refuses an answer that names it twice."""
import os
import re
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
sys.path.insert(0, os.path.join(ROOT, 'aws', 'shared'))
import url_cors

ANSWER = {'statusCode': 200, 'headers': {'Content-Type': 'application/json', 'Access-Control-Allow-Origin': '*', 'access-control-allow-methods': 'GET'}, 'body': '{}'}


def test_the_code_copy_goes_only_through_the_engines_own_address():
    h = url_cors.once(lambda event, context: ANSWER)
    web = {'requestContext': {'domainName': 'abc.lambda-url.us-east-1.on.aws', 'http': {'method': 'GET'}}}
    assert h(web, None)['headers'] == {'Content-Type': 'application/json'}
    assert h({'requestContext': {'domainName': 'api.justhodl.ai'}}, None) is ANSWER and h({}, None) is ANSWER and h() is ANSWER
    assert len(ANSWER['headers']) == 3
    assert url_cors.once(lambda e, c: 'text')(web, None) == 'text'


def test_every_engine_a_page_calls_at_its_own_address_names_the_site_once():
    text = lambda *p: open(os.path.join(ROOT, *p), encoding='utf-8').read()
    for fn in ('a2a-bus', 'wl-series-api', 'equity-research', 'edge-engine', 'options-flow', 'edgar-insiders', 'push-api', 'stock-screener',
               'tax-plan', 'wealth-plan', 'research-critique'):
        code = text('aws', 'lambdas', 'justhodl-' + fn, 'source', 'lambda_function.py')
        assert re.search(r'Access-Control-Allow-Origin', code), fn
        assert code.rstrip().endswith('lambda_handler = __import__("url_cors").once(lambda_handler)'), fn
