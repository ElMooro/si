"""Public native breadth producer; legacy rolling-cache scoring is audit-only."""
try:  # the day Massive refuses, the warehouse answers in its place (aws/shared/polygon_bankfirst + massive_standin)
    from polygon_bankfirst import install as _polygon_bankfirst_install
    _polygon_bankfirst_install()
except Exception:  # noqa: BLE001 - the shim never blocks the engine
    pass
import json
import time
import boto3
from botocore.config import Config
from massive import get_massive_key
from breadth_research_store import run, now
from breadth_research_model import sessions, CONTRACT
import breadth_research_store as store

RATE_LIMITED = 'provider_http_429'
RETRY_LIMIT = 12           # more refusals than this is an outage, not a burst
RETRY_PAUSE = 15           # seconds for the provider's burst window to pass
_collect_once = store.collect


def collect(client, bucket, days, token, deadline, pause=time.sleep, **kw):
    """The store's collection, then the few sessions a burst was refused (429) asked for once more, in the same window.

    One missing session blanks every measure that needs an unbroken year (new highs, new lows, the advance-decline
    line). It lives here, not in the store: the store is a pinned compiler that other research checks by its hash."""
    found = _collect_once(client, bucket, days, token, deadline, **kw)
    refused = [day for day in days if found[day].get('error') == RATE_LIMITED]
    if 0 < len(refused) <= RETRY_LIMIT and time.monotonic()+RETRY_PAUSE+3*len(refused) < deadline:
        pause(RETRY_PAUSE)
        for day in refused:
            found.update(_collect_once(client, bucket, [day], token, deadline, **kw))
            pause(1)
    return found


store.collect = collect    # run() below collects through it


def lambda_handler(event=None, context=None):
    # No event can enable legacy scoring, private account reads or notifications.
    event = event if isinstance(event, dict) else {}
    if event.get('validate_only') is True:
        return {'statusCode': 200, 'body': json.dumps({'validation_only': True, 'contract': CONTRACT,
            'reviewed_calendar_latest_session': sessions(now())[-1], 'published': False})}
    execution_id = getattr(context, 'aws_request_id', None)
    if not execution_id: raise ValueError('AWS execution identity required')
    request_id = event.get('request_id', execution_id)
    remaining = context.get_remaining_time_in_millis()/1000
    result = run(boto3.client('s3', region_name='us-east-1', config=Config(connect_timeout=5, read_timeout=30,
        retries={'max_attempts': 2}, max_pool_connections=8, tcp_keepalive=True)),
        'justhodl-dashboard-live', request_id, execution_id, get_massive_key, remaining)
    return {'statusCode': 200 if result['status'] == 'complete' else 202 if result['status'] == 'running' else 500,
        'body': json.dumps(result)}
