"""Native volatility research producer; HTTP reads, scheduled events publish."""
try:  # FRED first, the publisher's own number when FRED is missing or late (aws/shared/direct_stand_in)
    import direct_stand_in  # noqa: F401
except Exception:  # noqa: BLE001 - it never blocks the engine
    pass
import json
import boto3
from botocore.config import Config
from volatility_research_model import CONTRACT
from volatility_research_store import CURRENT,reader,run


def lambda_handler(event=None,context=None):
    event=event if isinstance(event,dict) else {}
    if event.get('validate_only') is True:
        return {'statusCode':200,'body':json.dumps({'validation_only':True,'contract':CONTRACT,'published':False})}
    client=boto3.client('s3',region_name='us-east-1',config=Config(connect_timeout=5,read_timeout=20,
        retries={'max_attempts':2},max_pool_connections=8,tcp_keepalive=True))
    bucket='justhodl-dashboard-live'
    if (event.get('requestContext') or {}).get('http') or event.get('httpMethod'):
        packet=json.loads(reader(client,bucket)(CURRENT))
        if packet.get('contract')!=CONTRACT:
            return {'statusCode':503,'body':json.dumps({'reason':'native_volatility_publication_unavailable'})}
        return {'statusCode':200,'headers':{'Content-Type':'application/json','Cache-Control':'no-store'},'body':json.dumps(packet)}
    execution_id=getattr(context,'aws_request_id',None)
    if not execution_id:raise ValueError('AWS execution identity required')
    from managed_secret import managed_secret
    credential=managed_secret(('FRED_KEY','FRED_API_KEY'),('/justhodl/fred/api-key',))
    result=run(client,bucket,event.get('request_id',execution_id),execution_id,credential,context.get_remaining_time_in_millis()/1000)
    return {'statusCode':200 if result['status']=='complete' else 202 if result['status']=='running' else 500,
            'body':json.dumps(result)}
