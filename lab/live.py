import sys, json, time, boto3
from botocore.config import Config
from pathlib import Path
OUT = Path(sys.argv[1]); l = boto3.client('lambda', 'us-east-1', config=Config(read_timeout=880, retries={'max_attempts': 0})); s3 = boto3.client('s3', 'us-east-1'); B = 'justhodl-dashboard-live'
f = l.get_function_configuration(FunctionName='justhodl-whats-hot'); print(f['LastModified'], f['MemorySize'], f['Timeout'], f['LastUpdateStatus'])
k = 'whats-hot-bank/v1/press/2026-12-31.json.gz'; old = s3.get_object(Bucket=B, Key=k)['Body'].read(); s3.delete_object(Bucket=B, Key=k)      # my own file: the engine must fetch the day by itself
t = time.time(); r = l.invoke(FunctionName='justhodl-whats-hot', Payload=b'{}', LogType='Tail'); print(round(time.time() - t), r.get('FunctionError'), r['Payload'].read()[:600])
import base64; print(base64.b64decode(r['LogResult']).decode()[-500:])
try: s3.head_object(Bucket=B, Key=k); print('day fetched again')
except Exception: s3.put_object(Bucket=B, Key=k, Body=old, ContentType='application/gzip', CacheControl='no-store'); print('put back')
d = json.loads(s3.get_object(Bucket=B, Key='data/whats-hot.json')['Body'].read()); print(d['generated_at'], d['run'], d['mentions']['headlines'], d['mentions']['stocks']['top'][0]['n'], [x['t'] for x in d['flows']['stocks']['w']['funds_in']][:6])
(OUT / 'data__whats-hot.json').write_text(json.dumps(d))
s = boto3.client('scheduler', 'us-east-1').get_schedule(Name='justhodl-whats-hot-daily'); print(s['ScheduleExpression'], s['State'])
