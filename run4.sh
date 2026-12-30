pip install -q playwright >/dev/null 2>&1
cd si; python3 aws/ops/STAGED/ops_19703_market_cycle_dates.py; echo "EXIT $?"
python3 - <<'P'
import boto3,json,gzip
s=boto3.client('s3',region_name='us-east-1'); B='justhodl-dashboard-live'
def g(k):
    b=s.get_object(Bucket=B,Key=k)['Body'].read(); return json.loads(gzip.decompress(b) if b[:2]==b'\x1f\x8b' else b)
d=g('data/market-cycle.json'); json.dump({'doc':d,'ones':{x['id']:g('data/market-cycle/a/%s.json'%x['id']) for x in d['rows']}},open('../out/live.json','w'))
P
