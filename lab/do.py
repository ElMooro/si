import sys, os, json, gzip, time, resource
sys.path.insert(0, 'lab/sp'); OUT = sys.argv[1]
import boto3, lambda_function as L
from botocore.config import Config
real = boto3.client('s3', config=Config(max_pool_connections=32))
class S3:
    def get_object(self, **k): return real.get_object(**k)
    def put_object(self, **k):
        p = os.path.join(OUT, 's3', k['Key']); os.makedirs(os.path.dirname(p), exist_ok=True); b = k['Body']; print(k['Key'], len(b)); open(p, 'wb').write(gzip.decompress(b))
t = time.time()
try: print(json.dumps(L.run(S3())))
except Exception as e: import traceback; traceback.print_exc()
print('seconds', time.time() - t, 'cpu', time.process_time(), 'MB', resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024)
m = json.loads(L.raw(real, 'data/strength-wide.json')); print(sum(1 for r in m['rows'] if r[8]))
