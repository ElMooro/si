"""The public documents behind the pages, as they stand today, into the sealed result.  argv: list file, out"""
import boto3, gzip, sys, json
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor
s3=boto3.client('s3','us-east-1'); out=Path(sys.argv[2])/'docs'; out.mkdir(parents=True,exist_ok=True)
def one(k):
    try:
        o=s3.get_object(Bucket='justhodl-dashboard-live',Key=k); b=o['Body'].read()
        if b[:2]==b'\x1f\x8b': b=gzip.decompress(b)
        (out/k.replace('data/','',1).replace('/','__').replace('.gz','')).write_bytes(b); return k,len(b),str(o['LastModified'])[:16]
    except Exception as e: return k,'ERR',type(e).__name__+str(e)[:80]
with ThreadPoolExecutor(16) as p:
    for r in p.map(one,[l.strip() for l in open(sys.argv[1]) if l.strip()]): print(*r)
