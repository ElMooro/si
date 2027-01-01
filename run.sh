export PYTHONPATH=si/aws/shared PYTHONUNBUFFERED=1
mkdir -p out/d
(pip install -q playwright && python -m playwright install --with-deps chromium) > out/pw.txt 2>&1
RO_SHOTS=$PWD/out/d timeout 1000 python si/aws/ops/STAGED/ops_19763_risk_on_off_crises_proof.py 2>&1 | cut -c1-1600
python - <<'P' 2>&1 | cut -c1-900
import boto3, gzip, json
b = boto3.client("s3").get_object(Bucket="justhodl-dashboard-live", Key="data/moves.json")["Body"].read(); d = json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)
def find(x):
    if isinstance(x, dict):
        if x.get("id") == "riskon": return x
        x = x.values()
    if isinstance(x, (list, type({}.values()))):
        for y in x:
            r = find(y)
            if r: return r
print("moves", list(d)[:12], json.dumps(find(d))[:600])
P
