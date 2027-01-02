import boto3, json, gzip, time, datetime as dt
s3, logs, sc = (boto3.client(x, region_name="us-east-1") for x in ("s3", "logs", "scheduler"))
B = "justhodl-dashboard-live"
DOCS = {"new-orders": ["data/new-orders.json", "data/new-orders/history.json"], "leading-indicators": ["data/leading-indicators.json"], "boom-signs": ["data/boom-signs.json"], "spx-direction": ["data/sp500-direction.json"]}
T0 = dt.datetime(2027, 1, 2, 1, 6, 20, tzinfo=dt.timezone.utc)
def leaves(x, at=""):
    if isinstance(x, dict):
        for k, v in x.items(): yield from leaves(v, at + "/" + str(k))
    elif isinstance(x, list):
        for i, v in enumerate(x): yield from leaves(v, at + "/" + str(i))
    else: yield at, x
def get(k, **a):
    b = s3.get_object(Bucket=B, Key=k, **a)["Body"].read()
    return json.loads(gzip.decompress(b) if b[:2] == b"\x1f\x8b" else b)
end = time.time() + 420
def done(j):
    try: return get("daily-jobs-bank/v1/done/%s.json" % j)
    except Exception as e: return None
while time.time() < end and not all(done(j) for j in DOCS): time.sleep(15)
print(dt.datetime.now(dt.timezone.utc))
for j in DOCS:
    print("==", j, done(j))
    try: ev = [e["message"].rstrip() for e in logs.filter_log_events(logGroupName="/aws/lambda/justhodl-" + j, startTime=int(T0.timestamp() * 1000)).get("events", [])]
    except Exception as e: ev = [str(e)[:200]]
    for e in ev[-25:]: print("   ", e[:230])
    for k in DOCS[j]:
        v = s3.list_object_versions(Bucket=B, Prefix=k).get("Versions", [])
        v = [x for x in v if x["Key"] == k]
        new = [x for x in v if x["LastModified"] >= T0]; old = [x for x in v if x["LastModified"] < T0]
        print("  ", k, "versions", len(v), "new", len(new), [str(x["LastModified"])[:19] for x in v[:3]])
        if new and old:
            a, b = dict(leaves(get(k, VersionId=old[0]["VersionId"]))), dict(leaves(get(k, VersionId=new[0]["VersionId"])))
            both = [x for x in a if x in b]; num = lambda q: isinstance(q, (int, float))
            other = [x for x in both if not (a[x] == b[x] or num(a[x]) and num(b[x]) and abs(a[x] - b[x]) <= 1e-6 * max(1, abs(a[x])))]
            print("   values %d -> %d, %d differ: %s" % (len(a), len(b), len(other), [(x, str(a[x])[:40], str(b[x])[:40]) for x in other[:12]]))
print([x["Name"] for p in ("justhodl-new", "justhodl-lead", "justhodl-boom", "justhodl-spx-d", "justhodl-chart-c") for x in sc.list_schedules(NamePrefix=p)["Schedules"]])
