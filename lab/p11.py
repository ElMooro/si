src = open("lab/p8.py").read()
exec(src[:src.index("end = time.time()")])
for e in logs.filter_log_events(logGroupName="/aws/lambda/justhodl-boom-signs", startTime=int(dt.datetime(2027,1,2,2,15,tzinfo=dt.timezone.utc).timestamp() * 1000))["events"]: print(e["message"].rstrip()[:1500])
k = "data/boom-signs/record.json"
v = [x for x in s3.list_object_versions(Bucket=B, Prefix=k)["Versions"] if x["Key"] == k][:5]
D = [dict(leaves(get(k, VersionId=x["VersionId"]))) for x in v]
for i in range(1, len(D)): print(str(v[i]["LastModified"])[:16], "against the newest:", sum(D[i].get(x) != D[0].get(x) for x in D[0]), "differ")
print({k: v for k, v in D[0].items() if "/then" in k and D[1].get(k) != v})
