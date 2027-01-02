import re
src = open("lab/p8.py").read()
exec(src[:src.index("end = time.time()")])
k = "data/boom-signs/record.json"
v = [x for x in s3.list_object_versions(Bucket=B, Prefix=k)["Versions"] if x["Key"] == k]
D = [dict(leaves(get(k, VersionId=x["VersionId"]))) for x in v[:4]]
for i in range(len(D) - 1):
    a, b = D[i + 1], D[i]
    o = [x for x in a if x in b and a[x] != b[x]]
    print(str(v[i + 1]["LastModified"])[:16], "->", str(v[i]["LastModified"])[:16], len(a), "values,", len(o), "differ;", len([x for x in o if "/then/" in x]), "of them 1998-2010:", [(x, a[x], b[x]) for x in o if "/then/" in x][:8])
