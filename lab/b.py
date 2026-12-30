from common import *
for y in ("2026q3",):
    z = zipfile.ZipFile(io.BytesIO(s3.get_object(Bucket=B, Key="sec-datasets/raw/ncen/%s_ncen.zip" % y)["Body"].read()))
    print([(i.filename, i.file_size) for i in z.infolist()][:60])
    for i in z.infolist():
        if "FUND_REPORTED" in i.filename.upper() or "CLOSED" in i.filename.upper() or "SUBMISSION" in i.filename.upper() or "REGISTRANT" == i.filename.upper()[:10] or "SHARES" in i.filename.upper(): put("ncen/" + i.filename, z.open(i).read(60000))
u = "https://www.sec.gov/files/dera/data/mutual-fund-prospectus-risk/return-summary-data-sets/2026q3_rr1.zip"
try:
    b = get(u, SEC, 120); z = zipfile.ZipFile(io.BytesIO(b)); print("rr1", len(b), [(i.filename, i.file_size) for i in z.infolist()])
    for i in z.infolist(): put("rr1/" + i.filename, z.open(i).read(200000))
    import collections
    f = io.TextIOWrapper(z.open("num.tsv"), encoding="utf-8", errors="replace"); h = f.readline().rstrip("\n").split("\t"); print(h); c = collections.Counter(); ex = []
    for l in f:
        p = l.rstrip("\n").split("\t"); c[p[1]] += 1
        if "xpensesOverAssets" in p[1] and len(ex) < 30: ex.append(p)
    print(c.most_common(60)); print(ex)
except Exception as e: print("rr1", repr(e))
for n, u in (("sc", "https://www.sec.gov/files/investment/data/other/investment-company-series-class-information/investment-company-series-class-2026.csv"), ("sc2", "https://www.sec.gov/files/investment/data/other/investment-company-series-and-class-information/investment_company_series_class_2026.csv")):
    try: x = get(u, SEC); print(n, len(x), x[:600]); put("web/%s.csv" % n, x[:3000000])
    except Exception as e: print(n, e)
try: x = get("https://www.sec.gov/about/opendatasetsshtmlinvestment_company", SEC); print(re.findall(rb'href="([^"]*series[^"]*csv)"', x)[:5])
except Exception as e: print("oc", e)
