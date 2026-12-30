from common import *
sys.path.insert(0, "aws/lambdas/justhodl-fund-owners/source"); import fo_build as fo
# N-PORT Q3 2026: class of every bond by the rated funds that hold it
f = "/tmp/n.zip"; t0 = time.time(); s3.download_file(B, "sec-datasets/raw/nport/2026q3_nport.zip", f); print("dl", round(time.time() - t0))
z = zipfile.ZipFile(f); print([(i.filename, i.file_size) for i in z.infolist()])
for i in z.infolist():
    if i.filename.lower().endswith((".tsv", ".txt")): put("nport/head_" + i.filename.replace("/", "_"), z.open(i).read(3000))
hdr, rows = fo.rows_of(z, "SUBMISSION"); a, r, fd = (hdr.index(c) for c in ("ACCESSION_NUMBER", "REPORT_DATE", "FILING_DATE")); sub = {p[a]: (fo.d_iso(p[r]), fo.d_iso(p[fd])) for p in rows}
hdr, rows = fo.rows_of(z, "REGISTRANT"); a, n = hdr.index("ACCESSION_NUMBER"), hdr.index("REGISTRANT_NAME"); c = hdr.index("CIK"); reg = {p[a]: (p[n], p[c]) for p in rows}
hdr, rows = fo.rows_of(z, "FUND_REPORTED_INFO"); a, n, s, na = (hdr.index(c) for c in ("ACCESSION_NUMBER", "SERIES_NAME", "SERIES_ID", "NET_ASSETS"))
best = {}
for p in rows:
    if p[a] not in sub: continue
    sid = p[s].strip() or "N:" + p[n].strip().upper() + "|" + reg.get(p[a], ("", ""))[1]
    k = (sub[p[a]][0] or "", sub[p[a]][1] or "", p[a])
    if sid not in best or k > best[sid][0]: best[sid] = (k, p[n], reg.get(p[a], ("", ""))[0], p[na])
acc = {v[0][2]: sid for sid, v in best.items()}
hdr, rows = fo.rows_of(z, "FUND_REPORTED_HOLDING"); print(hdr)
ix = {c: hdr.index(c) for c in hdr}
import pickle, collections
debt = {}   # sid -> list of (cusip, pct, name, title, cat, issuer type)
cats = collections.Counter(); N = 0
for p in rows:
    sid = acc.get(p[ix["ACCESSION_NUMBER"]])
    if sid is None: continue
    N += 1; cat = p[ix["ASSET_CAT"]]; cats[(cat, p[ix["ISSUER_TYPE"]])] += 1
    if cat in ("DBT", "LON", "ABS-CBDO", "ABS-O", "ABS-MBS", "ABS-APCP", "SN"):
        debt.setdefault(sid, []).append((p[ix["ISSUER_CUSIP"]].strip().upper(), p[ix["PERCENTAGE"]], p[ix["ISSUER_NAME"]][:40], p[ix["ISSUER_TITLE"]][:50], cat, p[ix["ISSUER_TYPE"]]))
print("rows", N, cats.most_common(40), round(time.time() - t0))
os.makedirs(OUT + "/nport", exist_ok=True)
import gzip as g
want = {}
for sid, L in debt.items():
    corp = sum(float(x[1] or 0) for x in L if x[4] in ("DBT", "LON", "ABS-CBDO"))
    if corp > 15: want[sid] = L
print("funds with debt >15%", len(want))
pickle.dump({"best": best, "want": want}, g.open(OUT + "/nport/debt.pkl.gz", "wb", 5)); print("size", os.path.getsize(OUT + "/nport/debt.pkl.gz"))
