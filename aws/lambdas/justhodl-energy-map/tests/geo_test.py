import io, struct, sys, zipfile
import os
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "source"))
import em_geo as G

def make_zip(recs):
    # recs: [(code, [[(lon,lat),...]])]
    shp = io.BytesIO(); body_all = b""
    for i, (code, rings) in enumerate(recs):
        pts = [p for r in rings for p in r]; parts = []; k = 0
        for r in rings: parts.append(k); k += len(r)
        body = struct.pack("<i", 5) + struct.pack("<4d", 0, 0, 0, 0) + struct.pack("<ii", len(rings), len(pts)) + struct.pack("<%di" % len(parts), *parts) + b"".join(struct.pack("<dd", *p) for p in pts)
        body_all += struct.pack(">ii", i + 1, len(body) // 2) + body
    hdr = struct.pack(">i", 9994) + b"\0" * 20 + struct.pack(">i", (100 + len(body_all)) // 2) + struct.pack("<ii", 1000, 5) + b"\0" * 64
    shpb = hdr + body_all
    flen = 2
    dbf = struct.pack("<BBBBIHH", 3, 126, 1, 1, len(recs), 32 + 32 + 1, 1 + flen) + b"\0" * 20
    dbf += b"STUSPS".ljust(11, b"\0") + b"C" + b"\0" * 4 + bytes([flen]) + b"\0" * 15 + b"\x0d"
    for code, _ in recs: dbf += b" " + code.encode().ljust(flen)
    z = io.BytesIO(); zf = zipfile.ZipFile(z, "w"); zf.writestr("x.shp", shpb); zf.writestr("x.dbf", dbf); zf.close()
    return z.getvalue()

sq = lambda lon, lat, s: [(lon, lat), (lon + s, lat), (lon + s, lat + s), (lon, lat + s), (lon, lat)]
blob = make_zip([("TX", [sq(-106, 26, 10)]), ("ME", [sq(-71, 43, 4)]), ("AK", [sq(-160, 60, 5)])])
st = G.states_from_zip(blob)
assert set(st) == {"TX", "ME"}, st.keys()
fr, paths = G.outline(st)
assert set(paths) == {"TX", "ME"} and paths["TX"].startswith("M")
x, y = fr.xy(-70, 45)
assert 0 <= x <= G.W and 0 <= y <= G.H, (x, y)
tx = fr.xy(-100, 30)
assert tx[0] < x, (tx, x)       # west is left
print("geo ok", paths["ME"][:60])
