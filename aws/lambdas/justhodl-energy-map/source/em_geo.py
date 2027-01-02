"""em_geo - the lower-48 states outline for the energy map: a shapefile reader for the Census Bureau's cartographic boundary file
(public domain), an Albers equal-area projection and a simplifier, all pure Python (no I/O, no clock)."""
from __future__ import annotations

import io
import math
import struct
import zipfile

SKIP = {"AK", "HI", "PR", "VI", "GU", "AS", "MP"}
P1, P2, P0, L0 = math.radians(29.5), math.radians(45.5), math.radians(37.5), math.radians(-96.0)
_N = (math.sin(P1) + math.sin(P2)) / 2
_C = math.cos(P1) ** 2 + 2 * _N * math.sin(P1)
_R0 = math.sqrt(_C - 2 * _N * math.sin(P0)) / _N
W, H = 960, 600


def albers(lon, lat):
    p, l = math.radians(lat), math.radians(lon)
    rho = math.sqrt(max(0.0, _C - 2 * _N * math.sin(p))) / _N
    th = _N * (l - L0)
    return rho * math.sin(th), _R0 - rho * math.cos(th)


def dbf_records(raw):
    """[{field: value}] from a dBASE file"""
    n, hlen, rlen = struct.unpack("<IHH", raw[4:12])
    fields, pos = [], 32
    while raw[pos] != 0x0D:
        name = raw[pos:pos + 11].split(b"\0")[0].decode("latin-1")
        fields.append((name, raw[pos + 16]))
        pos += 32
    out = []
    for i in range(n):
        rec = raw[hlen + i * rlen: hlen + (i + 1) * rlen]
        p, row = 1, {}
        for name, ln in fields:
            row[name] = rec[p:p + ln].decode("latin-1").strip()
            p += ln
        out.append(row)
    return out


def shp_polygons(raw):
    """[[ring of (lon, lat)], ...] per record from a polygon shapefile"""
    out, pos = [], 100
    while pos + 8 <= len(raw):
        clen = struct.unpack(">I", raw[pos + 4:pos + 8])[0] * 2
        body = raw[pos + 8:pos + 8 + clen]
        pos += 8 + clen
        if len(body) < 44 or struct.unpack("<i", body[:4])[0] != 5:
            out.append([])
            continue
        nparts, npts = struct.unpack("<ii", body[36:44])
        parts = list(struct.unpack("<%di" % nparts, body[44:44 + 4 * nparts]))
        base = 44 + 4 * nparts
        pts = [struct.unpack("<dd", body[base + 16 * k: base + 16 * k + 16]) for k in range(npts)]
        parts.append(npts)
        out.append([pts[parts[i]:parts[i + 1]] for i in range(nparts)])
    return out


def states_from_zip(blob):
    """{state code: [rings]} for the lower 48 and DC from cb_YYYY_us_state_20m.zip"""
    z = zipfile.ZipFile(io.BytesIO(blob))
    shp = next(n for n in z.namelist() if n.endswith(".shp"))
    dbf = next(n for n in z.namelist() if n.endswith(".dbf"))
    recs, polys = dbf_records(z.read(dbf)), shp_polygons(z.read(shp))
    out = {}
    for rec, rings in zip(recs, polys):
        code = rec.get("STUSPS") or rec.get("STUSAB")
        if code and code not in SKIP and rings:
            out[code] = rings
    return out


def _dp(pts, tol):
    if len(pts) < 3:
        return pts
    keep = [False] * len(pts)
    keep[0] = keep[-1] = True
    stack = [(0, len(pts) - 1)]
    while stack:
        a, b = stack.pop()
        (x1, y1), (x2, y2) = pts[a], pts[b]
        dx, dy = x2 - x1, y2 - y1
        L = math.hypot(dx, dy) or 1e-12
        best, idx = 0.0, None
        for i in range(a + 1, b):
            d = abs(dy * (pts[i][0] - x1) - dx * (pts[i][1] - y1)) / L
            if d > best:
                best, idx = d, i
        if idx is not None and best > tol:
            keep[idx] = True
            stack += [(a, idx), (idx, b)]
    return [p for p, k in zip(pts, keep) if k]


class Frame:
    """fits projected lower-48 coordinates into a W x H box"""

    def __init__(self, states):
        xs, ys = [], []
        for rings in states.values():
            for ring in rings:
                for lon, lat in ring:
                    x, y = albers(lon, lat)
                    xs.append(x)
                    ys.append(y)
        self.x0, self.x1, self.y0, self.y1 = min(xs), max(xs), min(ys), max(ys)
        self.k = min((W - 20) / (self.x1 - self.x0), (H - 20) / (self.y1 - self.y0))

    def xy(self, lon, lat):
        x, y = albers(lon, lat)
        return round(10 + (x - self.x0) * self.k, 1), round(H - 10 - (y - self.y0) * self.k, 1)


def outline(states, tol=0.9):
    """(frame, {state: svg path d}) with small islands dropped"""
    fr = Frame(states)
    paths = {}
    for code, rings in states.items():
        d = []
        for ring in rings:
            pts = [fr.xy(lon, lat) for lon, lat in ring]
            xs, ys = [p[0] for p in pts], [p[1] for p in pts]
            if (max(xs) - min(xs)) < 2 and (max(ys) - min(ys)) < 2:
                continue
            h = len(pts) // 2                       # a closed ring starts and ends on one point: simplify its two halves
            pts = _dp(pts[:h + 1], tol)[:-1] + _dp(pts[h:], tol)
            if len(pts) >= 4:
                d.append("M" + "L".join("%g,%g" % p for p in pts) + "Z")
        if d:
            paths[code] = "".join(d)
    return fr, paths
