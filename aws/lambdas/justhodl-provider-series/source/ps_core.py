"""ps_core - rules shared by justhodl-provider-series (writer) and justhodl-symdir provider_series.py (reader).

Keep this file byte-identical in both places (tests/run_tests.py checks it).

Ids: lib:<provider>/<series id>, e.g. lib:fhfa-hpi/US_SA, lib:nyfed-hhdc/P3_TOTAL.
Store (all under data/library/x/):
  index.json                       public: every provider -> series, shards, categories, status, built_at
  search.json.gz                   rows [id, name, unit, freq, first, last, n, category id, provider]
  <provider>/list.json.gz          {"provider", "rows": [[id, name, 's', unit, freq, first, last, n, category id, category name]]}
  <provider>/s/<k>.json.gz         {id: {n name, u unit, f freq, o [[date, value], ...]}}; k = shard_of(id, shards)
"""
import hashlib
import re

ROOT = "data/library/x/"
PREFIX = "lib:"
POINTS_PER_SHARD = 150000


def shard_of(sid, n):
    n = max(1, int(n or 1))
    return int(hashlib.sha1(str(sid).encode("utf-8")).hexdigest()[:8], 16) % n


def make_id(provider, local):
    return PREFIX + provider + "/" + re.sub(r"\s+", "_", str(local).strip())


def parse_id(sid):
    """lib:<provider>/<local> -> (provider, local); raises ValueError otherwise."""
    s = str(sid or "").strip()
    if not s.lower().startswith(PREFIX) or "/" not in s:
        raise ValueError("not a library id: %s" % s)
    prov, _, local = s[len(PREFIX):].partition("/")
    if not prov or not local:
        raise ValueError("not a library id: %s" % s)
    return prov.lower(), local


def slug(text):
    s = re.sub(r"[^a-z0-9]+", "-", str(text or "").lower()).strip("-")
    return s[:60] or "other"


def num(v):
    if v is None or v == "" or isinstance(v, bool):
        return None
    if isinstance(v, str):
        v = v.strip().replace(",", "")
        if v in ("", ".", "-", "NA", "N/A", "n/a", "na", "null", "None", "--"):
            return None
    try:
        x = float(v)
    except (TypeError, ValueError):
        return None
    return x if x == x and abs(x) != float("inf") else None


MONTHS = {m: i + 1 for i, m in enumerate(("jan", "feb", "mar", "apr", "may", "jun", "jul", "aug", "sep", "oct", "nov", "dec"))}


def iso(p):
    """Dates in the forms the stored files use -> YYYY-MM-DD (period start for months, quarters and years)."""
    s = str(p or "").strip()
    if not s:
        return None
    if re.fullmatch(r"\d{4}-\d{2}-\d{2}", s):
        return s
    if re.match(r"\d{4}-\d{2}-\d{2}[T ]", s):
        return s[:10]
    if re.fullmatch(r"\d{4}", s):
        return s + "-01-01"
    if re.fullmatch(r"\d{4}-\d{1,2}", s):
        y, m = s.split("-")
        return "%s-%02d-01" % (y, int(m))
    if re.fullmatch(r"\d{4}/\d{1,2}/\d{1,2}", s):
        y, m, d = s.split("/")
        return "%s-%02d-%02d" % (y, int(m), int(d))
    if re.fullmatch(r"\d{1,2}/\d{1,2}/\d{4}", s):
        m, d, y = s.split("/")
        return "%s-%02d-%02d" % (y, int(m), int(d))
    if re.fullmatch(r"\d{8}", s):
        return "%s-%s-%s" % (s[:4], s[4:6], s[6:])
    if re.fullmatch(r"\d{6}", s) and 1 <= int(s[4:]) <= 12:
        return "%s-%s-01" % (s[:4], s[4:])
    m = re.fullmatch(r"(\d{4})[-\s]?Q([1-4])", s, re.I) or re.fullmatch(r"Q([1-4])[-\s]?(\d{4})", s, re.I)
    if m:
        y, q = (m.group(1), m.group(2)) if len(m.group(1)) == 4 else (m.group(2), m.group(1))
        return "%s-%02d-01" % (y, (int(q) - 1) * 3 + 1)
    m = re.fullmatch(r"(\d{4})[-\s]?M(\d{1,2})", s, re.I)
    if m:
        return "%s-%02d-01" % (m.group(1), int(m.group(2)))
    m = re.fullmatch(r"(\d{4})[-\s]?H([12])", s, re.I)
    if m:
        return "%s-%02d-01" % (m.group(1), 1 if m.group(2) == "1" else 7)
    m = re.fullmatch(r"([A-Za-z]{3})[a-z]*[-\s]?(\d{4})", s)
    if m and m.group(1).lower() in MONTHS:
        return "%s-%02d-01" % (m.group(2), MONTHS[m.group(1).lower()])
    m = re.fullmatch(r"(\d{4})[-\s]?([A-Za-z]{3})[a-z]*", s)
    if m and m.group(2).lower() in MONTHS:
        return "%s-%02d-01" % (m.group(1), MONTHS[m.group(2).lower()])
    return None


def clean_obs(points):
    """[[date, value], ...] or [{date|d|period|time, value|v}, ...] -> sorted unique [[YYYY-MM-DD, float]]."""
    out = {}
    for p in points or []:
        if isinstance(p, dict):
            d = p.get("date") or p.get("d") or p.get("period") or p.get("time") or p.get("x")
            v = p.get("value") if "value" in p else p.get("v", p.get("y"))
        elif isinstance(p, (list, tuple)) and len(p) >= 2:
            d, v = p[0], p[1]
        else:
            continue
        dd, vv = iso(d), num(v)
        if dd and vv is not None:
            out[dd] = vv
    return [[k, out[k]] for k in sorted(out)]


def shards_for(points_total):
    return max(1, -(-int(points_total or 0) // POINTS_PER_SHARD))
