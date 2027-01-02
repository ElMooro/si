"""walk - find the time series inside a provider's stored JSON or CSV files without a reader written for each file.

JSON shapes it recognises (anywhere in the document):
  * [[date, value], ...]                                    one series
  * {"d": [dates], "v": [values]} (also dates/values, t/v, x/y)   one series
  * {date: value, ...}                                      one series
  * {date: {field: value, ...}, ...}                        a series per field (nested lists of named records too)
  * [{<date key>: date, field: value, ...}, ...]            a series per field
  * a list of dates (months, dates, quarters, ...) beside lists of numbers of the same length (also deeper down)
CSV shapes: long (a date column, then a column per series) and wide (a row per series, a column per year or month).
Every series keeps the path to it as its name, so nothing is renamed or guessed.
"""
import csv
import hashlib
import io
import re
import zipfile

import ps_core as P

DATE_KEYS = {"date", "d", "m", "q", "p", "t", "period", "month", "week_ending", "week", "time", "x", "day", "quarter", "year", "yr",
             "fecha", "observation_date", "as_of", "asof", "tr_yr", "ref_date", "obs_date", "time_period", "reportdate", "rptdate"}
LIST_DATES = ("months", "dates", "periods", "quarters", "weeks", "days", "years", "index", "time", "t", "d", "x")
LABEL_KEYS = ("name", "titulo", "title", "label", "key", "id", "idSerie", "code", "symbol", "country", "region")
MAX_SERIES = 60000


def date_key(k):
    kl = str(k).lower()
    return kl in DATE_KEYS or kl.endswith(("_date", "date", "_yr", "_year", "_month", "_period", "_week", "_ending"))


def as_date(v, key_ok=True):
    if isinstance(v, bool) or v is None:
        return None
    if isinstance(v, (int, float)):
        if not key_ok:
            return None
        v = str(int(v)) if float(v).is_integer() else None
        if v is None:
            return None
    s = str(v).strip()
    if len(s) > 32:
        return None
    d = P.iso(s)
    if d and "1700" <= d[:4] <= "2100" and valid(d):
        return d
    return None


def valid(d):
    from datetime import date
    try:
        date(int(d[:4]), int(d[5:7]), int(d[8:10]))
        return True
    except (ValueError, TypeError):
        return False


KNOWN = {"T2M": "Temperature at 2 metres", "PRECTOTCORR": "Precipitation", "T2M_MAX": "Highest temperature", "T2M_MIN": "Lowest temperature",
         "btc": "Bitcoin", "eth": "Ether", "yoy": "change on a year earlier", "trn": "trillion yuan", "pp": "percentage points",
         "usd": "US dollars", "dram": "DRAM", "nand": "NAND", "oer": "Owners' equivalent rent", "cpi": "Consumer prices"}


def pretty(s):
    s = str(s)
    if s in KNOWN:
        return KNOWN[s]
    s = " ".join(KNOWN.get(w, KNOWN.get(w.lower(), w)) if (w in KNOWN or w.lower() in ("btc", "eth", "yoy", "trn", "pp", "usd", "dram", "nand", "oer", "cpi")) else w
                 for w in s.replace("_", " ").replace("-", " ").split())
    return (s[:1].upper() + s[1:]) if s else s


def make_local(parts):
    loc = ".".join(re.sub(r"[^A-Za-z0-9]+", "-", str(p)).strip("-") or "x" for p in parts if str(p) != "")
    if len(loc) > 110:
        loc = loc[:96] + "~" + hashlib.sha1(loc.encode()).hexdigest()[:10]
    return loc or "series"


def freq_of(obs):
    if len(obs) < 3:
        return None
    from datetime import date
    try:
        ds = [date(int(o[0][:4]), int(o[0][5:7]), int(o[0][8:10])) for o in obs[-60:]]
    except (ValueError, TypeError):
        return None
    gaps = sorted((b - a).days for a, b in zip(ds, ds[1:]))
    g = gaps[len(gaps) // 2]
    return "D" if g <= 4 else "W" if g <= 10 else "M" if g <= 40 else "Q" if g <= 100 else "S" if g <= 200 else "A"


def _label(rec, i):
    for k in LABEL_KEYS:
        v = rec.get(k)
        if isinstance(v, (str, int)) and str(v).strip():
            return str(v).strip()
    return str(i)


def flatten(rec, prefix=(), out=None, depth=0):
    """Numbers inside one record -> {path tuple: value}; lists of named records keep their names."""
    out = {} if out is None else out
    if depth > 4:
        return out
    for k, v in rec.items():
        if isinstance(v, bool) or v is None:
            continue
        if isinstance(v, (int, float)):
            out[prefix + (k,)] = v
        elif isinstance(v, str):
            x = P.num(v) if re.fullmatch(r"\s*-?[\d,]*\.?\d+(e-?\d+)?\s*", v) else None
            if x is not None and not date_key(k):
                out[prefix + (k,)] = x
        elif isinstance(v, dict):
            flatten(v, prefix + (k,), out, depth + 1)
        elif isinstance(v, list) and v and all(isinstance(x, dict) for x in v[:50]):
            for i, x in enumerate(v[:400]):
                flatten(x, prefix + (k, _label(x, i)), out, depth + 1)
    return out


class Found:
    def __init__(self, limit=MAX_SERIES, drop=()):
        self.items = {}
        self.limit = limit
        self.drop = set(drop)                      # fill values a source uses for "missing" (NASA POWER: -999)

    def add(self, path, obs, label_parts=None):
        if len(self.items) >= self.limit:
            return
        obs = [o for o in P.clean_obs(obs) if valid(o[0]) and o[1] not in self.drop]
        if len(obs) < 3:
            return
        key = make_local(path)
        if key in self.items and len(self.items[key][1]) >= len(obs):
            return
        self.items[key] = (tuple(label_parts or path), obs)


def _transpose(records, path, found):
    cols = {}
    for d, rec in records:
        for sub, v in flatten(rec).items():
            cols.setdefault(sub, []).append([d, v])
    for sub, obs in cols.items():
        found.add(path + sub, obs)


def _pick_date_key(items):
    sample = [x for x in items[:40] if isinstance(x, dict)]
    if not sample:
        return None
    keys = {}
    for x in sample:
        for k, v in x.items():
            ok = date_key(k)
            if as_date(v, key_ok=ok):
                keys[k] = keys.get(k, 0) + (2 if ok else 1)
    if not keys:
        return None
    k = max(keys, key=lambda z: (keys[z], date_key(z)))
    hits = sum(1 for x in sample if as_date(x.get(k), key_ok=date_key(k)))
    return k if hits >= 0.8 * len(sample) else None


def walk(obj, path=(), found=None, dates=None, depth=0):
    found = found if found is not None else Found()
    if depth > 9 or len(found.items) >= found.limit:
        return found
    if isinstance(obj, dict):
        if not obj:
            return found
        for dk, vk in (("d", "v"), ("dates", "values"), ("t", "v"), ("x", "y"), ("date", "value"), ("periods", "values")):
            if isinstance(obj.get(dk), list) and isinstance(obj.get(vk), list) and len(obj[dk]) == len(obj[vk]) and len(obj[dk]) >= 3:
                found.add(path, list(zip(obj[dk], obj[vk])))
                return found
        keys = list(obj)
        dated = [k for k in keys[:200] if as_date(k)]
        if len(keys) >= 3 and len(dated) >= 0.8 * min(len(keys), 200):
            vals = [obj[k] for k in keys if as_date(k)]
            if all(isinstance(v, (int, float, str)) or v is None for v in vals[:50]):
                found.add(path, [(k, obj[k]) for k in keys])
            elif any(isinstance(v, dict) for v in vals[:50]):
                _transpose([(as_date(k), obj[k]) for k in keys if isinstance(obj[k], dict) and as_date(k)], path, found)
            return found
        local_dates = dates
        for lk in LIST_DATES:
            v = obj.get(lk)
            if isinstance(v, list) and len(v) >= 3 and all(as_date(x, key_ok=True) for x in v[:5] + v[-5:]):
                local_dates = [as_date(x, key_ok=True) for x in v]
                break
        for k, v in obj.items():
            if k in LIST_DATES and local_dates is not dates and v is not None and isinstance(v, list) and len(v) == len(local_dates or []) and as_date((v or [None])[0], True):
                continue
            walk(v, path + (k,), found, local_dates, depth + 1)
        return found
    if isinstance(obj, list):
        if len(obj) < 2:
            return found
        if all(isinstance(x, (list, tuple)) and len(x) >= 2 for x in obj[:30]) and sum(1 for x in obj[:30] if as_date(x[0])) >= 0.8 * min(len(obj), 30):
            found.add(path, [(x[0], x[1]) for x in obj if isinstance(x, (list, tuple)) and len(x) >= 2])
            return found
        if dates and len(obj) == len(dates) and all(isinstance(x, (int, float)) or x is None or (isinstance(x, str) and P.num(x) is not None) for x in obj[:50]):
            found.add(path, list(zip(dates, obj)))
            return found
        if all(isinstance(x, dict) for x in obj[:30]):
            dk = _pick_date_key(obj)
            if dk:
                recs = []
                for x in obj:
                    if isinstance(x, dict):
                        d = as_date(x.get(dk), key_ok=date_key(dk))
                        if d:
                            recs.append((d, {k: v for k, v in x.items() if k != dk}))
                _transpose(recs, path, found)
                return found
            for i, x in enumerate(obj[:2000]):
                walk(x, path + (_label(x, i),), found, dates, depth + 1)
        return found
    return found


# ---------------------------------------------------------------- CSV
def _rows(text):
    head = text[:4000]
    delim = max((";", ",", "\t", "|"), key=lambda c: head.count(c))
    try:                                          # newline="": lines ending in a bare carriage return (Hong Kong's files) split too
        return [r for r in csv.reader(io.StringIO(text, newline=""), delimiter=delim)]
    except csv.Error:
        return [r for r in csv.reader(io.StringIO(text.replace("\r\n", "\n").replace("\r", "\n")), delimiter=delim)]


YEARISH = re.compile(r"^\s*(\d{4}([-/ ]?(Q[1-4]|M\d{1,2}|\d{1,2}|[A-Za-z]{3,9}))?|[A-Za-z]{3,9}[-\s]\d{4})\s*$")


def csv_series(text, path, found):
    rows = [r for r in _rows(text.lstrip("﻿")) if any(c.strip() for c in r)]
    if len(rows) < 3:
        return found
    # header: the first row with two or more non-empty cells
    hi = next((i for i, r in enumerate(rows[:30]) if sum(1 for c in r if c.strip()) >= 2), None)
    if hi is None:
        return found
    hdr = [c.strip() for c in rows[hi]]
    body = rows[hi + 1:]
    year_cols = [j for j, c in enumerate(hdr) if YEARISH.match(c) and as_date(c, True)]
    if len(year_cols) >= 3:                                         # wide: a row per series
        label_cols = [j for j in range(len(hdr)) if j not in year_cols]
        for r in body:
            lab = [r[j].strip() for j in label_cols if j < len(r) and r[j].strip()]
            if not lab:
                continue
            obs = [(as_date(hdr[j], True), r[j]) for j in year_cols if j < len(r)]
            found.add(path + tuple(lab), obs)
        return found
    dcol = next((j for j, c in enumerate(hdr) if date_key(c)), None)
    if dcol is None:
        dcol = next((j for j in range(len(hdr)) if sum(1 for r in body[:20] if j < len(r) and as_date(r[j], False)) >= 0.8 * min(20, len(body))), None)
    if dcol is None:
        return found
    for j, name in enumerate(hdr):
        if j == dcol or not name:
            continue
        obs = [(as_date(r[dcol], True), r[j]) for r in body if len(r) > max(j, dcol)]
        if sum(1 for o in obs if P.num(o[1]) is not None) >= 3:
            found.add(path + (name,), obs)
    return found


def bytes_series(raw, path, found):
    """A stored file's bytes (gzip already removed) -> series: zip members, JSON or CSV."""
    if raw is None:
        return found
    if raw[:2] == b"PK":
        try:
            z = zipfile.ZipFile(io.BytesIO(raw))
        except Exception:  # noqa: BLE001
            return found
        for n in z.namelist():
            if n.lower().endswith((".csv", ".txt", ".json")) and not n.lower().startswith("readme"):
                bytes_series(z.read(n), path + (re.sub(r"\.(csv|txt|json)$", "", n.rsplit("/", 1)[-1], flags=re.I),), found)
        return found
    head = raw[:200].lstrip()
    if head[:1] in (b"{", b"["):
        try:
            import json
            return walk(json.loads(raw), path, found)
        except Exception:  # noqa: BLE001
            return found
    if head[:1] == b"<":
        return found
    for enc in ("utf-8-sig", "latin-1"):
        try:
            return csv_series(raw.decode(enc), path, found)
        except UnicodeDecodeError:
            continue
    return found


NOISE = {"points", "series", "history", "payload", "properties", "parameter", "v", "values", "obs", "data", "result", "records", "rows"}


def to_series(found, cat_depth=1, cat_names=None, skip_parts=0, units=None, name_fn=None):
    """Found -> adapter series rows; the first cat_depth path parts (file label first) name the category."""
    out, used = [], set()
    for local, (parts, obs) in found.items.items():
        parts = tuple(p for p in parts[skip_parts:] if str(p).lower() not in NOISE) or parts
        cat_parts = parts[:cat_depth] if len(parts) > cat_depth else parts[:max(1, len(parts) - 1)]
        cat = "-".join(P.slug(p) for p in cat_parts) or "all"
        cname = " · ".join(pretty(p) for p in cat_parts) or "All series"
        if cat_names and cat_parts and cat_parts[0] in cat_names:
            cname = cat_names[cat_parts[0]] + ((" · " + " · ".join(pretty(p) for p in cat_parts[1:])) if len(cat_parts) > 1 else "")
        nm_parts = list(parts[1:]) if len(parts) > 1 else list(parts)
        name = name_fn(parts) if name_fn else " · ".join(pretty(p) for p in nm_parts[-4:]) or local
        unit = None
        if units:
            low = " ".join(str(p).lower() for p in parts)
            for k, u in units.items():
                if k in low:
                    unit = u
                    break
        sid = make_local(parts)
        if sid in used:
            sid = local
        used.add(sid)
        out.append({"id": sid, "name": name[:200], "unit": unit, "freq": freq_of(obs), "cat": cat[:60], "cat_name": cname[:120], "obs": obs})
    return out
