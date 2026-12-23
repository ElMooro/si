"""ns_core - pure reading rules for justhodl-national-stats: periods, JSON-stat, PxWeb selections, SDMX and plain CSV.

No network and no AWS here; every function takes the publisher's own answer and gives named series back:
  {"id", "name", "unit", "freq", "cat", "obs": [[YYYY-MM-DD, float], ...]}     dates are the first day of the period
"""
import functools
import csv
import io
import re
from datetime import date

MONTHS = {}
for _i, _names in enumerate((
        "jan january januari janvier enero janeiro januar ene janv januarie gennaio", "feb february februari fevrier février febrero fevereiro februar fev fév févr fevr febbraio",
        "mar march mars marzo março marts mrt märz mär", "apr april avril abril avr abr aprile", "may mai mayo maio maj mei maggio",
        "jun june juni juin junio junho giugno", "jul july juli juillet julio julho juil juill luglio", "aug august augusti aout août agosto ago augustus",
        "sep sept september septembre septiembre setembro set sett settembre", "oct okt october octomber oktober octobre octubre outubro out ott ottobre",
        "nov november novembre noviembre novembro", "dec dez dic december décembre decembre diciembre dezembro déc des desember dicembre")):
    for _n in _names.split():
        MONTHS[_n] = _i + 1
ROMAN = {"I": 1, "II": 2, "III": 3, "IV": 4, "V": 5, "VI": 6, "VII": 7, "VIII": 8, "IX": 9, "X": 10, "XI": 11, "XII": 12}


def ymd(y, m=1, d=1):
    y, m, d = int(y), int(m), int(d)
    if not (1700 <= y <= 2100 and 1 <= m <= 12 and 1 <= d <= 31):
        return None
    return "%04d-%02d-%02d" % (y, m, d)


@functools.lru_cache(maxsize=60000)
def period(p):
    """A publisher's period code or label -> (YYYY-MM-DD of its first day, frequency letter) or None."""
    s = re.sub(r"\s+", " ", str(p if p is not None else "").replace("\u00a0", " ")).strip().rstrip(".*")
    s = re.sub(r"\s*\((?:p|r|e|preliminary|provisional|revised)\)$", "", s, flags=re.I)
    s = re.sub(r"(?<=\d)(p|r|\*+|\+)$", "", s)
    if not s:
        return None
    m = re.fullmatch(r"(\d{4})-(\d{2})-(\d{2})(?:[T ].*)?", s)
    if m:
        d = ymd(*m.groups())
        return (d, "D") if d else None
    m = re.fullmatch(r"(\d{4})(\d{2})(\d{2})", s)
    if m:
        d = ymd(*m.groups())
        return (d, "D") if d else None
    m = re.fullmatch(r"(\d{1,2})[./](\d{1,2})[./](\d{4})", s)          # day first: every publisher here writes it so
    if m:
        d = ymd(m.group(3), m.group(2), m.group(1))
        return (d, "D") if d else None
    m = re.fullmatch(r"(\d{4})", s)
    if m:
        d = ymd(s)
        return (d, "A") if d else None
    m = re.fullmatch(r"(\d{4})[-\s./]?(?:M|MM|m|Mm)\s?(\d{1,2})", s)
    if m:
        d = ymd(m.group(1), m.group(2))
        return (d, "M") if d else None
    m = re.fullmatch(r"(\d{4})[-./ ](\d{1,2})", s) or re.fullmatch(r"(\d{4})(\d{2})", s)
    if m:
        d = ymd(m.group(1), m.group(2))
        return (d, "M") if d else None
    m = re.fullmatch(r"(\d{4})[-\s./]?(?:Q|K|KV|T|Kv|k|q|QTR|kv)\s?([1-4])", s) or re.fullmatch(r"(\d{4})([1-4])", s)
    if m:
        return ymd(m.group(1), int(m.group(2)) * 3 - 2), "Q"
    m = re.fullmatch(r"(?:Q|K|T|KV|Quarter)\s?([1-4])[-\s./,']*(\d{4})", s, re.I) or re.fullmatch(r"([1-4])(?:st|nd|rd|th)?\s?(?:Q|quarter|qtr)\.?[-\s./,]*(\d{4})", s, re.I)
    if m:
        return ymd(m.group(2), int(m.group(1)) * 3 - 2), "Q"
    m = re.fullmatch(r"(\d{4})[-\s,]*(?:Quarter|Qtr)\s?([1-4])", s, re.I) or re.fullmatch(r"(\d{4})[-\s,]*([1-4])(?:st|nd|rd|th)?\s?(?:Q|quarter|qtr)\.?", s, re.I)
    if m:
        return ymd(m.group(1), int(m.group(2)) * 3 - 2), "Q"
    m = re.fullmatch(r"(\d{4})[-\s./]?(?:H|S|B|HY)\s?([12])", s) or re.fullmatch(r"(\d{4})[-\s./]([12])\. ?(?:half|half-year)", s, re.I)
    if m:
        return ymd(m.group(1), 1 if m.group(2) == "1" else 7), "S"
    m = re.fullmatch(r"(\d{4})[-\s]?(?:W|U|V)(\d{1,2})", s)
    if m:
        try:
            return date.fromisocalendar(int(m.group(1)), int(m.group(2)), 1).isoformat(), "W"
        except ValueError:
            return None
    m = re.fullmatch(r"(\d{4})[-\s./,]*([^\W\d_]{3,12})\.?", s) or None
    if m and m.group(2).lower() in MONTHS:
        return ymd(m.group(1), MONTHS[m.group(2).lower()]), "M"
    m = re.fullmatch(r"([^\W\d_]{3,12})\.?[-\s./,']*(\d{4})", s)
    if m and m.group(1).lower() in MONTHS:
        return ymd(m.group(2), MONTHS[m.group(1).lower()]), "M"
    m = re.fullmatch(r"([^\W\d_]{3})[-\s./']+(\d{2})", s)
    if m and m.group(1).lower() in MONTHS:
        y = int(m.group(2))
        return ymd(2000 + y if y < 60 else 1900 + y, MONTHS[m.group(1).lower()]), "M"
    m = re.fullmatch(r"(I{1,3}|IV)[ ']+(\d{2})", s)                     # Georgia's "II 26*"
    if m:
        return ymd(2000 + int(m.group(2)), {"I": 1, "II": 4, "III": 7, "IV": 10}[m.group(1)]), "Q"
    m = re.fullmatch(r"([1-4])[-\s./]+(\d{4})", s)
    if m:
        return ymd(m.group(2), int(m.group(1)) * 3 - 2), "Q"
    m = re.fullmatch(r"(I{1,3}|IV)[-\s./]+(\d{4})", s) or re.fullmatch(r"(\d{4})[-\s./]+(I{1,3}|IV)", s)
    if m:
        a, b = m.groups()
        q, y = (a, b) if a in ROMAN else (b, a)
        return ymd(y, ROMAN[q] * 3 - 2), "Q"
    return None


def part_of_year(t):
    """A month or quarter with no year ("January", "Jan.", "I quarter", "Quarter 3") -> ("M", 1..12) / ("Q", 1..4)."""
    x = re.sub(r"\s+", " ", str(t or "")).strip().rstrip(".").lower()
    if x in MONTHS and MONTHS[x]:
        return "M", MONTHS[x]
    m = re.fullmatch(r"(?:q[mt]?|quarter(?:ly)?|qtr)\s?([1-4])", x) or re.fullmatch(r"([1-4])(?:st|nd|rd|th)?\.? ?(?:q|quarter|qtr)", x)
    if m:
        return "Q", int(m.group(1))
    m = re.fullmatch(r"(i{1,3}|iv)[ -]*(?:q|quarter|qtr)", x) or re.fullmatch(r"(?:q|quarter) ?(i{1,3}|iv)", x) or re.fullmatch(r"(first|second|third|fourth) quarter", x)
    if m:
        return "Q", {"i": 1, "ii": 2, "iii": 3, "iv": 4, "first": 1, "second": 2, "third": 3, "fourth": 4}[m.group(1)]
    return None


def splits_year(labels):
    """"M" or "Q" when a dimension's values are the months or quarters of a year (an average or total beside them is fine)."""
    got = year_parts(labels)
    for f, n in (("M", 12), ("Q", 4)):
        mine = [g[1] for g in got if g and g[0] == f]
        if len(mine) == len(set(mine)) and len(mine) >= (9 if n == 12 else 4):      # a misspelt month costs that month, not the table
            return f
    return None


NUMERALS = "i ii iii iv v vi vii viii ix x xi xii".split()


def year_parts(labels):
    """part_of_year() for a whole dimension.  Bare Roman numerals say nothing alone: all twelve are months, just I to IV are quarters."""
    got = [part_of_year(x) for x in labels]
    if {g for g in got if g} == {("M", 3), ("M", 6), ("M", 9), ("M", 12)}:      # the state at the end of each quarter
        return [("Q", g[1] // 3) if g else None for g in got]
    if any(got):
        return got
    low = [str(x or "").strip().rstrip(".").lower() for x in labels]
    seen = [x for x in low if x in NUMERALS]
    if sorted(seen) == sorted(NUMERALS):
        return [("M", NUMERALS.index(x) + 1) if x in NUMERALS else None for x in low]
    if sorted(x for x in low if re.fullmatch(r"\d\d", x)) == ["%02d" % n for n in range(1, 13)] and len(low) <= 14:
        return [("M", int(x)) if x.isdigit() else None for x in low]
    if sorted(seen) == sorted(NUMERALS[:4]) and len(low) <= 7:
        return [("Q", NUMERALS.index(x) + 1) if x in NUMERALS else None for x in low]
    return got


def num(v):
    if v is None or isinstance(v, bool):
        return None
    if isinstance(v, (int, float)):
        return float(v) if v == v and abs(v) != float("inf") else None
    s = str(v).replace("\u00a0", "").replace(" ", "").strip()
    if not s or s in (".", "..", "...", "-", "–", ":", "x", "X", "NA", "N/A", "n.d.", "null"):
        return None
    if re.fullmatch(r"-?\d{1,3}(,\d{3})+(\.\d+)?", s):
        s = s.replace(",", "")
    elif re.fullmatch(r"-?\d+,\d+", s):
        s = s.replace(",", ".")
    try:
        x = float(s)
    except ValueError:
        return None
    return x if x == x and abs(x) != float("inf") else None


def clean(t):
    return re.sub(r"\s+", " ", re.sub(r"<[^>]+>", " ", str(t or ""))).strip()


def slugid(t):
    return re.sub(r"[^A-Za-z0-9._-]+", "_", str(t)).strip("_")


def no_filler(obs):
    """Some offices write 0 for months not published yet.  A run of zeros at the end goes when the series never stood at zero before and was
    nowhere near it (a rate that eases to zero stays)."""
    n = len(obs)
    while n and obs[n - 1][1] == 0:
        n -= 1
    if n == len(obs) or n < 12 or any(v == 0 for _, v in obs[:n]):
        return obs
    mid = sorted(abs(v) for _, v in obs[:n])[n // 2]
    return obs[:n] if abs(obs[n - 1][1]) > 0.2 * mid else obs


DAYS = {}


def day(d):
    """One string for one date, however many million readings carry it."""
    return DAYS.setdefault(d, d)


def finish(rows, min_obs=6):
    """Drop empty and dead-short series, sort observations, keep one value a date."""
    out, seen = [], set()
    for s in rows:
        d = {}
        for k, v in s["obs"]:
            if k and v is not None:
                d[k] = v
        if len(d) < min_obs or s["id"] in seen:
            continue
        if len(set(d.values())) == 1 and next(iter(d.values())) == 0:
            continue
        seen.add(s["id"])
        if not re.search(r"[\w%$€£¥]", str(s.get("unit") or "")):   # "." and "-" say nothing
            s["unit"] = None
        s["obs"] = no_filler([[day(k), round(d[k], 8)] for k in sorted(d)])
        out.append(s)
    return out


# ---------------------------------------------------------------- JSON-stat (PxWeb, Norway, Denmark, Ireland, Slovakia)

TIME_DIM = re.compile(r"^(time|tid|tidsperiode|period|month|quarter|year|tlist.*|time_period|date|kuukausi|vuosineljännes|vuosi|viikko|mánuður|ársfjórðungur|ár|m[eě]síc|kuu|kvartal|aasta|ref_period|obdobie)$", re.I)


def jsonstat(doc, title=None, cat="", min_obs=6, total=None, name=None, prefix="", unit=None):
    """A JSON-stat 1 or 2 dataset -> series, one for each combination of the dimensions that are not time."""
    if "dataset" in doc and "dimension" not in doc:
        doc = doc["dataset"]
    dim = doc["dimension"]
    ids = doc.get("id") or dim["id"]
    size = doc.get("size") or dim["size"]
    role = doc.get("role") or dim.get("role") or {}
    cats, labs = [], []
    for i in ids:
        c = dim[i]["category"]
        idx = c.get("index")
        if isinstance(idx, dict):
            order = sorted(idx, key=idx.get)
        elif isinstance(idx, list):
            order = [str(x) for x in idx]
        else:
            order = list((c.get("label") or {}).keys())
        cats.append(order)
        labs.append([clean((c.get("label") or {}).get(k, k)) for k in order])
    # time: the declared role, else a familiar name, else the dimension whose codes all read as periods
    tdim = None
    for i in role.get("time") or []:
        if i in ids and not splits_year(labs[ids.index(i)]):       # "Quarter" marked as time beside a "Year" is only the part of the year
            tdim = ids.index(i)
    if tdim is None:
        for n, i in enumerate(ids):
            if (TIME_DIM.match(i) or TIME_DIM.match(clean(dim[i].get("label")))) and any(period(x) or period(y) for x, y in list(zip(cats[n], labs[n]))[:3]):
                tdim = n
                break
    if tdim is None or not any(period(x) or period(y) for x, y in list(zip(cats[tdim], labs[tdim]))[:3]):
        for n in range(len(ids)):
            pairs = list(zip(cats[n], labs[n]))
            if len(pairs) > 5 and all(period(a) or period(b) for a, b in pairs[:5] + pairs[-3:]):
                tdim = n
                break
    if tdim is None:
        return []
    per = []
    for a, b in zip(cats[tdim], labs[tdim]):
        per.append(period(a) or period(b))
    # a code such as 1, 2, 3 is no period: when the labels read better, use them
    if sum(1 for x in per if x) < 0.5 * len(per):
        per = [period(b) for b in labs[tdim]]
    vals = doc.get("value")
    n_all = 1
    for z in size:
        n_all *= z
    get = (lambda k: vals.get(str(k))) if isinstance(vals, dict) else (lambda k: vals[k] if k < len(vals) else None)
    stride = [1] * len(size)
    for n in range(len(size) - 2, -1, -1):
        stride[n] = stride[n + 1] * size[n + 1]
    others = [n for n in range(len(size)) if n != tdim]
    steps = [(t * stride[tdim], p) for t, p in enumerate(per) if p]
    sub = next((n for n in others if splits_year(labs[n])), None) if all(p[1] == "A" for _, p in steps) else None
    if sub is not None:                                              # years down one side, months along the other
        kind = splits_year(labs[sub])
        parts = list(enumerate(year_parts(labs[sub])))
        steps = [(off + i * stride[sub], (ymd(p[0][:4], q[1] if kind == "M" else q[1] * 3 - 2), kind)) for off, p in steps for i, q in parts if q and q[0] == kind]
        others.remove(sub)
    title = clean(title or doc.get("label"))
    out = []
    units = {}
    for n in others:
        for k, u in ((dim[ids[n]]["category"].get("unit")) or {}).items():
            units[(n, k)] = clean((u or {}).get("base") or (u or {}).get("label"))
    fs = [p[1] for _, p in steps]
    freq = max(set(fs), key=fs.count) if fs else None

    def walk(k, base, code, lab, un):
        if k == len(others):
            obs = []
            for off, p in steps:
                v = num(get(base + off))
                if v is not None and p[1] == freq:
                    obs.append((p[0], v))
            if obs:
                nm = name(title, lab) if name else ", ".join([title] + [x for x in lab if x and x.lower() not in title.lower()])
                out.append({"id": prefix + slugid(".".join(code)) if code else prefix + "ALL", "name": nm[:300], "unit": un or unit, "freq": freq, "cat": cat, "obs": obs})
            return
        n = others[k]
        single = len(cats[n]) == 1
        for i, c in enumerate(cats[n]):
            walk(k + 1, base + i * stride[n], code + ([] if single and len(others) > 1 else [c]), lab + [labs[n][i]], units.get((n, c)) or un)
    walk(0, 0, [], [], None)
    return finish(out, min_obs)


# ---------------------------------------------------------------- PxWeb selections

HEAD = re.compile(r"^(total|totals?\b.*|all\b.*|overall.*|whole country.*|general.*|headline.*|both sexes.*|t|tot|_t|0|00|000|index.*|.*\btotal|.*all items.*|.*all[- ]groups.*|m[\u00e4a]n and women|men and women|males and females)$", re.I)


def px_time(meta):
    vs = meta["variables"]
    for v in vs:
        if v.get("time") and not splits_year(v.get("valueTexts") or v["values"]):
            return v["code"]
    for v in vs:
        if (TIME_DIM.match(v["code"]) or TIME_DIM.match(clean(v.get("text")))) and any(period(a) or period(b) for a, b in list(zip(v["values"], v.get("valueTexts") or v["values"]))[:3]):
            return v["code"]
    for v in vs:
        x = v.get("valueTexts") or v["values"]
        if len(x) > 5 and all(period(a) or period(b) for a, b in list(zip(v["values"], x))[:4] + list(zip(v["values"], x))[-2:]):
            return v["code"]
    return None


BYWHO = re.compile(r"\b(sex|gender|age|ages|region|regions|county|counties|municipalit|province|district|marz|oblast|geolocation|territor|education|origin|citizenship|nationality|legal form|size)", re.I)


ERRORS = re.compile(r"standard error|sampling error|sampling variab|coefficient of variation|confidence (?:interval|limit)|margin of error|number of observations|lower bound|upper bound", re.I)


def choose(dims, smax=40, home=None):
    """Which codes of each dimension to keep so that at most `smax` series come back.

    `dims` = [(key, label, codes, texts)].  A dimension about who or where is cut to its total; the short ones (measure, unit,
    adjustment) stay whole; the long ones give their totals first and then their upper levels (shortest codes)."""
    dims = [(k, lab, *zip(*([(c, x) for c, x in zip(codes, texts) if not ERRORS.search(str(x))] or list(zip(codes, texts))))) if codes else (k, lab, codes, texts)
            for k, lab, codes, texts in dims]
    head = re.compile(HEAD.pattern[:-2] + ("|" + home if home else "") + ")$", re.I)
    out, budget = {}, max(1, smax)
    who = [d for d in dims if BYWHO.search(clean(d[1])) or BYWHO.search(str(d[0]))]
    for k, lab, codes, texts in who:
        tot = [c for c, x in zip(codes, texts) if head.match(clean(x)) or head.match(str(c))]
        out[k] = tot[:1] or list(codes[:1])
    for k, lab, codes, texts in sorted([d for d in dims if d[0] not in out], key=lambda d: len(d[2])):
        if len(codes) <= budget:
            out[k] = list(codes)
        else:
            tot = [c for c, x in zip(codes, texts) if head.match(clean(x)) or head.match(str(c))]
            rest = sorted([c for c in codes if c not in tot], key=lambda c: len(str(c)))
            pick = set((tot + rest)[:max(1, budget)])
            out[k] = [c for c in codes if c in pick]
        budget = max(1, budget // max(1, len(out[k])))
    return out


def px_growth_years(meta):
    """Growth tables beside quarters name the two years compared ("2024-2025"): the reading is the second year's."""
    vs = meta["variables"]
    if any(splits_year(v.get("valueTexts") or v["values"]) for v in vs):
        for v in vs:
            m = [re.fullmatch(r"(\d{4})-(\d{4})", x.strip()) for x in v.get("valueTexts") or v["values"]]
            if m and all(x and int(x.group(2)) == int(x.group(1)) + 1 for x in m):
                v["valueTexts"] = [x.group(2) for x in m]
    return meta


def px_rows(meta, q, doc):
    """PxWeb's own JSON (rows of {key, values}) -> a JSON-stat 2 dataset, for an office whose JSON-stat answers hold no values."""
    text = {v["code"]: dict(zip(v["values"], v.get("valueTexts") or v["values"])) for v in meta["variables"]}
    name = {v["code"]: v.get("text") or v["code"] for v in meta["variables"]}
    want = {x["code"]: x["selection"]["values"] for x in q["query"]}
    ids = [c["code"] for c in doc["columns"] if c.get("type") != "c" and c["code"] in want]
    at = {i: {c: n for n, c in enumerate(want[i])} for i in ids}
    value = {}
    for r in doc["data"]:
        k = 0
        for i, c in zip(ids, r["key"]):
            if c not in at[i]:
                break
            k = k * len(at[i]) + at[i][c]
        else:
            value[str(k)] = num(r["values"][0])
    return {"id": ids, "size": [len(at[i]) for i in ids], "value": value, "label": meta.get("title"),
            "dimension": {i: {"label": name[i], "category": {"index": at[i], "label": {c: text[i].get(c, c) for c in at[i]}}} for i in ids}}


def px_select(meta, want=None, cap=90000, smax=40, home=None):
    """The PxWeb question for one table: time whole, the rest as `want` {variable: regex or list of codes} says, else choose()."""
    want = want or {}
    t = px_time(meta)
    pick, free = {}, []
    left = smax
    for v in meta["variables"]:
        codes, texts = v["values"], v.get("valueTexts") or v["values"]
        w = want.get(v["code"], want.get(clean(v.get("text"))))
        if v["code"] == t:
            pick[t] = list(codes)
        elif splits_year(texts):
            pick[v["code"]] = [c for c, g in zip(codes, year_parts(texts)) if (g or "?")[0] == splits_year(texts)]
        elif w:
            sel = [c for c in codes if c in w] if isinstance(w, list) else [c for c, x in zip(codes, texts) if re.search(w, x, re.I) or re.fullmatch(w, c, re.I)]
            pick[v["code"]] = sel or list(codes[:1])
            left = max(1, left // len(pick[v["code"]]))
        else:
            free.append((v["code"], v.get("text") or v["code"], codes, texts))
    pick.update(choose(free, left, home))

    def cells():
        n = 1
        for s in pick.values():
            n *= max(1, len(s))
        return n
    if cells() > cap and t:                                          # still too long: newest periods only
        room = max(1, cap // max(1, cells() // max(1, len(pick[t]))))
        first, last = period(pick[t][0]), period(pick[t][-1])
        pick[t] = pick[t][:room] if first and last and first[0] > last[0] else pick[t][-room:]
    return {"query": [{"code": v["code"], "selection": {"filter": "item", "values": pick[v["code"]]}} for v in meta["variables"]],
            "response": {"format": "json-stat2"}}, cells()


# ---------------------------------------------------------------- SDMX

def _split(v):
    """SDMX-CSV with labels writes "CODE: Label"; without, only the code."""
    v = (v or "").strip()
    a, sep, b = v.partition(": ")
    if sep and " " not in a:
        return a, b
    return (v[:-1], "") if v.endswith(":") and " " not in v else (v, "")


SKIPCOL = re.compile(r"^(dataflow|structure|structure_id|structure_name|action|obs_status.*|obs_conf.*|decimals.*|obs_comment.*|obs_flag|conf_status.*|obs_pre_break|comment.*|note.*|last_update|time_format.*|collection.*|title.*)$", re.I)


def sdmx_csv(raw, title="", cat="", keep=None, min_obs=6, prefix="", only=None, namer=None):
    """SDMX-CSV (with or without labels) -> series by every dimension column.  keep: {column: regex on code or label}."""
    rd = csv.reader(io.StringIO(raw))
    head = next(rd, None)
    if not head:
        return []
    cols = [_split(h.lstrip("\ufeff"))[0].strip() for h in head]
    up = [c.upper() for c in cols]
    if "TIME_PERIOD" not in up or "OBS_VALUE" not in up:
        return []
    it, iv = up.index("TIME_PERIOD"), up.index("OBS_VALUE")
    lim = max(it, iv)
    dims = [i for i, c in enumerate(cols) if i not in (it, iv) and not SKIPCOL.match(c) and c and i < lim and c.upper() not in ("UNIT_MULT", "SOURCE")]
    um = up.index("UNIT_MULT") if "UNIT_MULT" in up else None
    un = next((up.index(x) for x in ("UNIT_MEASURE", "UNIT", "MEASURE_UNIT") if x in up), None)
    kf = {up.index(k.upper()): re.compile(v, re.I) for k, v in (keep or {}).items() if k.upper() in up}
    acc = {}
    for row in rd:
        if len(row) <= lim:
            continue
        ok = True
        for i, rx in kf.items():
            c, lab = _split(row[i])
            if not (rx.fullmatch(c) or (lab and rx.search(lab))):
                ok = False
                break
        if not ok:
            continue
        p, v = period(_split(row[it])[0]), num(row[iv])
        if not p or v is None:
            continue
        key = tuple(row[i] for i in dims)
        if only and tuple(_split(row[i])[0] for i in dims[:only[0]]) not in only[1]:
            continue
        a = acc.get(key)
        if a is None:
            a = acc[key] = {"obs": [], "f": p[1], "u": row[un] if un is not None and un < len(row) else "", "m": row[um] if um is not None and um < len(row) else ""}
        a["obs"].append((p[0], v))
    # columns that never change say nothing in a name
    vary = [n for n in range(len(dims)) if len({k[n] for k in acc}) > 1]
    out = []
    for key, a in acc.items():
        parts = [_split(x) for x in key]
        lab = [b or a_ for a_, b in parts]
        nm = namer(title, dict(zip([cols[i] for i in dims], parts))) if namer else ", ".join([clean(title)] + [clean(lab[n]) for n in vary if lab[n]])
        code, ul = _split(a["u"])
        mult = _split(a["m"])
        u = clean(ul or code)
        if mult[0] not in ("", "0") and mult[1]:
            u = ("%s, %s" % (u, mult[1].lower())).strip(", ")
        out.append({"id": prefix + slugid(".".join(p[0] for n, p in enumerate(parts) if n in vary or len(dims) <= 8) or "ALL"), "name": nm[:300], "unit": u or None, "freq": a["f"], "cat": cat, "obs": a["obs"]})
    return finish(out, min_obs)


def semicolons(raw):
    """Norges Bank's CSV ("CODE;Label;CODE;Label;...", label columns after their code) -> the usual labelled SDMX-CSV."""
    rd = csv.reader(io.StringIO(raw), delimiter=";")
    head = next(rd, None) or []
    cols = []
    for i, h in enumerate(head):
        if re.fullmatch(r"[A-Z][A-Z0-9_]*", h.strip("\ufeff")):
            cols.append([i, None])
        elif cols:
            cols[-1][1] = i
    out = io.StringIO()
    w = csv.writer(out)
    w.writerow([head[i].strip("\ufeff") + (": " + head[j] if j else "") for i, j in cols])
    for row in rd:
        if len(row) >= len(head):
            w.writerow([row[i] + (": " + row[j] if j and row[j] else "") for i, j in cols])
    return out.getvalue()


def csv_dims(raw):
    """The dimension columns of an SDMX-CSV answer -> ([(column, label, {code: label})], [the codes of each series]) in key order."""
    rd = csv.reader(io.StringIO(raw))
    head = next(rd, None) or []
    pairs = [_split(h.lstrip("\ufeff")) for h in head]
    up = [a.strip().upper() for a, _ in pairs]
    if "TIME_PERIOD" not in up:
        return [], []
    it = up.index("TIME_PERIOD")
    cols = [i for i in range(it) if not SKIPCOL.match(up[i])]
    names, keys = [dict() for _ in cols], {}
    for row in rd:
        if len(row) > it:
            k = []
            for n, i in enumerate(cols):
                a, b = _split(row[i])
                names[n].setdefault(a, b or a)
                k.append(a)
            keys[tuple(k)] = max(keys.get(tuple(k), ""), (period(_split(row[it])[0]) or ("",))[0])
    return [(pairs[i][0].strip(), pairs[i][1] or pairs[i][0], names[n]) for n, i in enumerate(cols)], keys


def choose_series(dims, keys, smax=40, home=None, want=None):
    """Like choose(), but over the series that exist: after each dimension is settled only the series that still fit are looked at."""
    newest = max(keys.values()) if keys else ""
    live = [k for k, d in keys.items() if not d or not newest or int(newest[:4]) - int(d[:4] or 0) <= 2]
    want = want or {}
    left = set(range(len(dims)))
    pick = {}

    def codes(n):
        seen = {}
        for k in live:
            seen.setdefault(k[n], 0)
        return [c for c in dims[n][2] if c in seen]
    who = [n for n in left if BYWHO.search(dims[n][1]) or BYWHO.search(dims[n][0]) or dims[n][0].upper() in ("AREA_REF", "REF_AREA", "REGION")]
    budget = max(1, smax)
    order = [n for n in range(len(dims)) if dims[n][0] in want] + [n for n in who if dims[n][0] not in want]
    while left:
        n = order.pop(0) if order else min(left, key=lambda n: len(codes(n)))
        left.discard(n)
        cs = codes(n)
        name, lab, tx = dims[n]
        if name in want:
            sel = [c for c in cs if re.fullmatch(want[name], c, re.I) or re.search(want[name], tx[c], re.I)] or cs[:1]
        elif n in who:
            sel = choose([("sex", "sex", cs, [tx[c] for c in cs])], 1, home)["sex"] if home is not None or len(cs) == 1 else cs
        else:
            sel = choose([(name, "x", cs, [tx[c] for c in cs])], budget, home)[name]
        budget = max(1, budget // max(1, len(sel)))
        pick[n] = sel
        live = [k for k in live if k[n] in set(sel)]
        order = [m for m in order if m in left]
    return [pick[n] for n in range(len(dims))], [k for k in live]


def sdmx_xml(raw, title="", cat="", min_obs=6, prefix="", labels=None):
    """Structure-specific or generic SDMX-ML with Series elements -> series (INSEE's BDM names each series itself)."""
    out = []
    for m in re.finditer(r"<(?:\w+:)?Series\b([^>]*)>(.*?)</(?:\w+:)?Series>", raw, re.S):
        at = dict(re.findall(r'([\w:]+)="([^"]*)"', m.group(1)))
        for k, v in re.findall(r'<(?:\w+:)?Value\b[^>]*?id="([^"]+)"[^>]*?value="([^"]*)"', m.group(2).split("<generic:Obs>")[0].split("<Obs>")[0]):
            at.setdefault(k, v)
        obs, fr = [], None
        for o in re.finditer(r"<(?:\w+:)?Obs\b([^>]*?)/?>", m.group(2)):
            oa = dict(re.findall(r'(\w+)="([^"]*)"', o.group(1)))
            p, v = period(oa.get("TIME_PERIOD")), num(oa.get("OBS_VALUE"))
            if p and v is not None:
                obs.append((p[0], v))
                fr = p[1]
        if not obs:
            for p_, v_ in re.findall(r'<(?:\w+:)?ObsDimension\b[^>]*?value="([^"]+)"[^>]*/>\s*<(?:\w+:)?ObsValue\b[^>]*?value="([^"]+)"', m.group(2)):
                p, v = period(p_), num(v_)
                if p and v is not None:
                    obs.append((p[0], v))
                    fr = p[1]
        if not obs:
            continue
        sid = at.get("IDBANK") or ".".join(v for k, v in at.items() if k.isupper() and k not in ("UNIT_MULT", "DECIMALS", "TITLE_FR", "TITLE_EN", "LAST_UPDATE", "TITLE"))
        nm = at.get("TITLE_EN") or at.get("TITLE") or ", ".join([title] + [str((labels or {}).get(k, {}).get(v, v)) for k, v in at.items() if k.isupper()])
        out.append({"id": prefix + slugid(sid), "name": clean(html_unescape(nm))[:300], "unit": at.get("UNIT_MEASURE"), "freq": fr, "cat": cat, "obs": obs})
    return finish(out, min_obs)


def html_unescape(t):
    import html
    return html.unescape(t)


# ---------------------------------------------------------------- the UK's whole-dataset CSV (first rows are labels)

def ons_csv(raw, cat="", want=None, min_obs=12, drop=None):
    """An ONS time series dataset: columns = series; rows Title / CDID / PreUnit / Unit / Release Date / Next release / Important Notes, then
    years, quarters and months one under another -> each series at its finest frequency (a coarser one adds nothing)."""
    rd = csv.reader(io.StringIO(raw))
    title, cdid, unit, data = None, None, None, []
    for row in rd:
        if not row:
            continue
        k = row[0].strip().lower()
        if k == "title":
            title = row
        elif k == "cdid":
            cdid = row
        elif k == "unit":
            unit = row
        elif k in ("preunit", "release date", "next release", "important notes"):
            continue
        else:
            p = period(row[0])
            if p:
                data.append((p, row))
    if not (title and cdid):
        return []
    rx, dx = re.compile(want, re.I) if want else None, re.compile(drop, re.I) if drop else None
    out = []
    for c in range(1, len(cdid)):
        nm = clean(title[c]) if c < len(title) else ""
        if not cdid[c] or (rx and not rx.search(nm)) or (dx and dx.search(nm)):
            continue
        by = {}
        for (d, f), row in data:
            v = num(row[c]) if c < len(row) else None
            if v is not None:
                by.setdefault(f, []).append((d, v))
        for f in ("M", "Q", "A"):
            if len(by.get(f) or []) >= min_obs:
                out.append({"id": cdid[c].strip().upper(), "name": nm[:300], "unit": clean(unit[c]) if unit and c < len(unit) else None, "freq": f, "cat": cat, "obs": by[f]})
                break
    return finish(out, min_obs)
