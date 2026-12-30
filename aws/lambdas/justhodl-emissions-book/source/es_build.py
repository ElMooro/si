"""es_build - US greenhouse gas emissions by site, sector and owner from EPA's Greenhouse Gas Reporting Program (public domain),
matched to S&P 500 companies (Bloomberg ESG emissions for JustHodl, 2026-12-30, on Khalid's "Keep adding all the features from
Bloomberg that my system dont have yet"). Pure functions, no I/O, no clock.
"""
from __future__ import annotations

import math
import re

SUFFIX = re.compile(r"\b(INCORPORATED|INC|CORPORATION|CORP|COMPANY|CO|LLC|L L C|LP|L P|LTD|LIMITED|PLC|HOLDINGS?|GROUP|THE|N V|NV|S A|SA|AG|SE|TRUST|PARTNERS)\b")
PARENT = re.compile(r"^(.*?)\s*\((\d+(?:\.\d+)?)%\)\s*$")


def fin(v):
    return isinstance(v, (int, float)) and not isinstance(v, bool) and math.isfinite(v)


def core(name):
    """a company name without punctuation, legal words or share classes: 'Exxon Mobil Corporation' -> 'EXXON MOBIL'"""
    s = str(name or "").upper().replace("&", " AND ")
    s = re.sub(r"\(.*?\)", " ", s)
    s = re.sub(r"[^A-Z0-9 ]", " ", s)
    s = re.sub(r"\bCLASS [A-Z]\b", " ", s)
    s = SUFFIX.sub(" ", s)
    return re.sub(r"\s+", " ", s).strip()


def parents(text):
    """'A CORP (60%); B INC (40%)' -> [(core name, share 0..1, name as written)]"""
    out = []
    for part in str(text or "").split(";"):
        part = part.strip()
        if not part:
            continue
        m = PARENT.match(part)
        name, pct = (m.group(1), float(m.group(2)) / 100.0) if m else (part, 1.0)
        out.append((core(name), min(1.0, max(0.0, pct)), name.strip()))
    return out


def matcher(members):
    """members [(ticker, name, sector)] -> function(core name) -> ticker or None. A one-word name must match whole; longer names
    may be the start of the owner's name ('DUKE ENERGY' matches 'DUKE ENERGY CAROLINAS')."""
    exact, multi = {}, []
    for t, n, s in members:
        c = core(n)
        if not c or len(c) < 2:
            continue
        exact.setdefault(c, t)
        exact.setdefault(c.replace(" ", ""), t)
        if " " in c and len(c) >= 8:
            multi.append((c, t))
    multi.sort(key=lambda x: -len(x[0]))

    def find(pc):
        if pc in exact:
            return exact[pc]
        if pc.replace(" ", "") in exact:
            return exact[pc.replace(" ", "")]
        for c, t in multi:
            if pc == c or pc.startswith(c + " "):
                return t
        return None
    return find


def facility_rows(fac, emis):
    """facility records + sector emission records of one year -> {id: [name, state, lat, lon, naics, parent text, total t, {sector: t}]}"""
    out = {}
    for f in fac:
        fid = f.get("facility_id")
        if fid is None:
            continue
        out[fid] = [f.get("facility_name") or "", f.get("state") or "", f.get("latitude"), f.get("longitude"), f.get("naics_code") or "", f.get("parent_company") or "", 0.0, {}]
    for e in emis:
        r = out.get(e.get("facility_id"))
        v = e.get("co2e_emission")
        if r is None or not fin(v):
            continue
        r[6] += v
        s = e.get("sector_id")
        r[7][s] = r[7].get(s, 0.0) + v
    return out


def compact(rows):
    """facility map -> list for the bank: [id, name, state, lat, lon, naics, parent, total, {sector: t}] (rounded)"""
    return [[k, v[0], v[1], v[2], v[3], v[4], v[5], round(v[6]), {str(s): round(t) for s, t in v[7].items()}] for k, v in rows.items() if v[6] > 0]


def supplier_ids(names):
    """sector ids whose figures are the emissions of fuel or CO2 a company SUPPLIES (burned downstream by others), not its own sites'
    emissions; EPA's own direct-emitter totals leave them out, and so does every total here"""
    return {str(k) for k, v in names.items() if re.search(r"supplier|supply|injection", str(v or ""), re.I)}


def direct(r, skip=()):
    """a site's own (direct) emissions: its sectors minus the supplier ones"""
    return sum(v for s, v in r[8].items() if s not in skip)


def sector_totals(rows, skip=()):
    t = {}
    for r in rows:
        for s, v in r[8].items():
            if s not in skip:
                t[s] = t.get(s, 0) + v
    return t


def company_totals(rows, find, skip=()):
    """{ticker: [tonnes, sites]} with each site's direct emissions split by its owners' shares"""
    out = {}
    for r in rows:
        own = direct(r, skip)
        if own <= 0:
            continue
        for pc, share, _ in parents(r[6]):
            t = find(pc)
            if not t:
                continue
            a = out.setdefault(t, [0.0, 0])
            a[0] += own * share
            a[1] += 1
    return {t: [round(v[0]), v[1]] for t, v in out.items()}


def owner_totals(rows, skip=()):
    """{owner name: direct tonnes} for every owner, S&P member or not"""
    out = {}
    for r in rows:
        own = direct(r, skip)
        if own <= 0:
            continue
        for pc, share, name in parents(r[6]):
            out[name] = out.get(name, 0.0) + own * share
    return out


def history(years):
    """years {year: {sector: t}} -> [[year, total, change on a year %]]"""
    out = []
    ks = sorted(years)
    for i, y in enumerate(ks):
        tot = sum(years[y].values())
        prev = sum(years[ks[i - 1]].values()) if i else None
        out.append([y, round(tot), round(100.0 * (tot / prev - 1), 1) if prev else None])
    return out


def company_table(by_year, info, latest):
    """[[ticker, name, sector, tonnes latest, change on a year %, sites, first year tonnes, change since first %]] largest first"""
    cur = by_year.get(latest) or {}
    prev = by_year.get(latest - 1) or {}
    first_y = min(by_year) if by_year else latest
    first = by_year.get(first_y) or {}
    out = []
    for t, (tons, sites) in cur.items():
        p = (prev.get(t) or [None])[0]
        f0 = (first.get(t) or [None])[0]
        nm, sec = info.get(t, (t, ""))
        out.append([t, nm, sec, tons, round(100.0 * (tons / p - 1), 1) if p else None, sites, f0, round(100.0 * (tons / f0 - 1), 1) if f0 else None])
    out.sort(key=lambda r: -r[3])
    return out


def read_line(doc):
    h = doc.get("history") or []
    if not h:
        return "No emissions read yet."
    last = h[-1]
    bits = ["Large US sites reported %.0f million tonnes of greenhouse gases in %s" % (last[1] / 1e6, last[0])]
    if last[2] is not None:
        bits.append("%s %.1f%% on the year before" % ("up" if last[2] >= 0 else "down", abs(last[2])))
    if len(h) > 1:
        bits.append("%.0f%% %s %s" % (abs(100.0 * (last[1] / h[0][1] - 1)), "above" if last[1] >= h[0][1] else "below", h[0][0]))
    co = doc.get("companies") or []
    if co:
        bits.append("the largest S&P 500 emitter is %s (%.0f million tonnes)" % (co[0][1], co[0][3] / 1e6))
    return "; ".join(bits) + "."
