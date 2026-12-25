#!/usr/bin/env python3
"""build.py <site dir>: the list of every outside data provider the system reads, for data.html.

Runs in every site build (each change and once a day), so the list keeps itself complete:
  1. every web address the live engines and shared code read is collected from the code itself,
  2. each is matched to a named provider in providers.tsv, or to a statistics office in the national statistics plans,
  3. an address that matches none is still listed, under its own web name, until a line in providers.tsv names it,
  4. shelves of the data library that no line covers are listed the same way.
Writes <site dir>/data-providers.json. Names only: no figures, no rows and no keys of any provider are in it."""
import collections
import datetime
import json
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
HERE = Path(__file__).resolve().parent
URL = re.compile(r"(?:https?|wss?|ftp)://([A-Za-z0-9.-]+\.[A-Za-z]{2,})(/[A-Za-z0-9._~/-]*)?(?=[?:%{}'\"\s)\\,;<>\]|#&$]|$)")
FTP = re.compile(r"['\"](ftp\d?\.[A-Za-z0-9.-]+\.[A-Za-z]{2,})['\"]")
IMPORT = re.compile(r"^[ \t]*(?:from[ \t]+([A-Za-z_][\w.]*)[ \t]+import|import[ \t]+([A-Za-z_][\w. ,]*[\w]))", re.M)
SECOND = {"co", "gov", "com", "org", "go", "or", "gob", "ac", "gc", "net", "edu", "govt", "gouv", "gub", "nic"}
KINDS = {".py", ".js", ".mjs", ".json"}
GROUPS = [("central", "Central banks"), ("us", "US government"), ("world", "Other countries and world bodies"),
          ("markets", "Markets and prices"), ("funds", "Fund companies"), ("crypto", "Crypto"),
          ("research", "Research, indexes and surveys"), ("alt", "What people search, say and trade"), ("news", "News"),
          ("service", "Services that pass on others' data"), ("new", "New, not sorted yet")]
ACCESS = {"free", "paid", "account", "paused"}
# publisher names in the direct feeds' map -> row here
DIRECT = {"Federal Reserve Board": "fed-board", "Federal Reserve Board (Kim and Wright)": "fed-board",
          "Bureau of Labor Statistics": "bls", "OECD": "oecd", "World Bank": "worldbank", "US Treasury": "treasury", "IMF": "imf",
          "Bureau of Economic Analysis": "bea", "Census Bureau": "census", "New York Fed": "nyfed", "Chicago Fed": "chicagofed",
          "Bureau of Transportation Statistics": "bts", "Bank for International Settlements": "bis", "Philadelphia Fed": "phillyfed",
          "Atlanta Fed": "atlantafed", "Realtor.com": "realtor", "Eurostat": "eurostat", "European Central Bank": "ecb",
          "Cleveland Fed": "clevelandfed", "Dallas Fed": "dallasfed", "Kansas City Fed": "kcfed",
          "Economic Policy Uncertainty (Baker, Bloom, Davis)": "epu", "Indeed Hiring Lab": "indeed",
          "Energy Information Administration": "eia", "Federal Housing Finance Agency": "fhfa",
          "University of Michigan": "umich", "Freddie Mac": "freddiemac", "Swiss National Bank": "snb", "NBER": "nber",
          "Deutsche Bundesbank": "bundesbank", "Statistics Denmark": "ns-denmark", "Bank of England": "boe",
          "Bank of Japan": "boj", "Zillow": "zillow", "Penn World Table": "pwt"}
OFFICES = {"ns-malaysia": ["data.gov.my", "dosm.gov.my"], "ns-iceland": ["hagstofa.is", "statice.is"]}      # further addresses of a statistics office
OURS = {"worldcurves"}       # direct feeds worked out from our own files


def domain(host):
    p = host.lower().strip(".").split(".")
    return ".".join(p[-3:]) if len(p) > 2 and p[-2] in SECOND and len(p[-1]) == 2 else ".".join(p[-2:])


def named(path=HERE / "providers.tsv"):
    rows, seen = [], set()
    for n, line in enumerate(path.read_text(encoding="utf-8").splitlines(), 1):
        if not line.strip() or line.startswith("#"):
            continue
        c = [x.strip() for x in line.split("|")]
        if len(c) != 7 or c[0] in seen or c[2] not in dict(GROUPS) or c[4] not in ACCESS or not c[1] or not c[3]:
            raise ValueError("providers.tsv line %d: %s" % (n, line[:80]))
        seen.add(c[0])
        rows.append({"id": c[0], "name": c[1], "group": c[2], "gives": c[3], "access": c[4], "sites": c[5].split(), "shelves": c[6].split()})
    return rows


def ignored(path=HERE / "not_providers.txt"):
    hosts, shelves = set(), set()
    for line in path.read_text(encoding="utf-8").splitlines():
        if line.startswith("shelf:"):
            shelves |= set(line[6:].split())
        elif not line.startswith("#"):
            hosts |= set(line.split())
    return hosts, shelves


def retired(root=ROOT):
    doc, off = json.loads((root / "config/retired-engines.json").read_text(encoding="utf-8")), set()
    for k, v in doc.items():
        if (k.startswith("switched_off") or k == "deleted") and not isinstance(v, str):
            off |= set(v)
    return off


def addresses(root=ROOT):
    """{(host, path): {engine, ...}} over the code of every live engine; shared code counts under its file name."""
    out, off = collections.defaultdict(set), retired(root)

    def add(owner, path):
        if path.suffix not in KINDS or path.stat().st_size > 4e6 or "test" in path.name:
            return
        for line in path.read_text(encoding="utf-8", errors="replace").splitlines():
            if path.suffix == ".py" and line.lstrip().startswith("#"):
                continue
            for m in URL.finditer(line):
                out[(m.group(1).lower(), m.group(2) or "")].add(owner)
            for m in FTP.finditer(line):
                out[(m.group(1).lower(), "")].add(owner)

    users = collections.defaultdict(set)                # shared module -> engines that import it
    for d in sorted((root / "aws/lambdas").iterdir()):
        if d.name not in off and (d / "source").is_dir():
            for f in (d / "source").rglob("*"):
                add(d.name, f)
                if f.suffix == ".py":
                    for m in IMPORT.finditer(f.read_text(encoding="utf-8", errors="replace")):
                        for mod in (m.group(1) or m.group(2)).split(","):
                            users[mod.split()[0].split(".")[0]].add(d.name)
    for f in (root / "aws/shared").glob("*.*"):
        add("shared/" + f.name, f)
    for owners in out.values():
        for o in [o for o in owners if o.startswith("shared/")]:
            owners |= users[o[7:].rsplit(".", 1)[0]]
    return out


def match(host, path, sites):
    """The provider whose site is the longest one that covers this address."""
    best, size = None, 0
    for site, pid in sites:
        base, _, sub = site.partition("/")
        if (host == base or host.endswith("." + base)) and (not sub or path.lstrip("/").startswith(sub)) and len(site) > size:
            best, size = pid, len(site)
    return best


def skip(host, hosts):
    return any(host == h or host.endswith("." + h) for h in hosts) or host.rsplit(".", 1)[-1] in {
        "internal", "invalid", "cache", "test", "local", "example", "localhost"}


def library(root=ROOT):
    """{shelf: name} of the data library, read from its source text."""
    text = (root / "aws/lambdas/justhodl-data-library/source/lib_core.py").read_text(encoding="utf-8")
    env = {}
    start, end = text.index("GROUPS = ["), text.index("DESKS = {")
    exec(compile(text[start:end], "lib_core", "exec"), env)      # two plain tables of our own
    return {s: env["NAMES"].get(s, s) for s in env["GROUP_OF"]}


def build(root=ROOT):
    rows = named()
    by = {r["id"]: r for r in rows}
    off_hosts, off_shelves = ignored()
    covered = {s for r in rows for s in r["shelves"]}
    plans = json.loads((root / "aws/lambdas/justhodl-national-stats/source/ns_plans.json").read_text(encoding="utf-8"))["publishers"]
    for p in plans:
        if p["slug"] not in covered:
            links = {domain(m.group(1)) for m in URL.finditer(" ".join([str(p.get("link") or ""), str(p.get("home") or "")]))}
            links |= set(OFFICES.get(p["slug"], []))
            r = {"id": p["slug"], "name": p["name"], "group": "world", "gives": "Official statistics of " + p["country"], "access": "free",
                 "sites": sorted(links - set(s for x in rows for s in x["sites"])), "shelves": [p["slug"]]}
            rows.append(r)
            by[r["id"]] = r
            covered.add(p["slug"])
    sites = [(s, r["id"]) for r in rows for s in r["sites"]]
    readers, stray = collections.defaultdict(set), collections.defaultdict(set)
    for (host, path), owners in addresses(root).items():
        pid = match(host, path, sites)
        if pid:
            readers[pid] |= owners
        elif not skip(host, off_hosts):
            stray[domain(host)] |= owners
    for site in sorted(stray):
        r = {"id": "site-" + site.replace(".", "-"), "name": site, "group": "new", "gives": "Read by our engines, not described yet",
             "access": "free", "sites": [site], "shelves": []}
        rows.append(r)
        readers[r["id"]] = stray[site]
    for shelf, name in library(root).items():
        if shelf not in covered and shelf not in off_shelves:
            rows.append({"id": shelf, "name": name, "group": "new", "gives": "On the data library's shelves, not described yet",
                         "access": "free", "sites": [], "shelves": [shelf]})
            covered.add(shelf)
    fred = json.loads((root / "aws/lambdas/justhodl-direct-sources/source/ds_map.json").read_text(encoding="utf-8"))
    direct = collections.Counter()
    for v in list(fred["series"].values()) + list(fred["calc"].values()):
        if v["p"] not in OURS:
            direct[DIRECT.get(v["p"], v["p"])] += 1
    known = {r["id"] for r in rows}
    for name in sorted(set(direct) - known):
        rows.append({"id": name, "name": name, "group": "new", "gives": "Read directly, not described yet", "access": "free", "sites": [], "shelves": []})
    order = [g for g, _ in GROUPS]
    out = []
    for r in rows:
        n = len({e for e in readers[r["id"]] if not e.startswith("shared/")})
        out.append({"id": r["id"], "name": r["name"], "group": r["group"], "gives": r["gives"], "access": r["access"],
                    "site": r["sites"][0].split("/")[0] if r["sites"] else "", "engines": n, "direct": direct.get(r["id"], 0), "shelves": r["shelves"]})
    out.sort(key=lambda r: (order.index(r["group"]), -r["engines"], r["name"].lower()))
    return {"version": 1, "built": datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%MZ"), "total": len(out),
            "groups": [{"id": g, "name": n, "count": sum(r["group"] == g for r in out)} for g, n in GROUPS if any(r["group"] == g for r in out)],
            "own_shelves": sorted(off_shelves), "providers": out}


def main(argv):
    doc = build()
    if len(argv) > 1:
        Path(argv[1], "data-providers.json").write_text(json.dumps(doc, ensure_ascii=False, separators=(",", ":")), encoding="utf-8")
    fresh = [r["id"] for r in doc["providers"] if r["group"] == "new"]
    print("data providers: %d in %d groups%s" % (doc["total"], len(doc["groups"]), "; not described yet: " + ", ".join(fresh) if fresh else ""))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
