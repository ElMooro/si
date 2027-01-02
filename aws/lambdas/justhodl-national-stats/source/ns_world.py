"""ns_world - readers for sources that cover many countries at once: the IMF files this platform already keeps in its own bank, the
United Nations national accounts, the International Labour Organization, the Tax Foundation's corporate tax rates, the African national
data pages, and the UN commission for Latin America.  Same contract as ns_read: a plan entry in, named series back."""
import csv
import io
import json
import re
import zlib
from datetime import date

import ns_core as N
from ns_places import NAME

FINE = {"D": 0, "W": 1, "M": 2, "Q": 3, "S": 4, "A": 5}
OLD = {"D": 400, "W": 400, "M": 730, "Q": 900, "S": 1100, "A": 1500}


def finest(cands, today=None):
    """One measure of one place at several frequencies -> the finest that is still kept up, plus a coarser one that starts five or more
    years earlier (his charts go back as far as the record does)."""
    t = today or date.today()
    live = [c for c in cands if c["obs"] and (t - date.fromisoformat(c["obs"][-1][0])).days <= OLD.get(c["freq"], 900)]
    live.sort(key=lambda c: FINE.get(c["freq"], 9))
    out = live[:1]
    for c in live[1:]:
        if int(out[-1]["obs"][0][0][:4]) - int(c["obs"][0][0][:4]) >= 5:
            out.append(c)
    return out


# ---------------------------------------------------------------- the IMF files in this platform's own bank

IMF_BANK = "data/warm/imf-full/src/%s.xml.gz"
ATTR = re.compile(rb'([\w:]+)="([^"]*)"')
NOTDIM = {b"SCALE", b"DECIMALS_DISPLAYED"}


def imf_stream(chunks, want):
    """SDMX-ML in pieces -> (country, measure key, frequency, scale, [(period, value)]) for the measures in `want`.
    A series' key is every attribute before FREQUENCY, joined with dots, without the country."""
    d = zlib.decompressobj(31)
    buf = b""

    def one(part):
        end = part.find(b">")
        a = ATTR.findall(part[:end])
        c, key, fr, sc = None, [], None, None
        for k, v in a:
            if k in (b"COUNTRY", b"REF_AREA"):
                c = v
            elif k == b"FREQUENCY":
                fr = v
            elif k == b"SCALE":
                sc = v
            elif fr is None and k not in NOTDIM and k.isupper():
                key.append(v)
        key = b".".join(key).decode()
        if c is None or fr is None or key not in want:
            return None
        obs = []
        for m in re.finditer(rb"<(?:\w+:)?Obs\b([^>]*)>", part[end:]):
            o = dict(ATTR.findall(m.group(1)))
            p, v = o.get(b"TIME_PERIOD"), o.get(b"OBS_VALUE")
            if p and v:
                q, x = N.period(p.decode()), N.num(v.decode())
                if q and x is not None:
                    obs.append((q[0], x))
        return (c.decode(), key, fr.decode(), (sc or b"").decode(), obs) if obs else None

    for ch in chunks:
        buf += d.decompress(ch)
        parts = re.split(rb"<(?:\w+:)?Series\b", buf)
        for p in parts[1:-1]:
            r = one(p)
            if r:
                yield r
        buf = (b"<Series" + parts[-1]) if len(parts) > 1 else buf[-64:]
    parts = re.split(rb"<(?:\w+:)?Series\b", buf)
    for p in parts[1:]:
        r = one(p)
        if r:
            yield r


def imf_rows(stream, e, today=None):
    """`m` = [[key, name, unit, category], ...].  Two versions of one series (another base year, another method): the newest and longest wins."""
    want = {m[0]: m for m in e["m"]}
    best = {}
    this = (today or date.today()).year
    for c, key, fr, sc, obs in stream:
        if c not in NAME or fr not in FINE:
            continue
        if e.get("actual"):                                            # the outlook's own forecasts are no readings
            obs = [o for o in obs if int(o[0][:4]) < this]
        if not obs:
            continue
        obs.sort()
        k = (c, key, fr)
        if k not in best or (obs[-1][0], len(obs)) > (best[k][0][-1][0], len(best[k][0])):
            best[k] = (obs, sc)
    by = {}
    for (c, key, fr), (obs, sc) in best.items():
        f = want[key][4] if len(want[key]) > 4 else 1
        by.setdefault((c, key), []).append({"freq": fr, "obs": [(d, v * f) for d, v in obs] if f != 1 else obs, "scale": sc})
    out = []
    for (c, key), cands in by.items():
        _, n, u, cat = want[key][:4]
        for s in finest(cands, today):
            out.append({"id": "%s.%s.%s" % (c, N.slugid(re.sub(r"[._]+", "_", key)), s["freq"]), "name": "%s: %s" % (NAME[c], n), "unit": u, "freq": s["freq"], "cat": cat, "obs": s["obs"],
                        "scale": s["scale"]})
    return N.finish(out, 4)


def _s3():
    import boto3
    return boto3.client("s3")


def imf(net, e):
    """One IMF data set from the bank (justhodl-imf-full refreshes it each week): the headline measures of every country."""
    b = _s3().get_object(Bucket="justhodl-dashboard-live", Key=IMF_BANK % e["t"])
    return imf_rows(imf_stream(b["Body"].iter_chunks(1 << 20), {m[0] for m in e["m"]}), e)


def stamp(e):
    """What tells that a source has not changed since it was read (only the bank's own files have one)."""
    if e["k"] != "imf":
        return None
    return _s3().head_object(Bucket="justhodl-dashboard-live", Key=IMF_BANK % e["t"])["ETag"].strip('"')


# ---------------------------------------------------------------- United Nations national accounts (main aggregates)

UN_PLACES = {"China, Hong Kong SAR": "Hong Kong", "China, Macao SAR": "Macau", "China (mainland)": "China", "Côte d'Ivoire": "Ivory Coast", "D.R. of the Congo": "DR Congo", "Iran (Islamic Republic of)": "Iran",
             "Lao People's DR": "Laos", "Republic of Korea": "South Korea", "D.P.R. of Korea": "North Korea", "Republic of Moldova": "Moldova", "Russian Federation": "Russia", "Syrian Arab Republic": "Syria",
             "Türkiye": "Turkey", "U.R. of Tanzania: Mainland": "Tanzania", "United Republic of Tanzania": "Tanzania", "Viet Nam": "Vietnam", "Brunei Darussalam": "Brunei", "Cabo Verde": "Cape Verde",
             "Venezuela (Bolivarian Republic of)": "Venezuela", "Bolivia (Plurinational State of)": "Bolivia", "State of Palestine": "Palestine", "Micronesia (FS of)": "Micronesia", "Curaçao": "Curacao",
             "Sint Maarten (Dutch part)": "Sint Maarten", "Czechia": "Czech Republic", "St. Lucia": "Saint Lucia", "St. Kitts and Nevis": "Saint Kitts and Nevis",
             "St. Vincent and the Grenadines": "Saint Vincent and the Grenadines", "Congo": "Republic of the Congo", "The Gambia": "Gambia", "Netherlands (Kingdom of the)": "Netherlands"}
UN_ITEMS = (("gross domestic product", "GDP", "GDP"), ("household consumption", "HC", "Household consumption"), ("general government final", "GC", "Government consumption"),
            ("gross fixed capital", "GFCF", "Fixed investment"), ("gross capital formation", "GCF", "Investment"), ("changes in inventories", "INV", "Change in inventories"), ("exports of", "X", "Exports of goods and services"),
            ("imports of", "M", "Imports of goods and services"), ("agriculture, hunting", "AGR", "GDP from agriculture"), ("mining, manufacturing, utilities", "IND", "GDP from industry (mining, manufacturing, utilities)"),
            ("manufacturing", "MAN", "GDP from manufacturing"), ("construction", "CON", "GDP from construction"), ("wholesale", "TRD", "GDP from trade, hotels and restaurants"),
            ("transport", "TRA", "GDP from transport and communication"), ("other activities", "OTH", "GDP from other services"), ("total value added", "GVA", "Gross value added"), ("final consumption", "FC", "Final consumption"))


def unna_rows(rows, e, places=None):
    """Header row: CountryID, Country, IndicatorName, 1970, 1971, ..."""
    at = next(i for i, r in enumerate(rows) if r and "country" in str(r[0] or "").lower() and any(str(x or "").strip() == "1990" for x in r))
    head = [str(x or "").strip() for x in rows[at]]
    years = [(i, h) for i, h in enumerate(head) if re.fullmatch(r"\d{4}(\.0)?", h)]
    code = {v: k for k, v in NAME.items() if not k.startswith("G") or len(k) == 3}
    out = []
    for r in rows[at + 1:]:
        if len(r) < 4 or not r[1]:
            continue
        c = N.clean(r[1])
        c = UN_PLACES.get(c, c)
        if "former" in c.lower() or "zanzibar" in c.lower() or c.startswith("Yemen: ") or c.startswith("Sudan (") or c.startswith("Ethiopia ("):
            continue
        low = N.clean(r[2]).lower()
        it = next((x for x in UN_ITEMS if low.startswith(x[0]) or x[0] in low[:60]), None)
        if not it:
            continue
        obs = [(h[:4] + "-01-01", N.num(r[i])) for i, h in years if i < len(r)]
        out.append({"id": "%s.%s.%s" % (code.get(c) or N.slugid(c), it[1], e["s"]), "name": "%s: %s, %s" % (c, it[2], e["n"]), "unit": e["u"], "freq": "A", "cat": "gdp", "obs": [o for o in obs if o[1] is not None]})
    return N.finish(out, 5)


def unna(net, e):
    from ns_read import xlsx_rows
    return unna_rows(xlsx_rows(net.get("https://unstats.un.org/unsd/amaapi/api/file/%s" % e["f"], wall=200)), e)


# ---------------------------------------------------------------- International Labour Organization (ILOSTAT)

def ilo_rows(texts, e, today=None):
    """[(frequency, csv text)] of one indicator -> one series a country and class; where a country has several surveys, the one kept up longest."""
    lab = e.get("l") or {}
    by = {}
    for fr, raw in texts:
        for r in csv.DictReader(io.StringIO(raw.lstrip("\ufeff"))):
            c = r.get("ref_area")
            v = N.num(r.get("obs_value"))
            p = N.period(r.get("time"))
            if c not in NAME or v is None or not p or r.get("obs_status") in ("U", "S"):
                continue
            by.setdefault((c, r.get("classif1") or "", fr), {}).setdefault(r.get("source") or "", []).append((p[0], v))
    groups = {}
    for (c, k, fr), src in by.items():
        obs = max((sorted(o) for o in src.values()), key=lambda o: (o[-1][0][:4], len(o)))
        if fr == "A":                                                     # the office's own estimates run into next year: a forecast is no reading
            obs = [o for o in obs if int(o[0][:4]) < (today or date.today()).year]
        groups.setdefault((c, k), []).append({"freq": fr, "obs": obs})
    out = []
    for (c, k), cands in groups.items():
        if lab and k not in lab:
            continue
        for s in finest(cands, today):
            n = "%s: %s" % (NAME[c], e["n"]) + (", " + lab[k] if lab.get(k) else "")
            mul = e.get("x", 1)
            out.append({"id": "%s.%s%s.%s" % (c, e["t"], ("." + N.slugid(k.split("_", 2)[-1])) if len(lab) > 1 else "", s["freq"]), "name": n, "unit": e.get("u"), "freq": s["freq"], "cat": e["c"],
                        "obs": [(d, v * mul) for d, v in s["obs"]]})
    return N.finish(out, 3)


def ilo(net, e):
    texts = []
    for f in e.get("f", "MQA"):
        for q in e.get("q") or [""]:
            try:
                texts.append((f, net.text("https://rplumber.ilo.org/data/indicator/?id=%s_%s&type=code&format=.csv%s" % (e["i"], f, q), wall=200, timeout=120)))
            except RuntimeError:
                if f == e.get("f", "MQA")[-1] and not texts:
                    raise
    return ilo_rows(texts, e)


# ---------------------------------------------------------------- Tax Foundation: corporate income tax rates since 1980

def taxf_rows(raw):
    by = {}
    for r in csv.DictReader(io.StringIO(raw.lstrip("\ufeff"))):
        v = N.num(r.get("rate"))
        c = r.get("iso_3")
        if c in NAME and v is not None and re.fullmatch(r"\d{4}", r.get("year") or ""):
            by.setdefault(c, []).append((r["year"] + "-01-01", v))
    return N.finish([{"id": c + ".CTR", "name": "%s: Corporate tax rate (national and local together)" % NAME[c], "unit": "percent", "freq": "A", "cat": "gov", "obs": o} for c, o in by.items()], 3)


def taxf(net, e):
    return taxf_rows(net.text("https://raw.githubusercontent.com/TaxFoundation/worldwide-corporate-tax-rates/master/final_data/final_data_long.csv"))


# ---------------------------------------------------------------- African national data pages (one open service a country, no key)

FR_EN = (("Produit intérieur brut", "Gross domestic product"), ("PIB", "GDP"), ("Indice des prix à la consommation", "Consumer price index"), ("Indice Harmonisé", "Harmonised index"), ("Exportations", "Exports"), ("Importations", "Imports"),
         ("Avoirs de reserve", "Reserve assets"), ("Avoirs extérieurs nets", "Net foreign assets"), ("Masse monétaire", "Broad money"), ("Base monétaire", "Monetary base"), ("Taux de chômage", "Unemployment rate"),
         ("Dette extérieure", "External debt"), ("Dette publique", "Public debt"), ("Dette", "Debt"), ("Agriculture et activités", "Agriculture and activities"), ("Activités extractives", "Mining"), ("Activités de fabrication", "Manufacturing"),
         ("Activités", "Activities"), ("Autres services", "Other services"), ("Commerce et réparation", "Trade and repair"), ("Commerce", "Trade"), ("Consommation finale", "Final consumption"), ("des ménages", "of households"),
         ("Investissement", "Investment"), ("Produits alimentaires et boissons non alcoolisées", "Food and non-alcoholic drinks"), ("Boissons alcoolisées", "Alcoholic drinks"), ("Transports", "Transport"), ("Communications", "Communication"),
         ("Santé", "Health"), ("Enseignement", "Education"), ("Loisirs et culture", "Recreation and culture"), ("Restaurants et hôtels", "Restaurants and hotels"), ("Biens et services divers", "Other goods and services"),
         ("Articles d'habillement et chaussures", "Clothing and footwear"), ("Logement, eau, gaz, électricité et autres combustibles", "Housing, water, gas, electricity and other fuels"),
         ("Meubles, articles de ménage et entretien courant du foyer", "Furniture and household goods"), ("Indice global", "All items"), ("INDICE GLOBAL", "All items"), ("Ensemble", "Total"), ("Administration publique", "Public administration"),
         ("Conta Corrente", "Current account"), ("Índice de Preços no Consumidor", "Consumer price index"))
STEP = {"A": 12, "S": 6, "H": 6, "Q": 3, "M": 1}


def english(t):
    from ns_french import french, plain
    if re.search(r"[^\x00-\x7f]|\b(de|des|du|et|la|le|les|en|aux?|sante|enseignement|urbain|hors)\b|\bd'", plain(t) if t.isascii() else t, re.I):
        e = french(t)
        if e != t:
            return e
    for a, b in FR_EN:
        t = t.replace(a, b)
    return t


def africa_rows(doc, e):
    """Series with their dimensions named, a start date and a value for each period after it."""
    rows = doc.get("data") or []
    keep = {k: re.compile(v, re.I) for k, v in (e.get("w") or {}).items()}
    dims = [k for k in (rows[0] if rows else {}) if isinstance(rows[0][k], dict)]
    vary = [k for k in dims if len({(s.get(k) or {}).get("key") for s in rows}) > 1]
    out = []
    for s in rows:
        if any(not rx.search(str((s.get(k) or {}).get("name") or "")) for k, rx in keep.items()):
            continue
        f = {"H": "S"}.get(s.get("frequency"), s.get("frequency"))
        d0 = str(s.get("startDate") or "")[:10]
        if f not in STEP or not N.period(d0):
            continue
        y, m = int(d0[:4]), int(d0[5:7])
        obs = []
        for i, v in enumerate(s.get("values") or []):
            if isinstance(v, dict):
                v = v.get("value")
            x = N.num(v)
            if x is not None:
                t = y * 12 + m - 1 + i * STEP[f]
                obs.append(("%04d-%02d-01" % (t // 12, t % 12 + 1), x))
        labs = [english(N.clean((s.get(k) or {}).get("name"))) for k in dims if k in vary or len(dims) == 1]
        labs = [x for x in labs if x and x.lower() not in ("not applicable", "total")]
        n = "%s: %s" % (e["p"], ", ".join([e["n"]] + [x for x in labs if x.lower() != e["n"].lower()]))
        u = N.clean(s.get("unit") or "")                                  # `scale` is how the page shows it: the values come whole
        code = "-".join(str((s.get(k) or {}).get("id") or (s.get(k) or {}).get("key")) for k in (vary or dims[:1]))
        if re.search(r"(^|[_.-])WT(-|$|_)", code) or re.search(r"\b(weights?|pond[ée]ration)\b", n + " " + u, re.I):
            continue                                                      # an index's weights are no economic series
        out.append({"id": N.slugid("%s.%s.%s" % (e["t"], code, f)), "name": n[:300], "unit": u or None, "freq": f, "cat": e["c"], "obs": obs})
    return N.finish(out, 6)[:e.get("max", 150)]


def africa(net, e):
    base = "https://%s.opendataforafrica.org/api/2.0/data?datasetId=%s" % (e["h"], e["t"])
    doc = net.json(base, timeout=90)
    more, n = doc.get("continuationToken"), 1
    while more and n < e.get("pages", 3):
        d = net.json(base + "&continuationToken=" + more, timeout=90)
        doc["data"] += d.get("data") or []
        more, n = d.get("continuationToken"), n + 1
    return africa_rows(doc, e)


# ---------------------------------------------------------------- CEPALSTAT (Latin America and the Caribbean)

def cepal_rows(dim, dat, e):
    """The indicator's dimensions ({id, name, members}) and its rows {value, dim_<id>: member} -> a series a country."""
    ds = dim["body"]["dimensions"]
    names = {d["id"]: {m["id"]: N.clean(m["name"]) for m in d["members"]} for d in ds}
    iso = {}
    for d in ds:
        for m in d["members"]:
            if m.get("iso3"):
                iso[m["id"]] = m["iso3"]
    unit = N.clean(((dat["body"].get("metadata") or {}).get("unit")) or "")
    if re.fullmatch(r"in national currenc(y|ies)", unit, re.I):
        unit = "national currency, in the unit the country publishes"
    label = {d["id"]: N.clean(d["name"]) for d in ds}
    place = next((i for i, n in label.items() if re.search(r"^countr|countries", n, re.I)), None)
    year = next((i for i, n in label.items() if re.search(r"^years?", n, re.I)), None)
    parts = [i for i in label if i not in (place, year) and N.splits_year([x for x in names[i].values()])]
    rest = [i for i in label if i not in (place, year) and i not in parts]
    by = {}
    for r in dat["body"]["data"]:
        c = names[place].get(r.get("dim_%s" % place))
        y = names[year].get(r.get("dim_%s" % year))
        v = N.num(r.get("value"))
        if not c or not y or v is None or not re.fullmatch(r"\d{4}", y):
            continue
        code = r.get("iso3") or iso.get(r.get("dim_%s" % place))
        if code not in NAME:
            continue
        fr, dt = "A", y + "-01-01"
        if parts:
            q = N.part_of_year(names[parts[0]].get(r.get("dim_%s" % parts[0])))
            if not q:
                continue
            fr, dt = q[0], "%s-%02d-01" % (y, q[1] if q[0] == "M" else q[1] * 3 - 2)
        k = (code, fr) + tuple(r.get("dim_%s" % i) for i in rest)
        by.setdefault(k, {})[dt] = v
    vary = [n for n, i in enumerate(rest) if len({k[2 + n] for k in by}) > 1]
    keep = {i: re.compile(e["w"], re.I) for i in rest} if e.get("w") else {}
    out = []
    for k, o in by.items():
        labs = [names[rest[n]].get(k[2 + n], "") for n in vary]
        if keep and labs and not any(rx.search(x) for x in labs for rx in keep.values()):
            continue
        out.append({"id": N.slugid("%s.%s%s.%s" % (k[0], e["t"], "".join("-%s" % k[2 + n] for n in vary), k[1])), "name": ("%s: %s" % (NAME[k[0]], ", ".join([e["n"]] + [x for x in labs if x])))[:300],
                    "unit": unit or e.get("u"), "freq": k[1], "cat": e["c"], "obs": list(o.items())})
    return N.finish(out, 5)[:e.get("max", 400)]


def cepal_names(dim, es):
    """A member the office left without an English name (it says "descripcion_ingles") gets its Spanish one."""
    own = {m["id"]: m["name"] for d in es["body"]["dimensions"] for m in d["members"]}
    for d in dim["body"]["dimensions"]:
        for m in d["members"]:
            if "descripcion_" in str(m.get("name")):
                m["name"] = own.get(m["id"]) or ""
    return dim


def cepal(net, e):
    base = "https://api-cepalstat.cepal.org/cepalstat/api/v1/indicator/%s/" % e["t"]
    dim = net.json(base + "dimensions?lang=en&format=json&in=1", timeout=90)
    if "descripcion_" in json.dumps(dim):
        dim = cepal_names(dim, net.json(base + "dimensions?lang=es&format=json&in=1", timeout=90))
    return cepal_rows(dim, net.json(base + "data?lang=en&format=json", timeout=120), e)


READ = {"imf": imf, "unna": unna, "ilo": ilo, "taxf": taxf, "africa": africa, "cepal": cepal}
