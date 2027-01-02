"""One search index over every data series in JustHodl (pure functions, no AWS).

Input: the data library's provider pages (data/library/p/...), already ordered most used first,
plus a short list of market headlines (futures, currencies, world indices, coins) that the
lambda keeps only when their prices answer. Output: small static files the chart search reads.

Files (all under data/search-lib/v2/<slot>/, gzipped; the manifest beside the slots carries counts, chunk size, key length):
  d/<k>.json             documents k*CHUNK .. (k+1)*CHUNK-1: [id, name, cat, src, info]
  t/<key>.json           postings for tokens whose first KEY characters are <key>: {token: "12s4e..."} or {token: 1} for a big token
  b/<token>.json         postings of a big token: "12s4e..."
  top/<c>.json           {p: postings}: best documents having a token that starts with <p>, for every <p> starting with <c>
  top/~.json             {"~<cat>": postings}: best documents of a category (empty query on a tab)
Few, larger files on purpose: the bucket bills every write twice (its archive copies each one), so 25,700 small files a
build cost more than anything the index is worth (2026-12-24, governor issue #205).
Postings: document numbers ascending (= rank), written as decimal gaps each followed by the
document's category letter, so a tab filters before any document is fetched.
"""
import re

CHUNK = 1000
KEY = 2              # a shard's key starts with this many characters
NAME_MAX = 140
SHARD_MAX = 400000   # bytes (about a third of that on the wire); a bigger shard splits by one more character
CAP = 20000          # postings kept per token (the best ranked)
BIG = 3000           # tokens with more postings get their own file
TOP_N = 120
TOKEN_MAX = 24       # longer tokens (machine ids) are not searchable words

CATS = [("s", "Stocks"), ("f", "Funds"), ("u", "Futures"), ("x", "Forex"), ("c", "Crypto"),
        ("i", "Indices"), ("b", "Bonds"), ("e", "Economy"), ("o", "Options"), ("d", "Datasets")]

STOP = set("the of and for in on to by a an with from at per all its as or be is".split())

# Rank weight per provider: higher comes earlier when names tie in a search.
WEIGHT = {"headline": 1000, "instrument": 4, "fred": 2.5, "official-yields": 3, "tv": 0.8, "bls": 0.6, "eia": 0.6,
          "coinmetrics": 1.2, "cryptoquant": 1.5, "defillama": 1.2, "altsbtc": 2.5, "embaskets": 3, "worldcurves": 20, "cryptovenues": 1.5, "bitview": 1.3, "cryptodesk": 3, "coinbase": 1.5, "deribit": 2, "occ": 1.5,
          "cboe": 1.2, "dtcc": 1.2, "cftc": 1.2, "treasury": 1, "boe": 1.2, "ecb": 1, "imf": 0.8, "oecd": 0.8,
          "census-us": 0.3, "snb": 0.3, "boj": 0.4, "worldbank": 0.3, "statcan": 0.4, "eurostat": 0.5, "fed-board": 0.6,
          "regionalfed": 1, "te-mirror": 1.5, "ofr-fsi": 2, "nyfed": 0.8, "bea": 0.8, "census": 0.5}
DATASET_WEIGHT = 0.2
NATSTATS_WEIGHT = 1.1          # national statistics offices and central banks read at the source (justhodl-national-stats)

CRYPTO_PROV = {"coinmetrics", "cryptoquant", "defillama", "coinbase", "altsbtc", "cryptovenues", "bitview", "cryptodesk"}
OPTION_PROV = {"occ", "deribit"}
BOND_PROV = {"official-yields", "worldcurves", "tic", "dtcc", "eiopa"}
BOND_RE = re.compile(r"\b(yields?|treasur\w*|bonds?|gilts?|bunds?|jgbs?|t-bills?|notes? rate|term premium|cds|credit default|"
                     r"option-adjusted spread|corporate index|high yield|govt|government securities|coupon|maturity)\b", re.I)
FX_RE = re.compile(r"\b(exchange rates?|foreign exchange|per u\.?s\.? dollar|against usd|to u\.?s\.? dollar|tipo de cambio|"
                   r"currency|effective exchange)\b", re.I)
OPT_RE = re.compile(r"\b(options?|implied vol\w*|put.call|volatility index|vix|skew index)\b", re.I)
EXCH_TV = re.compile(r"^(NASDAQ|NYSE|AMEX|ARCA|BATS|NYSEARCA):([A-Z][A-Z0-9.\-]{0,9})$")
FUND_TYPES = {"etf", "etn", "etv", "fund", "mf", "cef", "ets"}
TOKEN_SPLIT = re.compile(r"[^0-9a-z]+")


def norm(s):
    s = (s or "").lower()
    s = s.replace("&", " ")
    return s


def tokens(text):
    out = []
    for t in TOKEN_SPLIT.split(norm(text)):
        if t and t not in STOP and len(t) <= TOKEN_MAX:
            out.append(t)
    return out


def compact(s):
    return re.sub(r"[^0-9a-z]", "", (s or "").lower())


def short_id(i):
    """What the search shows as the symbol: the id without its provider prefix."""
    if i.startswith("lib:"):
        rest = i[4:]
        return rest.split("/", 1)[1] if "/" in rest else rest
    if ":" in i and not re.match(r"^[A-Z0-9]{1,6}:[A-Z]", i):
        return i.split(":", 1)[1]
    return i


def category(prov, group, cat_id, row):
    rid, title, kind = row[0], row[1] or "", row[2]
    if kind == "d":
        return "d"
    if prov == "instrument":
        return "f" if (cat_id == "funds" or cat_id in FUND_TYPES) else "s"
    if prov in CRYPTO_PROV:
        return "c"
    if prov in OPTION_PROV or (prov == "cboe" and OPT_RE.search(title)):
        return "o"
    if prov == "cboe":
        return "i"
    if prov == "cftc":
        return "u"
    if prov in BOND_PROV or BOND_RE.search(title):
        return "b"
    if FX_RE.search(title):
        return "x"
    if OPT_RE.search(title) and prov not in ("bls", "eia", "census-us", "boj", "snb"):
        return "o"
    return "e"


def info_of(row, prov_name):
    """Short text shown under the source: frequency and last date when known."""
    unit, freq, last = row[3], row[4], row[6]
    bits = []
    if freq:
        bits.append(str(freq))
    if last:
        bits.append(str(last)[:10])
    return " · ".join(bits)


def collect(library_index, read_page, headlines=(), instrument_names=None):
    """Every searchable document with its rank key. read_page(slug, cat_id, n) -> rows."""
    names = {p["slug"]: p.get("name") or p["slug"] for p in library_index.get("providers", [])}
    docs = []        # [rankkey, id, name, cat, src, info, extra_tokens]
    seen = set()
    need_lib = {}    # headline id -> its doc, kept only when the library has that series
    for pos, h in enumerate(headlines):
        hid = h["id"]
        if hid in seen:
            continue
        seen.add(hid)
        doc = [pos * 1e-6, hid, h["name"], h["cat"], h.get("src") or "", h.get("info") or "", h.get("alias") or []]
        docs.append(doc)
        if h.get("lib"):
            need_lib[hid] = doc
    instrument_ids = set()
    skipped = {"tv_not_chartable": 0, "tv_duplicate": 0}
    pend_tv = []
    for p in library_index.get("providers", []):
        slug = p["slug"]
        head = read_page(slug, None, None) or {}
        pos = 0
        w = WEIGHT.get(slug, NATSTATS_WEIGHT if slug.startswith("ns-") else 0.7)
        for c in head.get("categories", []) or []:
            for n in range(c.get("pages") or 0):
                for row in read_page(slug, c["id"], n) or []:
                    if not row or not row[0]:
                        continue
                    rid = row[0]
                    if slug == "tv":
                        m = EXCH_TV.match(rid)
                        if not m:
                            skipped["tv_not_chartable"] += 1
                            continue
                        pend_tv.append((pos, w, m.group(2), row, c["id"]))
                        pos += 1
                        continue
                    if rid in seen:
                        hd = need_lib.pop(rid, None)
                        if hd is not None and not hd[5]:
                            hd[5] = info_of(row, names.get(slug, slug))
                        continue
                    seen.add(rid)
                    cat = category(slug, p.get("group"), c["id"], row)
                    ww = DATASET_WEIGHT if row[2] == "d" else w
                    src = names.get(slug, slug)
                    if slug == "instrument":
                        instrument_ids.add(rid)
                    docs.append([1 + pos / ww, rid, row[1] or rid, cat, src, info_of(row, src), []])
                    pos += 1
    for pos, w, tick, row, cid in pend_tv:
        if tick in instrument_ids or tick in seen:
            skipped["tv_duplicate"] += 1
            continue
        seen.add(tick)
        title = row[1] or tick
        cat = "f" if cid == "etf" else "s"
        docs.append([1 + pos / w, tick, title, cat, row[0].split(":")[0], "", []])
    missing = set(id(d) for d in need_lib.values())
    if missing:
        docs = [d for d in docs if id(d) not in missing]
    skipped["headline_not_in_library"] = sorted(need_lib)
    docs.sort(key=lambda d: d[0])
    return docs, skipped


def clip(name):
    name = re.sub(r"\s+", " ", name or "").strip()
    return name if len(name) <= NAME_MAX else name[:NAME_MAX - 1].rstrip() + "\u2026"


def enc_postings(nums, cats):
    out, prev = [], -1
    for n, c in zip(nums, cats):
        out.append("%d%s" % (n - prev - 1, c))
        prev = n
    return "".join(out)


def build(docs):
    """Files for the index from collect()'s ordered docs."""
    files = {}
    post = {}
    cat_of = []
    for n, d in enumerate(docs):
        _, rid, name, cat, src, info, extra = d
        cat_of.append(cat)
        toks = set(tokens(name))
        toks.update(tokens(rid))
        sid = compact(short_id(rid))
        if sid and len(sid) <= TOKEN_MAX:
            toks.add(sid)
        for a in extra:
            toks.add(compact(a))
            toks.update(tokens(a))
        for t in toks:
            if not t:
                continue
            lst = post.get(t)
            if lst is None:
                post[t] = [n]
            elif len(lst) < CAP:
                lst.append(n)
    # documents
    for k in range(0, len(docs), CHUNK):
        files["d/%d.json" % (k // CHUNK)] = {"b": k, "r": [[d[1], clip(d[2]), d[3], d[4], d[5]] for d in docs[k:k + CHUNK]]}
    # postings: big tokens get their own file; the rest go to shards keyed by the token's first
    # 3 characters, and a shard over SHARD_MAX splits by one more character (the manifest lists
    # every split key; a split key's own file keeps only the token equal to it).
    enc = {}
    big = 0
    for t, lst in post.items():
        e = enc_postings(lst, [cat_of[n] for n in lst])
        if len(lst) > BIG:
            files["b/%s.json" % t] = e
            enc[t] = 1
            big += 1
        else:
            enc[t] = e
    split = []
    shards = {}

    def place(key, toks):
        size = sum(len(t) + (len(enc[t]) if enc[t] != 1 else 1) + 6 for t in toks)
        if size <= SHARD_MAX or len(key) >= TOKEN_MAX:
            shards[key] = toks
            return
        split.append(key)
        sub = {}
        own = []
        for t in toks:
            if len(t) == len(key):
                own.append(t)
            else:
                sub.setdefault(t[:len(key) + 1], []).append(t)
        shards[key] = own
        for k2, tk in sub.items():
            place(k2, tk)

    first = {}
    for t in enc:
        first.setdefault(t[:KEY], []).append(t)
    for key, toks in first.items():
        place(key, toks)
    for key, toks in shards.items():
        if toks:
            files["t/%s.json" % key] = {t: enc[t] for t in toks}
    split_set = set(split)
    # best documents per 1-2 character prefix and per category
    tops = {}
    for t, lst in post.items():
        for L in range(1, len(t) + 1):
            p = t[:L]
            if L <= 2 or p in split_set:
                cur = tops.setdefault(p, [])
                cur.extend(lst[:TOP_N])
                if len(cur) > 8 * TOP_N:
                    tops[p] = sorted(set(cur))[:TOP_N]
            elif L > 2:
                break
    for p, cur in tops.items():
        lst = sorted(set(cur))[:TOP_N]
        files.setdefault("top/%s.json" % p[0], {})[p] = enc_postings(lst, [cat_of[n] for n in lst])
    for c, _ in CATS:
        lst = [n for n, cc in enumerate(cat_of) if cc == c][:TOP_N]
        files.setdefault("top/~.json", {})["~" + c] = enc_postings(lst, [cat_of[n] for n in lst])
    counts = {}
    for c in cat_of:
        counts[c] = counts.get(c, 0) + 1
    stats = {"docs": len(docs), "tokens": len(post), "shards": len(shards), "big_tokens": big, "categories": counts}
    return files, stats, sorted(split)
