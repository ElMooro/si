"""fc_build: pure parts of justhodl-fred-cache (no network, no AWS).

data/fred-cache.json is a map {FRED id: [observation, ...]}, newest first, at most
KEEP observations, values as floats, missing values ('.') dropped, and the first
observation carries {"_meta": {"fetched_at": ISO time}}. The shared FRED shim and
several engines read it; the shim serves it only when fetched_at is recent."""

KEEP = 120

SERIES = (
    "A191RL1Q225SBEA", "AAA10Y", "ACDGNO", "AMTMTI", "ANFCI", "AWHMAN", "BAA10Y", "BAMLC0A0CM", "BAMLC0A0CMEY",
    "BAMLC0A1CAAA", "BAMLC0A1CAAAEY", "BAMLC0A2CAA", "BAMLC0A3CA", "BAMLC0A4CBBB", "BAMLC0A4CBBBEY", "BAMLC1A0C13YEY",
    "BAMLC2A0C35YEY", "BAMLC3A0C57YEY", "BAMLC4A0C710YEY", "BAMLC7A0C1015YEY", "BAMLC8A0C15PYEY", "BAMLCC0A0CMTRIV",
    "BAMLEMCBPIOAS", "BAMLEMHBHYCRPIOAS", "BAMLH0A0HYM2", "BAMLH0A0HYM2EY", "BAMLH0A1HYBB", "BAMLH0A2HYBEY",
    "BAMLH0A3HYC", "BAMLHE00EHYIOAS", "BAMLHYH0A0HYM2TRIV", "BOGMBASE", "BOGZ1FL893020005Q", "BRALOLITONOSTSAM",
    "BSCICP03USM665S", "BUSLOANS", "CANLOLITONOSTSAM", "CCLACBM027NBOG", "CCSA", "CES0500000003", "CFNAI",
    "CHNLOLITONOSTSAM", "CIVPART", "CLVMNACSCAB1GQEA19", "CONSUMER", "CORCCACBS", "CP0000EZ19M086NEST", "CPALTT01USM657N",
    "CPIAUCSL", "CPIENGSL", "CPILFESL", "CPIUFDSL", "CSCICP03USM665S", "CUSR0000SAH1", "CUSR0000SAM2", "CUSR0000SETB01",
    "DAAA", "DBAA", "DCOILBRENTEU", "DCOILWTICO", "DEXBZUS", "DEXCAUS", "DEXCHUS", "DEXINUS", "DEXJPUS", "DEXKOUS",
    "DEXMXUS", "DEXSZUS", "DEXUSEU", "DEXUSUK", "DFF", "DFII10", "DFII30", "DFII5", "DGORDER", "DGS1", "DGS10",
    "DGS1MO", "DGS2", "DGS20", "DGS3", "DGS30", "DGS3MO", "DGS5", "DGS6MO", "DGS7", "DHHNGSP", "DPRIME", "DRALACBS",
    "DRCCLACBS", "DRCLACBS", "DRSFRMACBS", "DRTSCILM", "DRTSCIS", "DRTSSP", "DTWEXAFEGS", "DTWEXBGS", "DTWEXEMEGS",
    "EA19CPALTT01GYM", "ECBASSETSW", "ECBDFR", "ECBMLFR", "EFFR", "EXCSRESNS", "EXHOSLUSM495S", "EXPINF10YR",
    "EXPINF1YR", "FDHBFIN", "FDHBFRBN", "FRALOLITONOSTSAM", "FYGFDPUN", "GASREGW", "GDP", "GDPC1", "GFDEBTN",
    "GFDEGDQ188S", "H41RESPPALDKNWW", "HOUST", "HSN1F", "ICSA", "INDLOLITONOSTSAM", "INDPRO", "INTDSREZM193N",
    "IORB", "IPMAN", "IPMANSICS", "IR3TIB01EZM156N", "IRLTLT01EZM156N", "JPNASSETS", "JTSHIR", "JTSJOL", "JTSQUR",
    "KCFSI", "KORLOLITONOSTSAM", "LRHUTTTTEZM156S", "M1SL", "M2SL", "M2V", "MABMM301EZM189S", "MANEMP", "MANMM101EZM189S",
    "MCUMFN", "MEXLOLITONOSTSAM", "MICH", "MORTGAGE15US", "MORTGAGE30US", "MTSDS133FMS", "MULT", "MVLOAS",
    "NEWORDER", "NFCI", "NONREVSL", "PALLFNFINDEXM", "PALLFNFINDEXQ", "PAYEMS", "PCE", "PCEPI", "PCEPILFE",
    "PCOTTINDUSDM", "PCU2122212122210", "PERMIT", "PI", "PMAIZMTUSDM", "PNRGINDEXM", "PPIFIS", "PSOYBUSDM",
    "PWHEAMTUSDM", "REALLN", "RESPPLLOPNWW", "REVOLSL", "RPONTSYD", "RRPONTSYD", "RSAFS", "RTWEXBGS", "SLOAS",
    "SOFR", "SP500", "STLFSI4", "T10Y2Y", "T10Y3M", "T10YFF", "T10YIE", "T5YFF", "T5YIE", "T5YIFR", "TCU",
    "TEDRATE", "TERMT", "TOTALSL", "TOTCI", "TOTRESNS", "TWEXBGSMTH", "U6RATE", "UMCSENT", "UNRATE", "USALOLITONOSTSAM",
    "USSLIND", "VIXCLS", "WALCL", "WLCFLPCL", "WM2NS", "WORAL", "WPSFD49207", "WPU0561", "WSHOMCB", "WSHOSHO",
    "WTREGEN",
)


def parse(body_obj, fetched_at):
    """FRED observations JSON (newest first) -> cache list, or [] when nothing usable."""
    obs = body_obj.get("observations") if isinstance(body_obj, dict) else None
    out = []
    for o in obs or []:
        v = o.get("value") if isinstance(o, dict) else None
        d = o.get("date") if isinstance(o, dict) else None
        if not d or v in (None, "", "."):
            continue
        try:
            f = float(v)
        except (TypeError, ValueError):
            continue
        if f != f or f in (float("inf"), float("-inf")):
            continue
        out.append({"date": d, "value": f})
    out.sort(key=lambda r: r["date"], reverse=True)
    out = out[:KEEP]
    if out:
        out[0]["_meta"] = {"fetched_at": fetched_at}
    return out


def merge(old, fresh, series):
    """Fresh lists win; a series that failed keeps its old list untouched (its old
    fetched_at then tells readers it is stale). Returns (doc, counts)."""
    doc, n_fresh, n_kept, n_missing = {}, 0, 0, 0
    old = old if isinstance(old, dict) else {}
    for sid in series:
        if fresh.get(sid):
            doc[sid] = fresh[sid]; n_fresh += 1
        elif isinstance(old.get(sid), list) and old[sid]:
            doc[sid] = old[sid]; n_kept += 1
        else:
            n_missing += 1
    return doc, {"fresh": n_fresh, "kept_old": n_kept, "missing": n_missing, "series": len(series)}


def healthy(counts):
    """Write the cache only when most series came back fresh."""
    return counts["series"] > 0 and counts["fresh"] >= 0.7 * counts["series"]
