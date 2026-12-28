"""yearly_web - yearly changes read straight from the office that publishes them, for countries no bank of ours carries: China's statistics
office (its monthly releases), Hong Kong's Census and Statistics Department, Taiwan's statistics office, Eurostat, and the OECD for the two
countries that publish by quarter. No key, one read a table a day. Every reader gives {name: [[first day of the period, value]]}, oldest first."""
import csv
import html
import io
import json
import re
import time
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor

UA = {"User-Agent": "Mozilla/5.0 (compatible; research data reader)"}
MONTHS = "January February March April May June July August September October November December".split()
NBS = "https://www.stats.gov.cn/english/PressRelease/"
HK = "https://www.censtatd.gov.hk/api/get.php?id=%s&lang=en&full_series=1"
TW = "https://nstatdb.dgbas.gov.tw/dgbasAll/webMain.aspx?sdmx/%s/%s.1+2+3+4..%s.&startTime=%d&endTime=%d"
EUROSTAT = "https://ec.europa.eu/eurostat/api/dissemination/sdmx/2.1/data/%s/%s?format=SDMX-CSV&startPeriod=%d-01"
OECD = "https://sdmx.oecd.org/public/rest/data/OECD.SDD.STES,DSD_KEI@DF_KEI,4.0/AUS+NZL.Q.PRVM.GR.BTE.Y.GY?format=csvfile&startPeriod=%d-Q1"
ES = {"ip": ("sts_inpr_m", "M.PRD.B-D.CA.PCH_SM."), "rs": ("sts_trtu_m", "M.VOL_SLS.G47.CA.PCH_SM."),
      "pd": ("sts_inppd_m", "M.PRC_PRR_DOM.B-E36.NSA.PCH_SM."), "pt": ("sts_inpp_m", "M.PRC_PRR.B-E36.NSA.PCH_SM.")}
# name -> (table, fields that must match)
CSD = {"exports": ("410-50001", {"sv": "VAL_TX"}), "gdp": ("310-31001", {"sv": "CON"}), "industry": ("610-65001", {"sv": "IP_INDEX", "IND": "ind_QSIP_C"}),
       "producer": ("520-62001", {"sv": "PPI", "IND": "ind_PPI_IND_C"}), "retail": ("620-67002", {"sv": "VAL_IDX_RS", "OUTLET_TYPE": ""})}
DGBAS = {"gdp": ("A018101010", "3", "Q"), "industry": ("A050104010", "1", "M"), "producer": ("A030701015", "1", "M")}
UP, DOWN = "increased|rose|grew|expanded|went up|was up|climbed|up", "decreased|fell|declined|dropped|went down|was down|shrank|down"
CHANGE = r"(?:[^.;]|\.\d){0,120}?\b(%s|%s)\b(?: by)? ([\d.]+) ?(?:%%|percent) year[ -]on[ -]year" % (UP, DOWN)
RELEASES = {"producer": (r"Industrial Producer Price Ind\w+ in (\w+) (\d{4})", r"producer price index for industrial products"),
            "industry": (r"Industrial Production Operation (?:in|from January to) (\w+) (\d{4})", r"value added of (?:the )?industrial enterprises above (?:the )?designated size"),
            "retail": (r"Total Retail Sales of Consumer Goods (?:in|from January to) (\w+) (\d{4})", r"In %s,[^.]{0,40}total retail sales of consumer goods")}


def get(url, timeout=45):
    for i in range(2):
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=timeout) as r:
                return r.read().decode("utf-8", "replace")
        except Exception:  # noqa: BLE001 - one more try, then the caller notes it
            if i:
                raise
            time.sleep(3)


def words(page):
    page = re.sub(r"(?s)<(script|style)\b.*?</\1>", " ", page)
    return re.sub(r"\s+", " ", html.unescape(re.sub(r"<[^>]+>", " ", page))).replace("\u2019", "'")


def release_link(page, kind):
    """(address, first day of the month) of the newest release of one kind on the office's list."""
    best = None
    for href, text in re.findall(r'<a[^>]+href="([^"]+)"[^>]*>(.*?)</a>', page, re.S):
        m = re.search(RELEASES[kind][0], words(text))
        if m and m[1] in MONTHS:
            day = "%s-%02d-01" % (m[2], MONTHS.index(m[1]) + 1)
            url = urllib.parse.urljoin(NBS, href)
            if url.startswith(("https://www.stats.gov.cn/english/", "http://www.stats.gov.cn/english/")) and (best is None or day > best[1]):
                best = (url.replace("http://", "https://"), day)
    return best


def release_value(page, kind, day):
    """The month's change on a year earlier in the release's own sentence; None when the sentence is not there (January and February come together)."""
    if day[5:7] in ("01", "02") and kind != "producer":
        return None
    lead = RELEASES[kind][1]
    lead = lead % MONTHS[int(day[5:7]) - 1] if "%s" in lead else lead
    m = re.search(lead + r"(?: \(PPI\))?" + CHANGE, words(page))
    if not m:
        return None
    return float(m[2]) * (-1 if re.fullmatch(DOWN, m[1]) else 1)


def china(web):
    page, out = web(NBS), {}
    for kind in RELEASES:
        at = release_link(page, kind)
        if at:
            v = release_value(web(at[0]), kind, at[1])
            if v is not None:
                out["CN." + kind] = [[at[1], v]]
    return out


def first_day(period, freq):
    y, m = int(period[:4]), int(period[4:6])
    return "%d-%02d-01" % (y, m - 2 if freq == "Q" else m)


def hong_kong(doc, fields):
    """[[day, change]] of one line of a table; freq Q periods are named by their last month."""
    out = {}
    for r in doc["dataSet"]:
        if r.get("freq") in ("M", "Q") and r.get("svDesc") == "Year-on-year % change" and isinstance(r.get("figure"), (int, float)) and all(str(r.get(k)) == v for k, v in fields.items()):
            out[first_day(str(r["period"]), r["freq"])] = float(r["figure"])
    return [[d, out[d]] for d in sorted(out)]


def taiwan(doc, field):
    """[[day, value]]; periods still to come stand as 0 at the end and are no reading."""
    dims, out = doc["data"]["structure"]["dimensions"], []
    when = [x["id"] for x in dims["observation"][0]["values"]]
    for key, s in doc["data"]["dataSets"][0]["series"].items():
        if dims["series"][0]["values"][int(key.split(":")[0])]["id"] != field:
            continue
        for i, v in sorted((int(i), v) for i, v in s["observations"].items()):
            m = re.fullmatch(r"(\d{4})-([MQ])(\d{1,2})", when[i])
            if m and v and v[0] is not None:
                out.append(["%s-%02d-01" % (m[1], int(m[3]) * 3 - 2 if m[2] == "Q" else int(m[3])), float(v[0])])
        break
    while out and out[-1][1] == 0:
        out.pop()
    return out


def eurostat(text):
    """{country: [[day, change]]}; Greece and the United Kingdom under the letters the rows use."""
    acc = {}
    for r in csv.DictReader(io.StringIO(text)):
        if r.get("OBS_VALUE") and re.fullmatch(r"\d{4}-\d{2}", r.get("TIME_PERIOD") or ""):
            acc.setdefault({"EL": "GR", "UK": "GB"}.get(r["geo"], r["geo"]), {})[r["TIME_PERIOD"] + "-01"] = float(r["OBS_VALUE"])
    return {k: [[d, v[d]] for d in sorted(v)] for k, v in acc.items()}


def oecd(text):
    acc = {}
    for r in csv.DictReader(io.StringIO(text)):
        m = re.fullmatch(r"(\d{4})-Q([1-4])", r.get("TIME_PERIOD") or "")
        if m and r.get("OBS_VALUE"):
            acc.setdefault(r["REF_AREA"], {})["%s-%02d-01" % (m[1], int(m[2]) * 3 - 2)] = float(r["OBS_VALUE"])
    return {k: [[d, v[d]] for d in sorted(v)] for k, v in acc.items()}


def read(names, year, web=get):
    """({name: obs}, {source: error}) for names like CN.producer, HK.exports, TW.gdp, ES.ip.FR, OECD.AUS."""
    jobs = {}
    if any(n.startswith("CN.") for n in names):
        jobs["china"] = lambda: china(web)
    for k, (table, fields) in CSD.items():
        if "HK." + k in names:
            jobs["hk." + k] = lambda k=k, table=table, fields=fields: {"HK." + k: hong_kong(json.loads(web(HK % table)), fields)}
    for k, (table, field, f) in DGBAS.items():
        if "TW." + k in names:
            jobs["tw." + k] = lambda k=k, table=table, field=field, f=f: {"TW." + k: taiwan(json.loads(web(TW % (table, field, f, year - 2, year))), field)}
    for k, (table, key) in ES.items():
        if any(n.startswith("ES.%s." % k) for n in names):
            jobs["es." + k] = lambda k=k, table=table, key=key: {"ES.%s.%s" % (k, c): o for c, o in eurostat(web(EUROSTAT % (table, key, year - 1))).items()}
    if any(n.startswith("OECD.") for n in names):
        jobs["oecd"] = lambda: {"OECD." + k: o for k, o in oecd(web(OECD % (year - 1))).items()}
    have, errors = {}, {}

    def one(k):
        try:
            return k, jobs[k](), None
        except Exception as e:  # noqa: BLE001 - an office that does not answer leaves its rows as they are
            return k, {}, "%s %s" % (type(e).__name__, str(e)[:80])
    with ThreadPoolExecutor(6) as pool:
        for k, got, bad in pool.map(one, jobs):
            if bad:
                errors[k] = bad
            have.update({n: o for n, o in got.items() if n in names and o})
    return have, errors
