"""yearly_web - yearly changes read straight from the office that publishes them, for countries no bank of ours carries: China's statistics
office (its monthly releases), Hong Kong's Census and Statistics Department, Taiwan's statistics office, Eurostat, the offices of the UK,
Canada, Korea and India for producer prices, and the OECD for the two countries that publish by quarter. No key, one read a table a day. Every reader gives {name: [[first day of the period, value]]}, oldest first."""
import csv
import html
import io
import json
import re
import ssl
import time
import urllib.parse
import urllib.request
import zipfile
from concurrent.futures import ThreadPoolExecutor
from datetime import date, timedelta

UA = {"User-Agent": "Mozilla/5.0 (compatible; research data reader)"}
MONTHS = "January February March April May June July August September October November December".split()
NBS = "https://www.stats.gov.cn/english/PressRelease/"
HK = "https://www.censtatd.gov.hk/api/get.php?id=%s&lang=en&full_series=1"
TW = "https://nstatdb.dgbas.gov.tw/dgbasAll/webMain.aspx?sdmx/%s/%s.1+2+3+4..%s.&startTime=%d&endTime=%d"
EUROSTAT = "https://ec.europa.eu/eurostat/api/dissemination/sdmx/2.1/data/%s/%s?format=SDMX-CSV&startPeriod=%d-01"
OECD = "https://sdmx.oecd.org/public/rest/data/OECD.SDD.STES,DSD_KEI@DF_KEI,4.0/AUS+NZL.Q.PRVM.GR.BTE.Y.GY?format=csvfile&startPeriod=%d-Q1"
ES = {"ip": ("sts_inpr_m", "M.PRD.B-D.CA.PCH_SM."), "rs": ("sts_trtu_m", "M.VOL_SLS.G47.CA.PCH_SM."),
      "pd": ("sts_inppd_m", "M.PRC_PRR_DOM.B-E36.NSA.PCH_SM."), "pt": ("sts_inpp_m", "M.PRC_PRR.B-E36.NSA.PCH_SM.")}
ONS = "https://www.ons.gov.uk/economy/inflationandpriceindices/timeseries/gb7s/ppi/data"          # output prices, manufactured products, home market, without duty
STATCAN = "https://www150.statcan.gc.ca/t1/wds/rest/getDataFromVectorsAndLatestNPeriods"           # vector 1230995983: industrial product price index, total
BOK, BOK_FILES = "https://www.bok.or.kr/eng/main/main.do", "https://www.bok.or.kr/fileSrc/"
INDIA = "https://eaindustry.nic.in/download_data_2223.asp"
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


# India's ministry serves its page without the two public certificates that lead to the root every machine trusts (ISRG Root X1). They are
# Let's Encrypt's own, checked against that root on 2026-12-28 (ops 19021); every connection is still verified in full.
INDIA_CHAIN = """-----BEGIN CERTIFICATE-----
MIIE2zCCAsOgAwIBAgIRAKICU/FfJpHAXcHOE7m8yk4wDQYJKoZIhvcNAQELBQAw
LjELMAkGA1UEBhMCVVMxDTALBgNVBAoTBElTUkcxEDAOBgNVBAMTB1Jvb3QgWVIw
HhcNMjUwOTAzMDAwMDAwWhcNMjgwOTAyMjM1OTU5WjAzMQswCQYDVQQGEwJVUzEW
MBQGA1UEChMNTGV0J3MgRW5jcnlwdDEMMAoGA1UEAxMDWVIxMIIBIjANBgkqhkiG
9w0BAQEFAAOCAQ8AMIIBCgKCAQEAoVi8X2xCYgMXvJxNPKp/oF13UMgmPABB07VC
LNDtoXmt9luEZNJSBV10VyT1Pz6LD8Zq1d2gc43WNl1AdRrj4sEnazbOiz0nPpmG
Bp2hui49oZtDIY6wdKeZAi5BbNU20CH6RSBBMLSQ9cXrH8dxdv4PAJ45ssGML68U
SE3BsjC2a6cAN9L5CgXVIQi5tfNiTPoFZZ3S0OlXqLmmtdV95udWAb5b6e/F49Di
CsH0Y00Ag72BVIb1hzynmKe+X0mERBTtsb3BwmpV9ipeBjMLoR/D9cHxHQCWoi5l
TmXwY015J5rGelz1nZjJuxc2kioaX29XJBnhMkP531rSdG5uMwIDAQABo4HuMIHr
MA4GA1UdDwEB/wQEAwIBhjATBgNVHSUEDDAKBggrBgEFBQcDATASBgNVHRMBAf8E
CDAGAQH/AgEAMB0GA1UdDgQWBBQfLzW+RhSCzUCxrnksVXj699Ro+zAfBgNVHSME
GDAWgBTe51tg0CJtQCh9Pw0B/qS1UrRRlDAyBggrBgEFBQcBAQQmMCQwIgYIKwYB
BQUHMAKGFmh0dHA6Ly95ci5pLmxlbmNyLm9yZy8wEwYDVR0gBAwwCjAIBgZngQwB
AgEwJwYDVR0fBCAwHjAcoBqgGIYWaHR0cDovL3lyLmMubGVuY3Iub3JnLzANBgkq
hkiG9w0BAQsFAAOCAgEA0+zvMq3kHig1ddTmmm+RibTr9/RpX7k4buanMMRqbV/y
IvP82zAHN3mvaw+cASuVsdpd0ikjhr4hnhJQLQOzOp2ccKrsdGOAgo0vddeISFAq
EWEV4lmUM3vFF796up+bSgmJ1u6RupDCMxDgF8M3eLvGuj6L0lu3zkQ0KuQLnKxL
tB0oQqn1Idg5CuuGpMvQzk29Pa3D/qHurc0EIM9SxukQuJqq63lxsYyRQFU8yMBO
hq1w5LbfaWNRrz1uklOfI/pYkAb2E2MTZrAMQkBIE2S8Jt1F8gRc96o/xOsrgvSk
a84AisX6xq1lz1Z7jGvrnXc4TMcjxZTjiTaihcYI1JIXZiLtEMSCa5l3cu8YWd6z
dLRQlqRdclVjuQfNHawRJ6GWlkK0QJosivTKwdBw3KxEtzGo8yMHERbsy57gP1UX
HOMcmZYQC0gtyR3SxfenIM/MxC3Ia2Ypab/kQ/CTnlIn2KQ5JUC6NYrGCbhFN9bp
5lKJStEwCUnLpntcrXk5XVDCNv/5RyWpRThkGOV7GetKkQ0qAY8hCzWK6oqnAhDZ
cjlYVdWfqOw3DIOX6EDNBgAqHarRVxyF9QZdOaXSyPJ0ueD2BYJEBgaCGQ8rAaU/
Qc123V5LTXDZW4CcsPBDyhy4v+c8hClAyw/IkJlfBqxB9D+/wvIMHgECZ4ptP6o=
-----END CERTIFICATE-----
-----BEGIN CERTIFICATE-----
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
-----END CERTIFICATE-----
"""


def get_india(url, timeout=60):
    ctx = ssl.create_default_context()
    ctx.load_verify_locations(cadata=INDIA_CHAIN)
    with urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=timeout, context=ctx) as r:
        return r.read()


def get_bytes(url, body=None, timeout=60):
    h = dict(UA, **({"Content-Type": "application/json"} if body else {}))
    with urllib.request.urlopen(urllib.request.Request(url, data=json.dumps(body).encode() if body else None, headers=h), timeout=timeout) as r:
        return r.read()


def sheets(raw):
    """{sheet name: [{column letters: text}]} of an .xlsx file."""
    z = zipfile.ZipFile(io.BytesIO(raw))
    if sum(i.file_size for i in z.infolist()) > 80_000_000:
        raise ValueError("workbook too large")
    text = lambda n: z.read(n).decode("utf-8")
    plain = lambda x: html.unescape("".join(re.findall(r"<t(?: [^>]*)?>(.*?)</t>", x, re.S))).strip()
    shared = [plain(x) for x in re.findall(r"<si>(.*?)</si>", text("xl/sharedStrings.xml"), re.S)] if "xl/sharedStrings.xml" in z.namelist() else []
    where = {}
    for tag in re.findall(r"<Relationship [^>]*>", text("xl/_rels/workbook.xml.rels")):
        where[re.search(r'\bId="([^"]+)"', tag)[1]] = re.search(r'\bTarget="([^"]+)"', tag)[1].lstrip("/")
    out = {}
    for tag in re.findall(r"<sheet [^>]*>", text("xl/workbook.xml")):
        path = where[re.search(r'\br:id="([^"]+)"', tag)[1]]
        rows = []
        for row in re.findall(r"<row\b[^>]*?(?<!/)>(.*?)</row>", text(path if path.startswith("xl/") else "xl/" + path), re.S):
            cells = {}
            for col, attrs, body in re.findall(r'<c r="([A-Z]+)\d+"([^>]*?)(?<!/)>(.*?)</c>', row, re.S):
                v = re.search(r"<v>(.*?)</v>", body, re.S)
                x = plain(body) if 't="inlineStr"' in attrs else shared[int(v[1])] if v and 't="s"' in attrs else html.unescape(v[1]).strip() if v else ""
                if x:
                    cells[col] = x
            rows.append(cells)
        out[html.unescape(re.search(r'\bname="([^"]+)"', tag)[1])] = rows
    return out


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


def ons(doc):
    """[[day, index]] of one of the UK office's monthly series."""
    out = []
    for m in doc["months"]:
        y, name = m["date"].split()
        out.append(["%s-%02d-01" % (y, [x[:3].upper() for x in MONTHS].index(name[:3].upper()) + 1), float(m["value"])])
    return out


def statcan(doc):
    if doc[0].get("status") != "SUCCESS":
        raise ValueError("Statistics Canada: %s" % str(doc)[:80])
    return [[p["refPer"], float(p["value"])] for p in doc[0]["object"]["vectorDataPoint"] if p.get("value") is not None]


def korea(web=get, load=get_bytes):
    """The Bank of Korea's newest producer price release: the yearly change it prints for all items, from the table file beside it."""
    page = web(BOK)
    for href, text in re.findall(r'<a[^>]+href="(/eng/bbs/E0000634/view\.do\?[^"]+)"[^>]*>(.*?)</a>', page, re.S):
        if not re.match(r"\s*Producer Price Index\b", words(text)):
            continue
        files = re.findall(r'href="(/fileSrc/[\w/.-]+\.xlsx)\s*"', web(urllib.parse.urljoin(BOK, html.unescape(href))))
        url = urllib.parse.urljoin(BOK, files[0]) if files else ""
        return korea_table(sheets(load(url))) if url.startswith(BOK_FILES) else []
    return []


def korea_table(book):
    rows = next(iter(book.values()))
    for i, r in enumerate(rows):
        year = [c for c, x in r.items() if re.sub(r"[^a-z]", "", x.lower()) == "yearonyear"]
        month = [m for x in r.values() for m in [re.fullmatch(r"(\d{4})\.(\d{1,2})\s*p?", x)] if m]
        if year and month:
            total = [t for t in rows[i + 1:] if t.get("C") in ("1000", "1000.0")]
            at = max("%s-%02d-01" % (m[1], int(m[2])) for m in month)
            return [[at, round(float(total[0][year[0]]), 2)]] if total and total[0].get(year[0]) else []
    return []


def india(load=get_india):
    """India's output producer price index, all commodities, from the ministry's own monthly file."""
    page = load(INDIA).decode("utf-8", "replace")
    files = sorted(re.findall(r'href="(indx_download_2223/oppi_monthly_index_\d{6}\.xlsx)"', page))
    return india_table(sheets(load(urllib.parse.urljoin(INDIA, files[-1])))) if files else []


def india_table(book):
    rows = next(iter(book.values()))
    if rows[1].get("C", "").upper() != "ALL COMMODITIES":
        raise ValueError("India's file starts with %s" % json.dumps(rows[1])[:80])
    out = []
    for col, x in rows[0].items():
        if re.fullmatch(r"4\d{4}|5\d{4}", x) and rows[1].get(col):          # a month stands as a day count since 1899-12-30
            out.append([(date(1899, 12, 30) + timedelta(days=int(x))).replace(day=1).isoformat(), float(rows[1][col])])
    return sorted(out)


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
    if "GB.ppi" in names:
        jobs["gb"] = lambda: {"GB.ppi": ons(json.loads(web(ONS)))}
    if "CA.ppi" in names:
        jobs["ca"] = lambda: {"CA.ppi": statcan(json.loads(get_bytes(STATCAN, [{"vectorId": 1230995983, "latestN": 40}])))}
    if "KR.ppi" in names:
        jobs["kr"] = lambda: {"KR.ppi": korea(web)}
    if "IN.ppi" in names:
        jobs["in"] = lambda: {"IN.ppi": india()}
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
