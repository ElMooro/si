"""ops 15702 - READ-ONLY at the publishers; writes one development file to the bucket (data/natstats/_dev/catalogs.json).
The table lists of the official statistics offices and central banks TradingView credits that answer without a key, so
the headline series (prices, output, jobs, trade, money, rates, confidence) can be picked by their own table ids.
Also the full exchange list of TradingView's data coverage page (name, type, price of real time, delay)."""
import json
import pathlib
import re
import sys
import time
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor

ROOT = pathlib.Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "aws" / "ops"))
UA = {"User-Agent": "Mozilla/5.0 (compatible; personal research; statistics reader)", "Accept": "*/*", "Accept-Language": "en"}
KEEP = re.compile(r"price ind|consumer price|cpi\b|hicp|inflation|producer price|import price|export price|construction (cost|price)|industrial|manufactur|production (ind|vol)|turnover|retail|unemploy|"
                  r"employ|labou?r|wage|earning|vacanc|gdp|gross domestic|national account|quarterly account|external trade|foreign trade|imports|exports|trade balance|balance of payment|current account|"
                  r"money supply|monetary|interest rate|exchange rate|reserves|credit|loans|debt|government (fin|deficit|budget)|tourist|tourism|arrivals|building permit|dwelling|housing|house price|residential|"
                  r"confidence|sentiment|tendency|business survey|economic activity|population (by|on|1)|car registration|vehicle|bankrupt", re.I)
SKIP = re.compile(r"\bmunicip|\bcounty|\bregion|by (sex|age|region|municip|county|education|occupation|citizenship)|dissemination|commune", re.I)
OUT = {}
NOTE = {}


def get(url, timeout=40, wall=70, cap=60_000_000, headers=None, data=None):
    t = time.time()
    with urllib.request.urlopen(urllib.request.Request(url, headers=dict(UA, **(headers or {})), data=data), timeout=timeout) as h:
        buf = []
        n = 0
        while True:
            b = h.read(262144)
            if not b:
                break
            buf.append(b)
            n += len(b)
            if time.time() - t > wall or n > cap:
                raise TimeoutError("slow or too large at %d bytes" % n)
    return b"".join(buf)


def pxweb(slug, base, wall=420, gap=0.4, maxreq=420, roots=None):
    """Walk a PxWeb tree breadth first; every table [path, id, title, updated]."""
    t0, req, q, out = time.time(), 0, list(roots or [""]), []
    errs = 0
    while q and time.time() - t0 < wall and req < maxreq:
        p = q.pop(0)
        try:
            d = json.loads(get(base + p, 30, 40))
        except Exception as ex:  # noqa: BLE001
            errs += 1
            if "429" in str(ex):
                time.sleep(11)
                q.append(p)
            if errs > 25:
                break
            continue
        finally:
            req += 1
            time.sleep(gap)
        for x in d if isinstance(d, list) else []:
            i = x.get("id") or x.get("dbid")
            if not i:
                continue
            if x.get("type") == "t":
                out.append([p, i, x.get("text"), (x.get("updated") or "")[:10]])
            elif x.get("type") in ("l", None) and p.count("/") < 6:
                if not re.search(r"census|historical|archive|discontinued|elections|crime|health|education|culture|agricult|environment", str(x.get("text")), re.I):
                    q.append(p + urllib.parse.quote(str(i)) + "/")
    NOTE[slug] = "tables %d, requests %d, errors %d, folders left %d" % (len(out), req, errs, len(q))
    OUT[slug] = out


def sdmx_flows(slug, url):
    raw = get(url, 60, 100).decode("utf-8", "replace")
    out = []
    for m in re.finditer(r"<(?:\w+:)?Dataflow\b([^>]*)>(.*?)</(?:\w+:)?Dataflow>", raw, re.S):
        a = dict(re.findall(r'(\w+)="([^"]*)"', m.group(1)))
        nm = re.findall(r'<(?:\w+:)?Name[^>]*?(?:xml:lang="(\w+)")?[^>]*>([^<]*)<', m.group(2))
        en = [t for lg, t in nm if lg == "en"] or [t for _, t in nm]
        out.append([a.get("agencyID"), a.get("id"), en[0] if en else "", a.get("version")])
    if not out:
        for m in re.finditer(r"<(?:\w+:)?Dataflow\b([^>]*)/>", raw):
            a = dict(re.findall(r'(\w+)="([^"]*)"', m.group(1)))
            out.append([a.get("agencyID"), a.get("id"), "", a.get("version")])
    NOTE[slug] = "flows %d (%d bytes) %s" % (len(out), len(raw), "" if out else raw[:200])
    OUT[slug] = out


def js(slug, url, pick=None, **k):
    d = json.loads(get(url, 60, 110, **k).decode("utf-8-sig", "replace"))
    OUT[slug] = pick(d) if pick else d
    NOTE[slug] = "ok %s" % (len(OUT[slug]) if hasattr(OUT[slug], "__len__") else "")


def text(slug, url, keep=2_000_000, enc="utf-8", **k):
    OUT[slug] = get(url, 60, 110, **k).decode(enc, "replace")[:keep]
    NOTE[slug] = "ok %d" % len(OUT[slug])


def coverage():
    html = get("https://www.tradingview.com/data-coverage/", 40, 60, headers={"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0 Safari/537.36"}).decode("utf-8", "replace")
    for s in re.findall(r"<script[^>]*application/prs\.init-data\+json[^>]*>(.*?)</script>", html, flags=re.S):
        if '"exchanges"' in s:
            d = json.loads(s)
            d = d[next(iter(d))]
            OUT["tv-coverage"] = [[g.get("name"), [[x.get(k) for k in ("exchange", "name", "description", "data_type", "country_name", "cost", "realtime_after_sign_up")] + [[v.get("primary") for v in x.get("realtime_values") or []], [v.get("primary") for v in x.get("delay_values") or []]] for x in g.get("exchanges") or []]] for g in d["exchanges"]]
            NOTE["tv-coverage"] = "groups %s" % [(g[0], len(g[1])) for g in OUT["tv-coverage"]]


PX = {
    "no-ssb-sub": None,
    "fi-stat": ("https://pxdata.stat.fi/PXWeb/api/v1/en/StatFin/", {}), "is-hagstofa": ("https://px.hagstofa.is/pxen/api/v1/en/Efnahagur/", {}), "is-hagstofa2": ("https://px.hagstofa.is/pxen/api/v1/en/Samfelag/vinnumarkadur/", {}),
    "gl-stat": ("https://bank.stat.gl/api/v1/en/Greenland/", {}), "ee-stat": ("https://andmed.stat.ee/api/v1/en/stat/", {}),
    "lv-csp": ("https://data.stat.gov.lv/api/v1/en/OSP_PUB/", {}), "si-stat": ("https://pxweb.stat.si/SiStatData/api/v1/en/Data/", {}), "hr-dzs": ("https://web.dzs.hr/PXWeb/api/v1/en/", {}),
    "mk-stat": ("https://makstat.stat.gov.mk/PXWeb/api/v1/en/MakStat/", {}), "md-stat": ("https://statbank.statistica.md/PxWeb/api/v1/en/40%20Statistica%20economica/", {}), "xk-ask": ("https://askdata.rks-gov.net/api/v1/en/ASKdata/", {}),
    "am-armstat": ("https://statbank.armstat.am/api/v1/en/ArmStatBank/", {}), "ge-geostat": ("https://pc-axis.geostat.ge/PXweb/api/v1/en/Database/", {}),
    "ph-psa": ("https://openstat.psa.gov.ph/PXWeb/api/v1/en/DB/", {}),
    "cy-cystat": ("https://cystatdb.cystat.gov.cy/api/v1/en/8.CYSTAT-DB/", {}), "vn-nso": ("https://pxweb.nso.gov.vn/api/v1/en/", {}),
    "se-scb": ("https://api.scb.se/OV0104/v1/doris/en/ssd/", {"roots": ["PR/", "NR/", "HA/", "AM/AM0401/", "FM/", "NV/", "BO/", "TK/TK1001/"]}),
}
SD = {"lt-osp": "https://osp-rs.stat.gov.lt/rest_xml/dataflow/", "au-abs": "https://data.api.abs.gov.au/rest/dataflow/ABS?detail=allstubs", "it-istat": "https://esploradati.istat.it/SDMXWS/rest/dataflow/IT1",
      "fr-insee": "https://bdm.insee.fr/series/sdmx/dataflow", "be-nbb": "https://nsidisseminate-stat.nbb.be/rest/dataflow/BE2/all/latest", "lu-statec": "https://lustat.statec.lu/rest/dataflow/all/all/latest",
      "il-boi": "https://edge.boi.gov.il/FusionEdgeServer/sdmx/v2/structure/dataflow", "no-nb": "https://data.norges-bank.no/api/dataflow", "cl-ine": "https://sdmx.ine.gob.cl/rest/dataflow",
      "pacific-spc": "https://stats-nsi-stable.pacificdata.org/rest/dataflow", "imf-central": "https://sdmxcentral.imf.org/ws/public/sdmxapi/rest/dataflow", "co-banrep": "https://totoro.banrep.gov.co/nsi-jax-ws/rest/dataflow"}


def jobs():
    j = [("tv-coverage", coverage)]
    for s, v in PX.items():
        if v:
            j.append((s, lambda s=s, v=v: pxweb(s, v[0], **v[1])))
    for s, u in SD.items():
        j.append((s, lambda s=s, u=u: sdmx_flows(s, u)))
    kp = lambda t: bool(KEEP.search(t or ""))
    j += [
        ("no-ssb", lambda: js("no-ssb", "https://data.ssb.no/api/pxwebapi/v2/tables?lang=en&pageSize=8000", lambda d: [[t["id"], t["label"], t.get("firstPeriod"), t.get("lastPeriod"), t.get("timeUnit")] for t in d["tables"] if kp(t["label"])])),
        ("dk-dst", lambda: js("dk-dst", "https://api.statbank.dk/v1/tables?lang=en&format=JSON", lambda d: [[t["id"], t["text"], t["firstPeriod"], t["latestPeriod"], t["variables"]] for t in d if t["active"]])),
        ("ie-cso", lambda: js("ie-cso", "https://ws.cso.ie/public/api.restful/PxStat.Data.Cube_API.ReadCollection", lambda d: [[x["extension"]["matrix"], x["label"], x.get("updated", "")[:10], list(x["dimension"])] for x in d["link"]["item"] if kp(x["label"])])),
        ("nl-cbs", lambda: js("nl-cbs", "https://opendata.cbs.nl/ODataCatalog/Tables?$format=json&$filter=" + urllib.parse.quote("Language eq 'en'"), lambda d: [[t["Identifier"], t["Title"], t.get("Period"), t.get("Modified", "")[:10], t.get("Frequency")] for t in d["value"]])),
        ("es-ine", lambda: js("es-ine", "https://servicios.ine.es/wstempus/js/EN/OPERACIONES_DISPONIBLES")),
        ("pt-bpstat", lambda: js("pt-bpstat", "https://bpstat.bportugal.pt/data/v1/domains/?lang=EN")),
        ("sk-susr", lambda: js("sk-susr", "https://data.statistics.sk/api/v2/collection?lang=en", lambda d: [[x.get("href"), x.get("label"), x.get("update")] for x in d["link"]["item"]])),
        ("pe-bcrp", lambda: text("pe-bcrp", "https://estadisticas.bcrp.gob.pe/estadisticas/series/metadata", 9_000_000, "latin-1")),
        ("br-ibge", lambda: js("br-ibge", "https://servicodados.ibge.gov.br/api/v3/agregados", lambda d: [[g["nome"], [[a["id"], a["nome"]] for a in g["agregados"]]] for g in d if re.search("Pre|Indus|Com|Serv|Domic|Contas|Constru|Custos", g["nome"])])),
        ("ar-bcra", lambda: js("ar-bcra", "https://api.bcra.gob.ar/estadisticas/v4.0/Monetarias", lambda d: [[x.get("idVariable"), x.get("descripcion"), x.get("ultFechaInformada"), x.get("ultValorInformado"), x.get("categoria"), x.get("periodicidad"), x.get("unidadExpresion")] for x in d["results"]])),
        ("jp-dash", lambda: js("jp-dash", "https://dashboard.e-stat.go.jp/api/1.0/Json/getIndicatorInfo?Lang=EN")),
        ("se-riksbank", lambda: js("se-riksbank", "https://api.riksbank.se/swea/v1/Series")),
        ("wb-gem", lambda: js("wb-gem", "https://api.worldbank.org/v2/sources/15/indicators?format=json&per_page=500", lambda d: [[x["id"], x["name"]] for x in d[1]])),
        ("my-dosm", lambda: text("my-dosm", "https://raw.githubusercontent.com/data-gov-my/datagovmy-meta/main/README.md", 20000)),
        ("sg-singstat", lambda: js("sg-singstat", "https://tablebuilder.singstat.gov.sg/api/table/resourceid?keyword=index&searchoption=all")),
        ("cz-csu", lambda: js("cz-csu", "https://data.csu.gov.cz/api/katalog/v1/sady")),
        ("ch-bfs", lambda: js("ch-bfs", "https://www.pxweb.bfs.admin.ch/api/v1/en/")),
        ("ro-insse", lambda: js("ro-insse", "http://statistici.insse.ro:8077/tempo-ins/context/")),
        ("uz-siat", lambda: text("uz-siat", "https://siat.stat.uz/en", 300000)),
        ("om-data", lambda: text("om-data", "https://data.gov.om/", 60000)),
        ("tw-cbc", lambda: text("tw-cbc", "https://cpx.cbc.gov.tw/Tree/TreeSelect", 400000)),
        ("bceao", lambda: text("bceao", "https://edenpub.bceao.int/", 100000)),
        ("afdb-ng", lambda: js("afdb-ng", "https://nigeria.opendataforafrica.org/api/1.0/meta/dataset")),
        ("rs-stat", lambda: js("rs-stat", "https://opendata.stat.gov.rs/data/WcfJsonRestService.Service1.svc/dataset/list")),
        ("in-mospi", lambda: text("in-mospi", "https://api.mospi.gov.in/api/cpi/getCPIIndex?base_year=2012&series=Current&year=2025&Format=JSON", 100000)),
        ("hu-ksh", lambda: text("hu-ksh", "https://www.ksh.hu/stadat_eng", 1_500_000)),
        ("ua-nbu", lambda: text("ua-nbu", "https://bank.gov.ua/en/open-data/api-dev", 300_000)),
        ("ru-cbr", lambda: js("ru-cbr", "https://www.cbr.ru/dataservice/publications")),
        ("uk-ons", lambda: js("uk-ons", "https://api.beta.ons.gov.uk/v1/datasets?limit=500", lambda d: [[x["id"], x["title"], x.get("release_frequency"), x.get("last_updated", "")[:10]] for x in d["items"]])),
        ("il-cbs", lambda: js("il-cbs", "https://api.cbs.gov.il/index/catalog/catalog?lang=en&format=json&pagesize=500")),
        ("pl-gus", lambda: js("pl-gus", "https://api-sdp.stat.gov.pl/api/1.1.0/indicators/indicator-indicators?lang=en")),
        ("ch-kof", lambda: text("ch-kof", "https://datenservice.kof.ethz.ch/api/v1/public/sets/baro?mime=json", 100000)),
        ("pinksheet", lambda: text("pinksheet", "https://www.worldbank.org/en/research/commodity-markets", 600000)),
    ]
    return j


def run(x):
    s, f = x
    t = time.time()
    try:
        f()
    except Exception as ex:  # noqa: BLE001
        NOTE[s] = "ERR %s %s" % (type(ex).__name__, str(ex)[:160])
    NOTE[s] = "%s [%ds]" % (NOTE.get(s), time.time() - t)


def main():
    import boto3
    from ops_report import report
    with report("ops_15702_free_publisher_catalogs") as r:
        with ThreadPoolExecutor(56) as ex:
            list(ex.map(run, jobs()))
        body = json.dumps({"notes": NOTE, "cat": OUT}, ensure_ascii=False, separators=(",", ":")).encode()
        boto3.client("s3", region_name="us-east-1").put_object(Bucket="justhodl-dashboard-live", Key="data/natstats/_dev/catalogs.json", Body=body, ContentType="application/json", CacheControl="no-store")
        for k, v in sorted(NOTE.items()):
            r.log("%-14s %s" % (k, v[:260]))
        r.ok("%d lists, %d bytes" % (len(OUT), len(body)))


if __name__ == "__main__":
    main()
