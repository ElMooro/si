"""The public record of factories, metals, orders, freight and building, each month as it could be known.

Keeps boom-signs-bank/v1/phys.json.gz: {id: {YYYY-MM: value}}.  Every series carries the number of months after which it is public (`LAG`), so a test
at the end of month t reads month t - lag.  Values are today's (revised) ones unless a test says it used the first prints."""
import io
import os
import re
import sys
import time
import zipfile
from concurrent.futures import ThreadPoolExecutor

sys.path[:0] = [os.path.dirname(os.path.abspath(__file__))]
import store as S  # noqa: E402
from industries import HIRE, MAP  # noqa: E402

M3_PARTS = ("NO", "UO", "VS", "TI")
# key: (FRED id, months until it is public at a month's end, what it is)
SERIES = {
    "cons_total": ("TTLCONS", 2, "Building spending"), "nonres_cons": ("TLNRESCONS", 2, "Non-housing building"), "mfg_cons": ("TLMFGCONS", 2, "Factory building"),
    "power_cons": ("TLPWRCONS", 2, "Power building"), "permits": ("PERMIT", 1, "Home building permits"), "starts": ("HOUST", 1, "Homes started"),
    "home_sales": ("HSN1F", 1, "New homes sold"), "auto_sales": ("TOTALSA", 1, "Cars and light trucks sold"), "truck_sales": ("HTRUCKSSAAR", 1, "Heavy trucks sold"),
    "capgoods": ("NEWORDER", 2, "Orders for business equipment"), "tech_orders": ("AITINO", 2, "Orders for technology goods"), "defense_orders": ("ADEFNO", 2, "Defense orders"),
    "durable_orders": ("DGORDER", 2, "Orders for durable goods"), "retail": ("RSXFS", 1, "Retail sales"), "temp_help": ("TEMPHELPS", 1, "Temporary workers"),
    "rail_cars": ("RAILFRTCARLOADSD11", 3, "Rail carloads"), "rail_boxes": ("RAILFRTINTERMODALD11", 3, "Containers by rail"), "truck_tons": ("TRUCKD11", 2, "Freight by truck"),
    "cass_ship": ("FRGSHPUSM649NCIS", 1, "Freight shipments (Cass)"), "cass_spend": ("FRGEXPUSM649NCIS", 1, "Freight spending (Cass)"),
    "freight_index": ("TSIFRGHTC", 3, "All freight moved"), "philly_orders": ("NOCDFSA066MSFRBPHI", 0, "Philadelphia Fed new orders"),
    "philly_backlog": ("UOCDFSA066MSFRBPHI", 0, "Philadelphia Fed backlog"), "philly_wait": ("DTCDFSA066MSFRBPHI", 0, "Philadelphia Fed waiting times"),
    "philly_paid": ("PPCDFSA066MSFRBPHI", 0, "Philadelphia Fed prices paid"), "philly_got": ("PRCDFSA066MSFRBPHI", 0, "Philadelphia Fed prices charged"),
    "philly_orders_next": ("NOFDFSA066MSFRBPHI", 0, "Philadelphia Fed orders expected"), "philly_capex_next": ("CEFDFSA066MSFRBPHI", 0, "Philadelphia Fed investment planned"),
    "empire_orders": ("NOCDISA066MSFRBNY", 0, "New York Fed new orders"), "power_use": ("IPG2211S", 1, "Electricity made"), "dollar": ("DTWEXBGS", 0, "Dollar"),
    "world_trade": ("XTEXVA01CNM667S", 2, "China's exports"), "usrec": ("USREC", 0, "Recession"),
}
# what a product sells for: PPI by industry, all through FRED (public about two weeks after the month)
PPI = {"steel": "PCU331110331110", "steel_old": "WPU1017", "fabmetal": "PCU332332", "machinery": "PCU333333", "consmach": "PCU333120333120", "elecequip": "PCU335335", "instruments": "PCU33453345",
       "buildprod": "PCU332321332321", "buildprod_old": "WPUSI012011", "cement": "WPU1322", "lumber": "WPU081", "aircraft": "PCU336411336411", "airfare": "PCU481111481111", "railrate": "PCU482111482111",
       "truckrate": "PCU484121484121", "truckrate_old": "PCU484484", "shiprate": "PCU483111483111", "autos": "PCU33613361", "autoparts": "PCU33633363", "chips": "PCU334413334413", "elcomp": "PCU33443344",
       "computers": "PCU334111334111", "commequip": "PCU33423342", "furniture": "PCU337337", "refined": "PCU324110324110", "chemicals": "PCU32513251", "speccem": "PCU32553255",
       "paper": "PCU322322", "foodppi": "PCU311311", "resin": "PCU325211325211", "power": "WPU0543", "coalppi": "WPU051", "scrap": "WPU1012", "alum_shapes": "WPU102501", "copper_shapes": "WPU102502",
       "steel_mill": "WPU101", "nonferrous": "WPU102", "metals_all": "WPU10", "copper_wire": "WPU1026"}


def g17(name, text):
    """{code: {month: value}} of one of the Federal Reserve's flat files: "CODE" year then up to twelve months"""
    out = {}
    for line in text.splitlines():
        m = re.match(r'"([^":]+)"\s+(\d{4})\s+(.*)', line.strip())
        if m:
            for i, v in enumerate(m.group(3).split()[:12]):
                try:
                    out.setdefault(name + ":" + m.group(1), {})["%s-%02d" % (m.group(2), i + 1)] = float(v)
                except ValueError:
                    pass
    return out


def pink(body):
    import openpyxl
    ws = openpyxl.load_workbook(io.BytesIO(body), read_only=True, data_only=True)["Monthly Prices"]
    rows = list(ws.iter_rows(values_only=True))
    head = [re.sub(r"[\s*]+$", "", str(x or "")) for x in rows[4]]
    out = {}
    for r in rows[6:]:
        m = re.match(r"(\d{4})M(\d\d)$", str(r[0] or ""))
        if m:
            for h, v in zip(head[1:], r[1:]):
                if h and isinstance(v, (int, float)):
                    out.setdefault("pink:" + h, {})["%s-%s" % m.groups()] = float(v)
    return out


def french(body, first):
    """months x columns of the first block (value-weighted returns, %) after the line that holds `first`"""
    z = zipfile.ZipFile(io.BytesIO(body))
    lines = z.read(z.namelist()[0]).decode("latin-1").splitlines()
    i = next(k for k, x in enumerate(lines) if first in x)
    while not lines[i].startswith(","):
        i += 1
    head, out = [x.strip() for x in lines[i].split(",")[1:]], {h.strip(): {} for h in lines[i].split(",")[1:]}
    for x in lines[i + 1:]:
        c = [y.strip() for y in x.split(",")]
        if not re.match(r"\d{6}$", c[0]):
            break
        for h, v in zip(head, c[1:]):
            if float(v) > -99:
                out[h][c[0][:4] + "-" + c[0][4:]] = float(v) / 100
    return out


def bea_use(body, sheet="2012"):
    """(rows, columns, {(row, column): $M}) of the detailed use table"""
    import openpyxl
    rows = list(openpyxl.load_workbook(io.BytesIO(body), read_only=True, data_only=True)[sheet].iter_rows(values_only=True))
    k = next(i for i, r in enumerate(rows) if str(r[0]).strip() == "Code")
    cols = [str(x or "").strip() for x in rows[k][2:]]
    names = dict(zip(cols, (str(x or "") for x in rows[k - 1][2:])))
    use = {}
    for r in rows[k + 1:]:
        if r[0]:
            for c, v in zip(cols, r[2:]):
                if isinstance(v, (int, float)) and v and c:
                    use.setdefault(str(r[0]).strip(), {})[c] = float(v)
    return use, names


def monthly(sid):
    o = S.fred("series/observations", series_id=sid, observation_start="1960-01-01", frequency="m", aggregation_method="avg")["observations"]
    return {x["date"][:7]: float(x["value"]) for x in o if x["value"] not in (".", "")}


def main(log=print):
    t0, D = time.time(), {}
    for n in ("ip", "utl", "cap"):
        D.update(g17(n, S.kept("in/g17_%s_sa.txt" % n).decode("latin-1")))
    D.update(pink(S.kept("in/pink.xlsx")))
    log("factories and prices: %d series" % len(D))
    want = {"m3:" + r + p: r + p for r in sorted({x for d in MAP.values() for x in d["m3"]}) for p in M3_PARTS}
    want.update({"d:" + k: v[0] for k, v in SERIES.items()})
    want.update({"ppi:" + k: v for k, v in PPI.items()})
    want.update({"ces:" + k: "CES" + k for k in sorted(set(HIRE.values()))})
    miss = []

    def one(k):
        try:
            return k, monthly(want[k])
        except Exception:  # noqa: BLE001
            return k, None
    with ThreadPoolExecutor(6) as ex:
        for k, v in ex.map(one, want):
            if v:
                D[k] = v
            else:
                miss.append(k + "=" + want[k])
    log("asked %d, missing: %s" % (len(want), " ".join(miss)))
    S.keep("phys.json", D)
    log("kept %d series, %.0f s" % (len(D), time.time() - t0))
    return D
