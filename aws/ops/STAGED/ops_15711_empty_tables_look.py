"""ops 15711 - what the tables that came out empty look like (Georgia, Croatia, Moldova, Philippines).  Read only."""
import json
import os
import sys
import time
import urllib.parse
import urllib.request

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
from ops_report import report  # noqa: E402

T = [
"https://pc-axis.geostat.ge/PXweb/api/v1/en/Database/National%20Accounts/System%20of%20National%20Accounts%202008%20%28SNA%202008%29/Gross%20Domestic%20Product%20%28GDP%29/03_GDP_at_current_prices.px",
"https://pc-axis.geostat.ge/PXweb/api/v1/en/Database/National%20Accounts/System%20of%20National%20Accounts%202008%20%28SNA%202008%29/Gross%20Domestic%20Product%20%28GDP%29/09_GDP_by_categories_of_use.px",
"https://pc-axis.geostat.ge/PXweb/api/v1/en/Database/National%20Accounts/System%20of%20National%20Accounts%202008%20%28SNA%202008%29/Gross%20Domestic%20Product%20%28GDP%29/05_Chain_indices.px",
"https://pc-axis.geostat.ge/PXweb/api/v1/en/Database/National%20Accounts/System%20of%20National%20Accounts%202008%20%28SNA%202008%29/Gross%20National%20Income%20%28GNI%29/National_Income_and_Other_Agregates.px",
"https://pc-axis.geostat.ge/PXweb/api/v1/en/Database/National%20Accounts/System%20of%20National%20Accounts%202008%20%28SNA%202008%29/Gross%20Domestic%20Product%20%28GDP%29/12_Industrial_Production_Index.px",
"https://pc-axis.geostat.ge/PXweb/api/v1/en/Database/Business%20Statistics/Production%20Value/production_value_owner.px",
"https://pc-axis.geostat.ge/PXweb/api/v1/en/Database/Trade/Wholesale%20and%20retail%20trade%2C%20repair%20of%20motor%20vehicles%20and%20motorcycles/Average%20monthly%20remuneration%20of%20employed%20persons/Average_monthly_remuner_by_kind_eco.px",
"https://web.dzs.hr/PXWeb/api/v1/en/Znanost%2C%20tehnologija%20i%20informacijsko%20dru%C5%A1tvo/Istra%C5%BEivanje%20i%20razvoj/Financijski%20pokazatelji%20o%20istra%C5%BEivanju%20i%20razvoju/T15.px",
"https://web.dzs.hr/PXWeb/api/v1/en/Tr%C5%BEi%C5%A1te%20rada/Anketa%20o%20radnoj%20snazi%20%28ARS%29/Zaposlenost/T7_ZAP.px",
"https://web.dzs.hr/PXWeb/api/v1/en/Tr%C5%BEi%C5%A1te%20rada/Anketa%20o%20radnoj%20snazi%20%28ARS%29/Potencijalna%20radna%20snaga/T1_NA.px",
"https://web.dzs.hr/PXWeb/api/v1/en/Tr%C5%BEi%C5%A1te%20rada/Zaposlenost%20i%20pla%C4%87e%20-%20administrativni%20izvori/Od%202025/T03.px",
"https://web.dzs.hr/PXWeb/api/v1/en/Robna%20razmjena%20s%20inozemstvom/u%202025.%20godini.fld/Region2_Eng.px",
"https://web.dzs.hr/PXWeb/api/v1/en/Trgovina%20na%20malo/Prodajni%20kapaciteti%20u%20trgovini%20na%20malo%20u%202014/BS_TNM24.px",
"https://web.dzs.hr/PXWeb/api/v1/en/Trgovina%20na%20malo/Prodajni%20kapaciteti%20u%20trgovini%20na%20malo%20u%202024/BS_TNM24.px",
"https://statbank.statistica.md/PxWeb/api/v1/en/40%20Statistica%20economica/25%20FIN/FIN010400.px",
"https://statbank.statistica.md/PxWeb/api/v1/en/40%20Statistica%20economica/15%20ENE/serii%20lunare/ENE010100.px",
"https://openstat.psa.gov.ph/PXWeb/api/v1/en/DB/2B/NA/QT/23QNAP/EXP/0962B5BQEQ2.px",
"https://openstat.psa.gov.ph/PXWeb/api/v1/en/DB/2B/NA/QT/1SUM/0022B5BEXQ2.px"
]

with report("15711_empty_tables_look") as r:
    r.heading("ops 15711 empty tables")
    for t in T:
        a, b = t.split("/", 3)[:3], t.split("/", 3)[3]
        u = "/".join(a) + "/" + "/".join(urllib.parse.quote(p, safe="%") for p in b.split("/"))
        try:
            with urllib.request.urlopen(urllib.request.Request(u, headers={"User-Agent": "Mozilla/5.0 (compatible; JustHodl personal research; statistics reader)"}), timeout=40) as h:
                m = json.loads(h.read().decode("utf-8-sig", "replace"))
            r.log(t[-70:] + (": a folder %s" % str(m)[:500] if isinstance(m, list) else ""))
            for v in (m["variables"] if isinstance(m, dict) else []):
                x = v.get("valueTexts") or v["values"]
                r.log("   %s | time %s | %d: %s ... %s | codes %s" % (v.get("text"), v.get("time"), len(x), x[:14], x[-3:], v["values"][:3]))
        except Exception as e:
            r.log("%s: %s %s" % (t[-70:], type(e).__name__, str(e)[:120]))
        time.sleep(1.1)
    r.ok("done")
