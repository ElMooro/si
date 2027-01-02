"""The rents and housing reading, its one shared reader, and the rule on the publishers an engine may not fetch.

The owner, 2026-12-06: "Continue with these: What I'd add, in order" - 4. rents and housing.

Three publishers were read for their terms before anything was asked of them (2026-12-07): Redfin's download hub is
for non-commercial use only; Zillow's and Apartment List's terms of use forbid any automated means of access. So no
engine and no shared module may ask their hosts; their names appear only as credits for series that reach the system
through FRED. tests/fixtures/rents-housing.json.gz is the engine's own dry run on the real sources (ops 7317).
"""
import ast
import gzip
import io
import json
import sys
from datetime import date, timedelta
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SHARED = ROOT / "aws" / "shared"
if str(SHARED) not in sys.path:
    sys.path.insert(0, str(SHARED))
import rents_read as RR  # noqa: E402

LAMBDAS = ROOT / "aws" / "lambdas"
FORBIDDEN_HOSTS = ("zillowstatic.com", "redfin-public-data", "redfin.com", "apartmentlist.com", "static.apartmentlist")


def reading(**changes):
    doc = json.loads(gzip.decompress((ROOT / "tests" / "fixtures" / "rents-housing.json.gz").read_bytes()))
    doc.update(changes)
    return doc


def made(doc):
    return date.fromisoformat(doc["generated_at"][:10])


def test_the_book_reads_the_reading_and_refuses_an_old_foreign_or_broken_one():
    doc = reading()
    day = made(doc)
    for raw in (doc, json.dumps(doc), json.dumps(doc).encode()):
        book = RR.parse(raw, today=day)
        assert book["ok"] and book["month"] == "2026-10" and book["age_days"] == 0 and book["stale"] is False
    assert RR.parse(doc, today=day + timedelta(days=RR.STALE_DAYS))["ok"]
    assert "not used" in RR.parse(doc, today=day + timedelta(days=RR.STALE_DAYS + 1))["why"]
    assert not RR.parse(doc, today=day - timedelta(days=2))["ok"]
    assert "not the rents and housing" in RR.parse({"schema": "china-money.v1"}, today=day)["why"]
    assert "could not be read" in RR.parse(b"{", today=day)["why"]
    assert RR.parse(reading(ok=False, why="the price index's rent series could not be read: rent"), today=day)["why"].endswith(": rent")
    assert not RR.parse(reading(month=None), today=day)["ok"] and not RR.parse(reading(housing=None), today=day)["ok"]


def test_load_never_raises_and_asks_for_the_one_document():
    doc, asked = reading(), []

    class S3:
        def get_object(self, **kw):
            asked.append((kw["Bucket"], kw["Key"]))
            return {"Body": io.BytesIO(json.dumps(doc).encode())}

    class Gone:
        def get_object(self, **kw):
            raise RuntimeError("AccessDenied")

    assert RR.load(S3(), today=made(doc))["ok"] and asked == [(RR.BUCKET, "data/rents-housing.json")]
    book = RR.load(Gone())
    assert book["ok"] is False and "not there" in book["why"]
    assert RR.brief(book) == {"ok": False, "why": book["why"], "source": RR.source(book)}
    assert RR.headline(book).startswith("No rents and housing reading") and RR.rent(book) is None and RR.credits(book) == [] and RR.brief(None)["ok"] is False


def test_the_brief_is_the_real_readings_figures_under_their_own_names_with_the_credits():
    doc = reading()
    book = RR.parse(doc, today=made(doc))
    brief = RR.brief(book)
    index = doc["rents"]["price_index"]
    assert brief["ok"] and brief["month"] == "2026-10" and brief["source"]["page"] == "/rents-housing.html"
    assert {k: brief["price_index"][k]["yoy_pct"] for k in RR.INDEXES} == {k: index[k]["yoy_pct"] for k in RR.INDEXES} == {"rent": 2.9, "oer": 3.44, "shelter": 3.41}
    assert brief["price_index"]["rent"]["bridged"] is True and brief["price_index"]["rent"]["pace_3m_pct"] == 2.52
    assert brief["research"] == {"quarter": "2025Q3", "new_tenant_yoy_pct": 1.26, "all_tenant_yoy_pct": 2.99, "stale": True}
    assert brief["vacancy"] == {"quarter": "2026Q3", "rental_pct": 7.6, "change_pp": 0.5}
    assert brief["for_sale"] == {"month": "2026-10", "active_yoy_pct": 7.61, "new_yoy_pct": -7.54, "pending_yoy_pct": -10.74, "price_cut_share_pct": 33.29,
                                 "price_cut_share_change_pp": -2.07, "days_on_market": 63.0, "asking_price_yoy_pct": -2.17}
    assert {k: v["yoy_pct"] for k, v in brief["home_values"].items()} == {"zillow": -1.52, "fhfa": 2.32, "case_shiller": 2.15}
    assert brief["mortgage_rate"] == {"week": "2026-12-03", "pct": 7.21, "change_52w_pp": 1.02}
    assert (RR.rent(book), RR.rent(book, "oer"), RR.rent(book, "other")) == (2.9, 3.44, None)
    assert RR.headline(book) == doc["headline"] and "on a bridged base" in doc["headline"]
    # the two publishers that ask for it are named wherever the brief goes, Realtor.com with its data library's address
    by = {c["name"]: c for c in brief["credits"]}
    assert by["Realtor.com Economic Research"] == {"name": "Realtor.com Economic Research", "credit": "Realtor.com® Economic Research", "link": "https://www.realtor.com/research/data/"}
    assert by["Zillow"]["credit"] == "Zillow" and len(brief["credits"]) == 8
    assert len(json.dumps(brief)) < 4000
    # a figure that is not a plain number is left out, not passed on
    doc["rents"]["price_index"]["rent"]["yoy_pct"] = "2.9"
    assert RR.brief(RR.parse(doc, today=made(doc)))["price_index"]["rent"]["yoy_pct"] is None


def test_the_real_reading_holds_what_the_page_draws_and_no_score():
    doc = reading()
    assert doc["schema"] == "rents-housing.v1" and doc["ok"] and doc["problems"] == [] and doc["stale_series"] == []
    assert (doc["history"][0]["m"], doc["history"][-1]["m"], len(doc["history"])) == ("2000-01", "2026-12", 324)
    assert doc["history"][-1] == {"m": "2026-12", "mort": 7.21} and doc["history"][-3]["m"] == doc["month"] == "2026-10"        # the weekly rate runs on to the current month
    assert [r["m"] for r in doc["history"] if r.get("b")] == ["2025-10", "2026-01", "2026-10"] and doc["bridged_months"] == ["2025-10"]
    assert doc["rents"]["research"]["stale"] is True and any("paused them in April 2026" in n for n in doc["notes"])
    assert [s["key"] for s in doc["sources"]] == ["bls", "bls_research", "census", "realtor", "zillow", "fhfa", "case_shiller", "freddie"]
    text = json.dumps(doc).lower()
    for word in ("score", "signal", "regime", "forecast", "advice"):
        assert '"%s' % word not in text, word


def test_the_reader_asks_no_provider_and_writes_nothing():
    text = (SHARED / "rents_read.py").read_text(encoding="utf-8")
    assert "\x40" not in text
    tree = ast.parse(text)
    imported = {a.name for n in ast.walk(tree) if isinstance(n, ast.Import) for a in n.names} | {n.module for n in ast.walk(tree) if isinstance(n, ast.ImportFrom)}
    assert imported == {"datetime", "json"}
    calls = {n.func.attr for n in ast.walk(tree) if isinstance(n, ast.Call) and isinstance(n.func, ast.Attribute)}
    assert "put_object" not in calls and "urlopen" not in calls and "get_object" in calls


def test_no_engine_and_no_shared_module_names_a_host_of_the_three_publishers_an_engine_may_not_fetch():
    named = []
    for path in sorted(list(LAMBDAS.glob("*/source/*.py")) + list(SHARED.glob("*.py"))):
        text = "\n".join(line for line in path.read_text(encoding="utf-8", errors="replace").splitlines() if "\x40" not in line).lower()
        for host in FORBIDDEN_HOSTS:
            if host in text:
                named.append((str(path.relative_to(ROOT)), host))
    assert named == [], named
    # the only addresses of theirs anywhere in the engines are the two credit links of the reading
    credit = (LAMBDAS / "justhodl-rents-housing" / "source" / "rents_housing.py").read_text(encoding="utf-8")
    assert credit.count("//www.zillow.com") == 1 and '"link": "https://www.zillow.com/research/data/"' in credit
    assert credit.count("//www.realtor.com") == 1 and '"link": "https://www.realtor.com/research/data/"' in credit
    others = [str(p.relative_to(ROOT)) for p in sorted(list(LAMBDAS.glob("*/source/*.py")) + list(SHARED.glob("*.py")))
              if p.name != "rents_housing.py" and any(h in "\n".join(line for line in p.read_text(encoding="utf-8", errors="replace").splitlines() if "\x40" not in line).lower()
                                                      for h in ("//www.zillow.com", "//zillow.com", "//www.realtor.com", "//realtor.com"))]
    assert others == [], others


def test_only_the_engine_writes_the_reading_and_it_asks_only_the_store_and_the_bureau():
    source = LAMBDAS / "justhodl-rents-housing" / "source"
    entry = (source / "lambda_function.py").read_text(encoding="utf-8")
    assert 'DOCUMENT = "data/rents-housing.json"' in entry and 'WORKBOOK = "https://www.bls.gov/cpi/research-series/r-cpi-ntr-and-r-cpi-atr.xlsx"' in entry
    assert 'CLIENT = "JustHodl-research/1.0 (+https://justhodl.ai)"' in entry and 'if url != WORKBOOK:' in entry
    tree = ast.parse(entry)
    callers = [n.name for n in tree.body if isinstance(n, ast.FunctionDef) and any(isinstance(x, ast.Attribute) and x.attr == "urlopen" for x in ast.walk(n))]
    assert callers == ["ask", "serve"]
    writers = []
    for path in sorted(LAMBDAS.glob("*/source/*.py")):
        text = "\n".join(line for line in path.read_text(encoding="utf-8", errors="replace").splitlines() if "\x40" not in line)
        if "rents-housing.json" in text:
            writers.append(path.parts[-3])
    assert set(writers) == {"justhodl-rents-housing"}, writers
    config = json.loads((LAMBDAS / "justhodl-rents-housing" / "config.json").read_text(encoding="utf-8"))
    assert config["eventbridge_scheduler"]["cron"] == "cron(40 16 * * ? *)" and config["timeout"] == 300        # once a day
