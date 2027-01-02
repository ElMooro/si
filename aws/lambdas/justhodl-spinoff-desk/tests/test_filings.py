import gzip, importlib.util, io, json, os, sys, types
from pathlib import Path
from unittest import mock

HERE = Path(__file__).resolve()
os.environ.setdefault("AWS_DEFAULT_REGION", "us-east-1")


def load():
    import boto3
    ms = types.ModuleType("managed_secret"); ms.managed_secret = lambda *a, **k: "x"
    fb = types.ModuleType("fmp_bankfirst"); fb.install = lambda: None
    with mock.patch.dict(sys.modules, {"managed_secret": ms, "fmp_bankfirst": fb}), mock.patch.object(boto3, "client", lambda *a, **k: None):
        spec = importlib.util.spec_from_file_location("spin", HERE.parents[1] / "source" / "lambda_function.py")
        m = importlib.util.module_from_spec(spec); spec.loader.exec_module(m)
    return m


def reg(name="Honeywell Aerospace Inc", ticker=None):
    return {"name": name, "ticker": ticker, "cik": "1", "accession": "0001-26-000001", "primary_doc": "a.htm", "filed_date": "2026-09-01", "filed_ts": 1.0}


def test_a_zipped_filing_cut_at_the_cap_is_still_read():
    m = load()
    noise = os.urandom(40000).hex()
    page = ("<p>In connection with the Separation from Honeywell International Inc. the shares of the SpinCo</p>" + noise).encode()
    zipped = gzip.compress(page)
    m.DOC_CAP_BYTES = 20000
    m.fetch_sec.__defaults__ = (20000,)
    assert len(zipped) > 20000
    with mock.patch.object(m.urllib.request, "urlopen", lambda *a, **k: io.BytesIO(zipped)):
        r = reg(); m.inspect_filing(r)
    assert r["is_spinoff"] is True
    assert r["parent"] == "Honeywell International"


def test_parent_needs_a_name():
    m = load()
    find = lambda t: (lambda x: x and x.group(1))(m.PARENT_RE.search(t))
    assert find("prior to the distribution by us of all shares") is None
    assert find("we are a wholly-owned subsidiary of FedEx Corporation and") == "FedEx"
    assert find("the Separation from Corteva, Inc.") == "Corteva"


def test_registered_companies_that_trade_leave_the_pending_list():
    m = load()
    be = types.ModuleType("bank_enrich")
    names = ["Qnity Electronics, Inc.", "Versigent PLC", "Twin Corp", "Twin Inc.", "Over Counter Inc"]
    be.index = lambda: {"symbols": ["Q", "VGNT", "TWA", "TWB", "OTCX"], "identity": {"name": names, "exchange": ["NYSE", "NYSE", "NASDAQ", "NYSE", "OTC"], "is_otc": [False, False, False, False, True]}}
    with mock.patch.dict(sys.modules, {"bank_enrich": be}):
        listed = m.listings()
    assert listed == {"qnity electronics": ("Q", "NYSE"), "versigent": ("VGNT", "NYSE")}
    still, trades = m.split_listed([reg("Qnity Electronics, Inc.  (CIK 0002058873)"), reg("Versigent Ltd"), reg("Motion Holding Company, Inc."), reg("Twin Corp"), reg("Electrified Materials Corp / IN")], listed)
    assert [r["ticker"] for r in trades] == ["Q", "VGNT"] and len(still) == 3
    assert m.split_listed([reg()], {}) == ([reg()], [])


def test_names_lose_the_registry_number():
    m = load()
    hit = {"_id": "0001-26-1:a.htm", "_source": {"file_date": m.datetime.now(m.timezone.utc).strftime("%Y-%m-%d"), "display_names": ["Qnity Electronics, Inc.  (CIK 0002058873)"], "ciks": ["0002058873"], "adsh": "0001-26-1"}}
    tick = {**hit, "_source": {**hit["_source"], "display_names": ["Trinzic, Inc.  (TZIC)  (CIK 0002101664)"], "ciks": ["0002101664"]}}
    with mock.patch.object(m, "http_json", lambda *a, **k: {"hits": {"hits": [hit, tick]}}):
        got = m.pull_registrations()
    assert [(r["name"], r["ticker"]) for r in got] == [("Qnity Electronics, Inc.", None), ("Trinzic, Inc.", "TZIC")]
