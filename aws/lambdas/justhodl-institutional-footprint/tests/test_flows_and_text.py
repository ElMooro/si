import importlib.util, io, json, os, sys, types
from pathlib import Path
from unittest import mock

HERE = Path(__file__).resolve()
sys.path.insert(0, str(HERE.parents[3] / "shared"))
os.environ.setdefault("AWS_DEFAULT_REGION", "us-east-1")


class S3:
    def __init__(self, docs): self.docs, self.puts = docs, {}
    def get_object(self, Bucket, Key):
        return {"Body": io.BytesIO(json.dumps(self.docs[Key]).encode())}
    def put_object(self, Bucket, Key, Body, **k): self.puts[Key] = json.loads(Body)


def run(docs):
    import boto3
    s3 = S3(docs)
    llm = types.ModuleType("llm_router")
    def complete(*a, **k): raise RuntimeError("off")
    llm.complete = complete
    with mock.patch.object(boto3, "client", lambda *a, **k: s3), mock.patch.dict(sys.modules, {"llm_router": llm}):
        spec = importlib.util.spec_from_file_location("ifp", HERE.parents[1] / "source" / "lambda_function.py")
        m = importlib.util.module_from_spec(spec); spec.loader.exec_module(m); m.s3 = s3
        m.lambda_handler()
    return m, s3.puts["data/institutional-footprint.json"]


DOCS = {"data/global-flow-desk.json": {"asset_classes": {"EQUITY_US": {"net_flow_5d_usd": 85070e6}, "TREASURIES": {"net_flow_5d_usd": -12e6}, "CREDIT": {"net_flow_5d_usd": None}}},
        "data/institutions.json": {"period": "2026-09-30", "prior": "2026-06-30", "boards": {
            "bought": [{"t": "MSFT", "net": 44660845468, "etf": False}, {"t": "VOO", "net": 9e9, "etf": True}, {"t": None, "net": 1}], "sold": [{"t": "NFLX", "net": -7334786485, "etf": False}]}},
        "data/naaim.json": {"z": 0.35}}


def test_flows_and_filers_are_read_under_todays_names():
    _, d = run(DOCS)
    assert d["asset_classes"]["etf_net_5d_usd_m"] == {"EQUITY_US": 85070.0, "TREASURIES": -12.0, "CREDIT": None}
    L = d["asset_ledger"]
    assert (L["EQUITY"]["verdict"], L["TREASURIES"]["verdict"], L["CREDIT"]["verdict"]) == ("BUYING", "SELLING", "N/A")
    assert L["EQUITY"]["dark_daily_usd_m_est"] is None                       # no off-exchange rows is not zero dollars
    assert d["stocks"]["institutions_buying_13f"] == ["MSFT"] and d["stocks"]["institutions_selling_13f"] == ["NFLX"]
    assert d["stocks_usd_13f"] == {"buys": [{"t": "MSFT", "usd_m": 44660.8}], "sells": [{"t": "NFLX", "usd_m": -7334.8}], "period": "2026-09-30", "prior": "2026-06-30"}


def test_text_never_states_a_missing_figure():
    m, d = run(DOCS)
    assert "0.0%" not in d["ai_dossier"] and "$0.0B" not in d["ai_dossier"] and "\u2014" not in d["ai_dossier"]
    assert "Institutions are neutral" in d["ai_dossier"]
    _, empty = run({})
    assert empty["ai_dossier"] == "There is no reading of what institutions hold today."
    t = m._plain_brief("NEUTRAL", 10.5, -6.9, None, {"naaim_z": 12, "leverage_cycle": 8.7}, {"tail_hedge_demand": -36.6, "buyback_blackout": 22.8}, None, None, -120000.0, None, "")
    assert "few companies are barred" in t and "in demand" in t and "net short 120,000 contracts." in t
