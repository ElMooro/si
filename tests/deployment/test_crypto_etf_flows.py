"""justhodl-crypto-etf-flows 2.0: Farside tables + FMP check; readers' fields kept."""
import re
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SRC = ROOT / "aws" / "lambdas" / "justhodl-crypto-etf-flows" / "source"


def test_engine_tests_pass():
    r = subprocess.run([sys.executable, str(SRC.parent / "tests" / "run_tests.py")], capture_output=True, text=True)
    assert r.returncode == 0, r.stderr[-2000:]


def test_hosts_are_farside_and_fmp_only():
    text = (SRC / "lambda_function.py").read_text()
    hosts = set(re.findall(r"https://([a-z0-9.\-]+)", text))
    assert hosts <= {"farside.co.uk", "financialmodelingprep.com"}, hosts
    assert "polygon.io" not in text


def test_pure_module_has_no_io():
    text = (SRC / "ef_build.py").read_text()
    for bad in ("urllib", "boto3", "os.environ", "requests"):
        assert bad not in text, bad


def test_readers_fields_kept():
    text = (SRC / "lambda_function.py").read_text() + (SRC / "ef_build.py").read_text()
    for k in ("btc_etf", "eth_etf", "btc_flow_30d_usd", "eth_flow_30d_usd", "interpretation", "flow_today_usd", "cum_5d_usd",
              "cum_30d_usd", "cum_30d_pctile", "regime", "n_etfs", "aum_total_usd", "top_inflow", "top_outflow", "last_date",
              "event_study", "data/crypto-etf-flows-history.json", "btc_today", "btc_30d", "eth_today", "eth_30d"):
        assert k in text, k


def test_credit_named():
    assert "Farside Investors" in (SRC / "lambda_function.py").read_text()
