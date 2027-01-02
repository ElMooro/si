#!/usr/bin/env python3
"""ops 19919 - holders, cycle signals, the Bitcoin network and the crypto home page proven live at 1440 and 390 pixels, through the sign-in door. The same checks as ops 19908."""
from pathlib import Path
import importlib.util

spec = importlib.util.spec_from_file_location("a08", Path(__file__).with_name("ops_19908_crypto_desk_live_proof.py"))
P = importlib.util.module_from_spec(spec)
spec.loader.exec_module(P)
P.NAME = "ops_19919_crypto_holders_live_proof"
P.ENGINES = ("justhodl-crypto-desk",)
P.DOCS = ("bitcoin-holders", "bitcoin-cycle", "bitcoin-network", "crypto-desk")
P.CODES = ("CCYC", "CHOLD", "CWAVE", "CCOST", "CNET")
P.PAGES = [("crypto-holders", "data-cho-ready"), ("crypto-cycle", "data-ccy-ready"), ("crypto-network", "data-cne-ready"), ("crypto-desk", "data-cdk-ready")]

if __name__ == "__main__":
    P.main()
