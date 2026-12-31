#!/usr/bin/env python3
"""ops 19912 - the crypto desk's second round proven live (Khalid, Dec 31 21:14 UTC): the markets engine and the crypto home page's engine answer in the
cloud, then the six new pages and the home page at 1440 and 390 pixels through the sign-in door. The same checks as ops 19908. Prints counts and the pages' own words."""
from pathlib import Path
import importlib.util

spec = importlib.util.spec_from_file_location("a08", Path(__file__).with_name("ops_19908_crypto_desk_live_proof.py"))
P = importlib.util.module_from_spec(spec)
spec.loader.exec_module(P)
P.NAME = "ops_19912_crypto_markets_live_proof"
P.ENGINES = ("justhodl-crypto-markets", "justhodl-crypto-desk")
P.DOCS = ("crypto-options-desk", "crypto-funds", "crypto-funding-map", "ether-desk", "crypto-mood", "crypto-yields", "crypto-dump", "crypto-desk")
P.CODES = ("COPT", "CETF", "CTREAS", "CFUND", "ETHER", "CMOOD", "CODDS", "CYIELD", "CHACK")
P.PAGES = [("crypto-options", "data-cop-ready"), ("crypto-funds", "data-cfu-ready"), ("crypto-funding", "data-cfg-ready"), ("ether-desk", "data-eth-ready"), ("crypto-mood", "data-cmo-ready"), ("crypto-yields", "data-cyi-ready"), ("crypto-risk", "data-cdu-ready"), ("crypto-fees", "data-cfe-ready"), ("crypto-screener", "data-csc-ready"), ("crypto-desk", "data-cdk-ready")]

if __name__ == "__main__":
    P.main()
