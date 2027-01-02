"""ops 19911 - free addresses for today's staked Ether and its queues (validatorqueue's file stopped on Oct 25 2026), how tokenised shares are named in the
exchanges document, and Polymarket with a plain Accept header. Read only."""
from pathlib import Path
import gzip
import json
import sys
import urllib.request

ROOT = Path(__file__).resolve().parents[3]
for p in ("aws/ops", "aws/shared"):
    sys.path.insert(0, str(ROOT / p))
from ops_report import report  # noqa: E402
import boto3  # noqa: E402
U = ["https://ultrasound.money/api/v2/fees/effective-balance-sum", "https://ultrasound.money/api/v2/fees/validator-rewards", "https://ultrasound.money/api/fees/validator-rewards", "https://ultrasound.money/api/v2/fees/issuance-breakdown", "https://ultrasound.money/api/v2/fees/issuance-estimate",
     "https://beaconcha.in/api/v1/validators/queue", "https://beaconcha.in/api/v1/ethstore/latest", "https://beaconcha.in/api/v1/epoch/latest", "https://www.validatorqueue.com/", "https://api.github.com/repos/etheralpha/validatorqueue-com/commits?per_page=3",
     "https://ethereum-beacon-api.publicnode.com/eth/v1/beacon/states/head/finality_checkpoints", "https://ethereum-beacon-api.publicnode.com/eth/v1/beacon/states/head/pending_deposits", "https://ethereum-beacon-api.publicnode.com/eth/v1/beacon/states/head/validators?status=active_exiting", "https://ethereum-beacon-api.publicnode.com/eth/v1/beacon/states/head/pending_consolidations",
     "https://gamma-api.polymarket.com/events?limit=3&tag_slug=bitcoin&closed=false&order=volume&ascending=false"]
with report("ops_19911_ether_staking_sources") as r:
    for u in U:
        try:
            with urllib.request.urlopen(urllib.request.Request(u, headers={"User-Agent": "Mozilla/5.0 (compatible; research)", "Accept": "application/json"}), timeout=40) as z:
                b = z.read()
            r.log("OK %d | %s | %s" % (len(b), u, b[:420].decode("utf8", "replace").replace("\n", " ")))
        except Exception as e:  # noqa: BLE001
            r.log("NO | %s | %s" % (u, str(e)[:140]))
    s3 = boto3.client("s3", region_name="us-east-1")
    raw = s3.get_object(Bucket="justhodl-dashboard-live", Key="data/crypto-venues.json")["Body"].read()
    d = json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
    r.log("shares %s" % [(c["s"], c["n"], c["r"], c["id"]) for c in d["coins"] if c["s"] in ("NVDA", "MU", "SKHY", "EWY", "GOOGL", "SPY", "TSLA", "SNDK", "XAU", "XAG", "PAXG", "QQQ", "MSTR", "COIN", "HOME", "CRCL", "AAPL", "INTC", "SP500", "CL")])
