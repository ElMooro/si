"""Only the new output adapter and the Copp switch's one block (2027-01-02) are removed for earlier decision-parity gates."""
import sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[4] / 'tests'))
from copp_gate_preservation import without as without_copp_gate


def without_network(text):
    block = '    from research_network_consumer import attach\n    attach(payload, S3, BUCKET, "khalid")\n'
    assert text.count(block) == 1
    return without_copp_gate(text.replace(block, ''))
