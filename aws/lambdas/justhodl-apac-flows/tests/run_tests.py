"""Provider-flow decision boundary regression; no AWS calls."""
from pathlib import Path
import sys,unittest
sys.path.insert(0,str(Path(__file__).resolve().parents[4]/"tests"))
from provider_flow_test_support import FlowBoundaries
if __name__ == "__main__":
    result=unittest.TextTestRunner(verbosity=2).run(unittest.defaultTestLoader.loadTestsFromTestCase(FlowBoundaries))
    if not result.wasSuccessful():raise SystemExit(1)
    import subprocess
    if subprocess.call([sys.executable, str(Path(__file__).resolve().parent / "test_japan_jpx.py")]):raise SystemExit(1)
# 2026-12-07: deployed as 1.2.0 with Taiwan's company sales beside the flow signal (aws/shared/taiwan_read.py); dry run ops 7295.
# 2026-12-07: 1.2.1 - the Taiwan export-orders block carries its age (months_behind, stale, door); dry run ops 7304.
