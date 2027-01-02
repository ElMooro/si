"""Everything about the repo page's engine part; deterministic and cloud-free."""
import os
import subprocess
import sys

sys.exit(subprocess.call([sys.executable, os.path.join(os.path.dirname(os.path.abspath(__file__)), "test_repo_lab.py")]))
