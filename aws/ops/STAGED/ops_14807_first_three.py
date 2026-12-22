"""ops 14807 - ops 14802, 14803 and 14804 one after the other: the direct lane keeps only one waiting run"""
from pathlib import Path
import runpy
import sys

HERE = Path(__file__).resolve().parent


def main():
    codes = []
    for name in ("ops_14802", "ops_14803", "ops_14804"):
        path = next(HERE.glob(name + "_*.py"))
        try:
            codes.append(runpy.run_path(str(path))["main"]() or 0)
        except Exception as e:  # noqa: BLE001 - one report must not stop the next
            print(name, type(e).__name__, str(e)[:200])
            codes.append(1)
    return max(codes)


if __name__ == "__main__":
    sys.exit(main())
