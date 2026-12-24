from pathlib import Path
import sys,unittest
ROOT=Path(__file__).resolve().parents[4]
sys.path[:0]=[str(ROOT/'tests'),str(ROOT/'aws/shared')]
if __name__=='__main__':
    import test_manager_rosters; test_manager_rosters.check('justhodl-whales')
    import test_one_book; [f() for n,f in sorted(vars(test_one_book).items()) if n.startswith('test_')]
    suite=unittest.defaultTestLoader.discover(str(ROOT/'tests'),pattern='test_offexchange_consumers.py')
    sys.exit(0 if unittest.TextTestRunner(verbosity=2).run(suite).wasSuccessful() else 1)
