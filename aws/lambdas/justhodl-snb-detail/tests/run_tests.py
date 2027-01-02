
if __name__ == "__main__":
    import test_franc_change as franc
    franc.test_the_change_is_named_for_its_pair(); franc.test_without_the_euro_leg_the_sign_is_the_same()
    from pathlib import Path
    import sys
    sys.path.insert(0,str(Path(__file__).resolve().parents[4]/"tests"))
    from eurodollar_consumer_test_support import run as run_eurodollar_consumers
    run_eurodollar_consumers()
    from detail_inflation_test_support import run as run_inflation
    run_inflation('justhodl-snb-detail', 'CH')
