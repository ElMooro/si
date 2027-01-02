
if __name__=='__main__':
    from pathlib import Path
    import sys
    sys.path.insert(0,str(Path(__file__).resolve().parents[4]/'tests'))
    from retail_consumer_test_support import run as run_retail
    run_retail()

if __name__ == "__main__":
    from pathlib import Path
    import sys
    sys.path.insert(0, str(Path(__file__).resolve().parents[4] / "tests"))
    from sec_consumer_test_support import run as run_sec_research
    run_sec_research()
