
if __name__=='__main__':
    import subprocess,sys
    from pathlib import Path
    subprocess.run([sys.executable,str(Path(__file__).resolve().parents[4]/'tests/tail_consumer_test_support.py')],check=True)

if __name__ == '__main__':
    from pathlib import Path
    import subprocess, sys
    subprocess.run([sys.executable,str(Path(__file__).resolve().parents[4]/'tests/test_signal_board_interpretation_consumers.py')],check=True)
