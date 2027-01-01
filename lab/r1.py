import sys,os; sys.path.insert(0,"lab/scripts"); os.environ["FG_SRC"]="lab/src"
import record as R
os.environ["FG_KEEP"]=os.environ["OUT"]+"/record.json"
R.main()
