import sys,os,json
os.environ["NEW_ORDERS_OUT"]="new-orders-bank/v1/dev/new-orders"
sys.path[:0]=[os.getcwd()+"/scripts/new_orders",os.getcwd()+"/scripts/boom_signs",os.getcwd()+"/aws/shared"]
import run
O=sys.argv[1]; os.makedirs(O,exist_ok=True)
d=run.main(); json.dump(d,open(O+"/doc.json","w")); print(json.dumps(d["sources"]))
