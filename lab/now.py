import sys,os,json,re,time
sys.path[:0]=[os.getcwd()+"/scripts/boom_signs",os.getcwd()+"/scripts/new_orders",os.getcwd()+"/aws/shared"]
import store as S
O=sys.argv[1]; os.makedirs(O,exist_ok=True)
from concurrent.futures import ThreadPoolExecutor
U=json.load(open("lab/cbi_more.json")); L={}
def pg(i):
    try: h=S.web("https://www.cbi.org.uk/media-centre/?page=%d"%i,40,tries=2).decode("utf8","replace")
    except Exception as e: return
    for m in re.finditer(r'href="?(/media-centre/articles/[^"\s>]+)',h): L[m.group(1)]=i
with ThreadPoolExecutor(4) as p: list(p.map(pg,[34,60,61,62,63,91,92,93,94,95,96,97,98,99,100,101,102]))
A={}
def art(u):
    try: A[u]=S.web("https://www.cbi.org.uk"+u,40,tries=2).decode("utf8","replace")
    except Exception as e: A[u]="ERR "+str(e)[:80]
with ThreadPoolExecutor(3) as p: list(p.map(art,U))
json.dump({"L":L,"A":A},open(O+"/m.json","w")); print({k[-40:]:v[:60] for k,v in A.items() if v[:3]=="ERR"})
print([k for k in L if re.search("output|orders|stock|price",k)][:60])
