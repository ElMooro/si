import sys,os,json,re,time
sys.path[:0]=[os.getcwd()+"/scripts/boom_signs",os.getcwd()+"/aws/shared"]
from concurrent.futures import ThreadPoolExecutor
import store as S
O=sys.argv[1]; os.makedirs(O,exist_ok=True)
L={}
def pg(i):
    try: h=S.web("https://www.cbi.org.uk/media-centre/?page=%d"%i,40,tries=2).decode("utf8","replace")
    except Exception as e: return i,"ERR"
    for m in re.finditer(r'href="?(/media-centre/articles/[^"\s>]+)"?>\s*([^<]+)</a>',h):
        if re.search("industrial-trends|order-book|manufactur",m.group(1)) : L[m.group(1)]=(i,m.group(2).strip())
    return i,len(h)
with ThreadPoolExecutor(6) as p: r=list(p.map(pg,range(1,172)))
print("bad",[x for x in r if x[1]=="ERR"][:10],len(L))
A={}
def art(u):
    try: h=S.web("https://www.cbi.org.uk"+u,40,tries=2).decode("utf8","replace")
    except Exception as e: A[u]="ERR"; return
    t=re.sub(r"\s+"," ",re.sub("<[^>]+>"," ",re.sub(r"(?s)<script.*?</script>|<style.*?</style>"," ",h)))
    i=t.find("Not yet a member"); A[u]=t[i:i+6000]
with ThreadPoolExecutor(6) as p: list(p.map(art,L))
json.dump({"L":L,"A":A},open(O+"/cbi.json","w")); print(len(A),sum(v=="ERR" for v in A.values()))
