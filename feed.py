import os
from pack import raw
from concurrent.futures import ThreadPoolExecutor
os.makedirs("serve/data/explosive/m",exist_ok=True); os.makedirs("shots",exist_ok=True)
def g(k): open("serve/"+k,"wb").write(raw(k))
list(ThreadPoolExecutor(20).map(g,["data/explosive.json","data/explosive/record.json"]+["data/explosive/m/%d.json"%i for i in range(64)]))
