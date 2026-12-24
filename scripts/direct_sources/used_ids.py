"""used_ids - every word in the platform's own code that could be a FRED id (the caller checks them against FRED's catalogue)."""
import re,os,json,collections,sys
R=os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
tok=re.compile(r'(?<![A-Za-z0-9_])[A-Z][A-Z0-9_]{2,28}(?![A-Za-z0-9_])')
fred=re.compile(r'fred|stlouisfed',re.I)
use=collections.defaultdict(set)
def add(path,kind,name):
    try: s=open(path,errors='ignore').read()
    except Exception: return
    if not fred.search(s): return
    for t in set(tok.findall(s)): use[t].add(kind+':'+name)


def scan():
    for dp,dn,fn in os.walk(R):
        rel=os.path.relpath(dp,R)
        if rel.startswith(('.git','aws/ops','aws/lambdas-retired','docs','tests','node_modules','archive')) or '/tests' in rel or 'xlrd' in rel: 
            continue
        for f in fn:
            p=os.path.join(dp,f); r=os.path.relpath(p,R)
            if os.path.getsize(p)>6e6: continue
            if f.endswith('.py') or (f.endswith('.json') and 'source' in r) :
                if r.startswith('aws/lambdas/'): add(p,'engine',r.split('/')[2])
                elif r.startswith('aws/shared/'): add(p,'shared',f)
                elif r.startswith('scripts/'): add(p,'script',r)
            elif f.endswith(('.js','.html')) and not r.startswith(('aws','cloudflare/workers')): add(p,'page',r)
            elif f.endswith('.json') and r.startswith(('config','desktop')): add(p,'config',r)
    return {k: sorted(v) for k, v in use.items()}
