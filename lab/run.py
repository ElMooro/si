import re,urllib.request as U
def g(u):
    return U.urlopen(U.Request(u,headers={'User-Agent':'python-requests/2.31'}),timeout=60).read().decode('utf-8','replace')
for u in ("https://www.cbr.ru/hd_base/zcyc_params/zcyc/?UniDbQuery.Posted=True&UniDbQuery.From=01.12.2026&UniDbQuery.To=26.12.2026","https://www.cbr.ru/hd_base/zcyc_params/?UniDbQuery.Posted=True&UniDbQuery.From=01.12.2026&UniDbQuery.To=26.12.2026","https://www.cbr.ru/hd_base/zcyc_params/zcyc/?DateTo=01.12.2026"):
    t=g(u); r=re.findall(r'<tr[^>]*>(.*?)</tr>',t,re.S); print(u,len(t),len(r)); 
    for x in r[:4]: print('  ',re.sub(r'\s+',' ',re.sub('<[^>]+>','|',x))[:300])
    print(re.findall(r'<(?:input|form)[^>]+>',t)[:14])
