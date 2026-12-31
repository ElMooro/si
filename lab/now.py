import sys,os,re,io,json
sys.path[:0]=[os.getcwd()+"/scripts/new_orders",os.getcwd()+"/scripts/boom_signs",os.getcwd()+"/aws/shared"]
os.system("pip install -q xlrd")
import store as S
O=sys.argv[1]; os.makedirs(O,exist_ok=True)
for n,u in (("dallas","https://www.dallasfed.org/~/media/Documents/research/surveys/tmos/documents/index_sa.xls"),("rich","https://www.richmondfed.org/-/media/RichmondFedOrg/region_communities/regional_data_analysis/regional_economy/surveys_of_business_conditions/manufacturing/data/mfg_historicaldata.xlsx"),("kc","https://www.kansascityfed.org/surveys/manufacturing-survey/"),("kc2","https://www.kansascityfed.org/surveys/manufacturing-survey/data/"),("cbi","https://www.cbi.org.uk/media-centre/")):
    try:
        b=S.web(u,50,tries=1); open(O+"/"+n,"wb").write(b); print(n,len(b),b[:4]); 
        if n.startswith("kc"): print(re.findall(r'href="([^"]*(?:xls|csv|hist)[^"]*)"',b.decode("utf8","replace"))[:10])
        if n=="dallas":
            import xlrd; w=xlrd.open_workbook(file_contents=b); s=w.sheet_by_index(0); print(s.nrows,s.row_values(0)[:12],s.row_values(s.nrows-1)[:12])
        if n=="rich":
            import openpyxl; s=openpyxl.load_workbook(io.BytesIO(b),read_only=True,data_only=True).worksheets[0]; r=list(s.iter_rows(values_only=True)); print(len(r),r[0][:12],r[-1][:12])
    except Exception as e: print(n,"FAIL",str(e)[:120])
r=S.s3().list_objects_v2(Bucket=S.BUCKET,Prefix="data/warm/regionalfed",MaxKeys=30); print([x["Key"] for x in r.get("Contents",[])][:30])
