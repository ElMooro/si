from common import *
for k in ("19k16b3-fallen-giants.png","00j17c2-fallen-giants-panel.png"):
    open(OUT+"/"+k,"wb").write(s3.get_object(Bucket="justhodl-dashboard-live",Key="data/desktop/e2e/"+k)["Body"].read())
