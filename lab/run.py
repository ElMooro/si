import sys,boto3,os
O=sys.argv[1]; s3=boto3.client('s3')
for k in ('carry-trade','smart-money-reads','smart-money-reads/history','crisis-score','crisis-scorecard-history','canary-record','alarm-board-history','combined-score/history','watch-barometers/edge','watch-barometers/topics','watch-barometers','return-outlook','live-scorecard','sell-rules','tool-verdicts','proven-tools','start-of-day','crisis-scorecard','carry-trade/history'):
    try: s3.download_file('justhodl-dashboard-live','data/%s.json'%k,O+'/%s.json'%k.replace('/','__'))
    except Exception as e: print(k,repr(e)[:80])
open(O+'/bank.npz','wb').write(b'') 
