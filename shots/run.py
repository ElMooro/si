import sys; O=sys.argv[1]; sys.path.insert(0,'aws/ops/checks')
from door_browser import cookie,as_the_app
from playwright.sync_api import sync_playwright
S='https://justhodl.ai'
with sync_playwright() as p:
    b=p.chromium.launch(channel='chrome')
    for vp in ((1440,900),(820,1000),(390,844)):
        c=b.new_context(viewport={'width':vp[0],'height':vp[1]},permissions=['clipboard-read','clipboard-write'],accept_downloads=True); c.add_cookies([cookie()]); c.route('**/*',as_the_app())
        g=c.new_page(); er=[]; g.on('pageerror',lambda e:er.append(str(e)[:160]))
        try:
            g.goto(S+'/data.html',wait_until='load',timeout=60000); g.wait_for_selector('#jh-ticker-names[data-jtn-ready]',timeout=40000); g.wait_for_timeout(2500)
            g.evaluate("document.getElementById('jh-ticker-names').scrollIntoView()"); g.wait_for_timeout(400); g.screenshot(path=O+'/lib-%d.png'%vp[0])
            out={'head':g.inner_text('#jh-ticker-names h2'),'p':g.inner_text('#jh-ticker-names p'),'rows':g.locator('.jtn-r').count(),'first':g.locator('.jtn-r').first.inner_text().replace('\n',' | '),'over':g.evaluate('document.documentElement.scrollWidth-innerWidth')}
            for q in ('germany inflation','VIX','LRHUTTTTHUM156S','xyzzyq'):
                g.fill('#jtn-q',q); g.wait_for_timeout(350); out[q]=[g.inner_text('#jtn-k'),g.locator('.jtn-r').first.inner_text().replace('\n',' | ')[:200] if g.locator('.jtn-r').count() else '']
                if q=='germany inflation': g.screenshot(path=O+'/find-%d.png'%vp[0])
            g.fill('#jtn-q','SP:SPX'); g.wait_for_timeout(350); g.locator('.jtn-copy').first.click(); g.wait_for_timeout(300); out['button']=g.locator('.jtn-copy').first.inner_text(); out['copied']=g.evaluate('navigator.clipboard.readText()')
            g.fill('#jtn-q',''); g.wait_for_timeout(300)
            for f in ('blank','unnamed'):
                g.click('[data-show=%s]'%f); g.wait_for_timeout(200); out[f]=[g.inner_text('[data-show=%s]'%f),g.inner_text('#jtn-k'),g.locator('.jtn-r').first.inner_text().replace('\n',' | ')[:200]]
            g.screenshot(path=O+'/none-%d.png'%vp[0])
            g.click('[data-show=all]'); g.click('#jtn-more'); g.wait_for_timeout(200); out['more']=g.locator('.jtn-r').count()
            with g.expect_download(timeout=15000) as d: g.click('#jtn-csv')
            d.value.save_as(O+'/list-%d.csv'%vp[0]); out['csv']=[d.value.suggested_filename,sum(1 for _ in open(O+'/list-%d.csv'%vp[0],encoding='utf-8-sig'))]
            for k,v in out.items(): print(vp[0],k,v,flush=True)
            print('errors',er[:3])
            if vp[0]!=820:
                g.goto(S+'/barometers.html',wait_until='load'); g.wait_for_timeout(5000); print('barometers',g.evaluate("(document.getElementById('wb-status')||{}).textContent")); g.screenshot(path=O+'/bar-%d.png'%vp[0])
        except Exception as e: print(vp[0],'ERR',str(e)[:400],er[:3]); g.screenshot(path=O+'/err-%d.png'%vp[0])
        c.close()
