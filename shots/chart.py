import sys,json,time,random; O=sys.argv[1]; P=json.load(open('shots/plan.json'))['chart']
def run(b,ctx,S):
    c=ctx(b,(1440,900)); g=c.new_page(); er=[]; g.on('pageerror',lambda e:er.append(str(e)[:120]))
    for k,s in enumerate(P):
        t=time.time(); g.goto('about:blank'); g.goto(S+'/barometers.html',wait_until='load'); g.wait_for_selector('body[data-wb-ready]',timeout=30000)
        g.evaluate("s=>JHTicker.open(s,{check:true})",s); t=time.time(); st=''
        while time.time()-t<45:
            g.wait_for_timeout(1000); f=[x for x in g.frames if '/chart.html' in x.url]
            if not f:
                if g.locator('#jh-tk .no').count(): st='no data: '+g.inner_text('#jh-tk .no')[:120].replace('\n',' '); break
                continue
            try: st=f[0].evaluate("""()=>{const t=document.body.innerText;const a=t.match(/Loading identified[^\\n]*/);const e=window.JHChart||{};const m=t.match(/(No [a-z ]{0,30}(data|history|series|observations)[^\\n]{0,80}|unavailable[^\\n]{0,80}|could not[^\\n]{0,80}|not found[^\\n]{0,60})/i);const l=[...document.querySelectorAll('canvas')].map(c=>c.width+'x'+c.height).length;const n=(window.lastBars||[]).length;return (n?'bars '+n+' '+String(window.lastSource||'').slice(0,110):'LOADING '+(m?m[0]:''))}""")
            except Exception as e: st='ERR '+str(e)[:80]
            if not st.startswith('LOADING') and time.time()-t>2: break
        print('%-46s %4.0fs %s %s'%(s[:46],time.time()-t,st[:170],er[-1:]),flush=True)
        if k<14 or st: g.screenshot(path=O+'/c%02d.png'%k)
    c.close()
