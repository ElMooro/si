// No plans (Khalid, 2026-12-02): "This isnt a public website. This a personal website for personal use. Put that on
// the landing page and go ahead and remove all the different plans we had put in place".
// The sign-in script sells nothing, looks no plan up, shows none and gates nothing by one.
const test=require('node:test');
const assert=require('node:assert/strict');
const fs=require('node:fs');
const path=require('node:path');
const vm=require('node:vm');
const ROOT=path.join(__dirname,'..');
const read=name=>fs.readFileSync(path.join(ROOT,name),'utf8');
const source=read('auth.js');
const SAY='This is a personal website for personal use. It is not a public website.';

async function harness(){
  const state={session:{user:{id:'user-a'},access_token:'token-a'},calls:[],change:null};
  const client={auth:{getSession:async()=>({data:{session:state.session}}),onAuthStateChange(cb){state.change=cb},signOut:async()=>{state.session=null}},
    from(){throw new Error('no table is read for a plan')}};
  const c=vm.createContext({window:{JUSTHODL_AUTH_CONFIG:{enabled:true,supabaseUrl:'https://sb.invalid',supabaseAnonKey:'anonymous',syncBase:'https://worker.invalid'},supabase:{createClient(){return client}}},
    document:{},console,AbortSignal,Date,setTimeout,clearTimeout,
    fetch:async(url,init)=>{state.calls.push({url,init});return Response.json({src:'durable_stripe_projection',version:1,valid_until_ms:Date.now()+60000,plan:'elite'})}});
  vm.runInContext(source,c);const auth=c.window.JustHodlAuth;auth._injectCSS=()=>{};auth._ensureSlot=()=>{};auth._renderAuthUI=()=>{};
  await auth.init();return {auth,state};
}

test('there are no plans: a signed-in account is never looked up for one, and nothing is gated',async()=>{
  const {auth,state}=await harness();
  assert.equal(auth.getUser().id,'user-a');
  await auth._loadTier();
  assert.deepEqual(state.calls,[],'nobody is asked what plan an account holds');
  assert.equal(auth.getTier(),'free');
  for(const feature of ['chart_basic','options_flow','risk_desk','api_access','anything at all'])assert.equal(auth.hasAccess(feature),true,feature);
});

test('signing out and another account signing in still work, with no plan in between',async()=>{
  const {auth,state}=await harness();
  await auth.signOut();assert.equal(auth.getUser(),null);assert.equal(auth.hasAccess('risk_desk'),true);
  state.session={user:{id:'user-b'},access_token:'token-b'};await state.change('SIGNED_IN',state.session);
  assert.equal(auth.getUser().id,'user-b');assert.equal(auth.getTier(),'free');assert.deepEqual(state.calls,[]);
});

test('the sign-in script names no plan, no subscription and no checkout',()=>{
  for(const gone of ['ENTITLEMENTS','/plan/self','pricing.html','Manage Subscription','durable_stripe_projection','jh-tier-badge ${','Plan: <b>','create-checkout','billing-portal'])
    assert.equal(source.includes(gone),false,gone);
});

test('the plans page is gone and the pages that named plans no longer do',()=>{
  const plans=read('pricing.html');   // the plans page is gone: its address sends a visitor home, and no navigation lists a page titled "Redirecting"
  assert.ok(plans.includes('<meta http-equiv="refresh" content="0;url=/">')&&plans.includes('<title>Redirecting</title>')&&plans.length<600);
  for(const gone of ['create-checkout','plan-cta','billing-toggle','Save 20%','Early access','data-plan','Upgrade','Pricing','Stripe'])assert.equal(plans.includes(gone),false,'pricing.html: '+gone);
  assert.equal(JSON.parse(read('nav-manifest.json')).categories.some(c=>c.pages.some(p=>p.href==='/pricing.html')),false,'the navigation list names no plans page');
  assert.ok(read('terms.html').includes('No plans, no payments')&&read('terms.html').includes(SAY));
  const settings=read('settings.html');
  for(const gone of ['pricing.html','billing-btn','billing-portal','Current plan','Upgrade to Pro','Payment confirmed','Change plan'])assert.equal(settings.includes(gone),false,'settings.html: '+gone);
  assert.ok(settings.includes('<h2>🎨 Appearance</h2>')&&settings.includes('jh-themeopt'),'the appearance choice stays');
  for(const page of ['track-public.html','compounders.html','my-portfolio.html','dislocations.html','about.html','contact.html','welcome.html','jh-footer.js'])
    assert.equal(read(page).includes('pricing.html'),false,page+' links to no plans page');
});

test('a link to the old plans page left in a page held by other work is taken out of its navigation',()=>{
  const sidebar=read('sidebar.js');
  assert.equal(/"pricing\.html",/.test(sidebar),false,'the plans page is not in the sidebar\'s list');
  assert.ok(sidebar.includes('a[href="/pricing.html"],a[href="pricing.html"]'));
  const links=[{nextSibling:{nodeType:3,nodeValue:' · ',parentNode:null},parentNode:null},{nextSibling:null,parentNode:null}];
  const removed=[];const parent={removeChild(n){removed.push(n)}};links.forEach(a=>{a.parentNode=parent;if(a.nextSibling)a.nextSibling.parentNode=parent});
  const doc={getElementById(id){return id==='sb_root'?null:{}},querySelectorAll(sel){return sel.includes('pricing.html')?links:[]},addEventListener(){}};
  const sweep=sidebar.slice(sidebar.indexOf('try{var gone='),sidebar.indexOf('}catch(e){}',sidebar.indexOf('try{var gone='))+'}catch(e){}'.length);
  new Function('document',sweep)(doc);
  assert.equal(removed.length>=3,true,'both links and the separator after the first are taken out');
  for(const held of ['chart-pro.html','classic-dashboard.html'])assert.ok(read(held).includes('/sidebar.js'),held+' loads the sidebar script that takes the link out');
});
