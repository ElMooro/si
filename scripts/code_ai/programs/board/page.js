// shown 1
const add=t=>{type($('#new'),t);$('#add').click()};const T=c=>$$(`[data-col=${c}] .card .text`).map(txt);
add('one');add('two');add('   ');await wait(50);
ok(T('todo').join()==='one,two','after adding one and two To do should hold one,two; it holds '+T('todo').join());
ok($('#new').value==='' || $('#new').value.trim()==='','the field should be empty after adding');
ok(txt($('#count-todo'))==='2','#count-todo should show 2, it shows '+txt($('#count-todo')));
$('[data-col=todo] .card .right').click();await wait(50);
ok(T('doing').join()==='one'&&T('todo').join()==='two','the right button should move the card one to Doing');
ok($('[data-col=todo] .card .left').disabled,'the left button of a card in To do should be disabled');
$('[data-col=doing] .card .del').click();await wait(50);
ok(T('doing').length===0&&txt($('#count-doing'))==='0','the del button should remove the card');
// shown 1
if(!sessionStorage.step){sessionStorage.step=1;type($('#new'),'stay');$('#add').click();type($('#new'),'go');$('#add').click();await wait(50);$('[data-col=todo] .card .right').click();await wait(50);location.reload();await wait(100000);}
ok($$('[data-col=todo] .card').length===1&&txt($('[data-col=doing] .card .text'))==='stay','after loading the page again the cards should be back in their columns; To do has '+$$('[data-col=todo] .card').length+', Doing has '+$$('[data-col=doing] .card').length);
// hidden 1
const add=t=>{type($('#new'),t);$('#add').click()};
type($('#new'),'<b>x</b>');$('#new').dispatchEvent(new KeyboardEvent('keydown',{key:'Enter',code:'Enter',keyCode:13,which:13,bubbles:true,cancelable:true}));$('#new').dispatchEvent(new KeyboardEvent('keypress',{key:'Enter',code:'Enter',keyCode:13,which:13,bubbles:true}));$('#new').dispatchEvent(new KeyboardEvent('keyup',{key:'Enter',code:'Enter',keyCode:13,which:13,bubbles:true}));await wait(50);
if(!$('.card')&&$('#new').form){$('#new').form.requestSubmit();await wait(50);}
ok($$('.card').length===1&&txt($('.card .text'))==='<b>x</b>','Enter should add one card with the text <b>x</b> as typed');
const key=(e,k)=>['keydown','keyup'].forEach(t=>e.dispatchEvent(new KeyboardEvent(t,{key:k,code:k,keyCode:k==='Enter'?13:27,which:k==='Enter'?13:27,bubbles:true,cancelable:true})));
const edit=async(v,k)=>{$('.card .text').dispatchEvent(new MouseEvent('dblclick',{bubbles:true}));await wait(30);const e=$('input.edit');if(!e){fail.push('double-click should show an input with class edit');return}type(e,v);key(e,k);await wait(50)};
await edit('new',"Enter");ok(txt($('.card .text'))==='new'&&!$('input.edit'),'Enter should keep the new text; the card shows '+txt($('.card .text')));
await edit('other',"Escape");ok(txt($('.card .text'))==='new','Escape should keep the old text; the card shows '+txt($('.card .text')));
await edit('  ',"Enter");ok(txt($('.card .text'))==='new','a blank text should keep the old one');
$('.card .right').click();await wait(30);$('.card .right').click();await wait(30);ok($('[data-col=done] .card .right')&&$('[data-col=done] .card .right').disabled&&txt($('#count-done'))==='1','in Done the right button should be disabled and the count 1');
// hidden 1
type($('#new'),'averyveryverylongwordwithoutanyspacesinitthatgoesonandonandonandonandonandonandonandonandon');$('#add').click();await wait(50);
const f=document.createElement('iframe');f.style.cssText='width:375px;height:700px;border:0;position:absolute;left:0;top:0';document.body.appendChild(f);f.contentDocument.open();f.contentDocument.write('<!doctype html>'+document.documentElement.outerHTML.replace(/<script[\s\S]*?<\/script>/g,'').replace(/<iframe[\s\S]*?<\/iframe>/g,''));f.contentDocument.close();await wait(200);
const w=f.contentDocument.documentElement.scrollWidth;ok(w<=376,'at 375 px wide the page is '+w+' px wide');
// shown 2
const add=(t,p)=>{type($('#new'),t);if(p)type($('#priority'),p);$('#add').click()};const T=c=>$$(`[data-col=${c}] .card .text`).map(txt).join();
ok($('#priority')&&$('#priority').value==='normal','#priority should stand on normal at the start');
add('n1');add('l1','low');add('h1','high');add('n2');await wait(50);
ok(T('todo')==='h1,n1,n2,l1','To do should be in the order h1,n1,n2,l1; it is '+T('todo'));
ok($('.card').dataset.priority==='high','the card should carry data-priority');
type($('#search'),'N');await wait(50);const see=$$('.card').filter(c=>c.offsetParent!==null&&getComputedStyle(c).display!=='none').map(c=>txt(c.querySelector('.text'))).join();
ok(see==='n1,n2','a search for N should show n1,n2; it shows '+see);ok(txt($('#count-todo'))==='4','the count should stay 4 while searching');
// hidden 2
const add=(t,p)=>{type($('#new'),t);if(p)type($('#priority'),p);$('#add').click()};const T=c=>$$(`[data-col=${c}] .card .text`).map(txt).join();
add('a');add('b','high');add('c','low');await wait(30);
const mv=async t=>{const c=$$('.card').find(c=>txt(c.querySelector('.text'))===t);c.querySelector('.right').click();await wait(30)};
for(const t of ['c','a','b'])await mv(t);ok(T('doing')==='b,a,c','moved cards should stand by priority: b,a,c; they are '+T('doing'));
await mv('c');await mv('b');ok(T('done')==='b,c','Done should be b,c; it is '+T('done'));
$('#clear').click();await wait(50);ok(T('done')===''&&T('doing')==='a'&&txt($('#count-done'))==='0','#clear should empty Done only');
// hidden 2
if(!sessionStorage.step){sessionStorage.step=1;type($('#new'),'p');type($('#priority'),'high');$('#add').click();await wait(50);location.reload();await wait(100000);}
ok($$('.card').length===1&&$('.card').dataset.priority==='high','the priority should still be there after loading the page again');
