// shown 1
const pts=n=>{const p=$$('#chart path.line').find(p=>p.dataset.name===n);return p?[...p.getAttribute('d').matchAll(/([ML])\s*(-?[\d.]+)[ ,]+(-?[\d.]+)/g)].map(m=>[m[1],+m[2],+m[3]]):null};
type($('#data'),'date,Fund,Index\n2026-01-05,100,95\n2026-01-06,110,90\n2026-01-15,105,100');$('#draw').click();await wait(50);
const F=pts('Fund'),I=pts('Index');ok(F&&I,'there should be a path.line with data-name Fund and one with Index');
if(F&&I){ok(F.length===3&&I.length===3,'each line should have 3 points, Fund has '+F.length);
ok(Math.abs((F[2][1]-F[0][1])/(F[1][1]-F[0][1])-10)<.2,'dates should be spread by time: from Jan 5 to Jan 15 ten times as far as to Jan 6');
ok(F[1][2]<F[2][2]&&F[2][2]<F[0][2]&&F[0][2]<I[0][2]&&Math.abs(F[0][2]-I[2][2])<.1,'both lines should share one scale with higher values further up');}
ok(txt($('#message'))==='','#message should be empty when every line was read; it says '+txt($('#message')));
// shown 1
const pts=n=>{const p=$$('#chart path.line').find(p=>p.dataset.name===n);return p?[...p.getAttribute('d').matchAll(/([ML])\s*(-?[\d.]+)[ ,]+(-?[\d.]+)/g)].map(m=>[m[1],+m[2],+m[3]]):null};
type($('#data'),'2026-01-08,3,4\n2026-01-05,1,2\nhello,1,2\n2026-01-06,,5\n2026-01-07,x,1\n2026-01-09,2,2');$('#draw').click();await wait(50);
const A=pts('Line 1');ok(A,'without a header the lines should be called Line 1 and Line 2');
if(A)ok(A.map(p=>p[0]).join('')==='MML','Line 1 has a gap on Jan 6: its path should be M, M, L; it is '+A.map(p=>p[0]).join(''));
ok(txt($('#message'))==='2 lines left out','#message should say "2 lines left out", it says "'+txt($('#message'))+'"');
// hidden 1
const P=()=>$$('#chart path.line').map(p=>p.dataset.name).join();const ys=n=>{const p=$$('#chart path.line').find(p=>p.dataset.name===n);return p?[...p.getAttribute('d').matchAll(/[ML]\s*(-?[\d.]+)[ ,]+(-?[\d.]+)/g)].map(m=>+m[2]):[]};
type($('#data'),'date,A,B\n2026-01-01,1,1000\n2026-01-02,2,2000\n2026-01-03,3,1500');$('#draw').click();await wait(50);const flat=Math.abs(ys('A')[0]-ys('A')[2]);
const b=$$('#legend button').find(b=>txt(b).includes('B'));ok(b,'the legend should have a button B');if(b){b.click();await wait(50);ok(P()==='A','pressing B should hide it; the chart shows '+P());const tall=Math.abs(ys('A')[0]-ys('A')[2]);ok(tall>flat*20,'the scale should fit the lines that are shown');
const c=$$('#legend button').find(b=>txt(b).includes('B'));c.click();await wait(50);ok(P().split(',').sort().join()==='A,B','pressing B again should show it again');}
type($('#view'),'change');await wait(50);const a=ys('A'),z=ys('B');ok(Math.abs(a[0]-z[0])<.1&&Math.abs(a[1]-z[1])<.1&&a[2]<z[2],'in the view change both lines should start at 0 and A (+200%) end above B (+50%)');
// hidden 1
type($('#data'),'date,Fund,Index\n2026-01-05,100,95.5\n2026-01-06,102.5,\n2026-01-25,90,97');$('#draw').click();await wait(50);
const hov=async x=>{const s=$('#chart'),r=s.getBoundingClientRect(),d=$('path.line').getAttribute('d').match(/-?[\d.]+/g).map(Number),X=[d[0],d[2],d[4]],m=s.getScreenCTM(),q=s.createSVGPoint();q.x=X[x];q.y=200;const c=q.matrixTransform(m);for(const t of ['pointermove','mousemove'])s.dispatchEvent(new (t[0]==='p'?PointerEvent:MouseEvent)(t,{clientX:c.x+1,clientY:c.y,bubbles:true}));await wait(50);return txt($('#info'))};
let t=await hov(0);ok(t.includes('2026-01-05')&&/Fund\s*:?\s*100\b/.test(t)&&/Index\s*:?\s*95\.5/.test(t),'over the first point #info should show "2026-01-05 Fund 100 Index 95.5", it shows "'+t+'"');
t=await hov(2);ok(t.includes('2026-01-25')&&/Fund\s*:?\s*90\b/.test(t),'over the last point #info should show 2026-01-25 Fund 90 Index 97, it shows "'+t+'"');
type($('#view'),'change');await wait(50);t=await hov(1);ok(t.includes('2026-01-06')&&/Fund\s*:?\s*\+?2\.50%/.test(t),'in the view change #info should show "Fund 2.50%", it shows "'+t+'"');
