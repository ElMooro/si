// shown 1
const row=(a,d)=>{game.load([...a,...Array(12).fill(0)],0);game.move(d);return game.cells().slice(0,4)};const z=a=>a.filter(Boolean).join();
ok(window.game&&['load','cells','move','score'].every(k=>typeof game[k]==='function'),'window.game should have load, cells, move and score');
game.load([2,2,2,2, 4,0,4,8, 2,4,8,16, 0,0,0,2],10);const ch=game.move('left');const c=game.cells();
ok(ch===true,'move should return true when something changed');ok(c.slice(0,2).join()==='4,4'&&c.slice(4,6).join()==='8,8'&&c.slice(8,12).join()==='2,4,8,16'&&c[12]===2,'after moving left the rows should start 4,4 / 8,8 / 2,4,8,16 / 2; the board is '+c.join());
ok(c.filter(Boolean).length===10,'one new tile should appear; there are '+c.filter(Boolean).length+' tiles, there should be 10');
ok(game.score()===26&&txt($('#score')).includes('26'),'the score should be 10+4+4+8=26, it is '+game.score());
await wait(300);ok($$('.cell').length===16&&$$('.cell').map(txt).map(Number).join()===game.cells().join(),'the 16 .cell should show the board');
// shown 1
game.load([2,4,2,4, 4,2,4,2, 2,4,2,4, 4,2,4,2],0);await wait(300);ok(game.move('up')===false,'a move that changes nothing should return false');ok(txt($('#status'))==='Game over','#status should show Game over on a full board without a move; it shows "'+txt($('#status'))+'"');
$('#new').click();await wait(300);ok(game.cells().filter(Boolean).length===2&&game.score()===0,'#new should start with two tiles and score 0');ok(txt($('#status'))==='','#status should be empty after #new');
// hidden 1
const put=(a,s=0)=>game.load(a,s);put([0,2,2,2,0,0,0,0,0,0,0,0,0,0,0,0]);game.move('right');ok(game.cells().slice(2,4).join()==='2,4','2 2 2 pushed right should end 2,4; the row is '+game.cells().slice(0,4).join());
put([2,0,0,0,2,0,0,0,4,0,0,0,4,0,0,0]);game.move('down');let c=game.cells();ok(c[12]===8&&c[8]===4,'2 2 4 4 pushed down should end 4,8 at the bottom; the column is '+[0,4,8,12].map(i=>c[i]).join());
put([4,2,4,2,2,4,2,4,4,2,4,2,2,4,0,2]);ok(game.move('up')===true||true,'');put([2,4,8,16,4,8,16,32,8,16,32,64,2,4,8,0]);await wait(100);ok(txt($('#status'))==='','with an empty place the game is not over');
put([1024,1024,0,0,0,0,0,0,0,0,0,0,0,0,0,0]);document.dispatchEvent(new KeyboardEvent('keydown',{key:'ArrowLeft',code:'ArrowLeft',keyCode:37,which:37,bubbles:true,cancelable:true}));await wait(300);
ok(game.cells()[0]===2048&&txt($('#status'))==='You win!','ArrowLeft on 1024 1024 should give 2048 and You win!; the board is '+game.cells().slice(0,4).join()+', the status "'+txt($('#status'))+'"');
// hidden 1
game.load([2,2,0,0,0,0,0,0,0,0,0,0,0,0,0,4],0);const a=game.cells().join();ok($('#undo').disabled,'#undo should be disabled before a move');game.move('left');const b=game.cells().join();game.move('down');await wait(100);
$('#undo').click();await wait(100);ok(game.cells().join()===b,'undo should bring back the board before the last move');$('#undo').click();await wait(100);ok(game.cells().join()===a&&game.score()===0,'a second undo should bring back the first board and score 0');ok($('#undo').disabled,'#undo should be disabled again');
let four=0,n=0;for(let i=0;i<600;i++){game.load([2,0,0,0,...Array(12).fill(0)],0);game.move('right');const c=game.cells();n++;if(c.filter(Boolean).some((v,i,A)=>v===4))four++}ok(four>20&&four<130,'about one new tile in ten should be a 4; it was '+four+' of 600');
// hidden 1
if(!sessionStorage.step){sessionStorage.step=1;game.load([512,512,0,0,0,0,0,0,0,0,0,0,0,0,0,0],0);game.move('left');await wait(100);location.reload();await wait(100000);}
ok(txt($('#best')).includes('1024'),'#best should still show 1024 after loading the page again; it shows "'+txt($('#best'))+'"');
