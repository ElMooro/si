'use strict';
const test=require('node:test'),assert=require('node:assert/strict'),M=require('../jh-activist-observations.js');
const cols=['filed','form','pct','pct_prev','accession'];
test('a filing carries the percent the stakes bank read from it, matched by accession',()=>{
 const h=M.stakes({stake_columns:cols,stakes:[['2026-12-22','13D',7.2,null,'A'],['2026-12-22','13D/A',15.8,10.8,'B'],['2026-12-22','13G/A',5,5,'C'],['2026-12-22','13G',null,null,'D'],['2026-12-22','13G',300,null,'E']]});
 assert.deepEqual(h,{A:{pct:7.2,label:'7.2%'},B:{pct:15.8,label:'15.8%, was 10.8%'},C:{pct:5,label:'5%'}});
});
test('no percent without a known column, a readable feed, or a single row for the filing',()=>{
 assert.deepEqual(M.stakes(null),{});assert.deepEqual(M.stakes({stakes:[[1]]}),{});
 assert.deepEqual(M.stakes({stake_columns:cols,stakes:[['d','13D',7,null,'A'],['d','13D',8,null,'A']]}),{});
});
