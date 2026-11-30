const fs=require('fs'); const src=fs.readFileSync(process.argv[2],'utf8');
const a=src.indexOf('function autoBigMoves(){'), b=src.indexOf('async function autoRun(leg, opts){');
let LIST=[], PICKS={}, SERIES={}, LIVE_BAR={syms:[]}, SUS=[], EX={};
const autoList=()=>LIST, sellExits=it=>({exits:(EX[it.id]||[]).map(s=>({h:{sym:s}}))}), liveSuspects=()=>SUS;
eval(src.slice(a,b));
let pass=0,fail=0; const ok=(n,c)=>{c?pass++:(fail++,console.log('FAIL',n));};
LIST=[{id:'a'},{id:'b'}]; PICKS={a:{rows:[{sym:'CUPID',tkr:'CUPID'},{sym:'TECHM',tkr:'TECHM'}]},b:{rows:[{sym:'ACE',tkr:'ACE'}]}}; EX={b:['POLICYBZR']};
const flat=(p)=>({d:[1,2,3,4],p:[p,p*1.01,p*0.99,p]});
SERIES={CUPID:flat(100),TECHM:{d:[1,2,3,6],p:[180120,185470,181390,90695]},ACE:flat(900),POLICYBZR:flat(1200),OTHER:{d:[1,2],p:[100,40]}};
LIVE_BAR={syms:['CUPID','TECHM','ACE','POLICYBZR']};
// 1 nothing wrong (TECHM adjusted by the engine: not a suspect; last stored pair is fine)
SERIES.TECHM={d:[1,2,3,6],p:[90060,92735,90695,90695]}; SUS=[]; ok('clean -> empty',autoBigMoves().length===0);
// 2 engine flags a pick
SUS=[{sym:'TECHM',r:0.5}]; let r=autoBigMoves(); ok('live suspect pick blocks',r.length===1&&/TECHM -50% live/.test(r[0]));
// 3 suspect that is NOT a pick or exit -> ignored
SUS=[{sym:'OTHER',r:0.4}]; ok('unrelated suspect ignored',autoBigMoves().length===0);
// 4 holding to sell is flagged
SUS=[{sym:'POLICYBZR',r:0.64}]; r=autoBigMoves(); ok('exit holding blocks',r.length===1&&/POLICYBZR -36%/.test(r[0]));
// 5 stored step (bar baked without its factor), no live bar (buy-day official-close screen)
SUS=[]; LIVE_BAR={syms:[]}; SERIES.ACE={d:[1,2,3,4],p:[90000,91000,90500,45250]}; r=autoBigMoves(); ok('stored step blocks',r.length===1&&/ACE -50% on its last stored day/.test(r[0]));
// 6 same step but with live bar on top: still looks at the last two STORED bars
LIVE_BAR={syms:['ACE']}; SERIES.ACE={d:[1,2,3,4,5],p:[90000,91000,90500,45250,45300]}; r=autoBigMoves(); ok('stored step under live bar',r.length===1);
// 7 live bar itself halves but engine did not flag (e.g. adjusted) -> not double counted from the live pair
SERIES.ACE={d:[1,2,3,4,5],p:[90000,91000,90500,90600,45300]}; ok('live pair not read as stored',autoBigMoves().length===0);
// 8 long halt gap ignored
LIVE_BAR={syms:[]}; SERIES.ACE={d:[1,2,3,400],p:[90000,91000,90500,30000]}; ok('relisting gap ignored',autoBigMoves().length===0);
// 9 +50% up
SERIES.ACE={d:[1,2,3,4],p:[100,100,100,151]}; r=autoBigMoves(); ok('big rise blocks',r.length===1&&/\+51%/.test(r[0]));
// 10 missing picks / series do not throw
PICKS={}; SERIES={}; EX={}; ok('empty safe',autoBigMoves().length===0);
// autoRun contains the gate before any order is built
const run=src.slice(b,b+2500); ok('gate before jobs',run.indexOf('autoBigMoves()')>0&&run.indexOf('autoBigMoves()')<run.indexOf('sellBasketStart'));
console.log(pass+' passed, '+fail+' failed');
