const fs=require('fs');const dir=process.argv[2];
const e=fs.readFileSync(dir+'/backtest-engine.js','utf8');
const a=e.indexOf('let CA_P = null'), b=e.indexOf('// Remove the synthetic bars (idempotent');
const c0=e.indexOf('function clearLiveOverlay()'), c1=e.indexOf('// Add ONE synthetic bar')>0?e.indexOf('// Add ONE synthetic bar'):e.indexOf('async function applyLiveOverlay');
const acts=JSON.parse(fs.readFileSync(dir+'/actions.json','utf8'));
const START_TS=Date.parse('2000-01-01T00:00:00Z')/1000, DAY=86400;
let SERIES={}, LIVE_BAR={off:null,syms:[],quotes:{},at:0};
global.fetch=async()=>({ok:true,json:async()=>acts});
function dayOff(d){return Math.floor((Date.parse(d+'T00:00:00Z')/1000-START_TS)/DAY);}
eval(e.slice(a,b)+e.slice(c0,c1));
let pass=0,fail=0;const ok=(n,c)=>{c?pass++:(fail++,console.log('FAIL',n));};
(async()=>{
 const ca=await caPending();
 ok('TECHM factor .5', ca.TECHM&&ca.TECHM.some(x=>x.ex==='2026-11-30'&&x.f===0.5));
 ok('INTERARCH factor .2', ca.INTERARCH&&ca.INTERARCH.some(x=>x.ex==='2026-11-30'&&Math.abs(x.f-0.2)<1e-9));
 console.log('symbols with a split/bonus in actions.json:',Object.keys(ca).length, 'ex today:',Object.keys(ca).filter(k=>ca[k].some(x=>x.ex==='2026-11-30')));
 const off=dayOff('2026-11-30'), fri=dayOff('2026-11-27');
 const mk=()=>({d:[fri-3,fri-1,fri],p:[180120,185470,181390],h:[181000,186000,182000],l:[179000,184000,180000],hb:[0,0,0],lb:[0,0,0],v:[1000,2001,3000],dv:[5,6,7]});
 // 1 real case
 let s=mk(), q={ltp:906.95,prevClose:1854.7}; SERIES={TECHM:s};
 let f=caLiveFactor(s,906.95,ca.TECHM,off); ok('factor picked',f===0.5); caApply('TECHM',s,f,q);
 ok('history halved',s.p[2]===90695&&s.p[1]===92735&&s.h[0]===90500); ok('volume doubled',s.v[1]===4002); ok('dv untouched',s.dv[1]===6);
 ok('prevClose halved',Math.abs(q.prevClose-927.35)<1e-9); ok('day move real',Math.abs(q.ltp/q.prevClose-1-(-0.022))<0.001);
 s.d.push(off);s.p.push(90695);s.h.push(90695);s.l.push(90695);s.hb.push(0);s.lb.push(0);s.v.push(6000);s.dv.push(7);
 ok('1-day return after splice = 0',s.p[3]/s.p[2]===1);
 LIVE_BAR={off,syms:['TECHM'],quotes:{TECHM:q},at:1}; clearLiveOverlay();
 const o=mk(); ok('restored exactly',JSON.stringify(s)===JSON.stringify(o)); ok('prevClose restored',q.prevClose===1854.7); ok('LIVE_CA empty',liveCaInfo().length===0);
 // 2 quote NOT yet adjusted (feed still shows old price) -> leave alone
 s=mk(); ok('unadjusted quote -> no scaling',caLiveFactor(s,1790,ca.TECHM,off)===0);
 // 3 history already includes ex-date bar -> nothing pending
 s=mk(); s.d[2]=off; ok('already baked -> 0',caLiveFactor(s,906.95,ca.TECHM,off)===0);
 // 4 live date before ex-date
 s=mk(); ok('before ex-date -> 0',caLiveFactor(s,906.95,ca.TECHM,off-1)===0);
 // 5 real crash without action
 s=mk(); ok('no action list -> 0',caLiveFactor(s,906.95,undefined,off)===0);
 // 6 quote with adjusted prevClose already: prevClose untouched
 s=mk(); q={ltp:906.95,prevClose:927.35}; SERIES={TECHM:s}; caApply('TECHM',s,0.5,q); ok('good prevClose kept',q.prevClose===927.35); clearLiveOverlay();ok('restore w/o live bar',JSON.stringify(s)===JSON.stringify(mk()));
 // 7 series replaced under us
 s=mk(); q={ltp:906.95,prevClose:1854.7}; SERIES={TECHM:s}; caApply('TECHM',s,0.5,q); const n2=mk(); SERIES={TECHM:n2}; clearLiveOverlay(); ok('reloaded series untouched',JSON.stringify(n2)===JSON.stringify(mk()));
 // parser
 ok('bonus 1:2',Math.abs(caFactorOf('B','Bonus 1:2')-2/3)<1e-9); ok('dividend ignored',caFactorOf('D','Dividend - Rs 5 Per Share')===0);
 console.log(pass+' passed, '+fail+' failed');
})();
