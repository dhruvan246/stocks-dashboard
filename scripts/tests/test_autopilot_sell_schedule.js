const fs=require('fs'); const src=fs.readFileSync(process.argv[2],'utf8');
const cut=(a,b)=>src.slice(src.indexOf(a),src.indexOf(b));
let CLOUD=true; const cloudOn=()=>CLOUD, sliceGap=()=>150;
eval((cut('const SEND_BY_S =','function fitPlan(orders, now){')+cut('const AUTO_SELL_FROM_S','function planNote(P){')+cut('function planNote(P){','function closeGuard(verb){')).replace(/^const /gm,'var '));
let pass=0,fail=0; const ok=(n,c,x)=>{c?pass++:(fail++,console.log('FAIL',n,x===undefined?'':x));};
const at=(h,m,s)=>Date.parse('2026-12-31T00:00:00Z')-330*60000+((h*60+m)*60+(s||0))*1000;   // IST clock on a fixed day
// today's real sells (qty), one strategy with 3 stocks
const O=[{tradingsymbol:'CHENNPETRO',quantity:15794,product:'MTF'},{tradingsymbol:'JSWSTEEL',quantity:18659,product:'MTF'},{tradingsymbol:'UNIONBANK',quantity:135532,product:'MTF'}];
let P=autoSellPlan(O,at(14,45));
ok('30 slices',P.slices.length===30,P.slices.length); ok('10 rounds',P.R===10); ok('timed',P.how==='timed');
const sum=s=>P.slices.filter(x=>x.tradingsymbol===s).reduce((a,x)=>a+x.quantity,0);
ok('qty preserved',sum('CHENNPETRO')===15794&&sum('JSWSTEEL')===18659&&sum('UNIONBANK')===135532);
const q=P.slices.filter(x=>x.tradingsymbol==='CHENNPETRO').map(x=>x.quantity); ok('equal parts ±1',Math.max(...q)-Math.min(...q)<=1&&q.length===10,q.join());
// timing: last round starts (R-1)*(gap+roundDur) after 14:45 and ends by 15:15
const rd=30/10*3.3, lastEnd=(P.R-1)*(P.gapS+rd)+rd; ok('last round ends by 15:15',lastEnd<=1800.5&&lastEnd>1700,lastEnd); console.log('gap',P.gapS,'s; last round ends',Math.round(lastEnd),'s after 14:45');
ok('endBy is 15:29 guard',istSecOf(P.endBy)===15*3600+29*60);
ok('note',/10 equal parts, \d+ s apart, last by 3:15/.test(planNote(P)),planNote(P));
// started early (14:40) -> same schedule measured from 14:45
ok('early start = same gap',autoSellPlan(O,at(14,40)).gapS===P.gapS);
// started late 15:00 -> squeezed, still 10 rounds, done by 15:15
let L=autoSellPlan(O,at(15,0)); ok('late: 10 rounds squeezed',L.R===10&&L.gapS<P.gapS&&L.gapS>=10&&(L.R-1)*(L.gapS+rd)+rd<=900.5,L.gapS);
// too late (15:13:30) -> null -> usual plan
ok('15:13:30 -> null',autoSellPlan(O,at(15,13,30))===null); ok('15:20 -> null',autoSellPlan(O,at(15,20))===null); ok('before 9 -> null',autoSellPlan(O,at(8,0))===null);
// 80,000-share limit: 1,000,000 shares -> 13 parts, none over 80k
let B=autoSellPlan([{tradingsymbol:'BIG',quantity:1000000,product:'CNC'}],at(14,45)); ok('80k limit',B.slices.length===13&&Math.max(...B.slices.map(x=>x.quantity))<=80000,B.slices.length);
// tiny order: 4 shares -> 4 parts of 1
let T=autoSellPlan([{tradingsymbol:'TINY',quantity:4,product:'CNC'}],at(14,45)); ok('tiny',T.slices.length===4&&T.slices.every(x=>x.quantity===1));
// MTF + CNC of the same stock stay separate orders
let M=autoSellPlan([{tradingsymbol:'X',quantity:100,product:'MTF'},{tradingsymbol:'X',quantity:55,product:'CNC'}],at(14,45)); ok('products separate',M.slices.filter(x=>x.product==='CNC').reduce((a,x)=>a+x.quantity,0)===55&&M.slices.length===20);
// zba89 — the hand Sell button: 10 equal parts over 30 minutes from the tap
let H=autoSellPlan(O,at(11,0),true); ok('hand: 10 rounds',H.R===10&&H.slices.length===30&&H.hand===true); ok('hand: same gap as a full window',H.gapS===P.gapS,H.gapS); ok('hand note',/^ · 10 equal parts, \d+ s apart, last by 11:30$/.test(planNote(H)),planNote(H));
ok('auto note unchanged',/auto-pilot: 10 equal parts, \d+ s apart, last by 3:15/.test(planNote(P)),planNote(P));
let H2=autoSellPlan(O,at(15,4),true); ok('hand at 3:04: squeezed to the 3:29 send-by',H2&&H2.R===10&&(H2.R-1)*(H2.gapS+rd)+rd<=1500.5&&/last by 3:29/.test(planNote(H2)),H2&&H2.gapS);
ok('hand at 3:27:30 -> null (usual close plan)',autoSellPlan(O,at(15,27,30),true)===null); ok('hand at 3:26 squeezed or null',(x=>x===null||x.gapS>=10)(autoSellPlan(O,at(15,26),true)));
ok('hand wiring',/else if \(!opts\.auto && !opts\.dry\)\{ const A = autoSellPlan\(orders, 0, true\)/.test(src));
// zba90 — Exit all uses the same hand plan
ok('exit-all wiring',/let P = planBasket\(orders, 'sell'\); if \(!P\) return;\n  \{ const A = autoSellPlan\(orders, 0, true\); if \(A\) P = A; \}/.test(src));
{ const big=[]; for(let i=0;i<14;i++) big.push({tradingsymbol:'S'+i,quantity:1000+i,product:i%2?'MTF':'CNC'}); const E=autoSellPlan(big,at(10,0),true); const rdE=E.slices.length/E.R*3.3; ok('exit-all 14 holdings: 140 slices, 10 rounds, done in 30 min',E.slices.length===140&&E.R===10&&(E.R-1)*(E.gapS+rdE)+rdE<=1800.5,E.gapS); }
// wiring
ok('hand button untouched',/sellBasketStart\(sid\); return;/.test(src)); ok('robot passes autoPlan on sell leg only',/\{ auto: true, autoPlan: leg === 'sell' \}/.test(src));
ok('plan only with autoPlan',/if \(opts\.autoPlan\)\{ const A = autoSellPlan/.test(src));
// zba91 — the hand Buy buttons use the same hand plan; the auto-pilot's buy leg does not
ok('buy: 3 hand buttons wired',(src.match(/let P = planBasket\(orders, 'buy'\); if \(!P\) return;\n  \{ const A = autoSellPlan\(orders, 0, true\)/g)||[]).length===3);
ok('buy: ⚡ button and robot both wired (zba92)',/let P = planBasket\(orders, 'buy'\); if \(!P\) return \{ err: 'NSE closed' \};\n  \{ const A = autoSellPlan\(orders, 0, true\)/.test(src)&&/await zbPlaceAll\(\{ auto: true \}\)/.test(src));
ok('buy: no plain const plan left',!/const P = planBasket\(orders, 'buy'\)/.test(src));
{const B=[{tradingsymbol:'AAA',product:'MTF',transaction_type:'BUY',quantity:1005,_px:100},{tradingsymbol:'BBB',product:'CNC',transaction_type:'BUY',quantity:7,_px:50}];const Q=autoSellPlan(B,at(9,30),true);
 ok('buy: 10 parts, qty kept, side+product kept',Q.R===10&&Q.slices.filter(z=>z.tradingsymbol==='AAA').length===10&&Q.slices.filter(z=>z.tradingsymbol==='AAA').reduce((a,z)=>a+z.quantity,0)===1005&&Q.slices.filter(z=>z.tradingsymbol==='BBB').length===7&&Q.slices.every(z=>z.transaction_type==='BUY')&&Q.slices[0].product==='MTF',Q.R);
 ok('buy: last by 10:00',/last by 10:00/.test(planNote(Q)),planNote(Q));}
console.log(pass+' passed, '+fail+' failed');
