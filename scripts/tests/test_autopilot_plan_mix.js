// zba94 — the auto-pilot waits for picks only on the strategies the cash plan trades.
// 31 Dec 2026: plan set to a saved mix (4 of the 8 ⭐ strategies); "Load picks" screens only the listed (mix) strategies,
// the robot waited for all 8 → "NOT ready — open: picks" on all five sell passes, nothing sent.
//   node scripts/tests/test_autopilot_plan_mix.js docs/strategies-panel.js
const fs = require('fs'); const src = fs.readFileSync(process.argv[2], 'utf8');
const cut = (a, b) => { const i = src.indexOf(a), j = src.indexOf(b, i); if (i < 0 || j < 0) throw new Error('marker missing: ' + (i < 0 ? a : b)); return src.slice(i, j); };

// ---- stubs for everything the sliced code touches ----
let LIST = [], PICKS = {}, MIX = null, PICKMODE = 'live', LISTED = [], SCREENED = [], LOADS = 0, NOW_T = '2026-12-31', ENGINE = true;
const Z = { connected: true }, CPL = { busy: false, at: 0 };
const autoList = () => LIST;
const cpOpts = () => ({ set: MIX ? 'mix' : '' });
const cpExclIds = (books, opt) => opt.set ? books.filter(it => !MIX.has(it.id)).map(it => it.id) : [];
const livePicksOk = p => !!(p && p.live && p.fresh);
const rebalWindow = () => ({ tIso: NOW_T });
const mk = id => ({ rows: [{ sym: 'S' + id }], live: PICKMODE === 'live', fresh: true, asOf: NOW_T });
async function loadAllPicks(){ LOADS++; LISTED.forEach(id => { PICKS[id] = mk(id); }); }   // the chip's list only — as on the page
async function ensureEngine(){ return ENGINE; }
async function screenPick(it){ SCREENED.push(it.id); PICKS[it.id] = mk(it.id); }
async function pickModeSet(m){ PICKMODE = m; }
const cloudWanted = () => true, cloudChip = () => {}, cloudProbe = async () => {}, cloudOn = () => true;
const cpSellsStarted = () => true, cashPlanRun = async () => {}, cpDoc = () => ({ at: 1 });
const autoStatus = () => ({});
const autoSleep = async () => {};   // no real waiting in the test

eval(cut('function autoExcl(){', 'async function autoJobs(){'));
eval(cut('async function autoPrepare(leg, maxMs, opts){', 'const autoTodo ='));

let pass = 0, fail = 0; const ok = (n, c) => { c ? pass++ : (fail++, console.log('FAIL', n)); };
const eight = 'abcdefgh'.split('').map(id => ({ id: id, cfg: {} }));
const reset = () => { LIST = eight; PICKS = {}; SCREENED = []; LOADS = 0; PICKMODE = 'live'; ENGINE = true; };

(async () => {
  // 1. the 31 Dec case: plan for a mix of 4, the page lists (and loads) only those 4
  reset(); MIX = new Set(['e', 'f', 'g', 'h']); LISTED = ['e', 'f', 'g', 'h'];
  ok('excluded = the 4 outside the mix', [...autoExcl()].sort().join('') === 'abcd');
  ok('before loading: picks are needed', autoNeed('sell', false).includes('picks'));
  let r = await autoPrepare('sell', 3000, {});
  ok('sell leg turns ready with only the mix loaded', r.ready === true && !r.need.length);
  ok('outsiders were never screened', !SCREENED.length && !PICKS.a && !PICKS.d);
  ok('one Load picks was enough', LOADS === 1);

  // 2. a mix strategy with stale live picks still blocks
  PICKS.f.fresh = false; ok('stale live picks on a mix strategy → picks needed', autoNeed('sell', false).includes('picks'));
  ok('…but a dry rehearsal accepts any freshness', !autoNeed('sell', true).includes('picks'));
  PICKS.f.fresh = true;
  // 3. a mix strategy whose screen is empty still blocks (unchanged rule)
  PICKS.g.rows = []; ok('mix strategy with no rows → picks needed', autoNeed('sell', false).includes('picks')); PICKS.g = mk('g');

  // 4. no mix chosen: nothing excluded, all 8 are waited for (the pre-zba63 behaviour)
  reset(); MIX = null; LISTED = eight.map(x => x.id);
  ok('no mix → nothing excluded', autoExcl().size === 0);
  r = await autoPrepare('sell', 3000, {});
  ok('no mix → ready once all 8 are loaded', r.ready === true && Object.keys(PICKS).length === 8);
  delete PICKS.a; ok('no mix → a missing ⭐ strategy blocks', autoNeed('sell', false).includes('picks'));

  // 5. a needed strategy the chip does not list (e.g. the page shows fewer than the mix) is screened directly
  reset(); MIX = new Set(['e', 'f', 'g', 'h']); LISTED = ['e', 'f'];
  r = await autoPrepare('sell', 3000, {});
  ok('needed-but-unlisted strategies are screened on their own', r.ready === true && SCREENED.sort().join('') === 'gh');
  ok('…and outsiders still are not', !PICKS.a && !PICKS.b && !PICKS.c && !PICKS.d);

  // 6. buy leg: official close screen dated T, in rebalance mode; outsiders not needed there either
  reset(); MIX = new Set(['e', 'f', 'g', 'h']); LISTED = ['e', 'f', 'g', 'h'];
  r = await autoPrepare('buy', 3000, {});
  ok('buy leg ready on the mix alone (rebalance picks dated T)', r.ready === true && PICKMODE === 'reb' && !PICKS.e.live);
  PICKS.e.asOf = '2026-12-30'; ok('buy leg: a mix strategy on an older screen blocks', autoNeed('buy', false).includes('picks'));

  // 7. market data unavailable: stays not-ready, does not throw or loop on screenPick
  reset(); MIX = new Set(['e', 'f', 'g', 'h']); LISTED = []; ENGINE = false;
  r = await autoPrepare('sell', 50, {});
  ok('no market data → not ready, nothing screened', r.ready === false && r.need.includes('picks') && !SCREENED.length);

  // 8. the other checks are untouched
  reset(); MIX = new Set(['e', 'f', 'g', 'h']); LISTED = ['e', 'f', 'g', 'h']; await loadAllPicks();
  Z.connected = false; ok('Zerodha still required', autoNeed('sell', false).join() === 'zerodha'); Z.connected = true;
  LIST = []; ok('no books still blocks', autoNeed('sell', false).includes('books')); LIST = eight;

  // 9. the buy loop, the preview and the disarm check skip a strategy outside the mix (it buys nothing)
  const run = cut('async function autoRun(leg, opts){', 'async function autoWatch(){');
  const iBuy = run.indexOf("if (leg === 'buy'){"), iSkip = run.indexOf('if (X.has(it.id)) continue;', iBuy), iOrd = run.indexOf('autoBuyOrders(it)', iBuy);
  ok('buy loop skips an excluded strategy before sizing it', iBuy > 0 && iSkip > iBuy && iSkip < iOrd);
  ok('sell loop is NOT narrowed (an outsider still holding shares must sell)', run.slice(0, iBuy).indexOf('autoExcl') < 0);
  ok('disarm check ignores excluded strategies', /left = list\.filter\(it => !XL\.has\(it\.id\)/.test(run));
  ok('preview skips buys for an excluded strategy', /if \(leg === 'buy' && !X\.has\(it\.id\)\)/.test(cut('async function autoPreview(leg){', 'function autoBigMoves(){')));

  console.log(pass + ' passed, ' + fail + ' failed');
  process.exit(fail ? 1 : 0);
})().catch(e => { console.log('ERROR', e && e.stack || e); process.exit(1); });
