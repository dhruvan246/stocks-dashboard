'use strict';
/* ============================================================================
 * Shared survivorship-free backtest engine
 * Used by: stock-backtest.html (full backtester) and saved-strategies.html
 *          (strategy cards + Today's Picks deployment basket).
 *
 * DOM-FREE. Pages provide their own UI; this file owns the data + the math.
 * Data source is always survivorship-free (NSE bhavcopy incl. delisted names).
 * ========================================================================== */
const DAY = 86400;
let META = {}, SERIES = {}, IDXH = {}, FNOH = [], START_TS = 0, NIFTY = {}, NIFTY500 = {}, CORE_META = {};
let SF = null, TURN = {}, SF_END_OFF = Infinity;
const DATA_MODE = 'sf';                       // survivorship-free only
const TURN_OPTS = [['100', '≥₹1 Cr'], ['500', '≥₹5 Cr'], ['2000', '≥₹20 Cr'], ['10000', '≥₹100 Cr']]; // daily turnover (₹ lacs)
// <optgroup> headings for the builder dropdowns — see stock-backtest.html fieldOptionsHtml().
// Same taxonomy the site glossary uses for the Backtest page. Groups render in order of first
// appearance below, members in the order listed; a heading carries the qualifier common to its
// members so the option labels stay short enough not to truncate.
// Must stay in sync with stock-backtest.html FIELDS (that page carries its own engine copy).
const G_MOM = 'Price & momentum';
const G_TRND = 'Trend & price levels';
const G_RISK = 'Risk';
const G_LIQ = 'Liquidity & participation';
const G_OSC = 'Oscillators';
const G_FUND = 'Fundamentals — point-in-time';
const OWN_GRP = 'Ownership — FII/DII/Promoter/MF (latest filed qtr)';
const G_SIZE = 'Size — ⚠ always 0, use Turnover';
const FIELDS = [
  { v: 'ret1m', g: G_MOM, l: 'Return — 1 month %' },
  { v: 'ret3m', g: G_MOM, l: 'Return — 3 month %' },
  { v: 'ret6m', g: G_MOM, l: 'Return — 6 month %' },
  { v: 'ret12m', g: G_MOM, l: 'Return — 12 month %' },
  { v: 'accel', g: G_MOM, l: 'Momentum acceleration % (1 month: 1m return minus prior 1m)' },
  { v: 'accel3m', g: G_MOM, l: 'Momentum acceleration — 3 month % (3m return minus prior 3m)' },
  { v: 'riskMom', g: G_MOM, l: 'Risk-adjusted momentum (3m ÷ vol)' },
  { v: 'postDrift', g: G_MOM, l: 'Post-result drift % (return since last earnings date)' },
  { v: 'composite', g: G_MOM, l: 'Quality-Momentum composite (z: TTM growth + 12m return − volatility)' },

  { v: 'd52', g: G_TRND, l: 'Distance from 52w High % (high 100, price 95 → 5; near-high = ≤ 10)' },
  { v: 'd52_low_pct', g: G_TRND, l: 'Distance from 52w Low % (% above the low)' },
  { v: 'rangePos', g: G_TRND, l: '52-week range position (0=low…100=high)' },
  { v: 'daysHigh', g: G_TRND, l: 'Days since 52-week high' },
  { v: 'dma50', g: G_TRND, l: 'Distance from 50-DMA %' },
  { v: 'dma200', g: G_TRND, l: 'Distance from 200-DMA %' },
  { v: 'indRank', g: G_TRND, l: 'Industry Momentum Rank (1=hot…10=cold)' },

  { v: 'vol', g: G_RISK, l: 'Volatility — annualised %' },
  { v: 'beta', g: G_RISK, l: 'Beta vs Nifty' },
  { v: 'mdd6', g: G_RISK, l: 'Max drawdown — 6 month %' },
  { v: 'upPct', g: G_RISK, l: 'Up-day consistency % (3m)' },

  { v: 'turnover', g: G_LIQ, l: 'Avg daily turnover (₹ lacs, 20d)' },
  { v: 'turnSurge', g: G_LIQ, l: 'Turnover surge (5d ÷ 90d)' },
  { v: 'volSurge', g: G_LIQ, l: 'Volume surge — shares (5d ÷ 90d)' },
  { v: 'delivPct', g: G_LIQ, l: 'Delivery % (20d avg, 2002+ data)' },

  { v: 'rsi', g: G_OSC, l: 'RSI(14)' },
  { v: 'macd', g: G_OSC, l: 'MACD histogram (12,26,9)' },
  { v: 'stoch', g: G_OSC, l: 'Stochastic %K (14)' },
  { v: 'bollB', g: G_OSC, l: 'Bollinger %b (20,2)' },

  // point-in-time quarterly net profit (XBRL)
  { v: 'profitYoyPct', g: G_FUND, l: 'Net Profit Qtr Growth YoY %' },
  { v: 'profitBase', g: G_FUND, l: 'Net Profit Yr-ago Qtr ₹Cr (YoY base)' },
  { v: 'profitAccel', g: G_FUND, l: 'Profit-growth acceleration (this-Q YoY − last-Q YoY, pts)' },
  { v: 'profitTTM', g: G_FUND, l: 'Profit growth TTM % (last 4Q vs prior 4Q)' },
  { v: 'profitStreak', g: G_FUND, l: 'Profit-growth streak (consecutive +YoY quarters)' },

  // point-in-time FII/DII holding (quarterly SHP filings)
  { v: 'fiiPct', g: OWN_GRP, l: 'FII holding %' },
  { v: 'fiiChgPp', g: OWN_GRP, l: 'FII holding change QoQ (pp)' },
  { v: 'diiPct', g: OWN_GRP, l: 'DII holding %' },
  { v: 'diiChgPp', g: OWN_GRP, l: 'DII holding change QoQ (pp)' },
  { v: 'promPct', g: OWN_GRP, l: 'Promoter holding %' },
  { v: 'promChgPp', g: OWN_GRP, l: 'Promoter holding change QoQ (pp)' },
  { v: 'mfPct', g: OWN_GRP, l: 'Mutual-fund holding %' },
  { v: 'mfChgPp', g: OWN_GRP, l: 'Mutual-fund holding change QoQ (pp)' },

  // Dead in survivorship-free mode (the only mode) — kept so old saved strategies still resolve.
  { v: 'mcap', g: G_SIZE, l: 'Market Cap (₹Cr)' },
  { v: 'hist_mcap', g: G_SIZE, l: 'Historical Mcap (₹Cr)' },
];
const FIELD_LABEL = {}; FIELDS.forEach(f => FIELD_LABEL[f.v] = f.l);
const fmtINR = n => '₹' + Math.round(n).toLocaleString('en-IN');
const pct = n => (n >= 0 ? '+' : '') + n.toFixed(2) + '%';
// link a stock symbol to its detail page (shared by the backtest + strategies pages)
function stockHref(sym) { return './stock.html?sym=' + encodeURIComponent(sym); }
function stockLink(sym, cls) { return '<a href="' + stockHref(sym) + '" class="' + (cls || '') + '" title="' + sym + ' — full details">' + sym + '</a>'; }

/* ---- data loading (pass an optional onProgress(msg) callback) ---- */
async function gunzipJSON(url) {
  const buf = await (await fetch(url)).arrayBuffer();
  const stream = new Blob([new Uint8Array(buf)]).stream().pipeThrough(new DecompressionStream('gzip'));
  return JSON.parse(await new Response(stream).text());
}
// Core supplies point-in-time index membership + the time base + dash metadata (CORE_META, keyed
// SYMBOL.NS — the only place market cap lives; SF's own meta carries none).
//
// It reads dash_slim.bin (2 MB), NOT stock_data.bin (17.5 MB). Both files are written by the same
// build_compressed.py run and their indicesHistory / fnoHistory / startTs are byte-identical; the
// 15.5 MB difference is stock_data.bin's full price series, which activateSF() overwrites moments
// later and no caller ever reads. Slim's meta is also the fresher one (regenerated more often), and
// it is only consumed by the stock page's fallback render — screening never reads mcap from here
// (rowsAt takes META[sym].mcap, which the SF path sets to 0).
// Indices whose point-in-time membership lives in its OWN file (never merged into indices_history.json, whose ~30
// builders expect the main-board universe) — merged into IDXH here. Nifty SME Emerge: runbook §210 (bare NSE symbols in
// today's spelling, record from 2020-01-01; an announced future snapshot is dropped). (Sync: stock-backtest.html)
const OWN_INDEX = { 'Nifty SME Emerge': './nse_sme_emerge/history.json' };
async function loadOwnIndices(h) {
  for (const name in OWN_INDEX) {
    try {
      const j = await (await fetch(OWN_INDEX[name])).json();
      const sn = (j && j[name]) || [];
      if (sn.length) h[name] = sn.filter(x => !x.announced).map(x => ({ effectiveDate: x.effectiveDate, symbols: x.symbols }));
    } catch (e) { /* not loaded: membersAsOf answers an EMPTY set for it, never "every stock" */ }
  }
}
async function loadCore() {
  const D = await gunzipJSON('./dash_slim.bin');   // browser-cached (ETag); no cache-buster → instant on repeat loads
  IDXH = D.indicesHistory || {}; FNOH = D.fnoHistory || []; START_TS = D.startTs;
  await loadOwnIndices(IDXH);
  CORE_META = D.meta || {};
  try { NIFTY = (await (await fetch('./nifty.json')).json()).px || {}; } catch (e) { NIFTY = {}; }
  try { NIFTY500 = (await (await fetch('./nifty500.json')).json()).px || {}; } catch (e) { NIFTY500 = {}; }
}
// Data lives in a dedicated same-origin repo (dhruvan246.github.io/sf-data/), force-pushed daily
// (no bloat), served from Pages — same origin, no CORS. Layout since 2026-08-03 is BY DATE:
//   sf_recent_*.bin  bars from sf_meta.deepFrom (2019-01-01) — covers the default 2020-03-31
//                    window and every wave preset with a full 365d lookback, at ~1/3 the bytes
//   sf_deep_*.bin    everything earlier (2002-2018 daily + pre-2002 weekly), fetched by
//                    ensureDeepHistory() only when a run's window starts before ~2020
// A meta WITHOUT `deepFrom` = the legacy by-symbol sf_stock_data_*.bin layout — kept loadable so
// the pages can deploy ahead of the data flip.
const SF_BASE = 'https://dhruvan246.github.io/sf-data/';
const SF_DB = 'sfcache';
function _sfdb() { return new Promise((res, rej) => { const r = indexedDB.open(SF_DB, 1); r.onupgradeneeded = () => { if (!r.result.objectStoreNames.contains('bin')) r.result.createObjectStore('bin'); }; r.onsuccess = () => res(r.result); r.onerror = () => rej(r.error); }); }
async function _sfGet(k) { try { const db = await _sfdb(); return await new Promise(res => { const t = db.transaction('bin', 'readonly').objectStore('bin').get(k); t.onsuccess = () => res(t.result || null); t.onerror = () => res(null); }); } catch (e) { return null; } }
async function _sfPut(k, v) { try { const db = await _sfdb(); await new Promise(res => { const t = db.transaction('bin', 'readwrite').objectStore('bin').put(v, k); t.onsuccess = () => res(); t.onerror = () => res(); }); } catch (e) {} }
async function _sfClear() { try { const db = await _sfdb(); await new Promise(res => { const t = db.transaction('bin', 'readwrite').objectStore('bin').clear(); t.onsuccess = t.onerror = () => res(); }); } catch (e) {} }
// Fetch one .bin part (IndexedDB-cached by data version) and return its parsed JSON.
// `allowClear` — only the INITIAL page load may wipe the cache on a version change; a deep-history
// cache miss must never evict the recent parts cached moments earlier under the same version.
let _SF_CLEARED = false;
let _SF_CLEARING = null;
async function _sfBuf(file, key, ver, allowClear) {
  let buf = ver ? await _sfGet(key + ':' + ver) : null;
  if (!buf) {
    // evict older versions — ONE clear shared by every part fetched side by side, finished before any part is stored
    if (allowClear && !_SF_CLEARED) { _SF_CLEARED = true; _SF_CLEARING = _sfClear(); }
    if (_SF_CLEARING) await _SF_CLEARING;
    const resp = await fetch(SF_BASE + file + '?v=' + (ver || Date.now()), { cache: 'reload' });
    if (!resp.ok) throw new Error('HTTP ' + resp.status + ' ' + file);
    buf = await resp.arrayBuffer();
    if (ver) _sfPut(key + ':' + ver, buf);
  }
  return buf;
}
async function _sfPart(file, key, ver, allowClear, bufP) {
  const buf = await (bufP || _sfBuf(file, key, ver, allowClear));
  return JSON.parse(await new Response(new Blob([new Uint8Array(buf)]).stream().pipeThrough(new DecompressionStream('gzip'))).text());
}
// Normalise one symbol's raw record into engine arrays: day offsets, paise closes (2 paise decimals, §179f), exact
// intraday high/low when the data carries them, legacy per-mil offsets otherwise.
function _sfNorm(o, ts) {
  const n = o.d.length, d = new Array(n), p = new Array(n), t = new Array(n);
  const hasHL = o.h && o.l, h = hasHL ? new Array(n) : null, l = hasHL ? new Array(n) : null;
  for (let i = 0; i < n; i++) {
    const y = o.d[i];
    const off = Math.floor((Date.UTC(Math.floor(y / 10000), (Math.floor(y / 100) % 100) - 1, y % 100) / 1000 - ts) / DAY);
    d[i] = off; p[i] = Math.round(o.c[i] * 1e6) / 1e4; t[i] = o.t[i] || 0;   // paise, kept to 4 decimals: the store carries adjusted prices to 4 decimals, 6 below Rs 1 (runbook §179f)
    if (hasHL) { h[i] = Math.round(o.h[i] * 1e6) / 1e4; l[i] = Math.round(o.l[i] * 1e6) / 1e4; }
  }
  const ser = { d, p };
  if (hasHL) { ser.h = h; ser.l = l; }                     // EXACT intraday high/low (x100, like p)
  else if (o.hb && o.lb) { ser.hb = o.hb; ser.lb = o.lb; } // old-format fallback (per-mil offsets)
  if (o.v)  ser.v  = o.v;    // traded volume (shares)
  if (o.dv) ser.dv = hasHL ? o.dv : o.dv.map(x => x / 10);   // delivery % (normalised to exact %)
  return { ser, t, lastClose: o.c[n - 1] };
}
function _sfMeta(sym, sm, lastClose) {
  return { symbol: sym, name: sm.name || sym, industry: sm.ind || 'Other', sector: sm.ind || 'Other', mcap: 0, latest: lastClose, alive: sm.alive, raw: sm.raw || null };
}
async function loadSF() {
  if (SF) return true;
  // Cache version = end + CONTENT rev. A heal/backfill republishes the parts WITHOUT advancing
  // `end` (the 2002-2019 delivery backfill did exactly that), and keying on `end` alone pinned
  // every returning visitor to the stale cached bytes until the next trading day. `rev` is absent
  // on an older sf_meta.json — then this degrades to the previous end-only key.
  let M = {}; try { M = (await (await fetch(SF_BASE + 'sf_meta.json?t=' + Date.now())).json()) || {}; } catch (e) {}
  const ver = M.end ? M.end + (M.rev ? ':' + M.rev : '') : '';
  const files = M.deepFrom
    ? Array.from({ length: M.recent || 1 }, (_, i) => ['sf_recent_' + (i + 1) + '.bin', 'sfr' + (i + 1)])
    : Array.from({ length: M.parts || 2 }, (_, i) => ['sf_stock_data_' + (i + 1) + '.bin', 'sfp' + (i + 1)]);   // legacy by-symbol layout
  const D = { data: {}, meta: {}, end: '', start: '' };
  // The parts DOWNLOAD (or come out of the IndexedDB cache) side by side — the waits overlap instead of adding up
  // (user 2026-11-25: All Picks opens late). They are still unpacked ONE AT A TIME, in file order, so the merged
  // data is identical and a phone never holds two unpacked parts at once.
  const bufs = files.map(([file, key]) => { const b = _sfBuf(file, key, ver, true); b.catch(() => {}); return b; });
  for (let fi = 0; fi < files.length; fi++) {
    const [file, key] = files[fi];
    const Dp = await _sfPart(file, key, ver, true, bufs[fi]);
    Object.assign(D.data, Dp.data); Object.assign(D.meta, Dp.meta);
    D.end = Dp.end || D.end; D.start = Dp.start || D.start;
  }
  const ts = START_TS, ser = {}, meta = {}, turn = {};
  for (const sym in D.data) {
    const r = _sfNorm(D.data[sym], ts);
    ser[sym] = r.ser; turn[sym] = { d: r.ser.d, t: r.t };
    meta[sym] = _sfMeta(sym, D.meta[sym] || {}, r.lastClose);
  }
  const endOff = Math.floor((Date.parse((D.end || '2024-01-01') + 'T00:00:00Z') / 1000 - ts) / DAY);
  // start/nTot/nDead describe the FULL dataset (from the meta) even before deep history loads, so
  // date pickers and universe stats never shrink to the recent slice.
  SF = { meta, series: ser, turn, startTs: ts, endOff, start: M.fullStart || D.start, end: D.end, ver,
         // where TRUE daily bars begin (2002-01-02); earlier bars are weekly, so oscillator-family
         // factors aren't meaningful there — the full-history window starts here, not at `start`.
         dailyFrom: M.dailyFrom || '',
         deepFrom: M.deepFrom || null, deepParts: M.deepFrom ? (M.deep || 0) : 0, deepLoaded: !(M.deepFrom && M.deep > 0),
         nDead: M.nTot != null ? M.nDead : Object.values(meta).filter(m => !m.alive).length,
         nTot: M.nTot != null ? M.nTot : Object.keys(meta).length };
  return true;
}
function activateSF() { SERIES = SF.series; META = SF.meta; TURN = SF.turn; SF_END_OFF = SF.endOff; START_TS = SF.startTs; }

/* ---- deep history (bars before SF.deepFrom), loaded on demand ------------------------------
 * Quick runs (default 2020-03-31 window, wave presets, live screens) never need it. A run whose
 * window starts before ~2020 awaits ensureHistoryFor(start) first; merge PREPENDS each symbol's
 * older bars, and symbols that died before deepFrom arrive here for the first time. Pre-deepFrom
 * bars never change day-to-day, so mixing a cached recent part with a fresher deep part is safe. */
function needsDeepFor(dstr) { return !!(SF && !SF.deepLoaded && dstr && dayOff(dstr) - 366 < dayOff(SF.deepFrom)); }
function _histGuard(dstr) { if (needsDeepFor(dstr)) throw new Error('pre-' + SF.deepFrom.slice(0, 4) + ' history not loaded — await ensureHistoryFor(start) first'); }
let _DEEP_LOADING = null;
async function ensureDeepHistory(onProgress) {
  if (!SF || SF.deepLoaded) return true;
  if (!_DEEP_LOADING) _DEEP_LOADING = _loadDeep(onProgress).catch(e => { _DEEP_LOADING = null; throw e; });
  return _DEEP_LOADING;
}
async function _loadDeep(onProgress) {
  for (let pi = 1; pi <= SF.deepParts; pi++) {
    onProgress && onProgress('Loading pre-' + SF.deepFrom.slice(0, 4) + ' history (' + pi + '/' + SF.deepParts + ')…');
    const Dp = await _sfPart('sf_deep_' + pi + '.bin', 'sfd' + pi, SF.ver, false);
    for (const sym in Dp.data) {
      const { ser: ds, t: dt, lastClose } = _sfNorm(Dp.data[sym], SF.startTs);
      const rs = SF.series[sym];
      if (!rs) {   // delisted before deepFrom — first sighting of this symbol
        SF.series[sym] = ds; SF.turn[sym] = { d: ds.d, t: dt };
        SF.meta[sym] = _sfMeta(sym, Dp.meta[sym] || {}, lastClose);
        continue;
      }
      rs.d = ds.d.concat(rs.d); rs.p = ds.p.concat(rs.p);
      // Optional per-bar arrays must stay index-aligned with d. Both slices come from one source
      // array so presence always matches; if it ever doesn't, drop the pair (falls back to closes)
      // rather than serve a misaligned window.
      for (const [a, b] of [['h', 'l'], ['hb', 'lb']]) {
        if (ds[a] && rs[a] && ds[b] && rs[b]) { rs[a] = ds[a].concat(rs[a]); rs[b] = ds[b].concat(rs[b]); }
        else if (ds[a] || rs[a] || ds[b] || rs[b]) { delete rs[a]; delete rs[b]; }
      }
      for (const k of ['v', 'dv']) {
        if (ds[k] && rs[k]) rs[k] = ds[k].concat(rs[k]);
        else if (rs[k]) delete rs[k];
      }
      const tu = SF.turn[sym]; tu.d = rs.d; tu.t = dt.concat(tu.t);
    }
  }
  SF.deepLoaded = true; activateSF();
  onProgress && onProgress('');
  return true;
}
async function ensureHistoryFor(dstr, onProgress) { if (needsDeepFor(dstr)) await ensureDeepHistory(onProgress); return true; }
async function loadEngineData(onProgress) {
  onProgress && onProgress('Loading market data…');
  await loadCore();
  onProgress && onProgress('Loading market history — downloads once a day, then cached…');
  await loadSF(); activateSF();
  await loadFund();   // point-in-time quarterly net profit (small file; enables profit factors)
  await loadShp();    // point-in-time FII/DII holdings (small file; enables shareholding factors)
  onProgress && onProgress('');
}

/* ---- SINGLE-STOCK FAST PATH (docs/stock.html) -------------------------------------------------
 * A screen needs the whole market; a company page needs one company. loadEngineData() above pulls
 * ~80 MB (dash_slim 2 MB + the recent sf-data part ~78 MB + fundamentals; deep pre-2019 history
 * only on demand) before it can draw anything, which is why opening a stock used to crawl.
 * scripts/build_stock_slices.py pre-cuts one
 * file per symbol — the same arrays this engine builds in memory, already normalised — so the page
 * loads ~16 KB and every helper below (hl52 / rsi14 / computeTech / retPctAt / priceAt) runs against
 * it unchanged. One shape, one set of maths, no second implementation to keep in sync.
 *
 * Deliberately NOT set here: SF (leaving it null keeps loadSF()'s guard intact, so a page can still
 * fall back to the full engine in the same visit) and IDXH/FNOH (index chips are precomputed into
 * the slice — reading membership was the ONLY reason the page ever fetched the 17 MB stock_data.bin).
 * ---------------------------------------------------------------------------------------------- */
// Production: sf-data is the SAME origin as the site (both dhruvan246.github.io), so this is a
// plain same-origin fetch, no CORS. Serving docs/ locally, point at a locally built ./stk/ instead.
// `typeof location` guard so this file loads under Node (grid_search.js appends the engine and runs
// it there). SLICE_BASE feeds only loadStockSlice(), a browser-only fetch never reached in Node —
// in the browser `location` is always defined, so this is behavior-identical (no ENGINE_VER change).
const SLICE_BASE = (typeof location !== 'undefined' && (location.hostname === 'localhost' || location.hostname === '127.0.0.1' || location.protocol === 'file:'))
  ? './stk/' : 'https://dhruvan246.github.io/sf-data/stk/';
// Mirrors slug() in build_stock_slices.py / build_stock_fin.py — 23 symbols carry & or + (M&M, L&T…)
function slugSym(s) { return String(s).replace(/[^A-Za-z0-9._-]/g, '_'); }
async function loadStockSlice(sym) {
  const r = await fetch(SLICE_BASE + slugSym(sym) + '.json');
  if (!r.ok) throw new Error('slice HTTP ' + r.status);
  const S = await r.json();
  if (!S || !Array.isArray(S.p) || !S.p.length || typeof S.d0 !== 'number') throw new Error('slice malformed');
  return S;
}
// Per-stock financials (docs/fin/<SLUG>.json — profit, revenue/margins, shareholding). Separate file
// because results land on their own cadence, hours after the daily price rebuild. Absent = no filings.
async function loadStockFin(sym) {
  try {
    const r = await fetch('./fin/' + slugSym(sym) + '.json');
    if (!r.ok) return null;
    const F = await r.json();
    return (F && typeof F === 'object') ? F : null;
  } catch (e) { return null; }
}
function installStockSlice(S) {
  const sym = S.sym, n = S.p.length;
  const d = new Array(n); d[0] = S.d0;
  const dd = S.dd || []; for (let i = 1; i < n; i++) d[i] = d[i - 1] + dd[i - 1];
  // h/l/v/dv/t cover only the last k bars (nothing on the page looks back past 52 weeks); pad the
  // head so every array stays index-aligned with d. Padding is never null — that would poison the
  // 52-week low — it is whatever means "no intraday range known": high = low = close, or a 0 offset.
  const pad = (a, fill) => { if (!a) return null; const out = new Array(n), off = n - a.length;
    for (let i = 0; i < off; i++) out[i] = fill(i);
    for (let i = 0; i < a.length; i++) out[off + i] = a[i];
    return out; };
  const ser = { d, p: S.p };
  // Same branches loadSF() applies to the whole-market payload, so both paths agree exactly.
  if (S.h && S.l) { ser.h = pad(S.h, i => S.p[i]); ser.l = pad(S.l, i => S.p[i]); }
  else if (S.hb && S.lb) { ser.hb = pad(S.hb, () => 0); ser.lb = pad(S.lb, () => 0); }
  if (S.v)  ser.v  = pad(S.v, () => 0);
  if (S.dv) ser.dv = pad(S.hl ? S.dv : S.dv.map(x => x / 10), () => 0);   // legacy dv is stored x10
  START_TS = S.ts;
  SERIES = {}; SERIES[sym] = ser;
  TURN   = {}; TURN[sym]   = { d, t: pad(S.t, () => 0) || new Array(n).fill(0) };
  META   = {}; META[sym]   = { symbol: sym, name: S.name || sym, industry: S.ind || '', sector: S.ind || '',
                               mcap: 0, latest: S.p[n - 1] / 100, alive: !!S.alive, raw: S.raw != null ? S.raw : null,
                               sme: !!S.sme };   // NSE SME platform (Emerge) listing — slice flag from meta.sme (runbook §145)
  const endOff = Math.floor((Date.parse((S.end || '') + 'T00:00:00Z') / 1000 - S.ts) / DAY);
  SF_END_OFF = isFinite(endOff) ? endOff : d[n - 1];
  CORE_META = {};
  if (S.mcap != null) CORE_META[sym + '.NS'] = { symbol: sym, mcap: S.mcap, latest: S.mcapAt != null ? S.mcapAt : null };
  return sym;
}
function installStockFin(sym, F) {
  FUND = {}; if (F && F.fund) FUND[sym] = F.fund;   // already alias-resolved at build time
  // the slice's own row lengths (pd, and pp = profit proven) in fund_months.json's shape (§198)
  FUNDM = {}; _FM.clear();
  if (F && F.pd) { const pp = new Set(F.pp || []), m = {}; for (const k in F.pd) m[k] = pp.has(k) ? F.pd[k] : -F.pd[k]; FUNDM[sym] = m; }
  RBASE = {}; if (F && F.rb) RBASE[sym] = F.rb;     // the slice's restated comparative bases (§214b)
}

/* ---- LIVE intraday overlay (optional — used by the 🎯 Live Picks screen) ----------------------
 * Splices ONE synthetic bar carrying today's live LTP onto the end of each stock's price series,
 * so EVERY price factor (52w distance, returns, RSI, stoch, Bollinger…) is computed by the same
 * engine code off the live price — no parallel copy of the maths to keep in sync.
 *
 * Why this exists: screens used to be anchored to SF.end (the last completed bhavcopy). On a Monday
 * in results season that hides both the weekend's filings and every intraday move, so a strategy
 * showed a stale basket. Screening at liveScreenDate() also advances the point-in-time EARNINGS
 * gate (profitAt/profitMetrics compare against the as-of date), which is what surfaces results
 * declared after the last price bar.
 *
 * Deliberate limits: only the LTP is known, so the synthetic bar's high == low == LTP — a 52w high
 * set intraday ABOVE the last print is not seen. Turnover (TURN) is never extended, because a
 * partial-day figure would drag the 20d average down. Volume/delivery carry the previous day
 * forward for the same reason. Fail-silent throughout: an unquoted symbol keeps its last close.
 */
const LIVE_WORKER = 'https://stocksworld-quotes.dhruvan2510.workers.dev';
const LIVE_MAX = 800;          // universe cap — beyond this the quote fan-out isn't worth the wait
const LIVE_BATCH = 30;         // worker caps ?symbols= at 30 per call
const LIVE_CONC = 6;           // batches in flight at once
let LIVE_BAR = { off: null, syms: [], quotes: {}, at: 0 };
function liveQuote(sym) { return LIVE_BAR.quotes[sym] || null; }
function liveInfo() { return { off: LIVE_BAR.off, n: LIVE_BAR.syms.length, at: LIVE_BAR.at }; }
// IST calendar date, independent of the viewer's timezone (toISOString renders UTC; +5:30 shifts it).
function istToday() { return new Date(Date.now() + 5.5 * 3600 * 1000).toISOString().slice(0, 10); }
// The date a LIVE screen runs for: today, but never before the last bar we actually hold.
function liveScreenDate() { const t = istToday(), e = (SF && SF.end) || t; return t > e ? t : e; }

/* ---- ex-date day: a split/bonus that takes effect TODAY (user 2026-11-30: TECHM 1:1 bonus, ex 30-Nov, read −51% and
   came up as a pick). The baked history still ends on the last session BEFORE the ex-date, at the old share count; the
   live quote is already at the new one (906.95 against a 1813.90 Friday close). Spliced as-is, every screen sees a fake
   crash. So for a stock whose official ex-date (actions.json, NSE's corporate-actions list) falls after its last baked
   bar and on/before the live date, AND whose quote really sits at the adjusted level, the history is scaled by the
   official factor for as long as the live bar is on (prices × f, volumes ÷ f) and the quote's previous close with it.
   clearLiveOverlay puts the exact original numbers back. The nightly build then bakes the same factor for good. ---- */
let CA_P = null, LIVE_CA = [];
function caFactorOf(type, text) {
  let m;
  if (type === 'B' && (m = /Bonus\s+(\d+)\s*:\s*(\d+)/i.exec(text || ''))) { const a = +m[1], b = +m[2]; return a > 0 && b > 0 ? b / (a + b) : 0; }
  if (type === 'S' && (m = /From\s+R[se]\.?\s*([\d.]+).*?To\s+R[se]\.?\s*([\d.]+)/i.exec(text || ''))) { const x = +m[1], y = +m[2]; return x > 0 && y > 0 && y < x ? y / x : 0; }
  return 0;
}
function caPending() {
  if (CA_P) return CA_P;
  CA_P = fetch('./actions.json', { cache: 'no-store' }).then(r => r.ok ? r.json() : null).then(j => {
    const out = {};
    for (const r of ((j && j.rows) || [])) { const f = caFactorOf(r[3], r[4]); if (f > 0 && f < 1 && r[0] && r[1]) (out[r[1]] = out[r[1]] || []).push({ ex: r[0], f }); }
    return out;
  }).catch(() => { CA_P = null; return {}; });
  return CA_P;
}
// f to scale s's history by, or 0. px = the live price; the quote itself must agree that the action is in the price.
function caLiveFactor(s, px, list, off) {
  const last = s.d.length - 1, lastOff = s.d[last], lastPx = s.p[last] / 100; let f = 1;
  for (const a of (list || [])) { const eo = dayOff(a.ex); if (eo > lastOff && eo <= off) f *= a.f; }
  if (!(f > 0) || f === 1 || !(lastPx > 0)) return 0;
  const r = px / lastPx, dAdj = Math.abs(Math.log(r / f)), dRaw = Math.abs(Math.log(r));
  return dAdj < dRaw && dAdj < Math.log(1.25) ? f : 0;
}
function caApply(sym, s, f, q) {
  const n = s.d.length, keep = { sym, s, n, f, a: {} };
  for (const k of ['p', 'h', 'l', 'v']) { if (!s[k] || s[k].length !== n) continue; keep.a[k] = s[k].slice();
    for (let i = 0; i < n; i++) s[k][i] = k === 'v' ? Math.round(s[k][i] / f) : Math.round(s[k][i] * f); }
  if (q && q.prevClose > 0 && q.ltp > 0) { const r = q.ltp / q.prevClose;     // a previous close still at the old share count
    if (Math.abs(Math.log(r / f)) < Math.abs(Math.log(r))) { keep.q = q; keep.pc = q.prevClose; q.prevClose = q.prevClose * f; } }
  LIVE_CA.push(keep);
}
function caRestore() {
  for (const k0 of LIVE_CA) { const s = SERIES[k0.sym];
    if (k0.q) k0.q.prevClose = k0.pc;
    if (!s || s !== k0.s || s.d.length !== k0.n) continue;      // data was reloaded under us — nothing of ours left in it
    for (const k in k0.a) for (let i = 0; i < k0.n; i++) s[k][i] = k0.a[k][i]; }
  LIVE_CA = [];
}
// Safety net (user 2026-11-30: "make sure it doesn't happen in future"): a live price a third below / half above the
// last stored close with NO split or bonus on NSE's list for it. Nothing is changed for these — a real crash looks the
// same — they are only named, so the page can say "check this one" instead of quietly screening on it.
let LIVE_SUS = [];
function liveSuspects() { return LIVE_SUS.slice(); }
function liveCaInfo() { return LIVE_CA.map(x => ({ sym: x.sym, f: x.f })); }
// Remove the synthetic bars (idempotent — every re-run clears before it re-fetches).
function clearLiveOverlay() {
  if (LIVE_BAR.off == null) { caRestore(); LIVE_BAR = { off: null, syms: [], quotes: {}, at: 0 }; return; }
  for (const sym of LIVE_BAR.syms) {
    const s = SERIES[sym]; if (!s || !s.d || !s.d.length) continue;
    if (s.d[s.d.length - 1] !== LIVE_BAR.off) continue;      // not ours (data refreshed under us)
    for (const k of ['d', 'p', 'h', 'l', 'hb', 'lb', 'v', 'dv']) if (s[k] && s[k].length) s[k].pop();
  }
  LIVE_SUS = []; caRestore();                            // after the pops: the saved arrays never held the live bar
  LIVE_BAR = { off: null, syms: [], quotes: {}, at: 0 };
}
async function _liveFetch(chunk, quotes) {
  const r = await fetch(LIVE_WORKER + '/?symbols=' + encodeURIComponent(chunk.join(',')), { cache: 'no-store' });
  const d = await r.json();
  let got = 0;
  for (const k in ((d && d.data) || {})) { const q = d.data[k]; if (q && q.ltp != null) { quotes[k] = q; got++; } }
  return got;
}
// The first pass of the quote fan-out on its own: batches of LIVE_BATCH, LIVE_CONC in flight. Used by
// applyLiveOverlay, and by a page that wants the quotes on their way WHILE the market history is still loading
// (all-picks.html) — it hands the result back as applyLiveOverlay's third argument.
// `conc` = batches in flight at once (default LIVE_CONC). all-picks passes a large number: its ~17 batches then go
// out together, because a wave that has to wait for the page's busy main thread (it is unpacking the history)
// only starts when that work ends. Measured 2026-11-25, 3 runs: 498 of 498 quoted in ~0.55 s, against ~1.5 s in waves.
async function liveFetchQuotes(syms, onProgress, conc) {
  const quotes = {}, step = conc > 0 ? conc : LIVE_CONC;
  const batches = []; for (let i = 0; i < syms.length; i += LIVE_BATCH) batches.push(syms.slice(i, i + LIVE_BATCH));
  let done = 0;
  for (let i = 0; i < batches.length; i += step) {
    await Promise.all(batches.slice(i, i + step).map(b =>
      _liveFetch(b, quotes).catch(() => 0).then(() => {
        done += b.length;
        onProgress && onProgress(`Fetching live prices… ${Math.min(done, syms.length)}/${syms.length}`);
      })));
  }
  return quotes;
}
// Quote the strategy's universe and splice the live bars in. Returns a summary for the UI.
// Accepts ONE cfg or an ARRAY of them (all-picks.html overlays every saved strategy at once) —
// the quoted set is the union of their universes, so one fan-out serves the whole page.
// `pre` (optional) = quotes already fetched by liveFetchQuotes moments ago: symbols it holds are not asked for again.
async function applyLiveOverlay(cfg, onProgress, pre) {
  clearLiveOverlay();
  const date = liveScreenDate(), off = dayOff(date);
  const cfgs = Array.isArray(cfg) ? cfg : [cfg];
  const set = new Set();
  let unbounded = false;
  for (const c of cfgs) {
    const m = (c && c.indexName) ? membersAsOf(c.indexName, date) : null;
    if (!m) { unbounded = true; continue; }
    for (const s of m) if (SERIES[s]) set.add(s);
  }
  const syms = [...set];
  // Unbounded universes (All stocks / turnover floors) would need thousands of quotes — skip the
  // price overlay there, but still screen at today's date so fresh EARNINGS are picked up.
  if (!syms.length || syms.length > LIVE_MAX) return { date, n: 0, quoted: 0, tried: syms.length, skipped: true, unbounded };
  const quotes = {};
  if (pre) for (const s of syms) if (pre[s]) quotes[s] = pre[s];
  const ask = pre ? syms.filter(s => !quotes[s]) : syms;
  // with pre-fetched quotes the few gaps go straight to the small-chunk retry rounds below
  if (!pre || ask.length > 60) Object.assign(quotes, await liveFetchQuotes(ask, onProgress));   // > 60 missing = the pre-fetch failed
  // Yahoo drops symbols intermittently (a first pass typically misses ~15%) — re-ask for the gaps in
  // small chunks. Without this, a stock silently keeps Friday's price and can drop out of the basket.
  for (let round = 0; round < 2; round++) {
    const missing = syms.filter(s => !quotes[s]);
    if (!missing.length) break;
    onProgress && onProgress(`Fetching live prices… retrying ${missing.length}`);
    const rb = []; for (let i = 0; i < missing.length; i += 10) rb.push(missing.slice(i, i + 10));
    for (let i = 0; i < rb.length; i += LIVE_CONC) {
      await Promise.all(rb.slice(i, i + LIVE_CONC).map(b => _liveFetch(b, quotes).catch(() => 0)));
    }
  }
  const spliced = [], ca = await caPending(); LIVE_SUS = [];
  for (const sym in quotes) {
    const px = quotes[sym].ltp; if (!(px > 0)) continue;
    const s = SERIES[sym]; if (!s || !s.d || !s.d.length) continue;
    const last = s.d.length - 1;
    if (s.d[last] >= off) continue;                    // series already covers today — nothing to add
    if (ca[sym]) { const f = caLiveFactor(s, px, ca[sym], off); if (f) caApply(sym, s, f, quotes[sym]); }   // ex-date today: history onto the new share count
    const cp = Math.round(px * 100);
    { const r0 = cp / s.p[last]; if (s.p[last] > 0 && (r0 <= 0.67 || r0 >= 1.5)) LIVE_SUS.push({ sym, r: r0 }); }
    s.d.push(off); s.p.push(cp);
    if (s.h) s.h.push(cp);                             // LTP only: no intraday range is available
    if (s.l) s.l.push(cp);
    if (s.hb) s.hb.push(0);
    if (s.lb) s.lb.push(0);
    if (s.v) s.v.push(s.v[last]);                      // carry forward — a part-day figure skews surges
    if (s.dv) s.dv.push(s.dv[last]);
    spliced.push(sym);
  }
  LIVE_BAR = { off, syms: spliced, quotes, at: Date.now() };
  return { date, n: spliced.length, quoted: Object.keys(quotes).length, tried: syms.length, skipped: false, unbounded };
}

/* ---- price / factor helpers ---- */
function dayOff(dstr) { return Math.floor((Date.parse(dstr + 'T00:00:00Z') / 1000 - START_TS) / DAY); }
function isoOff(off) { return new Date((START_TS + off * DAY) * 1000).toISOString().slice(0, 10); }
function idxLE(arr, off) { let lo = 0, hi = arr.length - 1, ans = -1; while (lo <= hi) { const m = (lo + hi) >> 1; if (arr[m] <= off) { ans = m; lo = m + 1; } else hi = m - 1; } return ans; }
function priceAt(tkr, off) { const s = SERIES[tkr]; if (!s) return null; const i = idxLE(s.d, off); return i < 0 ? null : s.p[i] / 100; }
function turnoverAt(tkr, off) { const s = TURN[tkr]; if (!s) return 0; const i = idxLE(s.d, off); return i < 0 ? 0 : s.t[i]; }
// held position that stops trading >1 quarter before data end → marked to zero (loss realised)
// Mark a HOLDING's value. A series that ended (delisting/merger/scheme) is carried at its LAST
// TRADED CLOSE, so the position exits at that price on the next rebalance — the same convention
// build_shp_backtest.py has always used ("delisted exits at last close", runbook §22/§86d). It was
// `return 0` ("delisting→0") until 2026-08-11: honest for bankruptcies but a phantom -100% for
// merger absorptions (EICHER→EICHERMOT holders got shares, not zero). Loss up to the last print is
// still fully counted; entries into already-dead series are blocked by factorsAt's freshness gate.
function markPrice(tkr, off) { const s = SERIES[tkr]; if (!s) return null; return priceAt(tkr, off); }
// 52-week high/low over [off-365, off] using TRUE intraday highs/lows when the data
// carries them (hb/lb = per-mil offsets from close); falls back to closes otherwise.
function hl52(tkr, off) {
  const s = SERIES[tkr]; if (!s) return null; const lo = off - 365; let i = idxLE(s.d, off); if (i < 0) return null;
  let hi = -1e18, low = 1e18;
  for (let k = i; k >= 0 && s.d[k] >= lo; k--) {
    const ph = s.h ? s.h[k] : (s.hb ? s.p[k] * (1000 + s.hb[k]) / 1000 : s.p[k]);   // exact high (x100)
    const pl = s.l ? s.l[k] : (s.lb ? s.p[k] * (1000 - s.lb[k]) / 1000 : s.p[k]);   // exact low (x100)
    if (ph > hi) hi = ph; if (pl < low) low = pl;
  }
  return { hi: hi / 100, low: low / 100 };
}
// Wilder-smoothed RSI(14) — the industry-standard formula (matches Trendlyne/StockView "Day RSI")
function rsi14(tkr, off) {
  const s = SERIES[tkr]; if (!s) return null; const i = idxLE(s.d, off); if (i < 15) return null;
  const n = 14, start = Math.max(1, i - 100);
  let avgG = 0, avgL = 0, k = start, cnt = 0;
  for (; k <= i && cnt < n; k++, cnt++) { const ch = s.p[k] - s.p[k - 1]; if (ch > 0) avgG += ch; else avgL -= ch; }
  avgG /= n; avgL /= n;
  for (; k <= i; k++) { const ch = s.p[k] - s.p[k - 1]; avgG = (avgG * (n - 1) + (ch > 0 ? ch : 0)) / n; avgL = (avgL * (n - 1) + (ch < 0 ? -ch : 0)) / n; }
  if (avgG + avgL === 0) return 50;
  return 100 - 100 / (1 + avgG / (avgL || 1e-9));
}
// NO floor to list[0]. Before an index's FIRST snapshot its membership is UNKNOWN, and handing
// back the earliest roster backtests the past with the companies that had already won by then —
// a Nifty 50 run at 2005-06-30 was screening the 2015-09-28 roster (+10.2 years of look-ahead
// AND survivorship). Only Nifty 500 escaped, being the one index with snapshots back to 2002.
// Measured 2026-08-12: Nifty Bank @2010 -> 2017 roster (+6.8y), Nifty IT @2010 -> 2016 (+6.2y),
// F&O @pre-2015 -> the 2015-01-30 roster. simulate() now clamps the start date instead.
// (Sync: stock-backtest.html)
function lastSnap(list, dstr) { let best = null; for (const s of list) { if (s.effectiveDate <= dstr && (!best || s.effectiveDate > best.effectiveDate)) best = s; } return best; }
function snapList(name) { return (name === '__FNO__') ? (FNOH || []) : (IDXH[name] || []); }
// Earliest date this universe's membership is KNOWN (null = no history at all for it).
function membershipStart(name) { let m = null; for (const s of snapList(name)) { if (!m || s.effectiveDate < m) m = s.effectiveDate; } return m; }
function membersAsOf(name, dstr) {
  const list = snapList(name);
  if (!list.length) return OWN_INDEX[name] ? new Set() : null;   // an own-file index that did not load screens nothing
  const snap = lastSnap(list, dstr);
  // Before the first snapshot membership is UNKNOWN — an EMPTY set (screen matches nothing, loudly)
  // is the honest answer. Returning null here would silently mean "every stock on the exchange".
  // FUND_ALIAS fold — CONDITIONAL: rosters (esp. fno_history.json) carry the name that TRADED THEN,
  // and renamed companies' price series were stitched under the CURRENT ticker (INFOSYSTCH->INFY,
  // TATAMOTORS->TMPV, HEROHONDA->HEROMOTOCO...), so the join `members.has(m.symbol)` missed them:
  // 3,135/32,073 F&O slots (9.9%) silently dropped (measured 2026-09-01). BUT fold ONLY a roster
  // name that has NO series of its own — many old names (AGCNET, GESHIPPING...) still carry their
  // OWN era tape, and blindly redirecting those to the current key would screen the WRONG series for
  // that era. Guarding on `SERIES[s]` recovers exactly the stitched-away names (N500 rosters are
  // already current-keyed → 0 folds; F&O → 3,135). (Sync: stock-backtest.html)
  return snap ? new Set(snap.symbols.map(s => (SERIES[s] ? s : (FUND_ALIAS[s] || s)))) : new Set();
}
function maxOffset() { let mx = 0; for (const k in SERIES) { const d = SERIES[k].d; if (d && d.length) { const v = d[d.length - 1]; if (v > mx) mx = v; } } return mx; }
function monthsBetween(start, end) {
  const out = []; let y = +start.slice(0, 4), m = +start.slice(5, 7); const ey = +end.slice(0, 4), em = +end.slice(5, 7);
  while (y < ey || (y === ey && m <= em)) { const last = new Date(Date.UTC(y, m, 0)).toISOString().slice(0, 10); out.push(last); m++; if (m > 12) { m = 1; y++; } }
  if (out.length) out[out.length - 1] = end; return out;
}

/* ---- screening (the shared "screen → filter → rank" step) ---- */
/* ---- extended technical factors (close + turnover + Nifty; no fundamentals) ---- */
// SHORT HISTORY IS ALLOWED, exactly as hl52() allows it. The two were inconsistent: hl52 walks
// whatever bars exist inside [off-365, off] — so a stock listed 60 days ago gets a 60-day high and
// a real d52 — while this demanded a bar at exactly off-days and returned null otherwise. Every one
// of the 950 empty ret12m cells on the Nifty-500 matrix was a recent listing (the OLDEST was 363
// days at its missing month, against the 365 required); ret6m the same, oldest 180 against 182.
// Now the base falls back to the FIRST bar in the window, i.e. the listing bar, so a young stock
// reports its return since listing.
// ⚠️ THE CONSEQUENCE, and it is deliberate — user's explicit call 2026-08-12, no minimum span:
// the returned number is then measured over LESS than `days`. MANKIND four months after listing
// contributes a 4-month return to a `ret12m` sort, ranked head-to-head against genuine 12-month
// returns. That is the same compromise hl52 already makes when it calls a 60-day high a "52w high",
// and it is why the 52w band was never flagged as a coverage hole while these were.
function retPctAt(tkr, off, days) {
  const p = priceAt(tkr, off); if (p == null) return null;
  let p0 = priceAt(tkr, off - days);
  if (p0 == null) {                       // listed inside the window — use its first bar
    const s = SERIES[tkr];
    if (!s || !s.d.length || s.d[0] > off) return null;
    p0 = s.p[0] / 100;
  }
  return p0 > 0 ? (p / p0 - 1) * 100 : null;
}
function winCloses(tkr, off, days) { const s = SERIES[tkr]; if (!s) return null; const lo = off - days; let i = idxLE(s.d, off); if (i < 0) return null; const out = []; for (let k = i; k >= 0 && s.d[k] >= lo; k--) out.push(s.p[k] / 100); out.reverse(); return out; }
function smaAt(tkr, off, days) { const v = winCloses(tkr, off, days); if (!v || !v.length) return null; return v.reduce((a, b) => a + b, 0) / v.length; }   // calendar-day window (legacy; dma50/dma200 use smaBarsAt since e16)
function smaBarsAt(tkr, off, n) { const s = SERIES[tkr]; if (!s) return null; const i = idxLE(s.d, off); if (i < 0 || i - n + 1 < 0) return null; let sum = 0; for (let k = i - n + 1; k <= i; k++) sum += s.p[k]; return sum / n / 100; }   // SMA of the last n TRADING sessions; null until n exist (quantmac pxVs200dma rule). (Sync: stock-backtest.html)
function retsOf(v) { const r = []; for (let i = 1; i < v.length; i++) if (v[i - 1] > 0) r.push(v[i] / v[i - 1] - 1); return r; }
function stdOf(a) { if (a.length < 2) return 0; const m = a.reduce((x, y) => x + y, 0) / a.length; return Math.sqrt(a.reduce((x, y) => x + (y - m) ** 2, 0) / (a.length - 1)); }
function niftyRetAt(off, days) { const a = nearestNifty(isoOff(off)), b = nearestNifty(isoOff(off - days)); return (a && b) ? (a / b - 1) * 100 : null; }
function turnAvgAt(tkr, off, days) { const s = TURN[tkr]; if (!s) return 0; const lo = off - days; let i = idxLE(s.d, off); if (i < 0) return 0; let sum = 0, n = 0; for (let k = i; k >= 0 && s.d[k] >= lo; k--) { sum += s.t[k]; n++; } return n ? sum / n : 0; }
function emaSeries(arr, p) { const k = 2 / (p + 1); let e = arr[0]; const out = [e]; for (let i = 1; i < arr.length; i++) { e = arr[i] * k + e * (1 - k); out.push(e); } return out; }
function computeTech(tkr, off, px) {
  const r1 = retPctAt(tkr, off, 30), r1p = retPctAt(tkr, off - 30, 30);
  const r3 = retPctAt(tkr, off, 91), r3p = retPctAt(tkr, off - 91, 91), r6 = retPctAt(tkr, off, 182), r12 = retPctAt(tkr, off, 365);   // r3p: the 3m window before that (t−182 → t−91) → accel3m
  const nr6 = niftyRetAt(off, 182), s50 = smaBarsAt(tkr, off, 50), s200 = smaBarsAt(tkr, off, 200), hl = hl52(tkr, off);   // e16: DMAs count TRADING sessions (50/200 bars), not calendar days (were ≈36/136 bars)
  const w90 = winCloses(tkr, off, 90), rets90 = w90 ? retsOf(w90) : [];
  const vol = rets90.length > 2 ? stdOf(rets90) * Math.sqrt(252) * 100 : null;
  let daysHigh = null; { const s = SERIES[tkr]; if (s) { const lo = off - 365; let i = idxLE(s.d, off), hi = -1, hidx = -1; for (let k = i; k >= 0 && s.d[k] >= lo; k--) if (s.p[k] > hi) { hi = s.p[k]; hidx = s.d[k]; } if (hidx >= 0) daysHigh = off - hidx; } }
  let mdd = null; { const v = winCloses(tkr, off, 182); if (v && v.length) { let pk = -1, d = 0; for (const p of v) { if (p > pk) pk = p; else if (pk > 0) { const x = (pk - p) / pk * 100; if (x > d) d = x; } } mdd = d; } }
  let beta = null; { const s = SERIES[tkr]; if (s) { const lo = off - 120; let i = idxLE(s.d, off); const ix = []; for (let k = i; k >= 0 && s.d[k] >= lo; k--) ix.push(k); ix.reverse(); const sr = [], nr = []; for (let j = 1; j < ix.length; j++) { const p0 = s.p[ix[j - 1]] / 100, p1 = s.p[ix[j]] / 100, n0 = nearestNifty(isoOff(s.d[ix[j - 1]])), n1 = nearestNifty(isoOff(s.d[ix[j]])); if (p0 > 0 && n0 && n1) { sr.push(p1 / p0 - 1); nr.push(n1 / n0 - 1); } } if (sr.length > 5) { const mn = nr.reduce((a, b) => a + b, 0) / nr.length, ms = sr.reduce((a, b) => a + b, 0) / sr.length; let cov = 0, vn = 0; for (let j = 0; j < sr.length; j++) { cov += (sr[j] - ms) * (nr[j] - mn); vn += (nr[j] - mn) ** 2; } beta = vn > 0 ? cov / vn : null; } } }
  let macd = null; { const v = winCloses(tkr, off, 320); if (v && v.length > 35) { const e12 = emaSeries(v, 12), e26 = emaSeries(v, 26), ml = v.map((_, i) => e12[i] - e26[i]), sig = emaSeries(ml, 9); macd = ml[ml.length - 1] - sig[sig.length - 1]; } }
  let stoch = null; { const v = winCloses(tkr, off, 21); if (v && v.length) { const hi = Math.max(...v), lo = Math.min(...v); stoch = hi > lo ? (px - lo) / (hi - lo) * 100 : 50; } }
  let bollB = null; { const v = winCloses(tkr, off, 28); if (v && v.length > 1) { const m = v.reduce((a, b) => a + b, 0) / v.length, sd = stdOf(v), up = m + 2 * sd, dn = m - 2 * sd; bollB = up > dn ? (px - dn) / (up - dn) * 100 : 50; } }
  const t5 = turnAvgAt(tkr, off, 7), t90 = turnAvgAt(tkr, off, 90);
  // true share-volume surge + delivery % (from the full bhavcopy fields; null when data absent)
  let volSurge = null, delivPct = null;
  { const s = SERIES[tkr];
    if (s && s.v) { const avg = (days) => { const lo = off - days; let i = idxLE(s.d, off), sum = 0, n = 0; for (let k = i; k >= 0 && s.d[k] >= lo; k--) { sum += s.v[k]; n++; } return n ? sum / n : 0; };
      const v5 = avg(7), v90 = avg(90); volSurge = v90 > 0 ? v5 / v90 : null; }
    if (s && s.dv) { const lo = off - 28; let i = idxLE(s.d, off), sum = 0, n = 0; for (let k = i; k >= 0 && s.d[k] >= lo; k--) { if (s.dv[k] > 0) { sum += s.dv[k]; n++; } } delivPct = n ? sum / n : null; } }
  return {
    ret1m: r1, ret3m: r3, ret6m: r6, ret12m: r12,
    rsNifty: (r6 != null && nr6 != null) ? r6 - nr6 : null,
    accel: (r1 != null && r1p != null) ? r1 - r1p : null,
    accel3m: (r3 != null && r3p != null) ? r3 - r3p : null,   // 3-month momentum acceleration (calendar 91/182-day windows, same clock as accel) (Sync: stock-backtest.html)
    dma50: (s50 && px) ? (px / s50 - 1) * 100 : null,
    dma200: (s200 && px) ? (px / s200 - 1) * 100 : null,
    rangePos: (hl && hl.hi > hl.low) ? (px - hl.low) / (hl.hi - hl.low) * 100 : null,
    daysHigh, vol, riskMom: (r3 != null && vol) ? r3 / vol : null, beta, mdd6: mdd,
    upPct: rets90.length ? rets90.filter(x => x > 0).length / rets90.length * 100 : null,
    turnover: turnAvgAt(tkr, off, 20), turnSurge: t90 > 0 ? t5 / t90 : null, volSurge, delivPct, macd, stoch, bollB,
  };
}
// extended factors are EXPENSIVE — only compute them when the strategy actually uses one
const EXT_FIELDS = new Set(['ret1m','ret3m','ret6m','ret12m','rsNifty','accel','accel3m','dma50','dma200','rangePos','daysHigh','vol','riskMom','beta','mdd6','upPct','turnover','turnSurge','volSurge','delivPct','macd','stoch','bollB','composite']);
function needsTech(cfg) { return EXT_FIELDS.has(cfg.sortBy) || (cfg.filters || []).some(f => EXT_FIELDS.has(f.field)); }

// ---- Fundamentals: point-in-time quarterly net profit (StockView's profitYoyPct/profitBase) ----
// FUND = { SYM: [ [qEndYYYYMMDD, npStd_cr, annStd, npCon_cr, annCon], ... sorted by qEnd ] }
let FUND = {};
// Ticker-rename aliases: pre-rename (point-in-time) symbol -> current symbol that holds the quarterly
// profit data. Rosters (index + fno_history.json) still carry the name that TRADED THEN, but the
// price series were stitched under the CURRENT name — so membersAsOf now folds through this map too
// (2026-09-01). fundamentals are keyed by the CURRENT name; without this, every renamed stock
// (TATAMOTORS→TMPV, PVR→PVRINOX,
// CADILAHC→ZYDUSLIFE, …) returns null profit for its old-name era and is silently dropped from any
// profit-based screen. Covers F&O + all index universes. Source: scripts/_rename_map.json. (2026-06-23)
const FUND_ALIAS = {"3IINFOTECH":"3IINFOLTD","4THDIM":"GVPTECH","8KMILES":"SECURKLOUD","A2ZMES":"A2ZINFRA","AARVEEDEN":"VGL","ABANLLOYD":"ABAN","ABANLOYD":"ABAN","ABBALPO":"GVPIL","ABMINTLTD":"ABMINTLLTD","ABSHEKINDS":"TRIDENT","ABSIND":"STYRENIX","ACKRUTI":"HUBTOWN","ACRYSIL":"CARYSIL","ADANIEXPO":"ADANIENT","ADANIGAS":"ATGL","ADANITRANS":"ADANIENSOL","ADHUNIKIND":"INCREDIBLE","ADI":"PRIVISCL","ADLABS":"IMAGICAA","ADLABSFILM":"RELMEDIA","ADORWELD":"ADOR","ADVANIORLI":"ADOR","AEGISCHEM":"AEGISLOG","AFL":"INSPIRISYS","AGCNET":"BBOX","AGRE":"FMNL","AHL":"AFSL","AIL":"GVPIL","AKRUTI":"HUBTOWN","AKZOINDIA":"JSWDULUX","ALLSEC":"ALLDIGI","ALMBICHEM":"ALEMBICLTD","ALOKTEXT":"ALOKINDS","ALSTOMT&D":"GVT&D","AMARAJABAT":"ARE&M","AMDMET":"AMDIND","AMIORG":"ACUTAAS","AMTREXAPPL":"BOSCH-HCIL","ANAMALFIN":"SHIVATEX","ANANDAMRUB":"BALAXI","ANDHRACEMT":"ACL","ANDPAPER":"ANDHRAPAP","ANGELBRKG":"ANGELONE","ANSALINFRA":"ANSALAPI","ANSALPROP":"ANSALAPI","APCOTEXLAT":"APCOTEXIND","APIL":"GVPIL","APOLLOSIND":"BIRLAMONEY","APPAPER":"ANDHRAPAP","AREVA":"GVT&D","AREVAT&D":"GVT&D","ARHAMFISCL":"ADROITINFO","ARISINFRA":"ARIS","ARL":"ARVINDREM","ARROWCOAT":"ARROWGREEN","ARROWGROUP":"DELTACORP","ARVINDMILL":"ARVIND","ARVINFRA":"ARVSMART","ASHCO":"ASHCONIUL","ASIANHOTEL":"ASIANHOTNR","ASTRAIDL":"ASTRAZEN","ATFL":"SUNDROP","ATLANTA":"ATLANTAA","ATULPROD":"ATUL","AVANTI":"AVANTIFEED","AVAYAGCL":"BBOX","AVENTIS":"SANOFI","AXIS-IT&T":"AXISCADES","BAFNAPHARM":"BAFNAPH","BAGYAMETAL":"BHAGYANGR","BAJAJAUTO":"BAJAJHLDNG","BAJAJCORP":"BAJAJCON","BAJAJTEMPO":"FORCEMOT","BAJAUTOFIN":"BAJFINANCE","BALASPONGE":"JAIBALAJI","BANCOPROD":"BANCOINDIA","BARATBIJLE":"BBL","BARBEQUE":"UFBL","BARTRONICS":"ASMS","BELCERAMIC":"BELLCERATL","BFLSOFTWAR":"MPHASIS","BHAGWATIHO":"TGBHOTELS","BHAGYNAGAR":"BHAGYANGR","BHANSALENG":"BEPL","BHARTI":"BHARTIARTL","BHUSANSTL":"TATASTLBSL","BILT":"BALLARPUR","BINANIIND":"BILVYAPAR","BINDALAGRO":"OSWALGREEN","BIRLA3M":"3MINDIA","BIRLAERIC":"BIRLACABLE","BIRLAJUTE":"BIRLACORPN","BOC":"LINDEINDIA","BOROSIL":"BORORENEW","BSES":"RELINFRA","BURGERKING":"RBA","CADILAHC":"ZYDUSLIFE","CAMBRIDGE":"XCHANGING","CAMLIN":"KOKUYOCMLN","CARBEVFLOW":"GRAPHITE","CAREERP":"CPCAP","CASTROL":"CASTROLIND","CEAT":"CEATLTD","CEBBCO":"JWL","CENTURYTEX":"ABREL","CESCVENT":"RPSGVENT","CGIGARSH":"IGARASHI","CHEMPLAST":"CHEMPLASTS","CHLORIDIND":"EXIDEIND","CHOLADBS":"CHOLAFIN","CHOLAINV":"CHOLAFIN","CILNOVA":"CNOVAPETRO","CIMCOBIRLA":"CIMMCO","CINEMAX":"CINELINE","CINEPRO":"CINELINE","CLNINDIA":"SUDARCOLOR","COATESIND":"DICIND","COLGATE":"COLPAL","COLORCHEM":"SUDARCOLOR","COLORCHIPS":"ADROITINFO","COMPUAGE":"COMPINFO","COREBIO":"AUSOMENT","COREEMBLG":"AUSOMENT","COREPROTEC":"COREEDUTEC","COROMNFERT":"COROMANDEL","COSMOFILMS":"COSMOFIRST","CPIL":"CPCAP","CREATIVE":"CNL","CROMPGREAV":"CGPOWER","CURATECH":"CURAA","D-LINK":"SMARTLINK","DAAWAT":"LTFOODS","DALMIACEM":"DALMIASUG","DATATECH":"DATAMATICS","DCB":"DCBBANK","DCMSRMCONS":"DCMSHRIRAM","DECCANCEM":"DECCANCE","DEWANHOUS":"DHFL","DHANVARSHA":"TRU","DHARAMSI":"DMCC","DIAPOWER":"DIACABS","DIGJAMLTD":"DIGJAMLMTD","DOLAT":"DOLATALGO","DOLPHINOFF":"DOLPHIN","DPL":"DVL","DPTL":"DVL","DUNCANSIND":"DUNCANSLTD","DYNACONS":"DSSL","DYNASYS":"DSSL","DYNATECH":"DUCON","EBIXFOREX":"DELPHIFX","ELECONENGG":"ELECON","EMAMIINFRA":"EMAMIREAL","EMERCK":"PGHL","ENKEI":"ALICON","EONELECT":"EON","ESL":"ELECTROSL","ESSARSHIP":"ESSARPORTS","ESSELPACK":"EPL","ETERNEVRST":"EVERESTIND","EXCEL":"LANDSMILL","EXCELINFO":"LANDSMILL","FAGBEARING":"SCHAEFFLER","FAGPRECISN":"SCHAEFFLER","FAIRCHEM":"PRIVISCL","FCEL":"FCONSUMER","FINANTECH":"63MOONS","FLEX":"UFLEX","FORTUNEFIN":"THEINVEST","FOURSOFT":"PALREDTEC","FRL":"FEL","FRLDVR":"FELDVR","FUJITSICIM":"ZENSARTECH","FUTUREVENT":"FCONSUMER","GAL":"SHAH","GANESHHOUC":"GANESHHOU","GANHSGFIN":"GANESHHOU","GARWALLROP":"GARFIBRES","GATI":"ACLGATI","GBN":"TV18BRDCST","GECALSTHOM":"GVT&D","GENUSOVERE":"GENUSPOWER","GEOJIT":"GEOJITFSL","GEOJITBNPP":"GEOJITFSL","GEPIL":"GVPIL","GESCOCORP":"MAHLIFE","GESHIPPING":"GESHIP","GET&D":"GVT&D","GISOLUTION":"TPHQ","GKW":"GKWLIMITED","GLOBALTELE":"GTL","GLS":"ALIVUS","GMRINFRA":"GMRAIRPORT","GODHA":"AURIGROW","GOETZEIND":"FMGOETZE","GOLDINFRA":"OLECTRA","GOLDTELE":"OLECTRA","GOODLASNER":"KANSAINER","GPELECT":"DELTAMAGNT","GRAMOPHONE":"SAREGAMA","GREAVES":"GREAVESCOT","GREENFIRE":"EQUIPPP","GSSAMERICA":"GSS","GTCIND":"GOLDENTOBC","GUJAMBCEM":"AMBUJACEM","GUJAPOLEQP":"GUJAPOLLO","GUJAPOLIND":"GUJAPOLLO","GUJFLUORO":"GFLLIMITED","GUJGASLTD":"GUJENERGY","GUJSIDHCEM":"GSCLCEMENT","GULFCORP":"GOCLCORP","GULFOILCOR":"GOCLCORP","GWALCHEM":"GEECEE","HBLPOWER":"HBLENGINE","HBSTOCK":"HBSL","HCIL":"HSCL","HCL-HP":"HCL-INSYS","HEG":"HEGAM","HEROHONDA":"HEROMOTOCO","HEUBACHIND":"SUDARCOLOR","HEXAWARE":"HEXT","HGSL":"HGS","HIL":"BIRLANU","HIMACHLFUT":"HFCL","HIMADCHEM":"HSCL","HINDALC0":"HINDALCO","HINDCONS":"HCC","HINDLEVER":"HINDUNILVR","HINDMOTOR":"HINDMOTORS","HINDSANIT":"AGI","HINDUJAFIN":"NDLVENTURE","HINDUJATMT":"NDLVENTURE","HINDUJAVEN":"NDLVENTURE","HITACHIHOM":"BOSCH-HCIL","HITECHPLAS":"HITECHCORP","HOECHST":"SANOFI","HOPFL":"PGIL","HOTELEELA":"HLVLTD","HOVS":"HGM","HSIL":"AGI","HTMT":"NDLVENTURE","HTMTGLOBAL":"HGS","HUGHESTELE":"TTML","HYDRBADIND":"BIRLANU","HYDROS&S":"KINGFA","I-FLEX":"OFSS","IBIPL":"RTNINDIA","IBN18":"TV18BRDCST","IBPOW":"RTNPOWER","IBREALEST":"EMBDL","IBULHSGFIN":"SAMMAANCAP","IBULISL":"IBULLSLTD","IBWSL":"IBULLSLTD","ICI":"JSWDULUX","IDFCBANK":"IDFCFIRSTB","IDLCHEM":"GOCLCORP","IGPETRO":"IGPL","IIFLSEC":"IIFLCAPS","IIFLWAM":"360ONE","IILTD":"INSECTICID","ILFSTRANS":"IL&FSTRANS","INDBANKMER":"INDBANK","INDIAINFO":"IIFL","INDOCOUNT":"ICIL","INDOSOLAR":"WAAREEINDO","INDRAYON":"ABIRLANUVO","INDSHAVING":"GILLETTE","INEABS":"STYRENIX","INEOSSTYRO":"STYRENIX","INFIBEAM":"CCAVENUE","INFOSYSTCH":"INFY","INFOTECENT":"CYIENT","INFRATEL":"INDUSTOWER","INTEGRA":"ESSENTIA","INVESTCORP":"TATAINVEST","IOL":"LINDEINDIA","IPAPPM":"ANDHRAPAP","ISPATIND":"JSWISPAT","IT&T":"AXISCADES","ITCAGRO":"SUNDROP","ITDCEM":"CEMPRO","JBMAUTOCOM":"JBMA","JBMT":"ASAL","JCHAC":"BOSCH-HCIL","JDORGO":"JDORGOCHEM","JINDALSWHL":"JSWHL","JKINDUSTRY":"JKTYRE","JPHYDRO":"JPPOWER","JSTAINLESS":"JSL","JSTRIPS":"NSIL","JSWSTL":"JSWSTEEL","JTLINFRA":"JTLIND","JUBILANT":"JUBLPHARMA","KALECONSUL":"ACCELYA","KALPATPOWR":"KPIL","KALSTEELS":"KSL","KALYANISTL":"KSL","KARDA":"DHARAN","KAVVERITEL":"KAVDEFENCE","KBCGLOBAL":"DHARAN","KBL":"KIRLOSBROS","KEERTI":"GTECJAINX","KESARENTER":"KESARENT","KEYCORPSER":"KEYFINSERV","KIL":"KAMDHENU","KIRELECTRI":"KECL","KIRIDYES":"KIRIINDUS","KIRLOSKCUM":"CUMMINSIND","KIRLOSOIL":"KIRLOSIND","KOTAKMAH":"KOTAKBANK","KPIGLOBAL":"KPIGREEN","KPIT":"BSOFT","KRITIIND":"KRITI","KSBPUMPS":"KSB","L&T":"LT","L&TFH":"LTF","LAKME":"TRENT","LAKSHMIFIN":"LFIC","LANABS":"STYRENIX","LAXMIMACH":"LMW","LEADEDSYS":"TRIGYN","LGBROS":"LGBBROSLTD","LINCPEN":"LINC","LOGIXMICRO":"IZMO","LSIL":"LLOYDSENGG","LTI":"LTM","LTIM":"LTM","LYCOS":"BCG","LYPSAGEMS":"AURUS","MACMILLAN":"MPSLTD","MADRASCEM":"RAMCOCEM","MADRASREFN":"CHENNPETRO","MAGMA":"POONAWALLA","MAHAVIRSPG":"VTL","MAHINDCIE":"CIEINDIA","MAHINDFORG":"CIEINDIA","MAJESCO":"AURUM","MANALIPET":"MANALIPETC","MANALU":"MAANALU","MANALUMN":"MANINDS","MANDHANA":"GBGLOBAL","MARICOIND":"MARICO","MAX":"MFSL","MAXWELL":"VIPCLOTHNG","MAYTASINFR":"IL&FSENGG","MBSWITCH":"UEL","MCDOWELL-N":"UNITDSPR","MEDIAVIDEO":"NOESISIND","MEGASOFT":"SIGMAADV","MERCK":"PGHL","MFL":"EPIGRAL","MIC":"MICEL","MICO":"BOSCHLTD","MICROSEC":"HEALTHX","MID-DAY":"NEXTMEDIA","MINDAIND":"UNOMINDA","MIRCELECTR":"ONIDA","MIRZATAN":"MIRZAINT","MITTALLAMI":"GREENPLY","MLL":"MERCATOR","MMFORGINGS":"MMFL","MMFSL":"CGCL","MODILUFT":"SPICEJET","MODISNME":"MODISONLTD","MONNETISPA":"JSWISPL","MORAREALTY":"PENINLAND","MORARJESPG":"PENINLAND","MORARJETEX":"MORARJEE","MOREPENHTL":"BLUECOAST","MOTHERSUMI":"MOTHERSON","MPGLYCEM":"ANIKINDS","MPHASISBFL":"MPHASIS","MRO-TEK":"UMIYA-MRO","MSKPROJ":"WELENT","MUDRA":"ELAND","MUNDRAPORT":"ADANIPORTS","MYSORECEM":"HEIDELBERG","NAGAAGRI":"NACLIND","NAGARCONST":"NCC","NAGPURENG":"JAYNECOIND","NAGREEKA":"NAGREEKEXP","NAGREKAEXP":"NAGREEKEXP","NAHAREXP":"NAHARPOLY","NAHAREXPOT":"NAHARPOLY","NAHARINVST":"NAHARPOLY","NAHARSPG":"NAHARSPING","NANDAN":"NDL","NANDANEXIM":"NDL","NAVBARFERO":"NAVA","NAVNETPUBL":"NAVNETEDUL","NBVENTURES":"NAVA","NEOCURE":"COUNCODOS","NEOCURTHER":"COUNCODOS","NEYVELILIG":"NLCINDIA","NGCT":"SPCENET","NICCOCORP":"NICCO","NICOLASPIR":"PEL","NIITTECH":"COFORGE","NILKAMPLST":"NILKAMAL","NIRVIKARA":"BALKRISHNA","NISSAN":"NCOPPER","NORTHGATE":"EQUIPPP","NOVAPETRO":"GSLNOVA","NTL":"NEUEON","NUMERICPW":"SWELECTES","NXTDIGITAL":"NDLVENTURE","OBERHOTEL":"EIHAHOTELS","OBEROIREAL":"OBEROIRLTY","OMMETALS":"OMINFRAL","ORCHIDCHEM":"ORCHIDPHAR","ORCHIDPHAR":"ORCHPHARMA","ORIENTABRA":"ORIENTCER","ORIENTCERA":"ORIENTBELL","ORIENTREF":"RHIM","ORTINLAB":"ORTINGLOBE","ORTINLABSS":"ORTINGLOBE","OTL":"ORIENTALTL","P&G":"PGHH","PALRED":"PALREDTEC","PALREDTECH":"PALREDTEC","PANTALOONR":"FEL","PAPERPROD":"HUHTAMAKI","PDSMFL":"PDSL","PDUMJEAGRO":"3PLAND","PDUMJEIND":"3PLAND","PDUMJEPULP":"AMJLAND","PEACOCKIND":"PILITA","PEERLESHIP":"SEAMECLTD","PERIATEA":"PKTEA","PERLENGINF":"SAMBHAAV","PFRL":"ABFRL","PHILIPCARB":"PCBL","PILANIINV":"PILANIINVS","PILIND":"PILITA","PIPAVAVDOC":"RNAVAL","PIPAVAVYD":"RNAVAL","PIRHEALTH":"PEL","PITTILAM":"PITTIENG","PONDYOXIDE":"POCL","PRAKASHCON":"SETUINFRA","PRECOTMILL":"PRECOT","PREMAUTO":"PREMIER","PRETAILDVR":"FELDVR","PRISMCEM":"PRSMJOHNSN","PRIYADCEM":"RAIN","PROINDIA":"EQUIPPP","PROSEED":"EQUIPPP","PROVOGUE":"PROVOGE","PROZONE":"PROZONER","PROZONECSC":"PROZONER","PROZONINTU":"PROZONER","PVR":"PVRINOX","RAINCOM":"RAIN","RAJASSPG":"RSWM","RAJOIL":"ROML","RAJRAYON":"RAJRILTD","RAMADHOTEL":"ADVANIHOTR","RANEMADRAS":"RANEHOLDIN","RCVL":"RCOM","RDEL":"RNAVAL","REIAGRO":"REIAGROLTD","REL":"RELINFRA","RESURGERE":"RMMIL","REVATHI":"SEMAC","REVATHIEQU":"RVTH","RJL":"RGL","RNAM":"NAM-INDIA","RNAVAL":"SWANDEF","ROMAN":"TARMAT","RTNINFRA":"RTNINDIA","RUCHISOYA":"PATANJALI","SABTN":"AQYLON","SABTNL":"AQYLON","SAGARCEM":"SAGCEM","SAH":"AERONEU","SAHPETRO":"GULFPETRO","SALONACOT":"SALONA","SASTASUNDR":"HEALTHX","SATINDLTD":"AEROENTER","SATNAMOVER":"KOHINOOR","SAVITACHEM":"SOTL","SAWPIPES":"JINDALSAW","SCANDENT":"XCHANGING","SCAPDVR":"GATECHDVR","SEINV":"PAISALO","SEINVEST":"PAISALO","SEJALGLASS":"SEJALLTD","SELAN":"ANTELOPUS","SELMCL":"SELMC","SENTINEL":"STEL","SEPOWER":"SAMPANN","SEQUENT":"VIYASH","SESAGOA":"VEDL","SEZAL":"SEJALLTD","SEZALGLASS":"SEJALLTD","SGLTL":"SETL","SHAKTIGAS":"HAVISHA","SHALMPAINT":"SHALPAINTS","SHARRESLTD":"CREST","SHARYANRES":"CREST","SHIL":"HINDWAREAP","SHIVTEX":"SHIVATEX","SHREE":"AJMERA","SHREYAS":"TRANSWORLD","SHREYASHIP":"TRANSWORLD","SHRIRAMEPC":"SEPC","SHRMHONDA":"HONDAPOWER","SICAL":"SICALLOG","SIGNET":"SIGIND","SIGNETIND":"SIGIND","SILLYMONKS":"CRESTO","SIMPLEXCON":"SIMPLEXINF","SITICABLE":"SITINET","SIYARSILK":"SIYSIL","SKFBEARING":"SKFINDIA","SKSMICRO":"BHARATFIN","SMLISUZU":"SMLMAH","SMOBILITY":"DIGISPICE","SMSLIFE":"HALEOSLABS","SOFTPRO":"CURATECH","SOFTSOLINT":"PVP","SOLAREX":"SOLARINDS","SOLECTCENT":"CENTUM","SONAMCLOCK":"SONAMLTD","SONASTEER":"JTEKTINDIA","SORILHOLD":"IBULLSLTD","SPENTEX":"CLCIND","SPENTXIND":"CLCIND","SPHEREGSL":"ADROITINFO","SPICEMOBI":"DIGISPICE","SPICEMOBIL":"DIGISPICE","SPLLTD":"SOMANYCERA","SPYL":"SHEKHAWATI","SQSBFSI":"EXPLEOSOL","SREINTFIN":"SREINFRA","SRIADIKARI":"AQYLON","SRICHAKTYR":"TVSSRICHAK","SRTRANSFIN":"SHRIRAMFIN","SSLT":"VEDL","STAMPEDE":"GATECH","STROPTICAL":"STLTECH","STRTECH":"STLTECH","STYABS":"STYRENIX","SUBEX":"SUBEXLTD","SUBHASPROJ":"SPMLINFRA","SUJANATOW":"NEUEON","SUNCLAYLTD":"TVSHLTD","SUNCLAYTON":"TVSHLTD","SUNDARMHLD":"TSFINV","SUNDRMCLAY":"TVSHLTD","SUNFLAGIRN":"SUNFLAG","SUPPETRO":"SPLPETRO","SURANATELE":"SURANAT&P","SURANAVEL":"SURANASOL","SUTLEJINDS":"SILINV","SUVENPHAR":"COHANCE","SWANENERGY":"SWANCORP","SWARAJMAZD":"SMLMAH","TANTIACONS":"TICL","TASCPHARMA":"MARKSANS","TATAGLOBAL":"TATACONSUM","TATAHONEY":"HONAUT","TATAMOTORS":"TMPV","TATASPONGE":"TATASTLLP","TATATEA":"TATACONSUM","TATATELECM":"BBOX","TATATELSER":"TTML","TATATIMKEN":"TIMKEN","TCLCONS":"TICL","TELCO":"TMPV","TEXMACOLTD":"TEXINFRA","THEBYKE":"BYKE","THINKSOFT":"EXPLEOSOL","TIDEWATER":"VEEDOL","TIFIN":"CHOLAHLDNG","TIMESGTY":"TEAMGTY","TIPSINDLTD":"TIPSMUSIC","TISCO":"TATASTEEL","TITANOCOMP":"DENORA","TMRVL":"HEADSUP","TRAFALHSE":"CEMPRO","TRIL":"TARIL","TTKHEALTH":"TTKHLTCARE","TUBEINVEST":"CHOLAHLDNG","TV18":"TV-18","TVS-SUZUKI":"TVSMOTOR","TWL":"TITAGARH","UCALFUEL":"UCAL","UJAAS":"UEL","UNIPHOS":"UPL","URAVI":"URAVIDEF","USHABEL":"USHAMART","UTIBANK":"AXISBANK","UTTAMVALUE":"UVSL","VAIBHAVGEM":"VAIBHAVGBL","VAKRANSOFT":"VAKRANGEE","VAMORGANIC":"JUBLPHARMA","VATECH":"WABAG","VICEROY":"VHLTD","VIDHIDYE":"VIDHIING","VIKASGLOB":"VIKASECO","VIKASMCORP":"VIKASLIFE","VINYLCHEM":"VINYLINDIA","VIPUL":"VIPULLTD","VISASTEEL":"VISACHROME","VISHALRET":"V2RETAIL","VSGML":"VHL","VSNL":"TATACOMM","WABCO-TVS":"ZFCVINDIA","WABCOINDIA":"ZFCVINDIA","WEIZFOREX":"DELPHIFX","WELGUJ":"WELCORP","WELPROJ":"WELENT","WELSPUNIND":"WELSPUNLIV","WELSYNTEX":"AYMSYNTEX","WENDTINDIA":"WENDT","WESTHATCH":"VENKEYS","WFL":"WEL","WIDIA":"KENNAMET","WINSOMYARN":"WINSOME","WORTH":"WORTHPERI","WSIND":"WSI","WWIL":"SITINET","YAARI":"IBULLSLTD","YAARII":"IBULLSLTD","ZEENEWS":"ZEEMEDIA","ZEETELE":"ZEEL","ZENITHBIR":"ZENITHSTL","ZOMATO":"ETERNAL","ZUARIAGRO":"ZUARIIND","ZUARIGLOB":"ZUARIIND"};
function fundFor(sym) { return FUND[sym] || (FUND_ALIAS[sym] ? FUND[FUND_ALIAS[sym]] : null) || null; }
const FUND_FIELDS = new Set(['profitYoyPct', 'profitBase', 'profitAccel', 'profitTTM', 'profitStreak', 'postDrift', 'composite']);
function needsFund(cfg) { return FUND_FIELDS.has(cfg.sortBy) || (cfg.filters || []).some(f => FUND_FIELDS.has(f.field)); }
// Strategy-name DISPLAY helpers (basisSuffix / nameWithBasis / strategyEnglish) live in the shared
// bt-names.js — loaded by every page that shows a strategy name, including the slim ones that don't
// load this engine (live-tracking, backtest-history, stock-backtest). Not duplicated here.
// ---- RESULT-ROW LENGTHS (runbook §198) ----------------------------------------------------------------------
// sf_fundamentals rows are keyed by quarter-end only, so an SME's Apr–Sep half-year and a Jul–Sep quarter look alike:
// four rows added up QMSMEDI's Q1 + H1 + Q3 + H2 (18 months) as a year, and a half-year set against the quarter a year
// earlier read as growth. docs/fund_months.json (build_stock_fin.py, from the filings' own arithmetic in
// scripts/row_periods.json) lists per stock the rows whose length is PROVEN: m = 3|6|12 months with the row's profit
// proven too, -m = proven on revenue only (its profit then counts toward nothing). In a year that holds a 6/12-month
// row every other row is of UNKNOWN length. A stock absent from the file — every Nifty 500 member ever, measured
// 2026-09-27 — takes exactly the old code path. The same rule as docs/stock.html renderFunds. (Sync: stock-backtest.html)
// RESTATED COMPARATIVE BASES (runbook §214b, user policy A 2026-11-17): the profit a company printed for quarter b BESIDE
// quarter f's current profit, in f's own filing (docs/fund_rbase.json; rule in scripts/rbase.py — the same in stock.html
// and quarterly-results.html). After a merger, demerger or Ind AS 103 re-measurement it can differ from what b's own
// filing printed (AMBUJACEM Jun-26: owners 577 beside a restated Jun-25 869; the Jun-25 filing printed 787.88). It
// replaces a STORED base — never invents one — and only while the current profit in use is the one it was printed
// beside. Point-in-time safe: printed in filing f, it is known exactly when f is. (Sync: stock-backtest.html _rbBase)
let RBASE = {};
function _rbBase(sym, f, b, ni, cur, stored) {
  if (stored == null || cur == null) return stored;
  const R = RBASE[FUND[sym] ? sym : (FUND_ALIAS[sym] || sym)], e = R && R[f + '|' + b], bs = e && e[ni === 3 ? 'c' : 's'], v = bs && bs.pat;
  if (!Array.isArray(v) || Math.abs(cur - v[1]) > Math.max(0.015, 0.002 * Math.abs(v[1]))) return stored;
  return v[0];
}
async function loadFundRbase() {
  try { const r = await fetch('./fund_rbase.json'); RBASE = (r && r.ok) ? ((await r.json()) || {}) : {}; }
  catch (e) { RBASE = {}; }
}
let FUNDM = {};
const _FM = new Map();
function fundMonthsFor(sym) {
  const M = FUNDM[sym] || (FUND_ALIAS[sym] ? FUNDM[FUND_ALIAS[sym]] : null);
  if (!M || typeof M !== 'object') return null;
  let o = _FM.get(M); if (o) return o;
  const fy = e => { const y = Math.floor(e / 10000); return Math.floor(e / 100) % 100 > 3 ? y + 1 : y; };   // Apr–Mar year
  const hy = new Set(); for (const k in M) { const a = Math.abs(M[k]); if (a === 6 || a === 12) hy.add(fy(+k)); }
  o = { len: e => { const v = M[e]; return v != null ? (v > 0 ? v : 0) : (hy.has(fy(e)) ? 0 : 3); },   // 0 = unknown
        q3: e => M[e] === 3 };
  _FM.set(M, o); return o;
}
// the quarter-end k months (a multiple of 3) before quarter-end e
function _qBack(e, k) {
  const i = Math.floor(e / 10000) * 4 + Math.floor((Math.floor(e / 100) % 100 - 1) / 3) - k / 3, y = Math.floor(i / 4), m = (i % 4 + 1) * 3;
  return y * 10000 + m * 100 + ((m === 3 || m === 12) ? 31 : 30);
}
// Screener's TTM: the pieces covering EXACTLY the 12 months to quarter-end E — row keys, or {h, q} = a proven half minus
// a proven quarter (Jul–Sep = Apr–Sep − Apr–Jun, Jan–Mar = Oct–Mar − Oct–Dec); null when the rows cannot tile them.
function _tile12(has, len, q3, E) {
  const w = [];
  const go = (c, left) => {
    if (!left) return true;
    const L = has(c) ? len(c) : 0;
    if (L && L <= left) { w.push(c); if (go(_qBack(c, L), left - L)) return true; w.pop(); }
    const m = Math.floor(c / 100) % 100, q = _qBack(c, 3);
    if ((m === 9 || m === 3) && left >= 3 && L === 6 && has(q) && len(q) === 3 && q3(q)) {
      w.push({ h: c, q }); if (go(q, left - 3)) return true; w.pop(); }
    return false;
  };
  return go(E, 12) ? w : null;
}
async function loadFundMonths() {
  try { const r = await fetch('./fund_months.json'); FUNDM = (r && r.ok) ? ((await r.json()) || {}) : {}; }
  catch (e) { FUNDM = {}; }
  _FM.clear();
}
function dateIntOff(off) { return parseInt(isoOff(off).replace(/-/g, ''), 10); }
// A consolidated series that STOPPED while standalone kept filing must not serve a years-stale
// YoY at a fresh screen date. BANDHANBNK is the proof case (quantmac reconciliation v2,
// 2026-08-27): its con column is an aggregator-era island ending Dec-2017, so at the 2023-09-29
// rebalance the con try paired Dec-2017 vs Dec-2016 (+12.3%) while the fresh std pair read
// -18.7% — 54 N500 symbols measured with the same shape at that date, 99 at 2026-08-21.
// The blend's con try is credible only while its latest VISIBLE quarter is within 12 months of
// standalone's: an annual-con filer lags at most 4 quarters (Mar-vs-Mar = 12, allowed); a wider
// gap means the con series is dead at this date and the blend must fall to std. 'std' and
// 'conOnly' behaviour untouched. (Sync: stock-backtest.html)
function _lastVisibleQe(arr, npIdx, annIdx, dateInt) {
  for (let i = arr.length - 1; i >= 0; i--) { const q = arr[i]; if (q[npIdx] != null && q[annIdx] > 0 && q[annIdx] <= dateInt) return q[0]; }
  return null;
}
function _conFreshEnough(arr, dateInt) {
  const c = _lastVisibleQe(arr, 3, 4, dateInt); if (c == null) return false;   // no visible con at all -> std try alone resolves it
  const s = _lastVisibleQe(arr, 1, 2, dateInt); if (s == null) return true;    // con-only filer
  const mdiff = (Math.floor(s / 10000) - Math.floor(c / 10000)) * 12 + (Math.floor(s / 100) % 100 - Math.floor(c / 100) % 100);
  return mdiff <= 12;
}
// VISIBILITY RULE (runbook §149, user decision 2026-09-23): a quarter is visible to a screen dated R iff its
// stored announce date <= R — and since 2026-09-23 that stored date is the filing's CALENDAR day, whatever the
// time of day (the user sells at R's close and buys at the next open, so a result broadcast at 20:00 on R
// counts for R). The earlier §12 "15:30 gate" (after-close -> next trading day) is retired and its historical
// shifts reversed on the data side; this comparison never changed. Same for shpAt() below. (Sync: stock-backtest.html)
// §220b RESULT STALENESS CAP — the twin of shpAt's SHP_MAX_AGE_DAYS (§154): a result is CURRENT knowledge only while its
// quarter-end is within RESULT_MAX_AGE_DAYS of the screen date (four quarters + a late-filing allowance; SEBI's deadline
// is 45 days, 60 for the year-end quarter). Past that the company has stopped filing, or our store has a hole, and the
// latest visible row is not knowledge of that day. Without it CHEMPLASTS (relisted 2021-08-24 after a 2012 delisting)
// was screened for 46 sessions on CHEMPLAST's Mar-2012 result (YoY -500%) through the CHEMPLAST -> CHEMPLASTS fold.
// Applies to profitAt, profitMetrics (per basis: a stale con falls through to std) and lastResultDate (postDrift).
const RESULT_MAX_AGE_DAYS = 400;
function profitAt(sym, dateInt, basis) {
  const arr = fundFor(sym); if (!arr || !arr.length) return null;
  // 'conOnly' reads the consolidated slots with NO standalone fallback. It is a MEASUREMENT
  // basis for the coverage matrix (scripts/build_coverage_matrix.js) — no UI offers it and no
  // saved strategy can carry it, so 'con' (blend) and 'std' behaviour is untouched.
  const tries = basis === 'std' ? [[1, 2]] : basis === 'conOnly' ? [[3, 4]] : _conFreshEnough(arr, dateInt) ? [[3, 4], [1, 2]] : [[1, 2]];   // con falls back to std; a DEAD con series is skipped outright (see _conFreshEnough)
  for (const [npIdx, annIdx] of tries) {
    let cur = null;
    // ⚠️ ann must be TRUTHY, not merely non-null: 0 is the "announce date UNKNOWN" sentinel (runbook
    // §15/§91) and `0 != null` is TRUE in JS, so `!= null` admitted it as "announced at time zero" —
    // making a quarter years in the FUTURE visible at every past rebalance. (Sync: stock-backtest.html)
    for (let i = arr.length - 1; i >= 0; i--) { const q = arr[i]; if (q[npIdx] != null && q[annIdx] > 0 && q[annIdx] <= dateInt) { cur = q; break; } }
    if (!cur) continue;
    if (daysBetweenInt(dateInt, cur[0]) > RESULT_MAX_AGE_DAYS) continue;   // §220b staleness cap
    const baseEnd = cur[0] - 10000; let base = null;
    for (const q of arr) { if (q[0] === baseEnd && q[npIdx] != null) { base = q; break; } }
    if (!base) continue;
    // like for like (§198): a half-year against the quarter a year earlier is no growth figure
    const fm = fundMonthsFor(sym); if (fm) { const L = fm.len(cur[0]); if (!L || fm.len(baseEnd) !== L) continue; }
    const c = cur[npIdx], b = _rbBase(sym, cur[0], baseEnd, npIdx, c, base[npIdx]);   // §214b restated comparative
    // YoY% for EVERY stock with a non-zero base — tiny (₹0.01cr) and negative/loss bases included.
    // Divide by |base| so loss→profit reads positive. Null only when base is exactly 0 (÷0).
    // NOTE: tiny bases give extreme % (₹0.01cr→+18000%); add a current-profit filter to tame it.
    return { cur: c, base: b, yoy: b !== 0 ? (c - b) / Math.abs(b) * 100 : null };
  }
  return null;
}
// Richer point-in-time earnings metrics from the same quarterly net-profit series (no extra data):
// acceleration (YoY trend), TTM growth (4Q vs prior 4Q), consecutive +YoY streak, last result date.
// Mirrors stock-backtest.html's profitMetrics so saved strategies rank identically across pages.
function profitMetrics(sym, dateInt, basis) {
  const arr = fundFor(sym); if (!arr || !arr.length) return null;
  // ⚠️ THE BASIS FALLBACK USED TO BE DECIDED BY THE ENTRY TEST ALONE, and that cost 1,144 of the
  // 1,744 empty profitTTM cells on the Nifty-500 coverage matrix (2020-01..2026-06). `tries`
  // declares con->std, but the loop committed to a basis the moment its CURRENT quarter was
  // announced and its YoY resolved, then returned whatever that basis happened to produce. ttm
  // needs EIGHT quarters and accel needs two: one hole anywhere in the consolidated window
  // returned null while the standalone window sat complete in the same array. APOLLOHOSP at
  // 2020-01-31 is the worked example — con is missing only Mar-2018, std holds all eight.
  // What this does NOT do is switch basis wholesale. The consolidated result is kept for
  // everything it could answer (yoy, base, streak, resultDate) and standalone fills ONLY the
  // specific fields con left null. (Sync: stock-backtest.html profitMetrics.)
  // ★ MEASURED COST, recorded so nobody has to rediscover it: over the 36,891 stock-months where
  // BOTH bases resolve, std and con TTM growth agree in SIGN only 86.9% of the time (median gap
  // 6.9 growth points, p90 125.5). So ~1 in 8 substituted cells will pass a `profitTTM > 0`
  // filter that consolidated would have failed. On the user's own 12 affected tracked strategies
  // this moved CAGR by -10.4pp to +1.4pp over 2020-01..2026-06; 18 unaffected strategies moved by
  // exactly zero. Adopted 2026-08-12 on the user's explicit call, after that measurement.
  let _pmPending = null;
  // 'conOnly' = consolidated slots, no std fill-in (coverage measurement only — see profitAt).
  // With a single [[3,4]] try the partial-pending path still behaves: a con pass that answered
  // yoy but not ttm/accel stashes _pmPending, the loop ends, and the partial con result is
  // returned — exactly "pure con": the missing fields stay null instead of borrowing std.
  // Dead-con guard: same rule as profitAt — a con series whose latest visible quarter trails
  // standalone's by >12 months is skipped, not paired years-stale (BANDHANBNK, quantmac v2).
  const tries = basis === 'std' ? [[1, 2]] : basis === 'conOnly' ? [[3, 4]] : _conFreshEnough(arr, dateInt) ? [[3, 4], [1, 2]] : [[1, 2]];
  const fm = fundMonthsFor(sym);   // null for a stock with no proven half-year row: every line below behaves as before (§198)
  for (const [ni, ai] of tries) {
    // ann > 0, not != null — see profitAt above (0 = date-unknown sentinel, runbook §15/§91).
    let ci = -1; for (let i = arr.length - 1; i >= 0; i--) { if (arr[i][ni] != null && arr[i][ai] > 0 && arr[i][ai] <= dateInt) { ci = i; break; } }
    if (ci < 0) continue;
    if (daysBetweenInt(dateInt, arr[ci][0]) > RESULT_MAX_AGE_DAYS) continue;   // §220b staleness cap (a stale con falls through to std)
    const npAt = qe => { const q = arr.find(x => x[0] === qe); return (q && q[ni] != null) ? q[ni] : null; };
    // like for like (§198): a row against the row a year earlier only when both are of the same known length — quarter
    // vs quarter, half vs half (GICL's Sep-2025 quarter against its Apr–Sep 2024 half is no growth figure)
    const yoyOf = q => { if (fm) { const L = fm.len(q[0]); if (!L || fm.len(q[0] - 10000) !== L) return null; }
      const c = q[ni], b = _rbBase(sym, q[0], q[0] - 10000, ni, c, npAt(q[0] - 10000)); return (c != null && b != null && b !== 0) ? (c - b) / Math.abs(b) * 100 : null; };
    const cur = arr[ci], yoy = yoyOf(cur);
    if (yoy == null) continue;
    const base = _rbBase(sym, cur[0], cur[0] - 10000, ni, cur[ni], npAt(cur[0] - 10000));
    // Quarter-ends are quantized to Mar/Jun/Sep/Dec, so monthIdx steps by exactly 3 per quarter.
    // accel and streak below step by CALENDAR quarter (monthIdx-3), NOT by array index: arr[ci-1]
    // is the previous ROW, which silently skips a quarter our data never captured (the same class
    // the TTM guard above closes; measured 2026-09-01, accel 1,516 cells/810 syms, streak 495/330).
    const monthIdx = d => Math.floor(d / 10000) * 12 + Math.floor(d / 100) % 100;
    let accel = null; { const pq = arr.find(x => monthIdx(x[0]) === monthIdx(cur[0]) - 3 && x[ni] != null);
      if (pq) { const py = yoyOf(pq); if (py != null) accel = yoy - py; } }
    let ttm = null;
    if (fm) {   // §198: the rows that cover EXACTLY the latest 12 months, and the 12 before — see _tile12
      const byQ = new Map(); for (const q of arr) if (!byQ.has(q[0])) byQ.set(q[0], q);   // first row per quarter-end, as npAt
      const has = e => byQ.has(e), val = e => { const q = byQ.get(e); return (q && q[ni] != null) ? q[ni] : null; };
      const val0 = e => _rbBase(sym, e + 10000, e, ni, val(e + 10000), val(e));   // a prior-year row: its restated figure (§214b)
      const sumW = (w, vf) => { if (!w) return null; let t = 0;
        for (const s of w) { const v = typeof s === 'number' ? vf(s) : ((a, b) => (a == null || b == null) ? null : a - b)(vf(s.h), vf(s.q));
          if (v == null) return null; t += v; } return t; };
      const w1 = _tile12(has, fm.len, fm.q3, cur[0]), s1 = sumW(w1, val), s0 = w1 ? sumW(_tile12(has, fm.len, fm.q3, _qBack(cur[0], 12)), val0) : null;
      if (s1 != null && s0 != null) ttm = s0 !== 0 ? (s1 - s0) / Math.abs(s0) * 100 : null;
    } else { let ok = true, last4 = [], prev4 = [];
      for (let k = 0; k < 4; k++) { const q = arr[ci - k]; const v = q ? q[ni] : null; if (v == null) { ok = false; break; } last4.push(v); }
      // last4 is 4 ARRAY-adjacent rows, not 4 CALENDAR-adjacent quarters — a quarter our data never
      // captured is silently stepped over, so the "4Q vs prior 4Q" window can quietly widen past 12
      // months (external cross-validation, 2026-08-20, 24 trades: e.g. TCS 2011-01 summed
      // 2008-09-30..2010-12-31, not a true trailing year). An earlier version of this guard only
      // checked the endpoint span (ci vs ci-3), which passes a DUPLICATE qe row silently: 4
      // symbols (SUNPHARMA/CARBORUNIV/APOLLOTYRE/ADVANTA) carry a split std/con row pair for the
      // same quarter-end, and when both land in the window the endpoint distance still reads 9
      // months while one quarter is double-counted and a real one dropped — measured LIVE:
      // APOLLOTYRE con TTM was fabricating 81.8% by summing 2014-03-31 twice (found in review,
      // 2026-08-20, 17 reachable instances / 2 symbols). Checking every PAIRWISE gap closes both
      // failure modes at once: quarter-ends are quantized to Mar/Jun/Sep/Dec, so 4 truly
      // consecutive quarters step by EXACTLY 3 months each, never more (a gap) or less (a dupe).
      if (ok) { for (let k = 0; k < 3; k++) { if (monthIdx(arr[ci - k][0]) - monthIdx(arr[ci - k - 1][0]) !== 3) { ok = false; break; } } }
      if (ok) for (let k = 0; k < 4; k++) { const q = arr[ci - k], v = _rbBase(sym, q[0], q[0] - 10000, ni, q[ni], npAt(q[0] - 10000)); if (v == null) { ok = false; break; } prev4.push(v); }
      if (ok) { const s1 = last4.reduce((a, b) => a + b, 0), s0 = prev4.reduce((a, b) => a + b, 0); ttm = s0 !== 0 ? (s1 - s0) / Math.abs(s0) * 100 : null; } }
    // Consecutive +YoY quarters walked by CALENDAR (mi-=3), breaking on a missing quarter too — an
    // array walk counts a "streak" straight across a gap. (Sync: stock-backtest.html)
    // e15: the walk records WHY it stopped. A stop on a quarter with NO evidence (row or year-ago
    // base missing → y == null) makes con's count a LOWER BOUND, not the streak — names whose con
    // column starts Mar-2025 read streak=1 from the May-2026 screen (HOMEFIRST 19→1, GVT&D 16→1)
    // and failed "≥2" that both bases actually pass. A stop on a real ≤0 YoY is con's answer, kept.
    let streak = 0, brokeOnMissing = false; for (let mi = monthIdx(cur[0]); ; mi -= 3) { const q = arr.find(x => monthIdx(x[0]) === mi); const y = q ? yoyOf(q) : null; if (y != null && y > 0) streak++; else { brokeOnMissing = (y == null); break; } }
    // con answered, but not completely -> stash it and let std try. `ni === 3` gates this to the
    // consolidated pass, so a std-only request can never fall through to anything.
    if ((ttm == null || accel == null || brokeOnMissing) && ni === 3) { _pmPending = { yoy, base, accel, ttm, streak, brokeOnMissing, resultDate: cur[ai] }; continue; }
    if (_pmPending) { const p = _pmPending; _pmPending = null;
      // con wins every field it filled; std supplies only the ones con left null — and, when con's
      // streak walk broke on missing evidence, the LONGER standalone streak (quantmac walk-back
      // 2026-09-02, FIX-1 A/B on the N=20 d52 strategy 2009→2026: CAGR 13.29→13.96, maxDD −75.28→−74.55,
      // 33/212 baskets change, May-2026 basket = quantmac 20/20; 'conOnly' and 'std' requests are
      // untouched — runbook §121). (Sync: stock-backtest.html)
      return { yoy: p.yoy, base: p.base, resultDate: p.resultDate,
               streak: p.brokeOnMissing ? Math.max(p.streak, streak) : p.streak,
               accel: p.accel != null ? p.accel : accel,
               ttm: p.ttm != null ? p.ttm : ttm }; }
    return { yoy, base, accel, ttm, streak, resultDate: cur[ai] };
  }
  // con answered partially and std could not be reached — keep the con result (marker dropped)
  return _pmPending ? { yoy: _pmPending.yoy, base: _pmPending.base, accel: _pmPending.accel, ttm: _pmPending.ttm, streak: _pmPending.streak, resultDate: _pmPending.resultDate } : null;
}
// postDrift = (price / priceAt(lastResultDate) - 1) * 100 — it consumes ONLY the announce date,
// never the YoY. profitMetrics() bails on `yoy == null`, which threw resultDate away with it, so a
// stock whose year-ago quarter we simply don't hold was dropped from a postDrift screen for a
// reason the factor does not depend on (12,801 screen-rows, runbook §91g). Resolved separately here;
// profitYoyPct/accel/TTM/streak and their basis-fallback keep the old behaviour exactly.
// Takes the LATEST real announce date across the bases in play, not the first basis that has one:
// the earnings EVENT is basis-agnostic (one filing), and the two bases print different dates on
// 3.5% of rows / 7.6% of symbols (measured 2026-08-12) where con-first would return a stale date.
// ann > 0, not != null — 0 is the date-unknown sentinel (§15/§91c). (Sync: stock-backtest.html)
function lastResultDate(sym, dateInt, basis) {
  const arr = fundFor(sym); if (!arr || !arr.length) return null;
  // 'conOnly': consolidated announce dates only (coverage measurement only — see profitAt)
  const tries = basis === 'std' ? [[1, 2]] : basis === 'conOnly' ? [[3, 4]] : [[3, 4], [1, 2]];
  let best = null;
  for (const [ni, ai] of tries) {
    for (let i = arr.length - 1; i >= 0; i--) {
      const q = arr[i];
      // §220b: the basis's latest visible row counts only while it is current (older rows are staler still)
      if (q[ni] != null && q[ai] > 0 && q[ai] <= dateInt) { if (daysBetweenInt(dateInt, q[0]) <= RESULT_MAX_AGE_DAYS && (best == null || q[ai] > best)) best = q[ai]; break; }
    }
  }
  return best;
}
async function loadFund() {
  if (Object.keys(FUND).length) return;
  try { FUND = await (await fetch('./sf_fundamentals.json')).json(); } catch (e) { console.warn('no fundamentals data', e); FUND = {}; }
  foldFundAliases();
  await loadFundMonths();   // proven half-year rows (§198) — absent file = every row a quarter, the old behaviour
  await loadFundRbase();    // restated comparative bases (§214b) — absent file = the stored bases, the old behaviour
}
// Merge renamed tickers' fundamentals under the CURRENT key — the same fold loadShp() already does
// for shareholding. fundFor() resolves OLD->new, which covers a series still keyed by the old name;
// once the price build stitches the old tape into the current key (update_sf_data MANUAL_MERGE /
// SEAM_MERGES, DATA_RUNBOOK §105) the engine only ever asks for the NEW key, and the quarters filed
// under the old name (CASTROL 24, COLGATE 26, HIMACHLFUT 36, SUPPETRO 68 … measured 2026-08-23)
// would go dark for every profit screen. Same quarter on both keys: the OLD row wins (§30 step 4 —
// those carry the true announce dates; new-key rows are IPO-base backfills) unless it has no PAT.
// (Sync: stock-backtest.html foldFundAliases.)
function foldFundAliases() {
  for (const old in FUND_ALIAS) {
    if (!FUND[old]) continue;
    const nw = FUND_ALIAS[old], by = {};
    (FUND[nw] || []).forEach(r => { by[r[0]] = r; });
    FUND[old].forEach(r => { const cur = by[r[0]]; if (!cur || r[1] != null || cur[1] == null) by[r[0]] = r; });
    FUND[nw] = Object.values(by).sort((a, b) => a[0] - b[0]);
  }
}

// ---- Shareholding pattern: point-in-time FII/DII holding % (quarterly SHP filings) ----
// SHPD = { SYM: [ [qEndYYYYMMDD, fii%, dii%, subYYYYMMDD], ... sorted by qEnd ] } — sub is the
// filing's ACTUAL submission date; a quarter is only visible once filed (no look-ahead).
// Keep in sync with stock-backtest.html (self-contained copy). Data: docs/shp_engine.json (runbook §22d).
let SHPD = {};
const SHP_FIELDS = new Set(['fiiPct', 'fiiChgPp', 'diiPct', 'diiChgPp', 'promPct', 'promChgPp', 'mfPct', 'mfChgPp']);
function needsShp(cfg) { return SHP_FIELDS.has(cfg.sortBy) || (cfg.filters || []).some(f => SHP_FIELDS.has(f.field)); }
// §142d (2026-09-22): pre-2014 shareholding visibility is a convention (qe+28d, see loadShp). A run that screens on a
// shareholding factor with an effective start before 2014-01-01 carries this note in its result (r.shpNote) so every
// consumer can say so on screen. (Sync: stock-backtest.html)
const SHP_CONVENTION_NOTE = "Shareholding factors before 2014 use a filing-date CONVENTION, not measured dates: each quarter's pattern is treated as public 28 days after quarter-end (no exchange timestamps exist for 2013 and earlier; real dates cover 99% of filings from 2014). In the years that can be measured, 1–13% of filings became public later than day 28, so a few percent of pre-2014 FII/DII/promoter/MF reads may be seen a little before the market could. Runbook §142d.";
function shpConventionNote(cfg, effStart) { return (needsShp(cfg) && String(effStart || cfg.start || '') < '2014-01-01') ? SHP_CONVENTION_NOTE : null; }
// §220 SHAREHOLDING-ONLY successors (old -> survivor), folded by loadShp() AFTER FUND_ALIAS. An amalgamation that issued the
// survivor's shares to the old company's holders carries the HOLDERS over while the listed security, its price tape and
// its accounts stay apart, so the link cannot live in FUND_ALIAS: membersAsOf would resolve a roster name to a tape with
// no bars in its era, foldFundAliases' OLD-row-wins would overwrite the survivor's own quarters, stock.html would
// redirect the old company's page. Here it only gives the survivor's first (listing) pattern the predecessor's last
// pattern to measure its change against (shpAt's EVENT-row rule) — before §220 that base was DHFL's Jun-2021 pattern,
// through the legal-entity alias DHFL -> PIRAMALFIN.
// PEL -> PIRAMALFIN: Piramal Enterprises merged into Piramal Finance (formerly Piramal Capital & Housing Finance, the
// DHFL legal entity), 1 PIRAMALFIN share per PEL share (PEL's 2024-05-08 filing), record date 2025-09-23; NSE's
// PREV_CLOSE on PIRAMALFIN's first session (07-Nov-2025) is PEL's last close, 1124.20. (Sync: stock-backtest.html)
const SHP_ALIAS = { 'PEL': 'PIRAMALFIN' };
// §220b: FUND_ALIAS keys that loadShp() must NOT fold. RDEL is an NSE rename (Reliance Defence -> Reliance Naval -> Swan
// Defence), but shp_engine.json's RDEL key holds BSE 544640 Riddhi Display Equipments Ltd (ISIN INE1DKT01011) — the same
// ticker on the other exchange (§197, docs/bse_alias_collisions.json). Folded, its Mar-2026 pattern (promoter 71.43,
// sub 2026-04-20) became SWANDEF's "re-filing": SWANDEF screened on Riddhi's holdings for 61 sessions (2026-04-20..07-16)
// and measured its Jun-2026 change against them for 55 more. The alias still serves the roster/profit lookups (an NSE
// fact); only the shareholding fold skips it.
// §220c: the set is EVERY §197 collision ticker (docs/bse_alias_collisions.json; check_fund_alias.py fails CI if they drift).
// Measured 2026-10-06: 8 of the other 11 are FUND_ALIAS keys whose shp_engine.json rows are the BSE company's (each quarter
// differs from the target's own), and the fold served them as re-filings — 3,788 bar days on 6 live stocks: ADROITINFO
// 1,247 (Colorchips), WORTHPERI 747 (Worth Investment), DVL 601 (Dipna Pharmachem; promoter 9.13 for 75.0), CNL 571
// (Creative Castings), AJMERA 372 (Shree Marutinandan), AGI 250 (Hemant Surgical; DII 10.73 for 2.25); 184 month-end cells,
// none a Nifty 500 member. ARVINDREM / ELAND (no bars in that era) and AZTEC / BCCL / MIL (not FUND_ALIAS keys) moved
// nothing; listed so a future alias cannot re-open the leak. (Sync: stock-backtest.html)
const SHP_FOLD_SKIP = new Set(['ARL', 'AZTEC', 'BCCL', 'COLORCHIPS', 'CREATIVE', 'DPL', 'HSIL', 'MIL', 'MUDRA', 'RDEL', 'SHREE', 'WORTH']);
async function loadShp() {
  if (Object.keys(SHPD).length) return;
  try { SHPD = await (await fetch('./shp_engine.json')).json(); } catch (e) { console.warn('no shareholding data', e); SHPD = {}; return; }
  // merge renamed tickers' eras under the CURRENT key (filings were made under the old name then), then the §220
  // shareholding-only successors — last, so a successor receives its predecessor's whole folded era
  for (const [old, nw] of Object.entries(FUND_ALIAS).filter(([o]) => !SHP_FOLD_SKIP.has(o)).concat(Object.entries(SHP_ALIAS))) {
    if (!SHPD[old]) continue;
    const by = {};
    // A DATED row always beats an UN-DATED one (sub 99999999 = no evidenced visibility date;
    // a plain `q[3] > cur[3]` would let the sentinel win the collision and blind the cell).
    // §142k: a quarter may carry TWO rows — the original filing and a later re-filing with its own visibility date
    // (same qe, later sub). Key the merge by qe|sub so a revision row survives; the dated-beats-undated rule still
    // collapses the SAME filing seen under both keys.
    (SHPD[nw] || []).concat(SHPD[old]).forEach(q => { const k = q[3] === 99999999 ? String(q[0]) : q[0] + '|' + q[3]; const cur = by[k] || by[String(q[0])]; if (!cur) { by[k] = q; return; }
      const qU = q[3] === 99999999, cU = cur[3] === 99999999;
      if (cU && !qU) { delete by[String(q[0])]; by[k] = q; } });
    SHPD[nw] = Object.values(by).sort((a, b) => (a[0] - b[0]) || (a[3] - b[3]));
  }
  // +28d FALLBACK for rows STILL un-dated after §105's recovery (essentially pre-2014):
  // visibility = quarter-end + 28 calendar days. MEASURED twice over (runbook §120):
  // (1) lag: ≤28d covers ~99.3% (2014) / ~87% (2015) of the era's own dated filings vs
  //     91% / 74% at the legal 21d — the undated remainder plausibly skews later still,
  //     so a late floor understates returns instead of inventing look-ahead;
  // (2) calendar: day 28 is STRICTLY BEFORE every screen these stamps can ever meet —
  //     the earliest month-end trading day across ALL 56 Jan/Apr/Jul/Oct screens of
  //     2003-2016 (a closed census, majority-of-8 calendar, incl. the Sat-29-Apr-2006
  //     special session) is day 29. (Chosen when the 15:30 gate was in force, so a
  //     clockless date could never land ON a screen; under the §149 midnight rule a
  //     same-day date would simply count — 28 stays as the measured late floor.)
  // Stamped AFTER the alias merge so dated-beats-undated collision preference above
  // still sees the raw sentinel; a recovered real date arrives already-dated from the
  // feed and is never touched here.
  for (const sym in SHPD) for (const q of SHPD[sym]) if (q[3] === 99999999) q[3] = qePlus28(q[0]);
  // §142k: rows ordered by (qe, sub) — shpAt walks from the end, so a quarter's re-filing is taken once ITS date is
  // reached and the original serves before that (values and date always from the same document).
  for (const sym in SHPD) SHPD[sym].sort((a, b) => (a[0] - b[0]) || (a[3] - b[3]));
}
function qePlus28(qe) { const d = new Date(Date.UTC(Math.floor(qe / 10000), Math.floor(qe / 100) % 100 - 1, qe % 100)); d.setUTCDate(d.getUTCDate() + 28); return d.getUTCFullYear() * 10000 + (d.getUTCMonth() + 1) * 100 + d.getUTCDate(); }
function prevQeInt(qe) { let y = Math.floor(qe / 10000), m = Math.floor(qe / 100) % 100 - 3; if (m <= 0) { y--; m += 12; } return y * 10000 + m * 100 + { 3: 31, 6: 30, 9: 30, 12: 31 }[m]; }
// A row dated anything other than a March/June/September/December quarter end is an EVENT-driven
// SHP (capital change / SAST) merged in by §22k — same shape, but no calendar-previous quarter.
function isQuarterEnd(d) { return ({ 3: 31, 6: 30, 9: 30, 12: 31 }[Math.floor(d / 100) % 100] || 0) === d % 100; }
// ⚠️ UN-DATED ROWS (SW-1 2026-08-30 → §120 2026-08-31): a row with no MEASURED visibility
// date is served with sub = 99999999 by build_engine_feed (fetch_shareholding.py). Real dates
// exist from Jan-2014 (BSE announcement stream) and Mar-2016 (SHPQNewFormat) — see
// shp_sub_dates.json + PLAN_SHP_DATES.md / runbook §105. Rows STILL sentinel after that
// (essentially pre-2014) get the measured-conservative qe+28d visibility stamped at load
// (§120, see loadShp) — so early-era DII/FII screens invest on a disclosed, late-biased
// approximation instead of holding nothing; recovered real dates always take precedence.
// §154 (2026-09-24): a shareholding row is served only while it is CURRENT. SEBI requires a pattern within
// 21 days of every quarter-end, so a row whose quarter-end is more than SHP_MAX_AGE_DAYS before the screen
// date means the company stopped filing (delisted / suspended) or the store has a hole — either way the
// value is not knowledge of that day. Without this cap OSWALGREEN's Dec-2003 row was served for 79 month-ends
// 2009-15 and CONSOFINVT's Mar-2008 row for 11 (Quantmac reconciliation, runbook §154). 400 d = four
// quarters + a late-filing allowance; a null factor drops the stock from the screen (documented behaviour).
const SHP_MAX_AGE_DAYS = 400;
function daysBetweenInt(a, b) {   // a, b as YYYYMMDD ints -> a minus b in days
  const d = x => Date.UTC(Math.floor(x / 10000), Math.floor(x / 100) % 100 - 1, x % 100);
  return Math.round((d(a) - d(b)) / 86400000);
}
// §220c (user 2026-10-06, "blank the first change after a gap"): an EVENT row (below) measures its change against the
// latest already-visible reading — but not across a GAP. A gap = a calendar quarter between that reading and this row whose
// pattern was already more than SHP_GAP_GRACE_DAYS overdue on the day this row became public (cur[3]): the company was
// away (delisted, suspended, relisted under a new symbol) or the store has a hole. Judged on the row's own public date, so
// no future knowledge and no flip from month to month; a quarter merely filed late is not a gap — 90 d clears 99% of first
// filings 2014-26 (measured on shp_engine.json). The quarter-end path below already breaks on any missing quarter. Before
// this, HEXT's Feb-2025 listing pattern measured FII +7.36 / DII +8.65 / promoter −16.45 pp against HEXAWARE's Sep-2020
// pattern, 4.4 years earlier. Measured: 474 month-end cells blank (53 symbols, none a Nifty 500 member), all 52 saved
// strategies unchanged; PIRAMALFIN's listing pattern still measures against PEL's (§220, no quarter overdue). (Sync: stock-backtest.html)
const SHP_GAP_GRACE_DAYS = 90;
function nextQeAfter(d) {   // the first calendar quarter-end strictly after YYYYMMDD d
  let y = Math.floor(d / 10000), m = Math.ceil((Math.floor(d / 100) % 100) / 3) * 3;
  const end = (yy, mm) => yy * 10000 + mm * 100 + { 3: 31, 6: 30, 9: 30, 12: 31 }[mm];
  let q = end(y, m); if (q <= d) { m += 3; if (m > 12) { m = 3; y++; } q = end(y, m); }
  return q;
}
function shpGapBefore(base, cur) {   // when cur became public (cur[3]), a quarter between base and cur was already overdue
  const q1 = nextQeAfter(base[0]);
  return q1 < cur[0] && daysBetweenInt(cur[3], q1) > SHP_GAP_GRACE_DAYS;
}
function shpAt(sym, dateInt) {
  const arr = SHPD[sym] || (FUND_ALIAS[sym] ? SHPD[FUND_ALIAS[sym]] : null); if (!arr || !arr.length) return null;
  let ci = -1; for (let i = arr.length - 1; i >= 0; i--) { if (arr[i][3] <= dateInt) { ci = i; break; } }
  if (ci < 0) return null;
  const cur = arr[ci];
  if (daysBetweenInt(dateInt, cur[0]) > SHP_MAX_AGE_DAYS) return null;   // §154 staleness cap
  // QoQ change vs the CALENDAR-previous quarter only (gaps break it), and NEVER across the
  // Sep-2022 SEBI format change (DR blocks were reclassified into FII/DII — not a stake change).
  // rows are [qe, fii, dii, sub, prom, mf] (prom/mf added 2026-09-06); prom/mf may be null (mf None
  // pre-2006) so their deltas are guarded — an unguarded null-minus-number is NaN, which typeof calls
  // a number and would sneak past fieldVal's numeric gate.
  let dfii = null, ddii = null, dprom = null, dmf = null;
  const setDeltas = q => {
    dfii = +(cur[1] - q[1]).toFixed(2); ddii = +(cur[2] - q[2]).toFixed(2);
    dprom = (cur[4] != null && q[4] != null) ? +(cur[4] - q[4]).toFixed(2) : null;
    dmf   = (cur[5] != null && q[5] != null) ? +(cur[5] - q[5]).toFixed(2) : null;
  };
  if (cur[0] !== 20220930) {
    if (isQuarterEnd(cur[0])) {
      const pq = prevQeInt(cur[0]);
      // §142k: the previous quarter may hold an original AND a re-filing; walking down from ci meets the re-filing first —
      // use it only if public by the screen date, else fall through to the original (a same-qe row of cur's own quarter
      // never matches pq and is skipped).
      for (let i = ci - 1; i >= 0; i--) { const q = arr[i]; if (q[0] === pq) { if (q[3] <= dateInt) { setDeltas(q); break; } continue; } if (q[0] < pq) break; }
    } else {
      // EVENT row (mid-quarter as-on date, §22k): it has no calendar-previous quarter, so the
      // QoQ walk above would leave the deltas null — and a null factor is FILTERED OUT of the
      // screen, silently dropping the stock from every diiChgPp/fiiChgPp strategy in exactly the
      // month its stake actually moved. Measure the change against the latest ALREADY-VISIBLE
      // reading instead, which is what "change since we last knew" means for an event filing.
      for (let i = ci - 1; i >= 0; i--) { const q = arr[i]; if (q[3] <= dateInt) { if (!shpGapBefore(q, cur)) setDeltas(q); break; } }   // §220c
    }
  }
  return { fii: cur[1], dii: cur[2], prom: cur[4] ?? null, mf: cur[5] ?? null, dfii, ddii, dprom, dmf };
}

function factorsAt(off, cfg) {
  const lookOff = off - 30;   // fixed 1-month window for r.chg (industry-momentum rank + legacy changePercent strategies)
  const members = cfg.indexName ? membersAsOf(cfg.indexName, isoOff(off)) : null;
  const useTech = needsTech(cfg);
  const useFund = needsFund(cfg); const fundDate = useFund ? dateIntOff(off) : 0; const basis = cfg.earnBasis || 'con';
  const useShp = needsShp(cfg); const shpDate = useShp ? dateIntOff(off) : 0;
  // Entry-freshness gate: a symbol with no bar in the last 14 days (28 in the pre-2002 weekly-bar
  // era) is not tradeable at this screen date. priceAt() carries the last bar forward forever, so
  // without this a screen "buys" a series that already died — a renamed/delisted symbol's stale
  // print (MUNJALAUTO entered 2006-06-30 at a close 45 days old, then marked to 0 = phantom -100%).
  // Suspended stocks are excluded only while suspended (couldn't be bought anyway) and re-admitted
  // once bars resume. Daily-era gaps >14d are 0.044% of all bar-transitions (measured 2026-08-11).
  const maxBarAge = off >= dayOff('2002-01-02') ? 14 : 28;   // (Sync: stock-backtest.html)
  const rows = [];
  for (const tkr in SERIES) {
    const m = META[tkr]; if (!m) continue;
    if (m.symbol.includes('DVR')) continue;   // skip differential-voting-rights shares (TATAMTRDVR, JISLDVREQS, …) — a secondary security of a company already in the universe via its ordinary share; avoids double-counting. StockView dedups the same way (members_on drops the DVR, keeps TMPV). The DVR stays in indicesHistory (it WAS a real constituent) but is excluded from screening. (Sync: stock-backtest.html)
    if (members && !members.has(m.symbol)) continue;
    const s = SERIES[tkr]; const li = (s && s.d && s.d.length) ? idxLE(s.d, off) : -1;
    if (li < 0 || off - s.d[li] > maxBarAge) continue;
    const price = priceAt(tkr, off); const p0 = priceAt(tkr, lookOff);
    if (price == null || p0 == null || p0 <= 0) continue;
    if (turnoverAt(tkr, off) < cfg.mcapFloor) continue;   // point-in-time daily turnover floor
    const hl = hl52(tkr, off); if (!hl) continue;
    const r = { tkr, sym: m.symbol, name: m.name, ind: (m.industry || m.sector || 'Other'),
      price, chg: (price / p0 - 1) * 100, rsi: rsi14(tkr, off),
      // Trendlyne convention: POSITIVE distance below the 52w high (high 100, price 95 -> 5)
      d52: (hl.hi - price) / hl.hi * 100, d52low: (price - hl.low) / hl.low * 100,
      mcap: m.mcap, histMcap: 0 };
    if (useTech) Object.assign(r, computeTech(tkr, off, price));   // extended technical factors
    if (useFund) { const pf = profitMetrics(m.symbol, fundDate, basis);
      r.profitYoyPct = pf ? pf.yoy : null; r.profitBase = pf ? pf.base : null;
      r.profitAccel = pf ? pf.accel : null; r.profitTTM = pf ? pf.ttm : null; r.profitStreak = pf ? pf.streak : null;
      // postDrift resolves its own result date — NOT pf.resultDate, which is null whenever the
      // year-ago quarter is missing even though the drift itself never uses it (§91g).
      const rd = lastResultDate(m.symbol, fundDate, basis);
      if (rd) { const ds = '' + rd, ro = dayOff(ds.slice(0, 4) + '-' + ds.slice(4, 6) + '-' + ds.slice(6, 8)); const pr = priceAt(tkr, ro); r.postDrift = (pr != null && pr > 0) ? (price / pr - 1) * 100 : null; } else r.postDrift = null; }
    if (useShp) { const sh = shpAt(m.symbol, shpDate);
      r.fiiPct = sh ? sh.fii : null; r.fiiChgPp = sh ? sh.dfii : null;
      r.diiPct = sh ? sh.dii : null; r.diiChgPp = sh ? sh.ddii : null;
      r.promPct = sh ? sh.prom : null; r.promChgPp = sh ? sh.dprom : null;
      r.mfPct = sh ? sh.mf : null; r.mfChgPp = sh ? sh.dmf : null; }
    rows.push(r);
  }
  const byInd = {}; rows.forEach(r => { (byInd[r.ind] = byInd[r.ind] || []).push(r.chg); });
  const indAvg = Object.entries(byInd).map(([k, v]) => [k, v.reduce((a, b) => a + b, 0) / v.length]).sort((a, b) => b[1] - a[1]);
  const indRankMap = {}; indAvg.forEach(([k], i) => { indRankMap[k] = Math.min(10, 1 + Math.floor(i / Math.max(1, indAvg.length / 10))); });
  rows.forEach(r => { r.indRank = indRankMap[r.ind] || 10; });
  // Quality-Momentum composite: cross-sectional z-scores of TTM profit growth (+), 12m return (+), volatility (−).
  if (cfg.sortBy === 'composite' || (cfg.filters || []).some(f => f.field === 'composite')) {
    const zAssign = (key, sign) => { const v = rows.map(r => r[key]).filter(x => typeof x === 'number' && isFinite(x));
      if (v.length < 5) { rows.forEach(r => r['_z_' + key] = null); return; }
      const mean = v.reduce((a, b) => a + b, 0) / v.length, sd = Math.sqrt(v.reduce((a, b) => a + (b - mean) ** 2, 0) / v.length) || 1;
      rows.forEach(r => { const x = r[key]; r['_z_' + key] = (typeof x === 'number' && isFinite(x)) ? sign * (x - mean) / sd : null; }); };
    zAssign('profitTTM', 1); zAssign('ret12m', 1); zAssign('vol', -1);
    rows.forEach(r => { const a = r['_z_profitTTM'], b = r['_z_ret12m'], c = r['_z_vol']; r.composite = (a != null && b != null && c != null) ? (a + b + c) : null; });
  }
  return rows;
}
function fieldVal(r, f) {
  switch (f) { case 'changePercent': return r.chg; case 'rsi': return r.rsi; case 'd52': return r.d52; case 'd52_low_pct': return r.d52low; case 'indRank': return r.indRank; case 'mcap': return r.mcap; case 'hist_mcap': return r.histMcap; case 'profitYoyPct': return r.profitYoyPct; case 'profitBase': return r.profitBase; }
  return (f in r && typeof r[f] === 'number') ? r[f] : null;   // extended tech factors stored under their own key
}
function passFilters(r, filters) {
  for (const f of (filters || [])) { let x = fieldVal(r, f.field); if (x == null) return false;
    if (typeof x === 'number') x = Math.round(x * 1e6) / 1e6;   // kill sub-1e-6 float noise so exact-boundary ties (e.g. 10.0000000002 -> 10) pass <=/>= filters (keep in sync with stock-backtest.html)
    if (!(f.op === '>' ? x > f.val : f.op === '>=' ? x >= f.val : f.op === '<' ? x < f.val : f.op === '<=' ? x <= f.val : x === f.val)) return false; }
  return true;
}
// ranked candidate list as of a date (top cfg.topN = picks, the rest = "also qualifying")
function screenAsOf(cfg, dateStr) {
  _histGuard(dateStr);   // a screen at a pre-2020 date needs the deep parts loaded first
  const off = dayOff(dateStr);
  let rows = factorsAt(off, cfg).filter(r => r.rsi != null && passFilters(r, cfg.filters));
  rows = rows.filter(r => fieldVal(r, cfg.sortBy) != null);   // can't rank on a missing factor (e.g. no earnings yet)
  rows.sort((a, b) => { const x = fieldVal(a, cfg.sortBy), y = fieldVal(b, cfg.sortBy); return cfg.dir === 'high' ? y - x : x - y; });
  return rows;
}
// turn ranked picks into a whole-share buy basket for a given capital
function allocateBasket(picks, capital) {
  const per = capital / (picks.length || 1);
  let deployed = 0;
  const rows = picks.map(r => { const shares = Math.floor(per / r.price); const alloc = shares * r.price; deployed += alloc; return { ...r, shares, alloc }; });
  return { rows, deployed, cash: capital - deployed };
}
// buy top-N once at `start`, hold unchanged to `end` (equal-weight; a delisted holding stays valued at its last traded close)
function computeHold(cfg, start, end, capital) {
  _histGuard(start);
  const picks = screenAsOf(cfg, start).slice(0, cfg.topN);
  const endOff = dayOff(end);
  const per = capital / (picks.length || 1);
  const rows = picks.map(r => {
    const units = per / r.price; const ep = markPrice(r.tkr, endOff);
    const endPrice = (ep == null ? r.price : ep); const endVal = units * endPrice;
    return { sym: r.sym, entryPrice: r.price, endPrice, retPct: (endPrice / r.price - 1) * 100, startVal: per, endVal };
  });
  const startVal = per * picks.length, endVal = rows.reduce((a, b) => a + b.endVal, 0);
  return { rows, startVal, endVal, retPct: startVal > 0 ? (endVal / startVal - 1) * 100 : 0,
           cash: capital - startVal };
}

/* ---- the backtester ---- */
function simulate(cfg) {
  // Membership clamp: a universe cannot be screened before its first snapshot (see lastSnap).
  // NEVER mutate cfg — bt-identity.js fingerprints it, so changing cfg.start here would fork a
  // saved strategy's identity and duplicate it. Use a local effective start instead.
  const _msStart = cfg.indexName ? membershipStart(cfg.indexName) : null;
  const _start = (_msStart && cfg.start < _msStart) ? _msStart : cfg.start;
  const membershipNote = (_start !== cfg.start)
    ? (cfg.indexName === '__FNO__' ? 'F&O' : cfg.indexName) + ' membership is only known from ' +
      _msStart + ' — backtest starts there, not ' + cfg.start + '.'
    : null;
  if (membershipNote) console.warn('[backtest]', membershipNote);
  const shpNote = shpConventionNote(cfg, _start);
  _histGuard(_start);   // LOUD failure beats silently backtesting years with no bars loaded
  const months = monthsBetween(_start, cfg.end);
  // Rebalance on the LAST TRADING DAY <= the calendar month-end (a month-end can fall on a weekend/holiday).
  // Standard/NSE 52w hi/lo = trailing 365d from the last TRADING day; anchoring the window on the raw calendar
  // date while pricing off the last trading day can drop a genuine 52w low just outside the calendar window.
  // Snap so price AND the 52w window share one trading-day anchor. (Keep in sync with stock-backtest.html.)
  const _tdset = new Set();
  for (const _r of ['RELIANCE', 'TCS', 'HDFCBANK', 'INFY', 'ICICIBANK', 'ITC', 'SBIN', 'LT']) { const _s = SERIES[_r]; if (_s && _s.d) for (const _o of _s.d) _tdset.add(_o); }
  const _td = [..._tdset].sort((a, b) => a - b);
  const snapTD = o => { if (!_td.length) return o; const i = idxLE(_td, o); return i < 0 ? o : _td[i]; };
  const N = cfg.topN;
  let pos = {}, cash = 0, started = false; const equity = [], rebs = [], trades = []; let entryInfo = {}, lastRebVal = cfg.capital, monthsSinceReb = 1e9, latest = [], latestCash = 0;
  const mark = off => { let v = cash; for (const t in pos) { const p = markPrice(t, off); if (p != null) v += pos[t] * p; } return v; };
  const SHORT = { changePercent: 'Chg%', rsi: 'RSI', d52: '52wHi%', d52_low_pct: '52wLo%', indRank: 'IndRank', mcap: 'Mcap', hist_mcap: 'HMcap', profitYoyPct: 'NP-YoY%', profitBase: 'NP-base' };
  const fLabel = SHORT[cfg.sortBy] || FIELD_LABEL[cfg.sortBy] || cfg.sortBy;
  // columns to surface in the rebalance log = the sort field + every active filter field (deduped, in order)
  const dispFields = [...new Set([cfg.sortBy, ...(cfg.filters || []).map(f => f.field)])];
  const dispCols = dispFields.map(f => ({ field: f, label: SHORT[f] || FIELD_LABEL[f] || f }));
  for (let mi = 0; mi < months.length; mi++) {
    const md = months[mi], off = snapTD(dayOff(md));
    const mv = started ? mark(off) : cfg.capital;
    equity.push([md, mv]);
    monthsSinceReb++;
    // ⚠️ END-DATE REBALANCE GUARD (StockView R5 F-03, 2026-08-30): monthsBetween() pins its LAST
    // entry to cfg.end itself, so without this guard the loop re-screens and OPENS a fresh basket
    // ON the backtest end date — positions with entryDate == exitDate == end, zero holding period,
    // zero return, padding the trade list and pick breadth (measured: 7 zero-length entries + a
    // full 20-name re-screen at 2026-08-20 on the high-mdd6 recon strategy). The end date only
    // MARKS equity (above) and CLOSES open positions (post-loop, held:true) — it never opens.
    // mi>0 keeps the degenerate single-entry window (start==end month) behaving as before.
    // (Sync: stock-backtest.html carries the same guard.)
    const isReb = ((mi === 0) || (monthsSinceReb >= cfg.freq)) && !(mi === months.length - 1 && mi > 0);
    if (isReb) {
      let rows = factorsAt(off, cfg).filter(r => r.rsi != null && passFilters(r, cfg.filters));
      rows = rows.filter(r => fieldVal(r, cfg.sortBy) != null);   // can't rank a stock on a factor it's missing (keep in sync with stock-backtest.html)
      rows.sort((a, b) => { const x = fieldVal(a, cfg.sortBy), y = fieldVal(b, cfg.sortBy); return cfg.dir === 'high' ? y - x : x - y; });
      const target = rows.slice(0, N); const tmap = {}; target.forEach(r => tmap[r.tkr] = r); const tset = new Set(target.map(r => r.tkr));
      for (const t of Object.keys(pos)) { if (!tset.has(t)) { const e = entryInfo[t]; if (e) { const mp = markPrice(t, off); const xp = (mp == null ? e.price : mp);
        trades.push({ sym: META[t].symbol, entryDate: e.date, exitDate: md, entryPrice: e.price, exitPrice: xp, retPct: (xp / e.price - 1) * 100, factor: e.factor, rsi: e.rsi, held: false }); }
        delete entryInfo[t]; } }
      const wasEntry = new Set(target.filter(r => !(r.tkr in pos)).map(r => r.tkr));
      if (!started || cfg.method === 'reset') {
        const base = started ? mv : cfg.capital; const per = base / N; pos = {};
        target.forEach(r => { pos[r.tkr] = per / r.price; });
        cash = base - per * target.length; started = true;
      } else {
        const valOf = t => { const p = markPrice(t, off); return p != null ? pos[t] * p : 0; };
        const exits = Object.keys(pos).filter(t => !tset.has(t));
        let proceeds = 0; exits.forEach(t => { proceeds += valOf(t); delete pos[t]; });
        const entries = target.filter(r => !(r.tkr in pos));
        // each EMPTY SLOT (N − winners kept) gets an equal share of ALL available cash; entries fill
        // slots, unfilled slots keep their cash share. per-slot (not per-exit) — fixes over-concentration.
        const openSlots = Math.max(1, N - Object.keys(pos).length);
        let avail = proceeds + cash; const perSlot = avail / openSlots;
        for (const e of entries) { if (perSlot <= 1) break; pos[e.tkr] = perSlot / e.price; avail -= perSlot; }
        cash = Math.max(0, avail);
      }
      for (const r of target) { if (wasEntry.has(r.tkr)) { entryInfo[r.tkr] = { date: md, price: r.price, factor: fieldVal(r, cfg.sortBy), rsi: r.rsi, chg: r.chg }; } }
      const now = mark(off); latestCash = cash;
      const holds = Object.keys(pos).map(t => { const p = markPrice(t, off), v = p ? pos[t] * p : 0, r = tmap[t] || {};
        return { sym: META[t].symbol, ind: (META[t].industry || META[t].sector || 'Other'), wt: now ? v / now * 100 : 0, val: v,
                 isNew: wasEntry.has(t), factor: fieldVal(r, cfg.sortBy), rsi: r.rsi, chg: r.chg, d52: r.d52, mcap: r.mcap,
                 fv: Object.fromEntries(dispFields.map(f => [f, fieldVal(r, f)])) }; }).sort((a, b) => b.wt - a.wt);
      rebs.push({ date: md, val: now, ret: started ? (mv / (lastRebVal || 1) - 1) * 100 : 0, cash, cashWt: now ? cash / now * 100 : 0, nNew: wasEntry.size, holds });
      lastRebVal = mv > 0 ? mv : cfg.capital; monthsSinceReb = 0;
      latest = holds.slice(); latest._cashWt = now ? cash / now * 100 : 0; latest._cash = cash;
    }
  }
  { const lastOff = dayOff(cfg.end); for (const t in entryInfo) { const e = entryInfo[t]; const mp = markPrice(t, lastOff); const xp = (mp == null ? e.price : mp);
    trades.push({ sym: META[t].symbol, entryDate: e.date, exitDate: cfg.end, entryPrice: e.price, exitPrice: xp, retPct: (xp / e.price - 1) * 100, factor: e.factor, rsi: e.rsi, held: true }); } }
  // benchmark (Nifty 50) + Nifty 500 (headline benchmark — the backtest universe); keep in sync with stock-backtest.html
  const bench = []; const startN = nearestNifty(_start);
  if (startN) for (const [d] of equity) { const nv = nearestNifty(d); bench.push([d, nv ? cfg.capital * nv / startN : null]); }
  const bench500 = []; const startN5 = nearestIdx(NIFTY500, _start);
  if (startN5) for (const [d] of equity) { const nv = nearestIdx(NIFTY500, d); bench500.push([d, nv ? cfg.capital * nv / startN5 : null]); }
  const years = (Date.parse(cfg.end) - Date.parse(_start)) / (365.25 * 864e5);   // CAGR over the period actually simulated
  const finalV = equity[equity.length - 1][1];
  const cagr = years > 0 ? (Math.pow(finalV / cfg.capital, 1 / years) - 1) * 100 : 0;
  const benchSeries = (bench500.length ? bench500 : bench);
  const benchFinal = benchSeries.length ? benchSeries[benchSeries.length - 1][1] : null;
  const benchCagr = (benchFinal && years > 0) ? (Math.pow(benchFinal / cfg.capital, 1 / years) - 1) * 100 : null;
  const rets = []; for (let i = 1; i < equity.length; i++) { if (equity[i - 1][1] > 0) rets.push(equity[i][1] / equity[i - 1][1] - 1); }
  const mean = rets.reduce((a, b) => a + b, 0) / (rets.length || 1);
  const vol = Math.sqrt(rets.reduce((a, b) => a + (b - mean) ** 2, 0) / (rets.length || 1) * 12) * 100;
  const periodRebs = rebs.slice(1); const wins = periodRebs.filter(r => r.ret > 0).length;
  trades.sort((a, b) => a.entryDate < b.entryDate ? 1 : -1);
  return { equity, bench, bench500, rebs, trades, latest, latestCash, cfg, years, finalV, cagr, benchCagr, vol, fLabel, dispCols,
           effStart: _start, membershipNote, shpNote,
           maxDD: maxDrawdown(equity), winRate: periodRebs.length ? 100 * wins / periodRebs.length : 0 };
}
function nearestIdx(map, dstr) { if (map[dstr]) return map[dstr]; let d = new Date(dstr + 'T00:00:00Z'); for (let i = 0; i < 7; i++) { d.setUTCDate(d.getUTCDate() - 1); const k = d.toISOString().slice(0, 10); if (map[k]) return map[k]; } return null; }
function nearestNifty(dstr) { return nearestIdx(NIFTY, dstr); }
function maxDrawdown(eq) { let peak = -1, mdd = 0; for (const [, v] of eq) { if (v > peak) peak = v; else if (peak > 0) { const dd = (peak - v) / peak * 100; if (dd > mdd) mdd = dd; } } return mdd; }

/* ---- DAILY equity reconstruction (for the drawdown chart's Daily view) ----
   simulate() marks equity only at month-ends, so its drawdown misses intramonth lows. A basket is
   fixed between monthly rebalances, so we rebuild the SAME holdings from a result's rebalances
   (shares = holds.val / markPrice at that rebalance) and mark them on every trading day. Verified
   byte-exact against res.equity at every rebalance (0.00000% error). dailyEquity works for any rebs
   list carrying {date, holds:[{sym,val}], cash} — a single strategy OR the mixer's pooled portfolio.
   KEEP IN SYNC with the twin copy in stock-backtest.html. */
function _btTradingDays() {
  const set = new Set();
  for (const r of ['RELIANCE', 'TCS', 'HDFCBANK', 'INFY', 'ICICIBANK', 'ITC', 'SBIN', 'LT']) { const s = SERIES[r]; if (s && s.d) for (const o of s.d) set.add(o); }
  return [...set].sort((a, b) => a - b);
}
function dailyEquity(rebs, capital, startIso, endIso, td) {
  td = td || _btTradingDays(); const snap = o => { const i = idxLE(td, o); return i < 0 ? o : td[i]; };
  const s2t = {}; for (const t in META) s2t[META[t].symbol || t] = t;
  const segs = (rebs || []).map(rb => {
    const off = snap(dayOff(rb.date)); const sh = {};
    for (const h of rb.holds) { const tk = s2t[h.sym]; const p = markPrice(tk, off); sh[tk] = (p && p > 0) ? h.val / p : 0; }
    return { off, cash: rb.cash || 0, shares: sh };
  }).sort((a, b) => a.off - b.off);
  const lo = snap(dayOff(startIso)), hi = snap(dayOff(endIso));
  const out = []; let si = 0;
  for (const day of td) {
    if (day < lo || day > hi) continue;
    if (!segs.length || day < segs[0].off) { out.push([isoOff(day), capital]); continue; }
    while (si + 1 < segs.length && segs[si + 1].off <= day) si++;
    const seg = segs[si]; let v = seg.cash;
    for (const t in seg.shares) { const p = markPrice(t, day); if (p != null) v += seg.shares[t] * p; }
    out.push([isoOff(day), v]);
  }
  return out;
}
function dailyIndex(map, capital, startIso, endIso, td) {
  td = td || _btTradingDays(); const snap = o => { const i = idxLE(td, o); return i < 0 ? o : td[i]; };
  const lo = snap(dayOff(startIso)), hi = snap(dayOff(endIso));
  const win = td.filter(o => o >= lo && o <= hi); if (!win.length) return [];
  const base = nearestIdx(map, isoOff(win[0]));
  return win.map(o => { const v = nearestIdx(map, isoOff(o)); return [isoOff(o), (base && v) ? capital * v / base : null]; });
}

/* ---- config labels + localStorage ---- */
// Short field labels for the filter fingerprint in strategyLabel() below — distinct from the
// longer FIELD_LABEL used in dropdowns/tables. Keep in sync with FIELDS (each page's own copy).
const SHORT_FIELD = { changePercent: 'Chg%', rsi: 'RSI', d52: '52wHi%', d52_low_pct: '52wLo%', indRank: 'IndRank', mcap: 'Mcap', hist_mcap: 'HMcap',
  profitYoyPct: 'NP-YoY%', profitBase: 'NP-base', fiiPct: 'FII%', fiiChgPp: 'FII Δpp', diiPct: 'DII%', diiChgPp: 'DII Δpp', promPct: 'Prom%', promChgPp: 'Prom Δpp', mfPct: 'MF%', mfChgPp: 'MF Δpp',
  ret1m: 'Ret-1m%', ret3m: 'Ret-3m%', ret6m: 'Ret-6m%', ret12m: 'Ret-12m%', accel: 'MomAccel%', accel3m: 'MomAccel3m%', dma50: '50DMA%', dma200: '200DMA%',
  rangePos: 'RangePos', daysHigh: 'DaysSinceHi', vol: 'Vol%', riskMom: 'RiskMom', beta: 'Beta', mdd6: 'MDD-6m%', upPct: 'UpDay%',
  turnover: 'Turnover', turnSurge: 'TurnSurge', volSurge: 'VolSurge', delivPct: 'Deliv%', macd: 'MACD', stoch: 'Stoch%K', bollB: 'BollB',
  profitAccel: 'ProfitAccel', profitTTM: 'ProfitTTM%', profitStreak: 'ProfitStreak', postDrift: 'PostDrift%', composite: 'QM-Composite' };
// Filters are what make two strategies with the same sort/topN/universe/frequency actually
// different — a bare "N filters" count collides whenever the count matches too, so the label
// spells out each filter (short field + op + val) instead of just counting them.
function filterFingerprint(filters) {
  return (filters || []).map(f => `${SHORT_FIELD[f.field] || FIELD_LABEL[f.field] || f.field} ${f.op} ${f.val}`).join(', ');
}
function strategyLabel(c) {
  const S = { changePercent: 'Momentum', rsi: 'RSI', d52: '52w-High', d52_low_pct: '52w-Low', indRank: 'Industry-rank', mcap: 'Mcap', hist_mcap: 'Hist-mcap', profitYoyPct: 'Profit-growth', profitBase: 'Profit-base' };
  const F = { 1: 'Monthly', 3: 'Quarterly', 6: 'Half-yearly', 12: 'Yearly' }[c.freq] || c.freq + 'mo';
  const uni = c.indexName ? String(c.indexName).replace('__FNO__', 'F&O') : c.mcapFloor ? '≥₹' + (+c.mcapFloor).toLocaleString('en-IN') + 'L turnover' : 'All stocks';
  const fp = filterFingerprint(c.filters);
  return `${S[c.sortBy] || FIELD_LABEL[c.sortBy] || c.sortBy} ${c.dir === 'high' ? 'top' : 'bottom'}-${c.topN} · ${uni} · ${F}${fp ? ' · ' + fp : ''}`;
}
function universeLabel(c) { return c.indexName ? String(c.indexName).replace('__FNO__', 'F&O Stocks') : c.mcapFloor ? '≥₹' + (+c.mcapFloor).toLocaleString('en-IN') + 'L turnover' : 'All stocks'; }
function freqLabel(c) { return { 1: 'Monthly', 3: 'Quarterly', 6: 'Half-yearly', 12: 'Yearly' }[c.freq] || c.freq + 'mo'; }
function filterExpr(c) {
  const L = { changePercent: 'Change %', rsi: 'RSI', d52: '% from 52w High', d52_low_pct: '% from 52w Low', indRank: 'Industry rank', mcap: 'Mcap', hist_mcap: 'Hist mcap' };
  return (c.filters || []).map(f => `${L[f.field] || FIELD_LABEL[f.field] || f.field} ${f.op} ${f.val}`).join(' AND ');
}
// Always hands back an ARRAY. Every one of the ~20 call sites (saved-strategies, strategy-backtest,
// stock-backtest) goes straight to .map/.filter/.concat/.unshift/.findIndex on the result, so a key
// holding the WRONG SHAPE — "null", "{}", a bare string: what a half-written or hand-edited entry
// looks like — used to throw a TypeError deep inside boot() and leave the page blank. A parse
// failure already fell back to []; a wrong shape now does too. (Checked 2026-08-27: no caller wants
// a non-array back, so this can only turn a crash into an empty list.)
function loadLS(k) { try { const v = JSON.parse(localStorage.getItem(k) || '[]'); return Array.isArray(v) ? v : []; } catch (e) { return []; } }
function saveLS(k, v) { try { localStorage.setItem(k, JSON.stringify(v)); } catch (e) {} }
