/* strategies-panel.js — the Saved-Strategies engine as a mountable module.
   window.mountStrategies(container) builds the UI + runs picks/basket-buy inside it.
   Needs (host loads first): @supabase, bt-names.js, bt-sync.js, bt-identity.js, backtest-engine.js. */
(function(){
  'use strict';
  if (window.mountStrategies) return;
  var mounted = false;
  var SP_CSS = "\n.spwrap{font-size:13px;line-height:1.5}\n.spwrap .sp-top{display:flex;align-items:center;justify-content:space-between;gap:10px;flex-wrap:wrap;margin-bottom:4px}\n.spwrap .sp-h{font-size:15px;font-weight:800;letter-spacing:-.015em;margin:0;display:flex;align-items:center;gap:9px}\n.spwrap .sp-h::before{content:\"\";width:4px;height:15px;border-radius:3px;flex:none;background:linear-gradient(180deg,var(--accent),color-mix(in srgb,var(--accent) 45%,transparent))}\n.spwrap .sp-actions{display:flex;gap:7px;align-items:center;flex-wrap:wrap}\n.spwrap .sp-sub{font-size:11.5px;color:var(--text-3);line-height:1.45;margin:4px 0}\n.spwrap .sp-input{flex:1;padding:7px 9px;font-size:13px;border:1px solid var(--border);border-radius:8px;background:var(--surface-2);color:var(--text);font-family:inherit}\n.spwrap .sym{color:var(--text-3);font-size:11px;font-weight:600}\n.spwrap .badge{font-size:9px;font-weight:800;letter-spacing:.05em;padding:1px 5px;border-radius:4px;background:var(--surface-2);color:var(--text-3);border:1px solid var(--border)}\n.spwrap .zpill{display:inline-flex;align-items:center;gap:6px;font-size:11.5px;font-weight:700;padding:5px 11px;border-radius:999px;background:color-mix(in srgb,var(--surface-2) 70%,transparent);color:var(--text-2);border:1px solid var(--border);white-space:nowrap}\n.spwrap .zpill.ok{color:var(--up);border-color:color-mix(in srgb,var(--up) 40%,transparent)} .spwrap .zpill.warn{color:#c98500;border-color:color-mix(in srgb,#c98500 40%,transparent)}\n.spwrap .sblk{border:1px solid var(--border);border-radius:14px;padding:13px 14px 11px;margin:10px 0;background:linear-gradient(180deg,color-mix(in srgb,var(--surface-2) 40%,transparent),transparent)}\n.spwrap .shead{display:flex;flex-wrap:wrap;align-items:center;gap:6px 10px;margin-bottom:8px}\n.spwrap .shead .nm2{font-size:13.5px;font-weight:800;letter-spacing:-.01em}\n.spwrap .tag{font-size:9.5px;font-weight:800;letter-spacing:.06em;padding:2.5px 7px;border-radius:5px;white-space:nowrap;text-transform:uppercase}\n.spwrap .tag.keep{background:color-mix(in srgb,var(--up) 16%,transparent);color:var(--up)}\n.spwrap .tag.new{background:color-mix(in srgb,var(--accent) 16%,transparent);color:var(--accent)}\n.spwrap .tag.off{background:var(--surface-2);color:var(--text-3);border:1px solid var(--border)}\n.spwrap .tag.warn{background:color-mix(in srgb,#c98500 18%,transparent);color:#c98500}\n.spwrap .tag.exit{background:color-mix(in srgb,var(--down) 16%,transparent);color:var(--down)}\n.spwrap .twrap{overflow-x:auto;-webkit-overflow-scrolling:touch;border:1px solid var(--border);border-radius:10px;background:var(--surface)}\n.spwrap table{width:100%;border-collapse:collapse;font-size:12.5px}\n.spwrap th{text-align:right;font-weight:700;color:var(--text-3);font-size:10px;text-transform:uppercase;letter-spacing:.08em;padding:8px 10px;border-bottom:1px solid var(--border);white-space:nowrap;background:color-mix(in srgb,var(--surface-2) 45%,var(--surface))}\n.spwrap th:first-child,.spwrap td:first-child{text-align:left}\n.spwrap td{padding:8px 10px;border-bottom:1px solid var(--border-2);text-align:right;white-space:nowrap;font-variant-numeric:tabular-nums}\n.spwrap tbody tr:last-child td{border-bottom:none}\n.spwrap td:nth-child(2),.spwrap th:nth-child(2){text-align:left}\n.spwrap .empty{text-align:center;color:var(--text-3);font-size:12.5px;padding:30px 10px}\n.spwrap .bal{border:1px solid var(--border);border-radius:14px;padding:13px 14px;margin:10px 0 4px;background:color-mix(in srgb,var(--surface-2) 45%,transparent)}\n.spwrap .bal-h{display:flex;align-items:center;gap:9px;flex-wrap:wrap;margin-bottom:8px}\n.spwrap .bal-h b{font-size:13.5px}\n.spwrap .bal-h .sub{font-size:11.5px;color:var(--text-3)}\n.spwrap .bal-h .go{margin-left:auto}\n.spwrap .snum{display:inline-block;font-size:9.5px;font-weight:800;background:var(--surface);border:1px solid var(--border);border-radius:4px;padding:0 4px;margin-left:3px;color:var(--text-3)}\n.spwrap .khelp{font-size:11.5px;color:var(--text-3);line-height:1.5;margin-top:10px}\n.spwrap .up{color:var(--up)} .spwrap .down{color:var(--down)}\n.spwrap .btn,#zbDlg .btn{border:1px solid var(--border);background:color-mix(in srgb,var(--surface-2) 70%,transparent);color:var(--text-2);border-radius:10px;padding:6px 11px;font-size:12.5px;font-weight:600;cursor:pointer;white-space:nowrap;display:inline-flex;align-items:center;gap:6px;transition:.15s;font-family:inherit;line-height:1.3}\n.spwrap .btn:hover,#zbDlg .btn:hover{border-color:color-mix(in srgb,var(--accent) 55%,transparent);color:var(--text)}\n.spwrap .btn.on,#zbDlg .btn.on{background:linear-gradient(135deg,var(--accent),color-mix(in srgb,var(--accent) 70%,#7c5cd6));border-color:transparent;color:#fff}\n.spwrap .btn.sell{background:var(--down);border-color:var(--down);color:#fff}\n.spwrap .btn:disabled{cursor:not-allowed;opacity:.55;transform:none}\n#ktoast{position:fixed;left:50%;bottom:24px;transform:translateX(-50%);z-index:300;background:var(--text);color:var(--bg);padding:9px 14px;border-radius:10px;font-size:12.5px;font-weight:600;opacity:0;pointer-events:none;transition:opacity .25s;max-width:90vw;text-align:center}\n#ktoast.show{opacity:1}\n.zchip{display:inline-block;padding:2px 7px;border-radius:20px;font-size:10.5px;font-weight:700;background:var(--surface-2);border:1px solid var(--border)}\n.zchip.ok{color:var(--up);border-color:var(--up)} .zchip.bad{color:var(--down);border-color:var(--down)} .zchip.open{color:var(--accent);border-color:var(--accent)}\n.zmsg{font-size:11px;color:var(--down);white-space:normal;text-align:left;max-width:280px}\n#zbWrap{position:fixed;inset:0;z-index:200;background:rgba(5,8,14,.55);backdrop-filter:blur(4px);display:none;align-items:center;justify-content:center;padding:16px}\n#zbWrap.open{display:flex}\n#zbDlg{width:min(620px,100%);max-height:92vh;overflow:auto;padding:18px;background:var(--surface);border:1px solid var(--border);border-radius:16px;box-shadow:var(--shadow)}\n#zbDlg h3{margin:0 0 2px;font-size:14.5px;font-weight:800;letter-spacing:-.01em}\n#zbDlg .sub{font-size:11.5px;color:var(--text-3)}\n#zbDlg .krow{display:flex;gap:8px;margin-top:10px}\n#zbDlg label{flex:1;font-size:10.5px;font-weight:800;color:var(--text-3);text-transform:uppercase;letter-spacing:.06em}\n#zbDlg input,#zbDlg select{width:100%;margin-top:4px;padding:7px 9px;font-size:13.5px;font-weight:600;border:1px solid var(--border);border-radius:8px;background:var(--surface-2);color:var(--text);font-family:inherit}\n#zbDlg table{margin-top:10px;width:100%;border-collapse:collapse;font-size:12.5px}\n#zbDlg th{font-size:10px;letter-spacing:.06em;color:var(--text-3);text-transform:uppercase;padding:7px 9px;text-align:right;border-bottom:1px solid var(--border);white-space:nowrap}\n#zbDlg th:first-child,#zbDlg td:first-child{text-align:left}\n#zbDlg td{padding:6px 9px;border-bottom:1px solid var(--border-2);text-align:right;font-variant-numeric:tabular-nums}\n#zbDlg td input.zbq{width:80px;margin:0;padding:5px 7px;text-align:right}\n#zbDlg td input.zbl{width:92px;margin:0;padding:5px 7px;text-align:right}\n#zbDlg .khelp{font-size:11.5px;color:var(--text-3);line-height:1.5;margin-top:10px}\n#zbTbl:not(.lim) .limcol{display:none}\n#ldWrap{position:fixed;inset:0;z-index:200;background:rgba(5,8,14,.55);backdrop-filter:blur(4px);display:none;align-items:center;justify-content:center;padding:16px}\n#ldWrap.open{display:flex}\n#ldDlg{width:min(680px,100%);max-height:92vh;overflow:auto;padding:18px;background:var(--surface);border:1px solid var(--border);border-radius:16px;box-shadow:var(--shadow)}\n#ldDlg h3{margin:0 0 2px;font-size:14.5px;font-weight:800;letter-spacing:-.01em}\n#ldDlg .sub{font-size:11.5px;color:var(--text-3);line-height:1.5}\n#ldDlg h4{margin:12px 0 2px;font-size:10.5px;font-weight:800;text-transform:uppercase;letter-spacing:.06em;color:var(--text-3)}\n#ldDlg .twrap{overflow-x:auto;-webkit-overflow-scrolling:touch;border:1px solid var(--border);border-radius:10px}\n#ldDlg table{width:100%;border-collapse:collapse;font-size:12.5px}\n#ldDlg th{font-size:10px;letter-spacing:.06em;color:var(--text-3);text-transform:uppercase;padding:6px 8px;text-align:right;border-bottom:1px solid var(--border);white-space:nowrap}\n#ldDlg th:first-child,#ldDlg td:first-child{text-align:left}\n#ldDlg td{padding:5px 8px;border-bottom:1px solid var(--border-2);text-align:right;font-variant-numeric:tabular-nums;white-space:nowrap}\n#ldDlg tbody tr:last-child td{border-bottom:none}\n#ldDlg .krow{display:flex;gap:8px;margin-top:12px}\n#ldDlg .khelp{font-size:11.5px;color:var(--text-3);line-height:1.5;margin-top:10px}\n#ldDlg .warn{color:#c98500}\n#ldDlg .up{color:var(--up)} #ldDlg .down{color:var(--down)}\n#ldDlg .btn{border:1px solid var(--border);background:color-mix(in srgb,var(--surface-2) 70%,transparent);color:var(--text-2);border-radius:10px;padding:6px 11px;font-size:12.5px;font-weight:600;cursor:pointer;white-space:nowrap;display:inline-flex;align-items:center;gap:6px;transition:.15s;font-family:inherit;line-height:1.3}\n#ldDlg .btn.on{background:linear-gradient(135deg,var(--accent),color-mix(in srgb,var(--accent) 70%,#7c5cd6));border-color:transparent;color:#fff}\n#ldDlg .btn:disabled{cursor:not-allowed;opacity:.55}\n\n.spwrap .sp-cnt{font-size:11px;font-weight:800;background:var(--surface-2);border-radius:20px;padding:1px 8px;color:var(--text-2);letter-spacing:0}\n.spwrap .spchips{display:flex;gap:6px;align-items:center;overflow-x:auto;-webkit-overflow-scrolling:touch;padding:2px 0;margin:6px 0 10px;scrollbar-width:none}\n.spwrap .spchips::-webkit-scrollbar{display:none}\n.spwrap .spchips button{white-space:nowrap;background:color-mix(in srgb,var(--surface-2) 70%,transparent);border:1px solid var(--border);color:var(--text-2);border-radius:999px;padding:5px 12px;font:inherit;font-size:12px;font-weight:700;cursor:pointer}\n.spwrap .spchips button:hover{border-color:color-mix(in srgb,var(--accent) 55%,transparent);color:var(--text)}\n.spwrap .spchips button.on{background:color-mix(in srgb,var(--accent) 16%,transparent);border-color:color-mix(in srgb,var(--accent) 45%,transparent);color:var(--accent)}\n.spwrap .spchips .n{font-size:10.5px;font-weight:800;opacity:.75;margin-left:5px}\n.spwrap .cpctl{display:inline-flex;gap:8px;align-items:center;flex-wrap:wrap;font-size:10.5px;font-weight:800;color:var(--text-3);text-transform:uppercase;letter-spacing:.05em}\n.spwrap .cpctl label{display:inline-flex;align-items:center;gap:5px}\n.spwrap .cpctl select,.spwrap .cpctl input{padding:4px 7px;font-size:12px;font-weight:600;border:1px solid var(--border);border-radius:8px;background:var(--surface-2);color:var(--text);font-family:inherit;text-transform:none;letter-spacing:0}\n.spwrap .cpctl input{width:54px;text-align:right}\n.spwrap .bal tfoot td{font-weight:800;border-top:1px solid var(--border);background:color-mix(in srgb,var(--surface-2) 45%,transparent)}\n@media (max-width:640px){.spwrap .hbn,#zbDlg .hbn{display:none}}\n.spwrap{--mix:#7c3aed}\n@media (prefers-color-scheme: dark){:root:not([data-theme=\"light\"]) .spwrap{--mix:#b79cff}}\n:root[data-theme=\"dark\"] .spwrap{--mix:#b79cff}\n.spwrap .sblk.mixed{border-color:color-mix(in srgb,var(--mix) 55%,var(--border));background:linear-gradient(180deg,color-mix(in srgb,var(--mix) 9%,transparent),transparent 70%)}\n.spwrap .snum.mixn{box-shadow:0 0 0 2px var(--mix)}\n.spwrap .tag.mix{background:color-mix(in srgb,var(--mix) 16%,transparent);color:var(--mix)}\n.spwrap .snum.mixc{color:var(--mix);border-color:color-mix(in srgb,var(--mix) 60%,transparent);background:color-mix(in srgb,var(--mix) 12%,var(--surface))}";
  var SP_DOM = "<div class=\"spwrap\"><div class=\"sp-top\"><h2 class=\"sp-h\">Strategies<span class=\"sp-cnt\" id=\"spCnt\"></span></h2><div class=\"sp-actions\"><span id=\"zStatus\" class=\"zpill\">Zerodha: checking…</span><button class=\"btn\" id=\"btnZLogin\" style=\"display:none\">Login to Zerodha ▸</button><button class=\"btn\" id=\"btnZSetup\" title=\"Kite worker URL\">Worker</button><button class=\"btn\" id=\"spMode\" title=\"Rebalance picks rank on the LAST CLOSE — the official screen the backtest uses. Live picks re-rank the price-based factors (52w high/low distance, returns, momentum) at the CURRENT market price — fundamentals and holdings stay as filed. Near the close of a rebalance day the two converge.\"></button><button class=\"btn\" id=\"spSide\"></button><button class=\"btn on\" id=\"btnLoadAll\">Load all picks</button></div></div><div class=\"sp-sub\">One block per saved strategy: the screen’s top picks as of the latest close, live prices during market hours, and a basket order for the whole block — you confirm before anything is placed.</div><div class=\"sp-sub\" id=\"status\"></div><div id=\"zSetupBox\" style=\"display:none\"><div class=\"khelp\">One-time per browser: your Kite worker URL (the portfolio/terminal shares it automatically).</div><div style=\"display:flex;gap:7px;max-width:520px;margin-top:6px\"><input id=\"zWUrl\" placeholder=\"https://…workers.dev\" class=\"sp-input\"><button class=\"btn on\" id=\"zWSave\">Save</button></div></div><div class=\"spchips\" id=\"spChips\"></div><div id=\"buyall\"></div><div id=\"cards\"><div class=\"empty\">Loading saved strategies…</div></div></div>";
  function injectCSS(){ if (document.getElementById('sp-css')) return; var s=document.createElement('style'); s.id='sp-css'; s.textContent=SP_CSS; document.head.appendChild(s); }
  window.mountStrategies = function(container, opts){
    if (mounted) return; mounted = true;
    injectCSS();
    container.innerHTML = SP_DOM;
    if (!document.getElementById('ktoast')){ var _kt=document.createElement('div'); _kt.id='ktoast'; document.body.appendChild(_kt); }
const $ = id => document.getElementById(id);
const esc = s => String(s == null ? '' : s).replace(/[&<>"']/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
const zinr = v => (v == null || !isFinite(v)) ? '—' : '₹' + Math.round(v).toLocaleString('en-IN');
function ktoast(msg, ms){ const t = $('ktoast'); t.textContent = msg; t.classList.add('show');
  clearTimeout(ktoast._t); ktoast._t = setTimeout(() => t.classList.remove('show'), ms || 2800); }
function marketOpen(){ const d = new Date(Date.now() + 330*60000); const dow = d.getUTCDay();
  if (dow === 0 || dow === 6) return false; const m = d.getUTCHours()*60 + d.getUTCMinutes(); return m >= 555 && m <= 930; }



/* ---------- saved strategies: shared list + this browser's private ones, ONE card per unique identity ---------- */
function loadLS(k){ try { return JSON.parse(localStorage.getItem(k) || '[]'); } catch(e){ return []; } }
function privStrategies(){ return loadLS('bt_private_strategies').map(s => Object.assign({}, s, { _priv: true })); }
function strategies(){
  const priv = privStrategies();
  if (!priv.length) return loadLS('bt_strategies');
  const pk = new Set(priv.map(s => identityKey(s.cfg)));
  return loadLS('bt_strategies').filter(s => !pk.has(identityKey(s.cfg))).concat(priv);
}
function uniqStrategies(){
  const seen = new Map();
  for (const s of strategies()){
    const k = identityKey(s.cfg), cur = seen.get(k);
    if (!cur || (s.ts || 0) > (cur.ts || 0)) seen.set(k, s);
  }
  return [...seen.values()];
}

/* ---------- ⭐ favourites (same store the whole site uses; synced via SETTINGS elsewhere) ---------- */
function loadFavs(){ try { return new Set(JSON.parse(localStorage.getItem('bt_fav_strategies') || '[]')); } catch(e){ return new Set(); } }
function isFavCfg(favs, c){ return favs.has(identityKey(c)) || (typeof ruleKey === 'function' && favs.has(ruleKey(c))); }
let FAVONLY = (function(){ try { return localStorage.getItem('sp_fav_only') !== '0'; } catch(e){ return true; } })();
/* Chips over the saved list — All · ★ Favourites · ✓ Bought/Sold today · Private — the same
   filter + totals treatment the holdings / positions / orders tabs got (user 2026-09-02). Exactly
   one chip is on. ★ keeps the persisted sp_fav_only; the other buckets are session state
   (SP_FILT) and a bucket that empties (its chip disappears) falls back to All / ★. */
let SP_FILT = '';
function spMarkSet(){ return SIDE === 'sell' ? zbSoldSet() : zbBoughtSet(); }
/* zba63 (user 2026-11-11, "buy side shows 8 strategies instead of 4 … i hv shifted to 4 long back … even on sell side"):
   when the cash plan is set to a saved mix (Plan for → 🍀 The Four), that mix is the default chip on BOTH sides — the
   other ★ blocks hide. Exception: on the Sell side an outsider whose book still holds shares stays visible (it must
   sell them). ★ Favourites is still one click away. */
function planMix(){ try { const set = cpOpts().set; return set ? (subMixes().find(m => m.label === set) || null) : null; } catch(e){ return null; } }
function inMix(it, M){ return !!M && (M.keys.has(identityKey(it.cfg)) || (typeof ruleKey === 'function' && M.keys.has(ruleKey(it.cfg)))); }
function stillHolds(it){ const h = heldFor(it.cfg); const rows = Array.isArray(h) ? h : (h && Array.isArray(h.rows) ? h.rows : []); return rows.some(r => +(r.qty || r.q || 0) > 0); }
function mixKeep(it, M){ return inMix(it, M) || (SIDE === 'sell' && stillHolds(it)); }
function spBuckets(all, favs){
  const mark = spMarkSet(), M = planMix();
  return { all: all.length, fav: all.filter(it => isFavCfg(favs, it.cfg)).length,
           mix: M ? all.filter(it => isFavCfg(favs, it.cfg) && mixKeep(it, M)).length : 0, mixName: M ? M.label : '',
           mark: all.filter(it => mark.has(it.id)).length, priv: all.filter(it => it._priv).length };
}
function spList(all, favs){
  const B = spBuckets(all, favs);
  if (SP_FILT && !B[SP_FILT]) SP_FILT = '';
  const mark = spMarkSet();
  let l = all;
  if (SP_FILT === 'mark') l = all.filter(it => mark.has(it.id));
  else if (SP_FILT === 'priv') l = all.filter(it => it._priv);
  else if (FAVONLY && B.fav > 0){ l = all.filter(it => isFavCfg(favs, it.cfg));
    if (SP_FILT !== 'fav' && B.mix > 0){ const M = planMix(); l = l.filter(it => mixKeep(it, M)); } }   // zba63: the plan's mix by default
  // ★ float to the top, in ★-number order (#1, #2, …) so the blocks read in the order their badges count
  return l.slice().sort((a, b) => ((isFavCfg(favs, b.cfg) ? 1 : 0) - (isFavCfg(favs, a.cfg) ? 1 : 0)) || ((favNumOf(a.cfg) || 1e9) - (favNumOf(b.cfg) || 1e9)));
}
function spActive(B){ if (SP_FILT === 'fav') return B.fav > 0 ? 'fav' : 'all'; return SP_FILT || ((FAVONLY && B.fav > 0) ? (B.mix > 0 ? 'mix' : 'fav') : 'all'); }
function spChipName(k, B){ return k === 'fav' ? '★ Favourites' : k === 'mix' ? (lbl => /^\p{Extended_Pictographic}/u.test(lbl) ? lbl : '🍀 ' + lbl)((B && B.mixName) || (planMix() || {}).label || 'Plan mix') : k === 'mark' ? (SIDE === 'sell' ? '✓ Sold' : '✓ Bought') : k === 'priv' ? 'Private' : 'All'; }
/* footer label for a totals row: "Total" on All, else "Total · ★ Favourites 8 of 45" */
function spTotLbl(list){
  const all = uniqStrategies(), B = spBuckets(all, loadFavs()), k = spActive(B);
  return k === 'all' ? 'Total' : 'Total · ' + spChipName(k, B) + ' ' + list.length + ' of ' + all.length;
}
function spChipsRender(all, B, list){
  const act = spActive(B);
  const defs = [['all', 'All', B.all], ['mix', spChipName('mix', B), B.mix], ['fav', spChipName('fav'), B.fav], ['mark', spChipName('mark'), B.mark], ['priv', 'Private', B.priv]].filter(d => d[2] > 0);
  const el = $('spChips'); if (el) el.innerHTML = defs.map(d => '<button data-spf="' + d[0] + '" class="' + (act === d[0] ? 'on' : '') + '">' + esc(d[1]) + '<span class="n">' + d[2] + '</span></button>').join('');
  const c = $('spCnt'); if (c) c.textContent = list.length + (list.length !== all.length ? ' / ' + all.length : '');
}
/* terminal.html loads no theme.js/sw-sync, so pull the synced favourites once here — remote-newer-wins
   with the SAME swset_ts stamp sw-sync uses, so the two never fight. Fail-silent offline. */
async function refreshFavsFromSettings(){
  try {
    const r = await fetch('https://nebjnsndgrhumnkuipqy.supabase.co/rest/v1/rpc/sw_kv_get', { method:'POST',
      headers: { apikey:'sb_publishable_MDlQwiVc5deii91__UNeDg_z9r4Fk98', Authorization:'Bearer sb_publishable_MDlQwiVc5deii91__UNeDg_z9r4Fk98', 'Content-Type':'application/json' },
      body: JSON.stringify({ k:'SETTINGS' }) });
    const doc = await r.json();
    let changed = false;
    ['bt_fav_strategies', 'mix_presets_v1'].forEach(k => {   // the ★ list + the Mixer's saved mixes (🍀 The Four marks its blocks)
      const e = (Array.isArray(doc) ? doc : []).find(x => x && x.k === k); if (!e) return;
      const stamp = +(localStorage.getItem('swset_ts_' + k) || 0);
      if (e.ts > stamp){ e.v == null ? localStorage.removeItem(k) : localStorage.setItem(k, e.v);
        localStorage.setItem('swset_ts_' + k, String(e.ts)); changed = true; } });
    if (changed) renderCards();
  } catch(e){}
}

/* ---------- lazy engine ---------- */
let ENGINE_READY = false, ENGINE_LOADING = null;
async function ensureEngine(){
  if (ENGINE_READY) return true;
  if (!ENGINE_LOADING) ENGINE_LOADING = loadEngineData(m => { $('status').textContent = m || ''; })
    .then(() => { ENGINE_READY = true; $('status').textContent = `Data ${SF.start} → ${SF.end}.`; })
    .catch(() => { ENGINE_LOADING = null; });
  await ENGINE_LOADING;
  return ENGINE_READY;
}

/* ---------- live quotes (site-wide worker + key) ---------- */
let LIVE = null, LIVE_TIMER = null;
const liveQ = sym => (LIVE && LIVE.data && LIVE.data[sym]) || null;
async function fetchLive(){
  const wurl = (function(){ try { return localStorage.getItem('live_worker_url') || ''; } catch(e){ return ''; } })();
  const syms = [...new Set(Object.values(PICKS).flatMap(p => p.rows.map(r => r.sym))
    .concat(Object.values(FEED.byKey || {}).flatMap(f => f.rows.map(h => h.sym))))];
  if (!wurl || !syms.length) return;
  try {
    const sep = wurl.includes('?') ? '&' : '?';
    const res = await fetch(wurl + sep + 'symbols=' + encodeURIComponent(syms.join(',')));
    const d = await res.json();
    if (d && d.data){ LIVE = { ts: d.asOf || Date.now(), data: d.data }; renderCards();
      if ($('zbWrap') && $('zbWrap').classList.contains('open')) zbLiveTick(); }
  } catch(e){}
}
/* ---------- live ticks + depth from the box (v3 ticker, user 2026-09-24) ----------
   Every 4 s while connected, cloud on and the market open: GET /ticks?i=<the symbols on screen>. The box
   opens Kite's WebSocket on demand and answers from memory. Ticks overlay LIVE.data (ltp, prevClose from
   the tick's close, bid/ask, day volume, 5-min volume) so every price cell updates tick-fresh, and the
   \u26a1 dialog / sell tables show bid/ask beside the price. */
const TK = { at: 0, ws: '', timer: null };
const partPct = () => { try { const v = parseInt(localStorage.getItem('sw_part_pct'), 10); return (v >= 0 && v <= 50) ? v : 10; } catch(e){ return 10; } };
function tickSyms(){ return [...new Set(Object.values(PICKS).flatMap(p => p.rows.map(r => r.sym)).concat(Object.values(FEED.byKey || {}).flatMap(f => f.rows.map(h => h.sym))).concat((ZB.rows || []).map(r => r.sym)))]; }
async function fetchTicks(){
  if (!cloudOn() || !Z.connected || !marketOpen() || document.hidden) return;
  const syms = tickSyms(); if (!syms.length) return;
  const r = await zFetch('/ticks?i=' + encodeURIComponent(syms.join(',')));
  if (r.st !== 200 || !r.j || !r.j.ok) return;
  TK.at = Date.now(); TK.ws = r.j.ws || '';
  const d = r.j.data || {}; let n = 0;
  if (!LIVE) LIVE = { ts: Date.now(), data: {} };
  for (const sym in d){ const q = d[sym]; if (!(q.ltp > 0)) continue; n++;
    LIVE.data[sym] = Object.assign(LIVE.data[sym] || {}, { ltp: q.ltp, prevClose: q.close > 0 ? q.close : (LIVE.data[sym] || {}).prevClose, bid: q.bid, ask: q.ask, bq: q.bq, aq: q.aq, vol: q.vol, vol5m: q.vol5m, tick: q.ts || q.at }); }
  if (n){ LIVE.ts = Date.now(); renderCards(); if ($('zbWrap') && $('zbWrap').classList.contains('open')) zbLiveTick(); }
}
function startTickLoop(){ if (TK.timer) return; TK.timer = setInterval(fetchTicks, 4000); }
const baCell = sym => { const q = liveQ(sym); return (q && q.bid > 0 && q.ask > 0) ? ' <span class="sym" title="best bid / best ask (live depth)">' + (+q.bid).toFixed(2) + '/' + (+q.ask).toFixed(2) + '</span>' : ''; };
function startLiveLoop(){
  if (LIVE_TIMER) return;
  LIVE_TIMER = setInterval(async () => { if (!document.hidden && marketOpen()){ await zbaPull(); if (Object.keys(PICKS).length){ fetchLive(); if (PICKMODE === 'live') liveRerankAll();
    /* zba41: the pull is AWAITED — un-awaited, a second device read its stale doc, missed that the phone had started
       selling and re-worked the plan off half-sold holdings (30 Sep 14:21) */
    if (PICKMODE === 'live' && rebalWindow().sellIn && Z.connected && !cpSellsStarted() && Date.now() - CPL.at > 300000) cashPlanRun(true); } } }, 60000);
  startTickLoop(); fetchTicks();
}

/* ---------- picks ---------- */
const PICKS = {};
/* ---- borderline detection (user 2026-09-01: which slot to buy LAST on rebalance day) ----
   A pick is "borderline" when intraday price moves could still flip it by the close: the
   rank-N vs rank-N+1 gap on a PRICE-SENSITIVE sort factor is small, or a pick sits within a
   whisker of a price-sensitive filter cut (e.g. d52<=10 with d52 at 9.4). Fundamental factors
   (diiPct, profit growth) cannot move intraday and are deliberately excluded. Bands are
   heuristic surfacing thresholds — the tooltip shows the measured numbers. */
const PS_BAND = { d52: 1.2, d52_low_pct: 4, ret1m: 1.5, ret3m: 2, ret6m: 2.5, ret12m: 3, changePercent: 0.7, rsi: 2 };
function borderMap(cfg, all){
  const N = cfg.topN, out = {};
  const last = all[N - 1], next = all[N];
  if (last && next && (cfg.sortBy in PS_BAND)){
    const a = fieldVal(last, cfg.sortBy), b = fieldVal(next, cfg.sortBy);
    if (a != null && b != null && Math.abs(a - b) <= PS_BAND[cfg.sortBy])
      out[N] = 'rank #' + N + ' vs #' + (N + 1) + ': ' + cfg.sortBy + ' gap ' + Math.abs(a - b).toFixed(1) + ' \u2014 price moves can flip this slot by the close';
  }
  (cfg.filters || []).forEach(f => { if (!(f.field in PS_BAND)) return;
    for (let i = 0; i < N && i < all.length; i++){ const v = fieldVal(all[i], f.field);
      if (v != null && Math.abs(v - f.val) <= PS_BAND[f.field])
        out[i + 1] = (out[i + 1] ? out[i + 1] + ' \u00b7 ' : '') + f.field + ' ' + (+v).toFixed(1) + ' sits near the ' + f.op + ' ' + f.val + ' cut'; } });
  return out;
}
/* factor columns for a strategy's pick table (user 2026-09-22): the sort field + every filter
   field, each pick's live value shown, so you see WHY a stock is picked and where it sits vs the
   cut. Picks already arrive in sort order (screenAsOf sorts by sortBy). */
const SHORT_FIELD = { diiPct:'DII%', fiiPct:'FII%', diiChgPp:'ΔDII', fiiChgPp:'ΔFII',
  d52:'52wHi%', d52_low_pct:'52wLo%', rsi:'RSI', accel:'Accel%', changePercent:'Chg%',
  ret1m:'1m%', ret3m:'3m%', ret6m:'6m%', ret12m:'12m%', dma50:'50DMA%', dma200:'200DMA%',
  profitYoyPct:'NP-YoY%', profitTTM:'TTM-NP%', profitStreak:'NP-strk', profitAccel:'NP-accel',
  profitBase:'NP-base', mcap:'Mcap', hist_mcap:'HMcap', indRank:'IndRk', vol:'Vol%', delivPct:'Deliv%' };
const OP_SYM = { '<=':'≤', '>=':'≥', '<':'<', '>':'>', '=':'=', '==':'=' };
function pickCols(cfg){
  const out = [], idx = {};
  const push = (field, m) => { if (field in idx) Object.assign(out[idx[field]], m); else { idx[field] = out.length; out.push(Object.assign({ field: field }, m)); } };
  if (cfg.sortBy) push(cfg.sortBy, { sortCol: true, dir: cfg.dir });
  (cfg.filters || []).forEach(f => push(f.field, { op: f.op, val: f.val }));
  return out;
}
function pickFV(r, cols){ const o = {}; cols.forEach(c => { o[c.field] = r ? fieldVal(r, c.field) : null; }); return o; }
function fldLabel(field){ return SHORT_FIELD[field] || (typeof FIELD_LABEL !== 'undefined' && FIELD_LABEL[field]) || field; }
function fmtFV(v){ if (v == null || !isFinite(v)) return '—'; return Number.isInteger(v) ? String(v) : (Math.abs(v) >= 1000 ? Math.round(v).toLocaleString('en-IN') : (+v).toFixed(1)); }
function pickColHead(cols){ return cols.map(function(c){
  return '<th title="' + esc(fldLabel(c.field) + (c.op ? ' filter ' + (OP_SYM[c.op] || c.op) + ' ' + c.val : '') + (c.sortCol ? ' · SORT ' + (c.dir === 'high' ? 'high first' : 'low first') : '')) + '">' +
    esc(fldLabel(c.field)) +
    (c.sortCol ? ' <span class="sym">' + (c.dir === 'high' ? '▼' : '▲') + '</span>' : '') +
    (c.op ? ' <span class="sym">' + (OP_SYM[c.op] || c.op) + c.val + '</span>' : '') + '</th>'; }).join(''); }
function passOp(v, op, t){ if (v == null || !isFinite(v)) return true; switch(op){ case '<=': return v<=t; case '>=': return v>=t; case '<': return v<t; case '>': return v>t; case '=': case '==': return v===t; } return true; }
function pickColCells(cols, r, mark){ return cols.map(function(c){
  const v = (r && r.fv) ? r.fv[c.field] : null;
  const fail = mark && c.op && v != null && !passOp(v, c.op, c.val);
  return '<td' + (c.sortCol ? ' style="font-weight:700"' : '') + (fail ? ' class="down"' : '') + '>' + fmtFV(v) + '</td>'; }).join(''); }
/* live factor rows for EVERY universe stock at the pick date, so a HELD stock that's an exit (and so
   not in the top-N picks) still gets its factor values. One entry per strategy, refreshed when the
   date / live-rerank changes. */
const FACT_CACHE = {};
function factorMap(it){
  if (typeof SF === 'undefined' || !SF || !SF.end) return {};   // zba31: engine data not loaded yet (no picks) — the sell side must still render; factor cells show —
  const p = PICKS[it.id];
  const date = (p && p.live) ? (LIVEOV.date || SF.end) : SF.end;
  const stamp = date + '|' + ((p && p.liveTs) || '');
  const c = FACT_CACHE[it.id]; if (c && c.stamp === stamp) return c.m;
  const m = {};
  try { (factorsAt(dayOff(date), it.cfg) || []).forEach(r => { const sym = (META[r.tkr] && META[r.tkr].symbol) || r.tkr; if (sym) m[sym] = r; }); } catch(e){}
  FACT_CACHE[it.id] = { stamp: stamp, m: m }; return m;
}
/* ================= MTF SWAP (zba65, user 2026-11-11) =================
   "dont make the panel skip non-mtf stocks automatically, but show one more column for it for me to select".
   Every pick shows Zerodha's MTF leverage (an MTF margin quote — the same field the 10:00 MTF watch reads). A pick Zerodha
   will not fund on MTF (leverage 1x) offers a button: swap it for the NEXT-ranked stock of the same screen that IS on MTF
   (ranks topN+1 … topN+SW_DEPTH, not already a pick, every higher-ranked candidate's leverage known). Nothing swaps unless
   you press it. The choice is per strategy + per stock, synced in the zba doc (doc.mtfsw, latest edit wins) so every
   device and the auto-pilot use it; it stays until you press "use <stock>" — and only acts while that stock is a pick
   AND still has no MTF. The swap rewrites PICKS[id].rows from PICKS[id].base, so the cash plan, the baskets, the Sell
   side's exits and the This-rebalance table all follow it. Leverage answers are cached for the day (sp_mtf_lev). */
const SW_DEPTH = 15, MTFL = { lev: {}, busy: false, t: 0 };
const istDay = () => new Date(Date.now() + 19800000).toISOString().slice(0, 10);
(function(){ try { const o = JSON.parse(localStorage.getItem('sp_mtf_lev') || 'null'); if (o && o.d === istDay() && o.lev) MTFL.lev = o.lev; } catch(e){} })();
const levKnown = s => Object.prototype.hasOwnProperty.call(MTFL.lev, s) && MTFL.lev[s] != null;
const levOk = s => levKnown(s) && +MTFL.lev[s] > 1.05;
function swSel(){ try { const d = zbaDoc().mtfsw; return (d && d.sel) || {}; } catch(e){ return {}; } }
/* zba81 (user 24-Nov: "I am always going to use all MTF only"): ALWAYS ALL MTF — every checked no-MTF pick swaps for the
   next-ranked MTF stock without a button press (synced doc.mtfsw.auto, default ON). "↩ use <stock>" still opts one pick out
   (stored as 0). When that next stock is one the strategy already HOLDS, the plan keeps it as a stay — it is not sold and
   nothing new is bought for the no-MTF pick (swKeepNote shows it). */
function swAuto(){ try { const d = zbaDoc().mtfsw; return !(d && d.auto === false); } catch(e){ return true; } }
function swOn(it, sym){ const m = swSel()[identityKey(it.cfg)]; if (m && Object.prototype.hasOwnProperty.call(m, sym)) return !!m[sym]; return swAuto(); }
function swAutoSet(on){
  const d = zbaDoc(), sel = Object.assign({}, (d.mtfsw && d.mtfsw.sel) || {});
  d.mtfsw = { ts: Date.now(), sel: sel, auto: !!on }; d.ts = Date.now();
  try { localStorage.setItem(ZBA_LS, JSON.stringify(d)); } catch(e){}
  try { zbaPush(); } catch(e){}
}
/* "#6 · #7 keep LAURUSLABS for CUPID (already held — not sold)" for picks swapped onto a stock the strategy holds */
function swKeepNote(list){
  const by = {};
  try { (list || uniqStrategies()).forEach(it => { const p = PICKS[it.id], h = heldFor(it.cfg); if (!p || !p.rows || !h || !Array.isArray(h.rows)) return;
    const held = new Set(h.rows.filter(r => r.qty > 0).map(r => r.sym)), n = favNumOf(it.cfg);
    const P = cpDoc(), pp = P && P.picks && P.picks[it.id];
    p.rows.forEach(r => { if (r.swFor && held.has(r.sym)){ const k = r.sym + '|' + r.swFor, b = by[k] = by[k] || { sym: r.sym, f: r.swFor, n: [], re: false };
      b.n.push(n ? '#' + n : it.id); if (P && !(Array.isArray(pp) && pp.indexOf(r.sym) >= 0)) b.re = true; } }); }); } catch(e){}
  const a = Object.values(by); if (!a.length) return '';
  return a.map(x => x.n.join(' · ') + ' keep' + (x.n.length === 1 ? 's' : '') + ' <b>' + esc(x.sym) + '</b> for ' + esc(x.f) + ' (already held — not sold, nothing new bought' + (x.re ? '; <b>Re-plan</b> to apply' : '') + ')').join('; ');
}
function swSet(it, sym, on){
  const d = zbaDoc(), sel = Object.assign({}, (d.mtfsw && d.mtfsw.sel) || {}), k = identityKey(it.cfg), m = Object.assign({}, sel[k] || {});
  const au = swAuto();
  if (au){ if (on) delete m[sym]; else m[sym] = 0; } else { if (on) m[sym] = 1; else delete m[sym]; }   // zba81: under ALWAYS ALL MTF only an opt-out is stored
  if (Object.keys(m).length) sel[k] = m; else delete sel[k];
  d.mtfsw = { ts: Date.now(), sel: sel, auto: au }; d.ts = Date.now();
  try { localStorage.setItem(ZBA_LS, JSON.stringify(d)); } catch(e){}
  try { zbaPush(); } catch(e){}
}
/* the next MTF stock below the picks, skipping `used`; null + wait=true when a higher-ranked candidate is still unchecked */
function swNextAlt(p, used){
  for (const a of (p.alts || [])){ if (used.has(a.sym)) continue; if (!levKnown(a.sym)) return { alt: null, wait: true }; if (levOk(a.sym)) return { alt: a, wait: false }; }
  return { alt: null, wait: false };
}
function swApply(it){
  const p = PICKS[it.id]; if (!p || !p.base) return;
  const rows = p.base.map(r => Object.assign({}, r)), used = new Set(rows.map(r => r.sym));
  rows.forEach((r, i) => { if (!swOn(it, r.sym) || !levKnown(r.sym) || levOk(r.sym)) return;   // only a chosen, checked, no-MTF pick swaps
    const n = swNextAlt(p, used); if (!n.alt) return;
    used.add(n.alt.sym); rows[i] = Object.assign({}, n.alt, { swFor: r.sym }); });
  rows.forEach(r => { if (r.swFor || !levKnown(r.sym) || levOk(r.sym)) return;   // preview of what the button would bring in
    const n = swNextAlt(p, used); r.swNext = n.alt ? n.alt.sym : null; r.swWait = n.wait; });
  p.rows = rows;
}
/* Zerodha's MTF leverage for every pick + the first 10 ranks below it (20 per call, cached for the day) */
async function mtfLevFetch(){
  if (MTFL.busy || !Z.connected) return false;
  const want = new Set();
  uniqStrategies().forEach(it => { const p = PICKS[it.id]; if (!p || !p.base) return; p.base.forEach(r => want.add(r.sym)); (p.alts || []).slice(0, SW_DEPTH).forEach(r => want.add(r.sym)); });
  try { uniqStrategies().forEach(it => { const h = heldFor(it.cfg); (h && h.rows || []).forEach(r => { if (r.qty > 0) want.add(r.sym); }); }); } catch(e){}   // held books: sell card + swap check
  try { const P = cpDoc(); if (P) Object.values(P.S || {}).forEach(o => (o.picks || []).forEach(s => want.add(s))); } catch(e){}   // the cash plan's buys
  const list = [...want].filter(s => !levKnown(s)); if (!list.length) return false;
  MTFL.busy = true; let got = 0;
  try {
    await kiteSyms(list);
    for (let i = 0; i < list.length; i += 20){ const part = list.slice(i, i + 20);
      const body = part.map(s => ({ exchange: 'NSE', tradingsymbol: ordSym(s), product: 'MTF', quantity: 1, transaction_type: 'BUY', variety: 'regular', order_type: 'MARKET' }));
      const mc = await zFetch('/margincalc', { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(body) });
      if (!(mc.st === 200 && mc.j && Array.isArray(mc.j.data))) break;
      part.forEach((s, k) => { const d = mc.j.data[k]; if (d && d.leverage != null && isFinite(+d.leverage)){ MTFL.lev[s] = +d.leverage; got++; } });
    }
    try { localStorage.setItem('sp_mtf_lev', JSON.stringify({ d: istDay(), lev: MTFL.lev })); } catch(e){}
  } catch(e){} finally { MTFL.busy = false; }
  if (got) uniqStrategies().forEach(swApply);
  return got > 0;
}
/* one MTF cell for any stock table: Zerodha's leverage, 'no MTF' when it lends nothing, — when not checked yet */
function levHTML(s, fb){
  const v = levKnown(s) ? +MTFL.lev[s] : (fb != null && isFinite(+fb) ? +fb : null);
  if (v == null) return '<span class="sym" title="' + (Z.connected ? 'Checking Zerodha\u2019s MTF margin\u2026' : 'Connect Zerodha to check MTF') + '">\u2014</span>';
  return v > 1.05 ? (v.toFixed(2) + 'x') : '<span class="tag exit" title="Zerodha lends nothing on this stock \u2014 it needs full cash">no MTF</span>';
}
const levTD = (s, fb) => '<td style="white-space:nowrap">' + levHTML(s, fb) + '</td>';
function mtfLevKick(){ clearTimeout(MTFL.t); MTFL.t = setTimeout(async () => { if (await mtfLevFetch()) renderCards(); }, 400); }
function mtfCell(it, r){
  const id = esc(it.id);
  if (r.swFor) return '<td style="white-space:nowrap">' + (+MTFL.lev[r.sym]).toFixed(2) + 'x <button class="btn" data-mtfsw="' + id + '" data-sym="' + esc(r.swFor) + '" data-on="0" title="Undo the swap — buy ' + esc(r.swFor) + ' (no MTF, full cash) again">↩ use ' + esc(r.swFor) + '</button></td>';
  if (!levKnown(r.sym)) return '<td class="sym" title="' + (Z.connected ? 'Checking Zerodha’s MTF margin…' : 'Connect Zerodha to check MTF') + '">—</td>';
  if (levOk(r.sym)) return '<td>' + (+MTFL.lev[r.sym]).toFixed(2) + 'x</td>';
  const nx = r.swNext;
  return '<td style="white-space:nowrap"><span class="tag exit" title="Zerodha does not fund this stock on MTF — the plan buys it with full cash">no MTF</span>' +
    (nx ? ' <button class="btn on" data-mtfsw="' + id + '" data-sym="' + esc(r.sym) + '" data-on="1" title="Replace ' + esc(r.sym) + ' with the next-ranked stock that is on MTF — the plan, the baskets and the Sell side follow it">Swap → ' + esc(nx) + ' (' + (+MTFL.lev[nx]).toFixed(2) + 'x)</button>'
        : r.swWait ? ' <span class="sym">checking the next ranks…</span>' : ' <span class="sym">no MTF stock in the next ' + SW_DEPTH + '</span>') + '</td>';
}
function screenOne(it){
  /* zba56: inside the rebalance window the buy leg trusts the T-close screen. The nightly bake moves SF.end past T (4 Nov: data
     as of 3 Nov, 30 Oct's screen gone — "Waiting for the 30 Oct close"), so screen T itself while the window is open. */
  const RW = rebalWindow(), d = (RW.in && SF.end > RW.tIso) ? RW.tIso : SF.end;
  const all = screenAsOf(it.cfg, d), picks = all.slice(0, it.cfg.topN), bd = borderMap(it.cfg, all), cols = pickCols(it.cfg);
  const mk = (r, i) => ({ rank: i+1, sym: r.sym, tkr: r.tkr, bd: bd[i+1] || null, px: (META[r.tkr] && META[r.tkr].raw) ? META[r.tkr].raw : r.price, fv: pickFV(r, cols) });
  PICKS[it.id] = { asOf: d, cols: cols, edge: edgeRows(it.cfg, all), rows: picks.map(mk),
    alts: all.slice(it.cfg.topN, it.cfg.topN + SW_DEPTH).map((r, j) => mk(r, it.cfg.topN + j)) };
  PICKS[it.id].base = PICKS[it.id].rows.slice(); swApply(it);   // zba65: the MTF swap you chose replaces a no-MTF pick
}
/* ---------- LIVE re-ranking — the ENGINE'S OWN overlay (unified 2026-08-31) ----------
   The first version approximated live factors with ratio maths and its own candidate quotes —
   and disagreed with all-picks on borderline names (OFSS/JINDALSAW), because all-picks uses the
   engine's applyLiveOverlay: whole-universe quotes WITH the retry rounds Yahoo needs (~15% of a
   first pass drops silently), spliced into SERIES as a real bar so every factor recomputes
   exactly. One implementation, shared with all-picks, so the two pages cannot diverge again.
   Rebalance mode is untouched: screening at SF.end never sees the spliced live bar. */
  let PICKMODE = (function(){ try { return localStorage.getItem('sp_pick_mode') || 'reb'; } catch(e){ return 'reb'; } })();   // zba63: outside a rebalance window the panel init forces 'live' (rebalWindow needs HOL, declared below)
  let LIVEOV = { ts: 0, date: null, n: 0 };
  async function ensureLiveOverlay(cfgs, force){
    if (!force && LIVEOV.ts && Date.now() - LIVEOV.ts < 55000) return;
    const r = await applyLiveOverlay(cfgs, m => { $('status').textContent = m || ''; });
    LIVEOV = { ts: Date.now(), date: (r && r.date) || SF.end, n: (r && r.n) || 0 };
  }
  function screenLiveOne(it){
    const all = screenAsOf(it.cfg, LIVEOV.date || SF.end), picks = all.slice(0, it.cfg.topN), bd = borderMap(it.cfg, all), cols = pickCols(it.cfg);
    const mk = (r, i) => ({ rank: i + 1, sym: r.sym, tkr: r.tkr, bd: bd[i+1] || null, px: r.price, fv: pickFV(r, cols) });
    PICKS[it.id] = { asOf: SF.end, live: true, liveTs: LIVEOV.ts, cols: cols, edge: edgeRows(it.cfg, all), rows: picks.map(mk),   // the spliced bar IS the live price; rebalance mode still shows META.raw
      alts: all.slice(it.cfg.topN, it.cfg.topN + SW_DEPTH).map((r, j) => mk(r, it.cfg.topN + j)) };
    PICKS[it.id].base = PICKS[it.id].rows.slice(); swApply(it);   // zba65
  }
  async function screenPick(it){
    if (PICKMODE === 'live'){ await ensureLiveOverlay([it.cfg]); screenLiveOne(it); }
    else screenOne(it);
  }
  let LIVE_RERANK = false;
  async function liveRerankAll(){
    if (LIVE_RERANK) return; LIVE_RERANK = true;
    try {
      const its = strategies().filter(x => PICKS[x.id] && PICKS[x.id].live);
      if (its.length){ await ensureLiveOverlay(its.map(x => x.cfg), true);
        its.forEach(screenLiveOne); renderCards(); }
    } finally { LIVE_RERANK = false; }
  }
async function loadPicks(id){
  const it = strategies().find(x => x.id === id); if (!it) return;
  if (!await ensureEngine()){ ktoast('Could not load market data — try again'); return; }
  await screenPick(it); renderCards(); fetchLive(); startLiveLoop();
}
async function loadAllPicks(){   // the "Load picks" button — named so the auto-pilot can await it
  const favs = loadFavs();
  const all = uniqStrategies();
  const nFav = all.filter(it => isFavCfg(favs, it.cfg)).length;
  const list = spList(all, favs);   // the LISTED strategies — the chips narrow this too
  if (!list.length) return;
  $('btnLoadAll').disabled = true;
  if (!await ensureEngine()){ $('btnLoadAll').disabled = false; ktoast('Could not load market data'); return; }
  if (PICKMODE === 'live'){ try { await ensureLiveOverlay(list.map(x => x.cfg), true); } catch(e){} }
  for (const it of list){ $('status').textContent = 'Screening ' + (it.name || '') + '…';
    await new Promise(r => setTimeout(r, 0));
    if (PICKMODE === 'live') screenLiveOne(it); else screenOne(it); }
  if (Z.connected){ try { await mtfLevFetch(); } catch(e){} }   // zba65: MTF answers before anything acts on the picks
  $('status').textContent = list.length + ' strategies screened as of ' + SF.end +
    (PICKMODE === 'live' ? ' — re-ranked LIVE (fundamentals as filed; ranking updates every minute while the market is open).' : '.');
  $('btnLoadAll').disabled = false;
  renderCards(); fetchLive(); startLiveLoop();
}
$('btnLoadAll').onclick = loadAllPicks;

/* ---------- Zerodha plumbing (shares the portfolio page's localStorage on this origin) ---------- */
const Z = { connected: false, user: null, held: new Set(), hold: {} };
/* Which strategies' baskets were SENT to Zerodha today — so buying 8 in a row stays legible
   (user 2026-08-30: "show me label basket bought or i will be confused which of 8 are done").
   Marked the moment orders leave for Zerodha (direct API or the Kite popup); browser-local
   (same device that buys), auto-expires at midnight, and the chip un-marks on click if a
   basket was cancelled on Zerodha's page. */
/* Marks are keyed by the REBALANCE (its T date), not the calendar day (user 2026-09-23): a basket
   sent on T must still read "sent" on T+1, or the button re-arms against a ledger that still lists
   the sold exits — and for a stock two strategies share, that re-armed basket would sell the OTHER
   strategy's shares. Each mark also records what was SENT per strategy ({SYM: qty}), so the buy leg
   can tell a sold-then-kept stock (buy it back) from a genuinely kept one. Synced in the same
   token-gated row. MERGED PER STRATEGY, not whole-field newer-wins (1 Oct 2026: #8/#7/#6 bought within 11 s, a
   device's copy without #7 won and #7's card re-armed a second ₹2.6 Cr buy): each mark carries when it was set (at)
   and an un-mark leaves a dated tombstone (off), so devices' lists UNION and only a deliberate un-mark removes one —
   the auto-pilot's never-send-twice guard rests on this. */
function zbRebKey(){ return rebalWindow().tIso; }
function zbMarkDoc(field){ try { const d = zbaDoc()[field]; if (d && d.k === zbRebKey()) return { k: d.k, ids: Array.isArray(d.ids) ? d.ids.slice() : [], syms: Object.assign({}, d.syms || {}),
    at: Object.assign({}, d.at || {}), off: Object.assign({}, d.off || {}) }; } catch(e){} return { k: zbRebKey(), ids: [], syms: {}, at: {}, off: {} }; }
function zbMarkReb(field, id, on, sent){ try {
    const m = zbMarkDoc(field), a = new Set(m.ids), now = Date.now();
    on ? a.add(id) : a.delete(id);
    if (on){ m.at[id] = now; delete m.off[id]; } else { m.off[id] = now; delete m.at[id]; }
    if (on && sent){ const cur = m.syms[id] = Object.assign({}, m.syms[id] || {}); for (const k in sent) cur[k] = (+cur[k] || 0) + (+sent[k] || 0); } else if (!on) delete m.syms[id];
    const d = zbaDoc(); d[field] = { k: m.k, ids: [...a], syms: m.syms, at: m.at, off: m.off }; d.ts = now;
    localStorage.setItem(ZBA_LS, JSON.stringify(d));
    clearTimeout(zbaSet._t); zbaSet._t = setTimeout(zbaPush, 1200);
  } catch(e){} renderCards(); }
function zbSentSyms(field, id){ return (zbMarkDoc(field).syms || {})[id] || {}; }
function zbBoughtSet(){ return new Set(zbMarkDoc('boughtReb').ids); }
function zbSetBought(id, on, sent){ zbMarkReb('boughtReb', id, on, sent); }
/* Zerodha's SEBI static-IP rule (Apr-2026) rejects API order placement from a non-whitelisted IP —
   our Cloudflare worker has no static IP, so direct /order can't work here; the Kite basket popup
   (you confirm on Zerodha's page) has no such requirement. Detect that reject and fall back. */
function ipBlocked(msg){ return /no ips|static ip|whitelist|allowed ip/i.test(msg || ''); }
const zWorker = () => { try { return (localStorage.getItem('pf_kite_worker') || '').replace(/\/+$/, ''); } catch(e){ return ''; } };
const zToken  = () => { try { return localStorage.getItem('pf_token') || ''; } catch(e){ return ''; } };
async function zFetch(path, opts){
  const o = Object.assign({}, opts || {});
  o.headers = Object.assign({ 'X-PF-Token': zToken() }, o.headers || {});
  try { const r = await fetch(zWorker() + path, o);
    let j = null; try { j = await r.json(); } catch(e){}
    return { st: r.status, j };
  } catch(e){ return { st: 0, j: null }; }
}
function zPill(txt, cls){ const b = $('zStatus'); b.textContent = txt; b.className = 'zpill' + (cls ? ' ' + cls : ''); }
async function zInit(){
  $('btnZLogin').style.display = 'none';
  if (!zWorker() || !zToken()){ zPill('Zerodha: not set up here', 'warn'); return; }
  const { st, j } = await zFetch('/status');
  if (st !== 200 || !j){ zPill('Zerodha: worker unreachable', 'warn'); return; }
  cloudProbe(true);
  if (!j.connected){ Z.connected = false; zPill('Zerodha: not connected today', 'warn');
    $('btnZLogin').style.display = ''; return; }
  Z.connected = true; Z.user = j.user || '';
  zPill('● ' + Z.user, 'ok');
  await zHoldRefresh();
  renderCards();
}
/* Kite /holdings, kept as PER-PRODUCT buckets: an MTF-funded holding has top-level quantity 0 —
   the real qty sits in the mtf object (user-caught 2026-08-27). Sells must name the bucket:
   product MTF closes the MTF position, CNC sells demat shares. Pledged (collateral) is NOT
   sellable without unpledging, so it stays out of both buckets on purpose. */
/* ---------- the name Zerodha trades a stock under TODAY (user 2026-09-28: NSE moved HFCL to its BE series) ----------
   When NSE moves a stock to trade-for-trade, Kite drops "HFCL" and lists "HFCL-BE"; an order under the old name is
   refused. The Oracle box reads Zerodha's instrument list once a day (GET /ticks/symbols). ordSym() swaps in today's
   name ONLY where an order, a margin check or a Kite basket leaves this page — every book, sent-mark, proceeds and
   fills lookup stays keyed by our own symbol (baseSym folds HFCL-BE back to HFCL). */
const KSYM = { map: {}, day: '' };
const baseSym = s => String(s || '').replace(/-(BE|BZ|BL)$/, '');
async function kiteSyms(list){
  const today = new Date(Date.now() + 330 * 60000).toISOString().slice(0, 10);
  if (KSYM.day && KSYM.day !== today){ KSYM.map = {}; KSYM.day = ''; }
  const want = [...new Set((list || []).map(baseSym))].filter(s => s && !(s in KSYM.map));
  if (!want.length || !Z.connected || !zWorker()) return;
  for (let i = 0; i < want.length; i += 150){
    try { const r = await zFetch('/ticks/symbols?i=' + encodeURIComponent(want.slice(i, i + 150).join(',')));
      if (r.st === 200 && r.j && r.j.ok){ Object.assign(KSYM.map, r.j.map || {}); KSYM.day = today; } } catch(e){}
  }
}
const ordSym = s => KSYM.map[baseSym(s)] || s;   // unknown to the box → send our own name and let Zerodha's error speak
/* the name tag beside a stock: "→ HFCL-BE" when Zerodha trades it under another name today (any series change, either way,
   incl. SME → main board); a red "not listed today" when Zerodha lists it under NO name (renamed, suspended or delisted —
   an order would be refused, so check it by hand). Nothing until the box has answered for that stock. */
function nameTag(sym){ const m = KSYM.map[baseSym(sym)];
  if (m === undefined || m === sym) return '';
  if (m === null) return ' <span class="tag exit" title="Zerodha does not list ' + esc(sym) + ' on NSE today under any series \u2014 renamed, suspended or delisted? An order under this name would be refused; check it by hand before selling">not listed today</span>';
  return ' <span class="sym" title="trades on Zerodha today as ' + esc(m) + ' \u2014 orders go out under that name automatically">\u2192 ' + esc(m) + '</span>'; }
function nameSummary(syms){ const moved = [], gone = []; [...new Set(syms.map(baseSym))].forEach(s => { const m = KSYM.map[s]; if (m === null) gone.push(s); else if (m && m !== s) moved.push(s + '\u2192' + m); });
  return { moved: moved, gone: gone, known: syms.filter(s => KSYM.map[baseSym(s)] !== undefined).length }; }
async function zHoldRefresh(){
  const h = await zFetch('/holdings');
  if (h.st === 200 && h.j && h.j.data){
    Z.hold = {};
    h.j.data.forEach(r => { const k = baseSym(r.tradingsymbol), p = Z.hold[k] || { mtf: 0, cnc: 0, coll: 0 };   // HFCL-BE / BSE HFCL are our HFCL
      Z.hold[k] = { mtf: p.mtf + ((r.mtf || {}).quantity || 0), cnc: p.cnc + (r.quantity || 0) + (r.t1_quantity || 0), coll: p.coll + (r.collateral_quantity || 0) }; });
    Z.hraw = {};   // the cash plan's inputs: MTF qty / entry value / own margin / avg, demat qty, prices
    /* zba41: mu/cu = shares SOLD TODAY (Kite's used_quantity). Until settlement Kite keeps an MTF lot's value and
       margin for the WHOLE original lot, so the plan prices a lot per original share (qty + used) — dividing by the
       shares left made a half-sold lot's loan look 2-3x bigger (30 Sep: #1 "freed −₹2.73 Cr"). */
    h.j.data.forEach(r => { const k = baseSym(r.tradingsymbol), m = r.mtf || {}, a = Z.hraw[k] || { mq: 0, mu: 0, cq: 0, cu: 0, mval: 0, mim: 0, mavgV: 0, ltp: 0, close: 0 };
      a.mq += m.quantity || 0; a.mu += m.used_quantity || 0; a.cq += (r.quantity || 0) + (r.t1_quantity || 0) + (r.collateral_quantity || 0); a.cu += r.used_quantity || 0;
      a.mval += m.value || 0; a.mim += m.initial_margin || 0;
      a.mavgV += (m.average_price || 0) * ((m.quantity || 0) + (m.used_quantity || 0)); a.ltp = r.last_price || a.ltp; a.close = r.close_price || a.close;
      a.mavg = (a.mq + a.mu) ? a.mavgV / (a.mq + a.mu) : 0; Z.hraw[k] = a; });
    Z.held = new Set(h.j.data.filter(r => ((r.quantity||0)+(r.t1_quantity||0)+(r.collateral_quantity||0)+((r.mtf||{}).quantity||0)) > 0)
                             .map(r => baseSym(r.tradingsymbol)));
    kiteSyms(Object.keys(Z.hold));   // today's Zerodha names for everything held
  }
}
$('btnZLogin').onclick = () => {
  const k = (function(){ try { return localStorage.getItem('pf_kite_key') || ''; } catch(e){ return ''; } })();
  if (!k){ ktoast('No API key saved in this browser — connect once from Positions & funds', 5000); return; }
  location.href = 'https://kite.zerodha.com/connect/login?v=3&api_key=' + encodeURIComponent(k);
};
$('btnZSetup').onclick = () => { const b = $('zSetupBox'); b.style.display = b.style.display === 'none' ? '' : 'none'; $('zWUrl').value = zWorker(); };
$('zWSave').onclick = () => { const v = $('zWUrl').value.trim().replace(/\/+$/, '');
  if (!/^https:\/\/.+/.test(v)){ ktoast('That does not look like an https worker URL'); return; }
  try { localStorage.setItem('pf_kite_worker', v); } catch(e){}
  $('zSetupBox').style.display = 'none'; zInit(); };
zInit();

/* ---------- strategy blocks (rebalance-calendar anatomy) ---------- */
function cardMeta(cfg){
  const bits = ['Top ' + (cfg.topN || '?')];
  if (cfg.indexName) bits.push(String(cfg.indexName).replace('__FNO__', 'F&O'));
  return bits.join(' · ');
}
/* ================= REBALANCE WIZARD (user 2026-09-23, world-class #2) =================
   One card at the top of the panel that knows which leg today is (sell day T, buy days T+1..T+3, the
   eve, or off-window) and lists live checks for it — connected, cloud slicer, books, picks + the right
   screen mode, exits/stragglers/buy-backs, timing, baskets sent, proceeds captured, leverage checked,
   ledger updated — each with a one-tap fix. Pure computation in wizardSteps() (unit-tested), HTML in
   renderWizard(), re-rendered with every renderCards(). */
const istNow = () => new Date(Date.now() + 330 * 60000);
const hhmm = d => String(d.getUTCHours()).padStart(2, '0') + ':' + String(d.getUTCMinutes()).padStart(2, '0');
const LST = { at: 0, j: null, busy: false };   // v4: the box's ledger status (today's order-book snapshot, tags, last apply), refreshed by ledgerStatus()
/* 'Fills capture' row: the box snapshots the day's order book at 15:35 IST (needs the Kite token armed) — the reconcile reads those */
function wizSnap(S, now){
  if (!cloudOn()) return; const L = LST.j;
  if (!L){ S('snap', 'off', 'Fills capture: checking the box\u2026', '', ''); return; }
  if (L.snapToday){ const sn = (L.snapshots || []).find(x => x.date === L.today) || {}; S('snap', 'ok', 'Today\u2019s order book captured on the box (' + (sn.orders || 0) + ' fill' + (sn.orders === 1 ? '' : 's') + (sn.captured ? ', ' + String(sn.captured).slice(11, 16) : '') + ')', 'the reconcile reads these \u00b7 tap to refresh after late fills', 'capture'); }
  else if (hhmm(now) < (L.snapAt || '15:35')) S('snap', 'info', 'The box captures today\u2019s fills at ' + (L.snapAt || '15:35'), 'stay logged in to Zerodha until then', Z.connected ? 'capture' : '');
  else S('snap', 'warn', 'Today\u2019s fills not captured yet', Z.connected ? 'capture now \u2014 before midnight (Kite forgets yesterday\u2019s orders)' : 'needs Zerodha connected', Z.connected ? 'capture' : 'login');
}
function wizardList(){ return spList(uniqStrategies(), loadFavs()); }
function wizardSteps(){
  const RW = rebalWindow(), list = wizardList(), now = istNow(), steps = [];
  const S = (k, st, label, detail, act) => steps.push({ k: k, st: st, label: label, detail: detail || '', act: act || '' });
  const okc = c => c ? 'ok' : 'bad';
  const t0 = (function(){ const d = new Date(RW.tIso + 'T00:00:00Z'); let q = new Date(d.getTime() - 864e5); while (isOff(q)) q = new Date(q.getTime() - 864e5); return q.toISOString().slice(0, 10); })();
  const today = now.toISOString().slice(0, 10);
  const leg = RW.sellIn ? 'sell' : RW.buyIn ? 'buy' : (today === t0 ? 'eve' : 'off');
  if (leg === 'off' || leg === 'eve'){
    S('when', 'info', leg === 'eve' ? 'Tomorrow is the sell day' : 'Next rebalance', 'sell the exits near the ' + RW.tlab + ' close \u00b7 buy the entries the morning of ' + RW.t1lab);
    S('cal', RW.calMissing.length ? 'warn' : (RW.calLoaded ? 'ok' : 'warn'), RW.calLoaded ? ('NSE holiday calendar: ' + (RW.calYears.join(', ') || 'none') + (RW.calMissing.length ? ' \u2014 no list yet for ' + RW.calMissing.join(', ') : '')) : 'NSE holiday calendar not loaded \u2014 weekends only', RW.calMissing.length ? 'add next year\u2019s list to docs/nse_holidays.json (published by NSE in December)' : 'sessions skip exchange holidays');
    return { leg: leg, RW: RW, steps: steps };
  }
  const books = list.filter(it => { const h = heldFor(it.cfg); return h && h.rows.length; });
  const loaded = list.filter(it => PICKS[it.id] && PICKS[it.id].rows.length);
  if (RW.calMissing.length || !RW.calLoaded) S('cal', 'warn', RW.calLoaded ? 'NSE holiday list missing for ' + RW.calMissing.join(', ') : 'NSE holiday calendar not loaded', 'dates assume weekends only \u2014 check the exchange calendar');
  S('zerodha', okc(Z.connected), Z.connected ? 'Zerodha connected \u2014 ' + Z.user : 'Zerodha not connected', Z.connected ? 'session ends 6:00 AM tomorrow' : 'daily login needed before anything can be sent', Z.connected ? '' : 'login');
  S('cloud', cloudOn() ? 'ok' : (CLOUD.ok === false ? 'warn' : 'off'), cloudOn() ? 'Cloud slicer on' : (CLOUD.ok === false ? 'Cloud slicer unavailable \u2014 baskets slice in this tab' : (cloudWanted() ? 'Cloud slicer: checking\u2026' : 'Cloud slicer switched off \u2014 in-tab slicing')), cloudOn() ? 'baskets keep running if this tab closes' : (CLOUD.ok === false ? 'keep this tab open while a basket runs' : ''), (!cloudOn() && CLOUD.ok !== false) ? 'cloud' : '');
  const feedOn = list.some(it => !!heldFor(it.cfg));   // zba58: after a sell-all every book is EMPTY but the feed is here — not "missing"
  S('feed', okc(feedOn), books.length ? books.length + ' strategy books loaded' : feedOn ? 'Strategy books loaded \u2014 all empty after the ' + RW.tlab + ' sell-all' : 'No strategy books \u2014 holdings feed missing',
    books.length ? '' : feedOn ? 'the buy baskets size from the cash plan (Re-plan), not from exit proceeds' : 'needs the pf token in this browser');
  { const NS = nameSummary(books.flatMap(it => heldFor(it.cfg).rows.map(h => h.sym)));   // today's Zerodha names for everything the books hold
    if (NS.gone.length) S('names', 'warn', NS.gone.length + ' held stock' + (NS.gone.length === 1 ? '' : 's') + ' not listed on Zerodha today: ' + NS.gone.join(', '), 'renamed, suspended or delisted? orders under the old name are refused \u2014 check by hand', '');
    else if (NS.moved.length) S('names', 'ok', 'Zerodha names checked \u2014 ' + NS.moved.join(', '), 'orders go out under today\u2019s name automatically', '');
    else if (NS.known) S('names', 'ok', 'Zerodha names checked \u2014 all held stocks trade under their usual name', '', ''); }
  S('picks', (loaded.length === list.length && list.length) ? 'ok' : 'bad', 'Picks loaded ' + loaded.length + '/' + list.length, '', loaded.length === list.length ? '' : 'load');
  if (leg === 'sell'){
    const mkt = marketOpen();
    const fresh = loaded.filter(it => livePicksOk(PICKS[it.id]));
    S('mode', !loaded.length ? 'off' : (fresh.length === loaded.length ? 'ok' : (mkt ? 'bad' : 'warn')),
      PICKMODE === 'live' ? 'Live picks \u2014 ' + fresh.length + '/' + loaded.length + ' fresh (< 3 min)' : 'Rebalance picks selected \u2014 today\u2019s sells need \u26a1 Live picks',
      mkt ? 'the ' + RW.tlab + ' close screen bakes only this evening' : 'market closed \u2014 live re-rank pauses', PICKMODE === 'live' ? (fresh.length === loaded.length ? '' : 'loadall') : 'live');
    let nEx = 0, val = 0, nBd = 0, todo = 0, sent = 0, withEx = 0, startBy = null, slices = 0, nMv = 0; const sold = zbSoldSet();
    books.forEach(it => { const X = sellExits(it); if (!X.known) return;
      const ex = X.exits; if (!ex.length) return; nEx += ex.length; val += X.est; nMv += ex.filter(r => r.mv > 0).length;
      if (!ex.some(r => (r.mv || 0) < r.h.qty)) return;   // zba47: every exit moves to another strategy — no sell basket to send
      withEx++;
      nBd += X.rows.filter(r => r.bd).length;
      const td = ex.filter(r => r.remain == null ? (r.mv || 0) < r.h.qty : r.remain > 0); todo += td.length;
      if (sold.has(it.id)) sent++;
      const rt = td.length ? sellRuntime(td.map(r => ({ h: { sym: r.h.sym, qty: (r.remain != null ? r.remain : r.h.qty), avg: r.h.avg }, px: r.px }))) : null;
      if (rt){ slices += rt.tot; if (rt.startBy && (!startBy || rt.startBy < startBy)) startBy = rt.startBy; } });
    S('exits', nEx ? 'info' : (loaded.length ? 'ok' : 'off'), nEx + ' exit' + (nEx === 1 ? '' : 's') + ' across ' + withEx + ' strateg' + (withEx === 1 ? 'y' : 'ies') + (val ? ' \u2248 ' + zinr(val) : '') + (nMv ? ' \u00b7 ' + nMv + ' mov' + (nMv === 1 ? 'es' : 'e') + ' to another strategy instead of selling' : ''), nBd ? nBd + ' borderline \u2014 sell those last (~3:25)' : (loaded.length ? 'no borderline names' : 'load picks first'), nEx ? 'sellside' : '');
    const late = !!(startBy && hhmm(now) > startBy);
    { const P = cpDoc(), fz = cpSellsStarted();
      S('cplan', P ? (P.acct.short ? 'warn' : 'ok') : 'warn', P ? 'Cash plan ' + hhmm(new Date(P.at + 330 * 60000)) + (P.acct.short ? ' \u2014 short ' + zinr(P.acct.short) : ' \u2014 spare ' + zinr(P.acct.spare)) : 'Cash plan not worked out yet',
        P ? (fz ? 'frozen \u2014 the sells have started' : 'refreshes itself every 5 min until the first sell basket') : 'every slot the same size, Cash % of the shares kept back as cash', (P && fz) ? '' : 'cplan'); }
    S('timing', !loaded.length ? 'off' : (!todo ? 'ok' : (late ? 'warn' : 'info')), todo ? (slices + ' slice' + (slices === 1 ? '' : 's') + ' still to send, 10 equal parts a stock over 30 min' + (startBy ? ' \u2014 start by ' + startBy + ' for the full spread before 3:28' : '')) : (withEx ? 'All exit shares sent' : 'Nothing to sell'), late ? 'past the start-by time \u2014 start now' : ('now ' + hhmm(now) + ' IST'), todo ? 'sellside' : '');
    S('sent', withEx ? (sent === withEx ? 'ok' : (sent ? 'warn' : 'bad')) : 'off', 'Sell baskets sent ' + sent + '/' + withEx, '', sent < withEx ? 'sellside' : '');
    const cap = books.filter(it => proceedsOf(it.id)).length;
    S('proceeds', sent ? (cap >= sent ? 'ok' : 'warn') : 'off', 'Sell proceeds captured ' + cap + '/' + sent, (sent && cap < sent) ? 'auto-captures ~2 min after a basket finishes \u00b7 \u21bb proceeds chip to redo' : 'funds tomorrow\u2019s buys', '');
    wizSnap(S, now);
  } else {
    const legs = loaded.map(it => buyLeg(PICKS[it.id], RW)), okN = legs.filter(l => l.ok).length, bad = legs.find(l => !l.ok);
    S('mode', !loaded.length ? 'off' : (okN === loaded.length ? 'ok' : 'bad'),
      !loaded.length ? 'Load the picks first' : (okN === loaded.length) ? 'Official ' + RW.tlab + ' close screen on all ' + okN : (PICKMODE === 'live' ? 'Live picks selected \u2014 buys need Rebalance picks dated ' + RW.tlab : 'Waiting for the ' + RW.tlab + ' close in the data (' + okN + '/' + loaded.length + ' ready)'),
      bad ? bad.msg : 'the screen the backtest holds', okN === loaded.length ? '' : (PICKMODE === 'live' ? 'reb' : 'loadall'));
    let strag = 0, backs = 0, entries = 0, withEnt = 0, bought = 0; const bt = zbBoughtSet();
    books.forEach(it => { const p = PICKS[it.id]; if (!p || !p.rows.length) return;
      const X = sellExits(it); strag += X.exits.filter(r => r.remain == null ? (r.mv || 0) < r.h.qty : r.remain > 0).length;
      const rb = rebuyRows(it, p); backs += rb.length;
      const cp = planFor(it), moved = sym => { if (!cp) return false; const L = liveQ(sym), N = planNeed(it, cp, sym, (L && L.ltp != null) ? L.ltp : cp.px[sym]); return !!(N && N.mvIn > 0 && N.need === 0); };   // zba47: arrives by a move, nothing to buy
      const held = heldFor(it.cfg), hs = new Set(held.rows.map(h => h.sym)), en = p.rows.filter(r => !hs.has(r.sym) && !moved(r.sym)).length + rb.length;
      if (en){ withEnt++; entries += en; if (bt.has(it.id)) bought++; } });
    S('strag', strag ? 'warn' : (loaded.length ? 'ok' : 'off'), strag ? strag + ' straggler' + (strag === 1 ? '' : 's') + ' to sell (kept on ' + RW.tlab + ', out of the final screen)' : 'No stragglers', '', strag ? 'sellside' : '');
    S('backs', backs ? 'warn' : (loaded.length ? 'ok' : 'off'), backs ? backs + ' buy-back' + (backs === 1 ? '' : 's') + ' (sold on ' + RW.tlab + ', still in the final screen)' : 'No buy-backs needed', backs ? 'pre-ticked in the \u26a1 dialog at the sold quantity' : '', backs ? 'buyside' : '');
    const cap = books.filter(it => proceedsOf(it.id)).length;
    S('proceeds', books.length ? (cap === books.length ? 'ok' : 'warn') : 'off', 'Actual sell proceeds for ' + cap + '/' + books.length + ' strategies', cap < books.length ? 'the rest size from today\u2019s prices (an estimate)' : 'buys sized from real fills', '');
    S('lev', LEV ? (LEV.blocked.length ? 'warn' : 'ok') : 'bad', LEV ? ('Leverage checked ' + hhmm(new Date(LEV.at + 330 * 60000)) + (LEV.blocked.length ? ' \u2014 MTF blocked: ' + LEV.blocked.join(', ') : ' \u2014 no MTF-blocked entrants')) : 'Leverage not checked yet', (LEV && LEV.blocked.length) ? 'those need the FULL amount in cash (auto-CNC)' : '', LEV ? '' : 'lev');
    { const P = cpDoc(); S('cplan', P ? 'ok' : 'warn', P ? 'Buys sized by the cash plan (' + hhmm(new Date(P.at + 330 * 60000)) + ')' : 'No cash plan \u2014 buys use the normal sizing', P ? 'a strategy whose screen changed since falls back to the normal sizing' : '', ''); }
    S('bought', withEnt ? (bought === withEnt ? 'ok' : (bought ? 'warn' : 'bad')) : (loaded.length ? 'ok' : 'off'), withEnt ? 'Buy baskets sent ' + bought + '/' + withEnt + ' (' + entries + ' entr' + (entries === 1 ? 'y' : 'ies') + ')' : 'Nothing to buy', '', bought < withEnt ? 'buyside' : '');
    const ledgerDone = !!books.length && books.every(it => { const p = PICKS[it.id]; if (!p || !p.rows.length) return false; const held = heldFor(it.cfg), hs = new Set(held.rows.map(h => h.sym)); return !p.rows.some(r => !hs.has(r.sym)) && !held.rows.some(h => !p.rows.some(r => r.sym === h.sym)); });
    wizSnap(S, now);
    S('ledger', ledgerDone ? 'ok' : 'warn', ledgerDone ? 'Books match the official screen' : 'Books not updated yet \u2014 reconcile from the fills', ledgerDone ? 'the cloud ledger is current' : 'the box reconciles from the captured fills; you confirm before it writes', ledgerDone ? '' : 'reconcile');
  }
  return { leg: leg, RW: RW, steps: steps };
}
const WZ_ICON = { ok: '\u2713', warn: '\u26a0', bad: '\u2717', info: '\u2022', off: '\u2013' };
const WZ_ACT = { cplan: 'Plan cash', login: 'Login', cloud: 'Cloud on', load: 'Load picks', loadall: 'Refresh picks', live: 'Live picks', reb: 'Rebalance picks', sellside: 'Sell side', buyside: 'Buy side', lev: 'Check leverage', capture: 'Capture now', reconcile: 'Reconcile books' };
function renderWizard(){
  let box = $('spWizard');
  if (!box){ const ch = $('spChips'); if (!ch) return; box = document.createElement('div'); box.id = 'spWizard'; ch.insertAdjacentElement('beforebegin', box); }
  let W; try { W = wizardSteps(); } catch(e){ box.innerHTML = ''; return; }
  const RW = W.RW, live = (W.leg === 'sell' || W.leg === 'buy');
  const title = W.leg === 'sell' ? 'Sell day \u2014 ' + RW.tlab + ' (month-end close)' : W.leg === 'buy' ? 'Buy day \u2014 ' + (RW.planned ? RW.t1lab + ' morning' : 'buffer day (planned ' + RW.t1lab + ')') : W.leg === 'eve' ? 'Rebalance tomorrow' : 'Rebalance';
  const done = W.steps.filter(x => x.st === 'ok').length, total = W.steps.filter(x => x.st !== 'info' && x.st !== 'off').length;
  box.innerHTML = '<div class="bal wz"><div class="bal-h"><b>' + esc(title) + '</b><span class="sub">' + (live ? done + ' of ' + total + ' checks green' : esc(W.steps[0].detail)) + '</span></div>' +
    (live ? W.steps : W.steps.slice(1)).map(x => '<div class="wz-row wz-' + x.st + '"><span class="wz-ic">' + WZ_ICON[x.st] + '</span><span class="wz-l"><b>' + esc(x.label) + '</b>' + (x.detail ? ' <span class="sym">' + esc(x.detail) + '</span>' : '') + '</span>' + (x.act ? '<button class="btn wz-b" data-wz="' + x.act + '">' + esc(WZ_ACT[x.act]) + '</button>' : '') + '</div>').join('') + '</div>';
  if (live) ledgerStatus();   // v4: keep the box's ledger status fresh on the live legs (throttled inside)
  try { renderAuto(); } catch(e){}
}
function wizardAct(a){
  if (a === 'login'){ const b = $('btnZLogin'); if (b) b.click(); }
  else if (a === 'cloud'){ try { localStorage.setItem('sw_cloud_slicer', '1'); } catch(e){} cloudProbe(true); }
  else if (a === 'load' || a === 'loadall'){ const b = $('btnLoadAll'); if (b) b.click(); }
  else if (a === 'live' || a === 'reb'){ if ((a === 'live') !== (PICKMODE === 'live')) $('spMode').click(); }
  else if (a === 'sellside' || a === 'buyside'){ if ((a === 'sellside') !== (SIDE === 'sell')) $('spSide').click(); }
  else if (a === 'capture'){ ledgerCapture(); }
  else if (a === 'cplan'){ cashPlanRun(false); }
  else if (a === 'reconcile'){ ledgerOpen(); }
  else if (a === 'lev'){ if (SIDE !== 'buy') $('spSide').click(); setTimeout(() => { const g = $('levGo'); if (g) g.click(); else ktoast('Load the picks first \u2014 the leverage check needs the entrants'); }, 300); }
}
function renderCards(){
  if (document.querySelector('#cards [data-arm="1"], #buyall [data-arm="1"]')) return;   // an armed Sell/Buy confirm is showing — don't rebuild under it
  const favs = loadFavs();
  const all = uniqStrategies();
  // favourites float to the top; the chips narrow the list (★ on by default when stars exist)
  const list = spList(all, favs);
  try { all.forEach(swApply); } catch(e){}   // zba65: the MTF swaps (synced) on the current screen
  if (Z.connected) mtfLevKick();
  const NUM = blockNums(list), favNum = cfg => NUM.get((list.find(x => x.cfg === cfg) || {}).id) || 0;   // the same number the This-rebalance table shows
  const SM = subMixes();   // 🍀 saved mixes that are part of the ★ set
  spChipsRender(all, spBuckets(all, favs), list);
  if (!list.length){ $('cards').innerHTML = '<div class="empty">No saved strategies found.</div>'; renderBuyAll(list); return; }
  const bought = zbBoughtSet();
  const RW = rebalWindow();
  const h = list.map(it => {
    const en = (typeof strategyEnglish === 'function') ? strategyEnglish(it.cfg) : '';
    const disp = en || nameWithBasis(it.name, it.cfg);
    if (SIDE === 'sell') return sellCardHTML(it, disp, favNum);
    const p = PICKS[it.id];
    const leg = RW.buyIn ? buyLeg(p, RW) : null, backs = p ? rebuyRows(it, p) : [];
    let body = '';
    if (p){
      const cols = p.cols || [];
      body = '<div class="twrap"><table><thead><tr><th>#</th><th>Pick</th><th>Live \u20b9</th><th>Day %</th><th title="Zerodha\u2019s MTF leverage. A pick with no MTF can be swapped for the next-ranked stock that has it \u2014 your choice, per strategy">MTF</th>' + pickColHead(cols) + '</tr></thead><tbody>' +
        p.rows.map(r => {
          const q = liveQ(r.sym); const px = q && q.ltp != null ? q.ltp : r.px;
          const chg = q && q.ltp != null && q.prevClose ? (q.ltp / q.prevClose - 1) * 100 : null;
          const bk = backs.find(b => b.sym === r.sym);
          return '<tr><td class="sym">' + r.rank + '</td>' +
            '<td><b>' + esc(r.sym) + '</b> ' + (bk ? '<span class="tag" style="background:color-mix(in srgb,#c98500 18%,transparent);color:#c98500" title="Sold on the ' + esc(RW.tlab) + ' close but still in the official screen \u2014 buy the same ' + bk.qty.toLocaleString('en-IN') + ' back">buy back</span>' : (Z.held.has(r.sym) ? heldTag(r.sym, it) : '<span class="tag new">new</span>')) +
            (r.swFor ? ' <span class="tag" style="background:color-mix(in srgb,var(--buy) 16%,transparent);color:var(--buy)" title="You swapped ' + esc(r.swFor) + ' (no MTF) for this stock \u2014 rank ' + r.rank + ' of the screen">for ' + esc(r.swFor) + '</span>' : '') +
            (q && q.ltp != null ? '' : ' <span class="badge">EOD</span>') + '</td>' +
            '<td>\u20b9' + (+px).toFixed(2) + baCell(r.sym) + '</td>' +
            '<td class="' + (chg == null ? 'sym' : chg >= 0 ? 'up' : 'down') + '">' + (chg == null ? '\u2014' : (chg >= 0 ? '+' : '') + chg.toFixed(2) + '%') + '</td>' + mtfCell(it, r) + pickColCells(cols, r) + '</tr>';
        }).join('') + '</tbody></table></div>' +
        (leg && !leg.ok ? '<div class="khelp">\u26a0 <b>' + esc(leg.msg) + '</b> \u2014 buying is locked until then.</div>' : '');
    }
    const mk = mixMarks(it.cfg, SM);
    const cpX = planFor(it), outPlan = !!(cpX && cpX.excl);   // zba55: outside the chosen mix — its block says so and offers no buy
    if (outPlan && body) body = '<div class="khelp" style="margin-top:0"><b>Not in the cash plan' + ((cpDoc() || {}).set ? ' (' + esc(cpDoc().set) + ')' : '') + '</b> \u2014 this strategy sells everything on the Sell side and buys nothing; its money joins the plan. Its screen is shown for reference only.</div>' + body;
    return '<div class="sblk' + (mk.length ? ' mixed' : '') + '"><div class="shead">' + (favNum(it.cfg) ? '<span class="snum' + (mk.length ? ' mixn' : '') + '" style="font-size:11px;background:var(--buy);color:#fff;border-color:var(--buy);padding:1px 6px;margin:0 4px 0 0">#' + favNum(it.cfg) + '</span>' : '') + '<span class="nm2" title="Code-name: ' + esc(nameWithBasis(it.name, it.cfg)) + '">' + (isFavCfg(loadFavs(), it.cfg) ? '\u2605 ' : '') + esc(disp) + '</span>' + mixChips(mk) +
      (it._priv ? '<span class="tag new">private</span>' : '') +
      (bought.has(it.id) ? '<span class="tag keep" data-unbought="' + esc(it.id) + '" title="Basket sent to Zerodha this rebalance \u2014 click if that was cancelled" style="cursor:pointer">\u2713 bought</span>' : '') +
      '<span class="sym">' + esc(cardMeta(it.cfg)) + (p ? (p.live ? ' \u00b7 LIVE picks \u00b7 close ' + esc(p.asOf) + ' + prices ' + (p.liveTs ? new Date(p.liveTs).toTimeString().slice(0, 5) : 'now') : ' \u00b7 picks as of ' + esc(p.asOf)) : '') + '</span>' +
      (p && p.live ? '<span class="tag new">LIVE</span>' : '') +
      '<span style="margin-left:auto; display:flex; gap:6px">' +
      '<button class="btn" data-load="' + esc(it.id) + '">' + (p ? 'Refresh picks' : 'Picks') + '</button>' +
      (p ? (BUYSLICER[it.id]
              ? '<button class="btn on" data-basket="' + esc(it.id) + '">Buying ' + BUYSLICER[it.id].i + '/' + BUYSLICER[it.id].n + '</button>'
              : (bought.has(it.id)
                   ? (restCount(it)
                        ? '<button class="btn on" data-basket="' + esc(it.id) + '" title="Marked bought, but today\u2019s Zerodha order book shows these picks short of the plan (basket stopped or cancelled) \u2014 opens the basket with only the missing quantities">Buy the rest (' + restCount(it) + ')</button>'
                        : '<button class="btn" disabled title="Already bought this rebalance \u2014 click the \u2713 bought chip to re-enable" style="opacity:.5;cursor:not-allowed;color:var(--up)">\u2713 Bought</button>')
                   : (outPlan
                      ? '<span class="tag exit" title="Outside the chosen mix in the cash plan \u2014 sells everything, buys nothing">No buys \u00b7 not in the plan</span>'
                      : (!RW.buyIn
                        ? '<span class="tag off" title="Buy baskets act only on the morning after month-end \u2014 ' + esc(RW.t1lab) + ' (buffer to ' + esc(RW.t3lab) + '), on the official ' + esc(RW.tlab) + ' close screen, funded by the sell proceeds. Off-window this is a preview only.">Locked \u00b7 arms ' + esc(RW.t1lab) + '</span>'
                        : (leg.ok ? '<button class="btn on" data-basket="' + esc(it.id) + '">Buy basket</button>'
                                  : '<span class="tag warn" title="' + esc(leg.msg) + '">' + (p.live ? 'Rebalance picks required' : 'Waiting for ' + esc(RW.tlab) + ' close') + '</span>'))))) : '') +
      '</span></div>' + body + '</div>';
  }).join('');
  $('cards').innerHTML = h;
  renderBuyAll(list);
  renderWizard();
  for (const id in BUYSLICER){
    const el = (id === '__all__') ? $('balGo') : (id === '__residual__') ? $('residGo') : (id === '__exitall__') ? $('exitAllGo') : (id === '__reenter__') ? $('reenterGo')
      : (document.querySelector('[data-basket="' + id + '"]') || document.querySelector('[data-sellbasket="' + id + '"]'));
    BUYSLICER[id].btn = el || null; if (el) el.textContent = (BUYSLICER[id].sell ? 'Selling ' : 'Buying ') + BUYSLICER[id].i + '/' + BUYSLICER[id].n + (BUYSLICER[id].remote ? ' \u2601' : ''); }
}
/* ---------- THIS REBALANCE: every stock to buy, in one place (user 2026-08-31) ----------
   Eight strategies × three picks means eight blocks to read, and the same stock often appears in
   several of them — the actual shopping list is neither obvious nor deduplicated. This merges
   every loaded strategy's picks into ONE table: a row per stock, which strategies want it
   (numbered as they appear below), the money they contribute together, and the quantity that
   buys at the live price. Money per strategy = the ₹ amount last used in its ⚡ dialog
   (remembered per strategy); strategies with no amount yet are named so you can set one.
   "Buy all" runs the same sliced, NSE-only, tick-aware engine as a single basket. */
/* The buy leg trusts ONE screen: rebalance mode, dated exactly T — the official month-end close the
   backtest holds. A live re-rank on T+1 prices is a different screen; a pick date before T means the
   evening bake has not landed yet (~20:45 IST on T, retry 08:55 IST next morning). */
function buyLeg(p, RW){
  if (!p || !p.rows.length) return { ok: false, msg: 'Load the picks first' };
  if (p.live) return { ok: false, msg: 'Switch to Rebalance picks \u2014 buys use the official ' + RW.tlab + ' close screen, not a live re-rank' };
  if (p.asOf !== RW.tIso) return { ok: false, msg: 'Waiting for the ' + RW.tlab + ' close in the data (picks are as of ' + p.asOf + '; it lands ~8:45 pm, retry 8:55 am) \u2014 refresh picks' };
  return { ok: true, msg: '' };
}
/* Buy-backs (user 2026-09-23): a stock this strategy SOLD on T that the official T-close screen still
   holds. The ledger still lists it as held, so plain sizing would silently skip it; the demat shortfall
   (what the keeping strategies should own minus what Zerodha holds) says it is gone. Same quantity
   back — the backtest never sold it. Funded by its own sale (see buyAllAgg). */
function rebuyRows(it, p){
  const held = heldFor(it.cfg); if (!held || !held.rows.length || held.method === 'reset' || !p || !p.rows.length) return [];
  const PR = proceedsOf(it.id), sold = zbSentSyms('soldReb', it.id), out = [];
  p.rows.forEach(r => { const h = held.rows.find(x => x.sym === r.sym); if (!h) return;
    const soldQ = (PR && PR.filled && PR.filled[r.sym] != null) ? +PR.filled[r.sym] : (+sold[r.sym] || 0); if (soldQ <= 0) return;
    let q = Math.min(h.qty, soldQ);
    if (Z.connected){ const gap = Math.max(0, keeperQty(r.sym, it) + h.qty - dematQty(r.sym)); q = Math.min(q, gap); }
    if (q > 0) out.push({ sym: r.sym, qty: q, px: r.px }); });
  return out;
}
function buyAllAgg(list){
  const agg = {}, missing = [], NUM = blockNums(list);   // numbered like the blocks' badges, not by list position
  let nAct = 0, nEst = 0, nPlan = 0, nPrev = 0;
  list.forEach((it, i) => {
    const p = PICKS[it.id]; if (!p || !p.rows.length) return;
    const cp = planFor(it);   // the cash plan sized this strategy: its buys, nothing else
    const CPD = cpDoc(), o = CPD && CPD.S[it.id];
    if (!cp && o && !o.excl && CPD.acct && CPD.acct.slotP > 0){   // zba55: its screen changed since the plan — preview every new slot at the plan's slot size until Re-plan (the engine's old proceeds sizing read #8 at ₹47 L next to ₹2.5 Cr slots)
      nPrev++; const held = heldFor(it.cfg), hs = (CPD.mode === 'all' || o.sellAll) ? new Set() : new Set(((held && held.rows) || []).map(h => h.sym));
      p.rows.slice(0, it.cfg.topN || 3).forEach(r => { if (hs.has(r.sym)) return; const L = liveQ(r.sym), px = (L && L.ltp != null) ? L.ltp : r.px;
        const a = agg[r.sym] = agg[r.sym] || { sym: r.sym, px: px, amt: 0, from: [], capped: false, back: false }; a.px = px; a.amt += (CPD.size === 'eng' && Object.keys(o.tgt || {}).length ? o.tgt[Object.keys(o.tgt)[0]] : CPD.acct.slotP); a.from.push(NUM.get(it.id)); });
      return; }
    if (cp){ nPlan++; cp.picks.forEach(sym => { const q = cp.buyQ[sym] || 0; if (!q) return; const L = liveQ(sym), px = (L && L.ltp != null) ? L.ltp : cp.px[sym];
        const N = planNeed(it, cp, sym, px); if (!N || !N.need) return;   // zba47: moved-in / already-bought shares are not bought again
        const a = agg[sym] = agg[sym] || { sym: sym, px: px, amt: 0, from: [], capped: false, back: false }; a.px = px; a.amt += q * cp.px[sym] - (N.mvIn + N.got) * px; a.from.push(NUM.get(it.id)); }); return; }
    /* engine sizing (2026-09-01, FIXED): a HOLD strategy funds each NEW entry from its EXIT proceeds ÷ open
       slots — never a fresh full amount. RESET sells its whole book, split topN ways. Proceeds = the ACTUAL
       sell fills captured on T (Option A, user 2026-09-23) when present, else the exits' value at today's
       prices (an estimate — the exits were sold at the T close). Only a strategy with no held book yet (a
       first-ever buy) falls back to the ₹ amount typed in its dialog. */
    const held = heldFor(it.cfg);
    const isReset = !!(held && held.method === 'reset');
    const holdKeep = held && held.rows.length && !isReset;
    const heldSet = holdKeep ? new Set(held.rows.map(x => x.sym)) : null;
    const rows2 = holdKeep ? p.rows.filter(r => !heldSet.has(r.sym)) : p.rows;
    const backs = holdKeep ? rebuyRows(it, p) : [];
    const PR = proceedsOf(it.id);
    let per = 0;
    if (held && held.rows.length){
      const pxOf = h => { const q = liveQ(h.sym); return (q && q.ltp != null) ? +q.ltp : (h.avg || 0); };
      PR ? nAct++ : nEst++;
      if (isReset){ const book = PR ? PR.amt : held.rows.reduce((s, h) => s + h.qty * pxOf(h), 0);
        per = book / (held.topN || p.rows.length); }
      else { const pickSet = new Set(p.rows.map(r => r.sym));
        const backVal = backs.reduce((s, b) => s + ((PR && PR.val && PR.val[b.sym]) || 0), 0);
        const exitVal = PR ? Math.max(0, PR.amt - backVal) : held.rows.filter(h => !pickSet.has(h.sym)).reduce((s, h) => s + h.qty * pxOf(h), 0);
        const stays = held.rows.filter(h => pickSet.has(h.sym)).length;
        per = exitVal / Math.max(1, (held.topN || p.rows.length) - stays); }
    } else { const amt = zbaGet(it.id); if (!amt) missing.push(NUM.get(it.id)); per = amt && rows2.length ? amt / rows2.length : 0; }
    const add = (sym, px0, contrib, back) => {
      const q = liveQ(sym), px = (q && q.ltp != null) ? q.ltp : px0;
      const a = agg[sym] = agg[sym] || { sym: sym, px: px, amt: 0, from: [], capped: false, back: false };
      a.px = px; a.amt += contrib; a.from.push(NUM.get(it.id)); if (back) a.back = true; return a; };
    rows2.forEach(r => { const cap = zbCap(r.sym), contrib = cap > 0 ? Math.min(per, cap) : per;   // per-basket ₹ cap (HFCL)
      const a = add(r.sym, r.px, contrib, false); if (cap > 0 && contrib < per) a.capped = true; });
    backs.forEach(b => { const q = liveQ(b.sym), px = (q && q.ltp != null) ? q.ltp : b.px; add(b.sym, b.px, b.qty * px, true); });
  });
  const rows = Object.values(agg).map(a => Object.assign(a, { qty: (a.amt > 0 && a.px > 0) ? Math.floor(a.amt / a.px) : 0 }))
    .sort((x, y) => (y.amt - x.amt) || (x.sym < y.sym ? -1 : 1));
  return { rows: rows, missing: missing, nAct: nAct, nEst: nEst, nPlan: nPlan, nPrev: nPrev };
}
/* ================= CASH PLAN =================
   zba53 (user 2026-10-29, "The Four, 10% cash" — replaces the zba52 own-money slots): ONE slot size P for every slot of
   every strategy in the plan. Each pick is bought at its full Zerodha MTF leverage (1x for a cash-only pick) and P is
   set so that the own money left as CASH = Cash % (default 10) of everything held in shares — a 10% fall is covered.
     E  = own money in the plan = free cash per Kite /margins (ledger balance + unsettled sale proceeds) + what the
          exits free after Zerodha's loan (+ the MTF loss block back, − 0.11% charges) + the equity in the re-picks a
          reset strategy keeps. Stocks outside every strategy book (ACTIVE, GPECO) are never counted and never sold.
     P  solves  Σ slots cost(P) + c · (P·k + stays) = E   — cost = P ÷ leverage + 0.12% charges (a kept re-pick spends
          its own equity first), k = slots that have a pick, c = Cash %, stays = value of a hold strategy's stays.
          An unfilled slot takes nothing: the picks that exist share all of E. Shares = floor(P ÷ price) per pick,
          summed across the strategies that share a stock. The maths of ~/stocks-cache/mtf-history/four_plan.py.
     Modes — 'swap' (normal): only exits sell; a hold strategy's stays ride at their own value; a reset strategy's
          re-pick is kept and topped up / trimmed to P.  'all' (Sell all & re-enter — this one rebalance, 30 Oct →
          2 Nov): every book row sells, every slot is empty, everything is bought fresh at P from the actual cash.
     "Plan for" a saved mix (🍀 The Four): a strategy outside it sells everything and buys nothing — its money joins E.
     Buy day: once the demat holds none of the books' rows the plan re-runs from the ACTUAL cash in the account. While
     an exit is still held the plan is frozen; a strategy whose final list changed re-plans at the frozen P (inp.fixP).
   Pure maths in planCompute() — ~/stocks-portfolio/tests/test_plan_zba53.js (and the older test_cash_plan.js) */
const CP_BUF = 10e5, CPL = { busy: false, at: 0 };
function solveUp(f, y, hi){   // the largest x in [0, hi] with f(x) <= y, for f increasing
  if (f(hi) <= y) return hi; if (f(0) > y) return 0;
  let lo = 0; for (let i = 0; i < 70; i++){ const m = (lo + hi) / 2; if (f(m) > y) hi = m; else lo = m; } return lo; }
/* the plan's controls — zba54: they live in the SYNCED zba doc (doc.cpo), so every device and the robot's fresh page plan
   with the same Cash % / Plan for / mode. zba53 kept them in this device's localStorage only: Re-plan on another device
   (or the robot's blank context) silently went back to All strategies / Swap exits only and overwrote the synced plan.
   The synced copy wins; localStorage is just the offline fallback (and mirrors the last synced value). */
function cpNorm(o){ o = o || {}; const pct = +o.pct;
  return { pct: (o.pct != null && o.pct !== '' && pct >= 0 && pct <= 90) ? pct : 10, mode: 'swap', set: String(o.set || ''),   // zba85 (user 27-Nov: remove the Mode choice that is not the default): always Swap exits only; a stored 'all' reads as 'swap'. planCompute keeps 'all' only for a plan saved under it.
          
           size: 'eng', szv: +o.szv || 0 }; }
   // zba86 (user 27-Nov, "Yes" to removing Replace exits only too): the Sizing menu is gone, sizing is always Rule E; a stored 'exit' reads as 'eng'.
   // zba83 (user 27-Nov, after the engine+10% backtest: "I want this live engine plus 10% for autopilot as well as in the terminal"): 'eng' = Rule E,
   // each strategy's new slots share what ITS OWN exits sell (the backtest engine's sizing), all scaled by one number so Cash % of the shares stays cash.
   // It is the default. zba84 (user 27-Nov: "Remove that equal slot settings from terminal"): Rule B is out of the Sizing menu and a stored 'slot'
   // reads as 'eng'; planCompute still knows 'slot' only so a plan saved under Rule B can be shown and re-planned on its final list.
   // zba74 (user 13-Nov): 'exit' = Rule A, each strategy re-buys only the share value it sold, the rest stays cash; 'slot' = Rule B, equal slots + Cash %.
   // zba76 (user 13-Nov, after the 2020-21 / 2023-24 backtests: "ok Rule B then … terminal me bhi add kar do"): Rule B is the default again.
   // A stored 'exit' counts only if it was picked in the Sizing menu after zba76 (szv >= 76) — the zba74/75 default had written 'exit' into every saved doc.
function cpOpts(){ let o = null;
  try { const d = zbaDoc().cpo; if (d && typeof d === 'object' && (d.pct != null || d.mode || d.set != null || d.size)) o = d; } catch (e){}
  if (!o) try { o = JSON.parse(localStorage.getItem('sw_cp_opts') || 'null'); } catch (e){}
  return cpNorm(o); }
function cpSetOpts(ch){ const o = cpNorm(Object.assign(cpOpts(), ch, (ch && ch.size) ? { szv: 83 } : {}));
  try { const d = zbaDoc(); d.cpo = Object.assign({}, o, { ts: Date.now() }); d.ts = Date.now(); localStorage.setItem(ZBA_LS, JSON.stringify(d)); } catch (e){}
  try { localStorage.setItem('sw_cp_opts', JSON.stringify(o)); } catch (e){}
  try { zbaPush(); } catch (e){}
  return o; }
/* the plan doc vs the controls now: '' when they agree, else what differs (shown in the Cash plan header) */
const planSize = P => (P && P.size === 'exit') ? 'exit' : (P && P.size === 'eng') ? 'eng' : 'slot';   // plans saved before zba74 were equal-slot plans
const sizeLab = z => z === 'exit' ? 'Rule A · Replace exits only' : z === 'eng' ? 'Rule E · Engine slots + Cash %' : 'Rule B · Equal slots + Cash %';
function cpMismatch(P){ if (!P) return ''; const o = cpOpts(), d = [];
  if (P.mode !== o.mode) d.push('mode now ' + (o.mode === 'all' ? 'Sell all & re-enter' : 'Swap exits only') + ' (plan: ' + (P.mode === 'all' ? 'Sell all & re-enter' : 'Swap exits only') + ')');
  if (String(P.set || '') !== o.set) d.push('plan for now ' + (o.set || 'All strategies') + ' (plan: ' + (P.set || 'All strategies') + ')');
  const ps = planSize(P); if (ps !== o.size) d.push('sizing now ' + sizeLab(o.size) + ' (plan: ' + sizeLab(ps) + ')');
  const pp = Math.round((P.cashPct != null ? P.cashPct : 0.1) * 1000) / 10; if (ps !== 'exit' && o.size !== 'exit' && pp !== o.pct) d.push('cash now ' + o.pct + '% (plan: ' + pp + '%)');
  return d.join(' · '); }
function cpExclIds(books, opt){   // strategies with a book that are OUTSIDE the chosen saved mix → sell all, buy nothing
  if (!opt.set) return []; const m = subMixes().find(x => x.label === opt.set); if (!m) return [];
  return books.filter(it => !mixMarks(it.cfg, [m]).length).map(it => it.id); }
function planCompute(inp){
  const H = inp.hraw || {}, PX = inp.px || {}, LV = inp.lev || {}, warn = [], gone = [];
  const byExit = inp.size === 'exit', byEng = inp.size === 'eng', c = byExit ? 0 : Math.max(0, inp.cashPct != null ? +inp.cashPct : 0.10), sellAllMode = inp.mode === 'all', EX = new Set(inp.excl || []);
  const price = s => +(PX[s] || (H[s] && H[s].ltp) || 0);
  const mtfOk = s => LV[s] != null && LV[s] > 1.05;
  const pos = s => { const h = H[s]; if (!h) return null;
    const mq0 = (h.mq || 0) + (h.mu || 0), cq0 = (h.cq || 0) + (h.cu || 0), tot = mq0 + cq0;   // zba41: per ORIGINAL share (qty + sold today) — see zHoldRefresh
    return { mfrac: tot ? mq0 / tot : 0, loan: mq0 ? ((h.mval || 0) - (h.mim || 0)) / mq0 : 0, block: mq0 ? Math.max(0, (h.mavg || 0) - (h.close || 0)) : 0 }; };
  const eqPs = s => { const p = price(s), z = pos(s); return z ? z.mfrac * (p - z.loan + z.block) + (1 - z.mfrac) * p : p; };
  const freed = (s, q) => { if (!pos(s)){ if (gone.indexOf(s) < 0) gone.push(s); return 0; }   // not in the demat any more (sold already — its money is in the free cash) → ₹0 freed
    return q * eqPs(s) - 0.0011 * q * price(s); };
  const S = {}, W = {};
  for (const st of inp.strats){
    const topN = st.topN || 3, excl = EX.has(st.id), sellAll = sellAllMode || excl, reset = st.method === 'reset';
    const pk = excl ? [] : st.picks.slice(0, topN), pset = new Set(pk);
    const rows = st.rows.filter(r => r.qty > 0), held = new Set(rows.map(r => r.sym));
    const keep = {}; if (reset && !sellAll) rows.forEach(r => { if (pset.has(r.sym)) keep[r.sym] = r.qty; });
    const stays = (reset || sellAll) ? [] : rows.filter(r => pset.has(r.sym)).map(r => r.sym);
    const exits = rows.filter(r => sellAll || (reset ? !(r.sym in keep) : !pset.has(r.sym)));
    const picks = (reset || sellAll) ? pk : pk.filter(s => !held.has(s));
    const carry = Math.max(0, +st.carry || 0);   // the strategy's own cash from its last rebalance (already inside inp.free)
    const o = S[st.id] = { num: st.num, rule: excl ? 'excl' : 'slot', pct: 1, keep: keep, stays: stays, picks: picks, normal: {}, tgt: {}, px: {}, buyQ: {}, holdQ: {}, freed: 0, keptEq: 0, left: 0, fx: {}, xv: {}, trim: {}, top: {}, carry: Math.round(carry), cashV: 0, excl: excl, sellAll: sellAll, staysV: 0, sharesV: 0 };
    const sFx = st.soldFx || {}, sXv = st.soldXv || {};   // T+1 re-plan: what the T sells already freed / were worth (frozen in the plan)
    exits.forEach(r => { o.fx[r.sym] = freed(r.sym, r.qty); o.xv[r.sym] = r.qty * price(r.sym); });
    Object.keys(sFx).forEach(s => { o.fx[s] = (o.fx[s] || 0) + sFx[s]; o.xv[s] = (o.xv[s] || 0) + (sXv[s] || 0); });
    picks.forEach(s => { o.px[s] = +price(s).toFixed(2); });
    o.staysV = rows.filter(r => stays.indexOf(r.sym) >= 0).reduce((a, r) => a + r.qty * price(r.sym), 0);
    /* own money a slot of value v costs: a kept re-pick's own shares count at their equity (never sold, only topped up or
       trimmed), the rest is bought on MTF at v ÷ leverage (+ 0.12% charges), or in full when Zerodha won't fund it */
    const cost = (s, v) => { const p = price(s), kq = keep[s] || 0, kv = kq * p, kept = Math.min(v, kv), rest = Math.max(0, v - kv);
      return (kv > 0 ? kept * eqPs(s) / p : 0) + (mtfOk(s) ? rest / LV[s] + 0.0012 * rest : rest * 1.0012); };
    W[st.id] = { cost: cost, carry: carry, rows: rows };
  }
  /* the account: one P for every slot — the own money in the plan buys the slots and leaves c of the shares as cash */
  const ids = Object.keys(S), sumV = m => Object.keys(m).reduce((a, k) => a + m[k], 0);
  const ownOf = o => sumV(o.fx) + Object.keys(o.keep).reduce((a, s) => a + o.keep[s] * eqPs(s), 0);
  const carryT = ids.reduce((a, id) => a + W[id].carry, 0);
  const E = (inp.free || 0) - carryT + ids.reduce((a, id) => a + ownOf(S[id]) + W[id].carry, 0);
  const k = ids.reduce((a, id) => a + S[id].picks.length, 0), staysV = ids.reduce((a, id) => a + S[id].staysV, 0);
  const costAll = P => ids.reduce((a, id) => a + S[id].picks.reduce((b, s) => b + W[id].cost(s, P), 0), 0);
  const total = P => costAll(P) + c * (P * k + staysV);
  const P = (!k || byExit || byEng) ? 0 : (inp.fixP > 0 ? +inp.fixP : solveUp(total, E, Math.max(1, E) * 10));
  /* zba83 'eng' sizing (user 27-Nov): the backtest engine's sizing with the Cash % rule on top. Each strategy's new slots share
     the SHARE VALUE its own exits sell (a reset strategy: its whole book, kept re-picks included), so a strategy that grew stays
     bigger and one that fell stays smaller; then every slot is multiplied by ONE number K, solved so that the own money left as
     cash = Cash % of all shares. A strategy with picks but nothing to give up (an empty book) takes the average slot. */
  const BASE = {}, NM = {}; let engK = 0;
  const slotE = (id, x) => { const n = S[id].picks.length, m = NM[id] || 0; return (x > 1 && m) ? BASE[id] * (1 + (x - 1) * n / (n + m)) : x * (BASE[id] || 0); };
  const topE = (id, x) => { const n = S[id].picks.length, m = NM[id] || 0; return (x > 1 && m) ? (x - 1) * BASE[id] * n / (n + m) : 0; };   // one stay's top-up value
  if (byEng && k){
    ids.forEach(id => { const o = S[id], n = o.picks.length; if (!n) return;
      const v = sumV(o.xv) + Object.keys(o.keep).reduce((a, s) => a + o.keep[s] * price(s), 0); BASE[id] = v > 0 ? v / n : 0; });
    const have = ids.filter(id => BASE[id] > 0), nHave = have.reduce((a, id) => a + S[id].picks.length, 0);
    const mean = nHave ? have.reduce((a, id) => a + BASE[id] * S[id].picks.length, 0) / nHave : (inp.fixBase > 0 ? +inp.fixBase : 1);
    ids.forEach(id => { if (S[id].picks.length && !(BASE[id] > 0)) BASE[id] = mean; });
    const sumB = ids.reduce((a, id) => a + (BASE[id] || 0) * S[id].picks.length, 0), minB = Math.min.apply(null, ids.filter(id => BASE[id] > 0).map(id => BASE[id]));
    /* zba93 (user 1-Dec, "that 40 lakh should be divided by 3 — 13, 13, 13 — the stock already held gets 13 too"): when K > 1 a
       HOLD strategy's extra, (K − 1) × what its exits sell, is split equally over ALL its slots — the new picks AND the stocks
       that stay — instead of going into the new picks alone (1-Dec: #8's ₹11 L all went into APTUS, none into INTELLECT /
       POLICYBZR). The strategy buys the same total; a stay gets a small top-up buy. K ≤ 1: as before, only the new slots
       shrink and a stay is never sold. A reset strategy already re-weights its whole book. A stay whose share buys less than
       one share stays as it is. In the plan a topped-up stay is a kept pick: keep = its shares, top = the shares to add. */
    ids.forEach(id => { const o = S[id]; NM[id] = (!o.sellAll && o.picks.length && BASE[id] > 0) ? o.stays.length : 0; });
    const topCost = (s, t) => mtfOk(s) ? t / LV[s] + 0.0012 * t : t * 1.0012;
    const totK = x => ids.reduce((a, id) => a + S[id].picks.reduce((b, s) => b + W[id].cost(s, slotE(id, x)), 0) + (NM[id] && x > 1 ? S[id].stays.reduce((b, s) => b + topCost(s, topE(id, x)), 0) : 0), 0) + c * (x * sumB + staysV);
    engK = inp.fixK > 0 ? +inp.fixK : solveUp(totK, E, Math.max(1, E) * 10 / minB);
    ids.forEach(id => { const o = S[id], t = topE(id, engK); if (!(t > 0)) return;
      o.slotE = slotE(id, engK);   // its new slots' size, fixed before the stays join the pick list
      o.stays.slice().forEach(s => { const p = price(s), tq = p > 0 ? Math.floor(t / p) : 0, rq = W[id].rows.filter(r => r.sym === s).reduce((a, r) => a + r.qty, 0);
        if (!(tq > 0) || !(rq > 0)) return;
        o.keep[s] = rq; o.top[s] = tq; o.topV = Math.round(t); o.picks.push(s); o.px[s] = +p.toFixed(2); o.stays.splice(o.stays.indexOf(s), 1); });
      o.staysV = W[id].rows.filter(r => o.stays.indexOf(r.sym) >= 0).reduce((a, r) => a + r.qty * price(r.sym), 0); });
  }
  /* zba74 'exit' sizing (user 13-Nov: "whatever amount is exited should only be replaced, rest entire go to cash"): each
     strategy splits the SHARE VALUE its exits sell (live price × qty) equally over its new picks — same value, whatever the
     new pick's MTF; a kept re-pick stays as it is (no top-up, no trim). Free cash and every rupee the buys don't use stay cash. */
  const slotOf = (o, s, id) => { if (byEng) return o.top[s] ? (o.keep[s] + o.top[s]) * price(s) : o.slotE != null ? o.slotE : engK * (BASE[id] || 0); if (!byExit) return P; if (o.keep[s]) return o.keep[s] * price(s);
    const nNew = o.picks.filter(x => !o.keep[x]).length; return nNew ? sumV(o.xv) / nNew : 0; };
  if (gone.length) warn.push((inp.mode === 'all' ? 'Not in the demat any more (sold — the money is in the free cash): ' : 'Not in the Zerodha holdings — counted as ₹0 freed: ') + gone.join(', '));
  let freedT = 0, keptT = 0, spentT = 0, slotsV = 0, topStayV = 0, topOldV = 0, topEqT = 0;
  ids.forEach(id => { const o = S[id], w = W[id];
    o.picks.forEach(s => { const p = o.px[s], kq = o.keep[s] || 0, sl = slotOf(o, s, id), q = p > 0 ? (o.top[s] ? kq + o.top[s] : byExit && kq ? kq : Math.floor(sl / p)) : 0;
      if (kq > q){ const t = kq - q; o.trim[s] = t; o.fx[s] = freed(s, t); o.xv[s] = t * price(s); o.keep[s] = q; }   // a kept re-pick above its slot sells only the extra
      o.holdQ[s] = Math.max(o.keep[s] || 0, q); o.buyQ[s] = Math.max(0, q - (o.keep[s] || 0)); o.tgt[s] = Math.round(sl); o.normal[s] = Math.round(sl); });
    o.freed = sumV(o.fx); o.keptEq = Object.keys(o.keep).reduce((a, s) => a + (o.top[s] ? 0 : o.keep[s] * eqPs(s)), 0);   // zba93: a topped-up stay's equity is not money the plan freed
    o.avail = o.freed + o.keptEq + w.carry + Object.keys(o.top).reduce((a, s) => a + o.keep[s] * eqPs(s), 0);
    const spent = o.picks.reduce((a, s) => a + w.cost(s, (o.holdQ[s] || 0) * (o.px[s] || 0)), 0);   // at the rounded quantities
    const sv = o.picks.reduce((a, s) => a + (o.holdQ[s] || 0) * (o.px[s] || 0), 0);
    Object.keys(o.top).forEach(s => { topStayV += (o.holdQ[s] || 0) * (o.px[s] || 0); topOldV += o.keep[s] * (o.px[s] || 0); topEqT += w.cost(s, o.keep[s] * (o.px[s] || 0)); });   // zba93: a topped-up stay is not a slot, and its old loan is not this plan's
    o.sharesV = sv + o.staysV; o.left = o.avail - spent;   // its own money the slots did not use (negative = it draws on the account)
    o.cashV = byExit ? Math.max(0, Math.round(o.left)) : Math.round(c * o.sharesV);   // its share of the cash kept back: Cash % of its shares ('exit': what its sells freed that the buys didn't use)
    freedT += o.freed; keptT += o.keptEq; spentT += spent; slotsV += sv;
    o.freed = Math.round(o.freed); o.keptEq = Math.round(o.keptEq); o.left = Math.round(o.left); o.avail = Math.round(o.avail); o.staysV = Math.round(o.staysV); o.sharesV = Math.round(o.sharesV);
    Object.keys(o.fx).forEach(x => { o.fx[x] = Math.round(o.fx[x]); o.xv[x] = Math.round(o.xv[x] || 0); }); });
  const spareOf = () => (inp.free || 0) - carryT + ids.reduce((a, id) => a + S[id].left, 0);   // = E − what the slots cost = the cash
  /* NETTING (user 2026-10-05): a stock one strategy SELLS while another BUYS it fresh in the same rebalance moves between them
     instead — the seller keeps those shares for the buyer and only the difference trades (Sep-26: #2 sold 8,040 POLICYBZR on
     30 Sep, #8 bought 5,882 next morning). Sellers give in ★ order to buyers in ★ order, never more than the seller's row or
     the buyer's planned quantity. Cash: the buyer skips a fresh buy (its margin + 0.12% charges) and the seller doesn't free
     those shares (their equity less 0.11% charges) — the difference lands in the spare. Cash (CNC) shares moving to an MTF
     buyer free less than a fresh MTF buy would need, so such a move is cut back while the account would end under the
     buffer. buyQ stays the buyer's full quantity; the baskets subtract the move (xfIn / xfOut). Only the sell-day plan nets
     (inp.net) — a re-plan keeps the moves frozen with the plan. Sell all & re-enter never nets: everything is sold. */
  const xf = [], gross = spareOf();
  if (inp.net && !sellAllMode){
    const sellers = {}, ord = (a, b) => ((a.num || 99) - (b.num || 99)) || (a.id < b.id ? -1 : 1);
    inp.strats.forEach(st => { const o = S[st.id]; if (!o) return;
      st.rows.forEach(r => { if (!(r.qty > 0) || o.fx[r.sym] == null || !pos(r.sym) || o.trim[r.sym]) return;   // a trimmed kept re-pick just sells its extra
        (sellers[r.sym] = sellers[r.sym] || []).push({ id: st.id, num: o.num || 0, a: r.qty, left: r.qty, ad: r.date || '' }); }); });
    Object.keys(sellers).sort().forEach(sym => {
      const buyers = Object.keys(S).map(id => ({ id: id, num: S[id].num || 0, q: (S[id].top || {})[sym] ? 0 : (S[id].buyQ || {})[sym] || 0 })).filter(b => b.q > 0).sort(ord);   // zba93: a stay's top-up is a plain buy, never a move
      if (!buyers.length) return;
      const p = price(sym), cc = mtfOk(sym) ? p / LV[sym] + 0.0012 * p : 1.0012 * p, dps = cc - (eqPs(sym) - 0.0011 * p);
      buyers.forEach(b => { let need = b.q;
        sellers[sym].sort(ord).forEach(sl => { if (need <= 0 || sl.left <= 0 || sl.id === b.id) return; const q = Math.min(need, sl.left); need -= q; sl.left -= q;
          xf.push({ sym: sym, from: sl.id, to: b.id, q: q, a: sl.a, ad: sl.ad, px: +p.toFixed(2), dps: dps }); }); });
    });
    const buf = inp.buf != null ? inp.buf : CP_BUF;
    let sp = gross + xf.reduce((a, x) => a + x.q * x.dps, 0);
    xf.filter(x => x.dps < 0).sort((a, b) => a.dps - b.dps).forEach(x => { if (sp >= buf) return;
      const cut = Math.min(x.q, Math.ceil((buf - sp) / -x.dps)); x.q -= cut; sp += cut * -x.dps; });
  }
  const moves = xf.filter(x => x.q > 0).map(x => { const d = Math.round(x.q * x.dps); delete x.dps; x.d = d; return x; });
  const netD = moves.reduce((a, x) => a + x.d, 0), spare = gross + netD, sharesV = slotsV + ids.reduce((a, id) => a + (S[id].staysV || 0), 0);
  const net = moves.length ? { n: moves.length, sh: moves.reduce((a, x) => a + x.q, 0), d: netD, chg: Math.round(moves.reduce((a, x) => a + 0.0023 * x.q * x.px, 0)) } : undefined;
  return { S: S, acct: { free: Math.round(inp.free || 0), freed: Math.round(freedT), own: Math.round(E), slotP: Math.round(byEng ? (k ? (slotsV - topStayV) / k : 0) : P), engK: byEng ? engK : undefined, slots: k, shares: Math.round(sharesV), loan: Math.round(slotsV - topOldV - (spentT - topEqT)), cashPct: c, size: byExit ? 'exit' : byEng ? 'eng' : 'slot',
                         need: Math.round(freedT + (inp.free || 0) - gross), spare: Math.round(spare), short: spare < 0 ? Math.round(-spare) : 0, trims: [], net: net }, warn: warn, xf: moves };
}
/* the plan for THIS rebalance (synced basket doc), and its reading for one strategy */
function cpDoc(){ const P = zbaDoc().plan; return (P && P.k === zbRebKey() && P.S) ? P : null; }
const cpSame = (a, b) => a.slice().sort().join() === b.slice().sort().join();
function planFor(it){   // null unless the plan exists AND this strategy's current picks are the ones it was worked out on
  const P = cpDoc(); if (!P) return null; const o = P.S[it.id]; if (!o) return null;
  if (o.excl) return o;   // zba55: outside the chosen mix — sells all, buys nothing, whatever its screen now says (31 Oct: #2/#4's new picks dropped them to the engine's sizing and the buy table listed them)
  const p = PICKS[it.id]; if (!p || !p.rows) return null;   // an empty screen is a real list: it matches a plan worked out on no picks
  return cpSame(p.rows.slice(0, it.cfg.topN || 3).map(r => r.sym), P.picks[it.id] || []) ? o : null;
}
function planTrims(it){   // zba51: a reset strategy's kept re-pick above its backtest slot — sym → shares it KEEPS (the rest sells)
  const P = cpDoc(), o = P && P.S[it.id], out = {}; if (!o || !o.trim) return out;
  Object.keys(o.trim).forEach(s => { if (o.trim[s] > 0) out[s] = (o.keep || {})[s] || 0; }); return out;
}
function planSellsAll(it){ const P = cpDoc(), o = P && P.S[it.id]; return !!(o && (o.sellAll || o.excl)); }   // zba53: this strategy sells every held row
function planKeeps(it){   // a reset strategy's kept re-picks — still in today's screen (a dropped one sells as usual)
  const P = cpDoc(), o = P && P.S[it.id]; if (!o || !o.keep) return new Set();
  const p = PICKS[it.id], now = (p && p.rows.length) ? new Set(p.rows.map(r => r.sym)) : null;
  return new Set(Object.keys(o.keep).filter(s => !now || now.has(s)));
}
/* NETTING (zba47, user 2026-10-05) — the sell-day plan's moves (P.xf: {sym, from, to, fpf, tpf, q, a, ad, px, d}) as they
   stand NOW. On the sell day a move is what the plan said. From the buy day the official T-close screen decides: void when
   the buyer's final screen drops the stock or its plan no longer applies (it buys its own), or when the seller's final
   screen keeps it — the shares are then the seller's again (a straggler it sells, or a stock it keeps). Never more than
   the seller still holds of that row (it may have sold more on the day than the plan meant) nor than the demat holds
   beyond the other strategies' shares. Once the books update has booked a move the seller's row is no longer the one the
   plan saw → nothing pending; the buyer's new row (heldFresh) carries the shares from then on. The box applies the same
   rules when it books a move (~/stocks-portfolio/ledger_core.js moveFills). */
function xfAll(){ const P = cpDoc(); return (P && Array.isArray(P.xf)) ? P.xf : []; }
function xfValid(x){
  const RW = rebalWindow(), A = strategies().find(s => s.id === x.from), B = strategies().find(s => s.id === x.to);
  const hA = A && heldFor(A.cfg), row = hA && hA.rows.find(r => r.sym === x.sym);
  if (!row || !B || (x.ad && row.date !== x.ad) || row.qty < x.a) return null;   // the books moved on (booked, or the row changed)
  let q = x.q;
  if (RW.buyIn){
    const off = p => !!(p && p.rows && p.rows.length && !p.live && p.asOf === RW.tIso), pa = PICKS[x.from], pb = PICKS[x.to];
    if (off(pb) && (!pb.rows.some(r => r.sym === x.sym) || !planFor(B))) return null;
    if (off(pa) && (hA.method === 'reset' ? planKeeps(A).has(x.sym) : pa.rows.some(r => r.sym === x.sym))) return null;
    const o = (cpDoc().S || {})[x.to]; q = Math.min(q, o && o.buyQ ? (+o.buyQ[x.sym] || 0) : 0);   // the buyer re-planned smaller
  }
  return q > 0 ? { q: q, A: A, row: row } : null;
}
function xfNow(){
  const cap = {}, out = [];
  xfAll().forEach(x => { const v = xfValid(x); if (!v) return;
    const k = x.from + '|' + x.sym;
    if (!(k in cap)){ const PR = proceedsOf(x.from), sent = zbSentSyms('soldReb', x.from);
      const gone = (PR && PR.filled && PR.filled[x.sym] != null) ? +PR.filled[x.sym] : (+sent[x.sym] || 0);
      let c = v.row.qty - gone;
      if (Z.connected && Z.hold && Object.keys(Z.hold).length) c = Math.min(c, dematQty(x.sym) - keeperQty(x.sym, v.A));
      cap[k] = Math.max(0, Math.floor(c)); }
    const q = Math.min(v.q, cap[k]); cap[k] -= q;
    if (q > 0) out.push(Object.assign({}, x, { q: q, q0: x.q })); });
  return out;
}
const xfOut = (id, sym) => xfNow().filter(x => x.from === id && (sym == null || x.sym === sym));
const xfIn = (id, sym) => xfNow().filter(x => x.to === id && (sym == null || x.sym === sym));
const xfSum = l => l.reduce((a, x) => a + x.q, 0);
const xfNum = id => { const P = cpDoc(), o = P && P.S[id], it = strategies().find(s => s.id === id); return '#' + ((o && o.num) || (it && favNumOf(it.cfg)) || '?'); };
/* a buyer's rows opened on/after T: what it already got this rebalance (its own fills and booked moves) — the buy baskets
   subtract them, so a strategy whose stock arrived by a move never buys it again after the books update */
/* zba59: picks of a plan-sized strategy still short of their planned quantity after today's buys (0 when the order book
   has not been read, when the plan did not size it, or when everything is in) */
function restCount(it){ try {
  if (!OBBUY.at) return 0; const cp = planFor(it), p = PICKS[it.id]; if (!cp || cp.excl || !p || !p.rows.length) return 0;
  return p.rows.slice(0, it.cfg.topN || 3).filter(r => { if ((cp.stays || []).indexOf(r.sym) >= 0) return false;
    const L = liveQ(r.sym), px = (L && L.ltp != null) ? L.ltp : r.px, N = planNeed(it, cp, r.sym, px); return !!(N && N.need > 0 && obGot(it.id, r.sym) > 0); }).length;
} catch (e){ return 0; } }
function heldFresh(it, sym){ const h = heldFor(it.cfg), T = rebalWindow().tIso; return h ? h.rows.filter(r => r.sym === sym && r.date && r.date >= T).reduce((a, r) => a + r.qty, 0) : 0; }
/* what the plan still has `it` buy of `sym` at price px: its planned value at today's price, less the shares moving in from
   another strategy and those it already got this rebalance — the ⚡ dialog, the This-rebalance table and the checklist agree */
function planNeed(it, cp, sym, px){
  const q = cp && cp.buyQ ? cp.buyQ[sym] : null; if (q == null) return null;
  const full = (px > 0 && cp.px[sym] > 0) ? Math.floor(q * cp.px[sym] / px) : q, mvL = xfIn(it.id, sym), mvIn = xfSum(mvL), got = Math.max(heldFresh(it, sym), obGot(it.id, sym));   // zba59: the book (reconciled) or today's order book, whichever knows more
  // zba60: the planned SHARE count reached (moved in + bought) = done, whatever today's price does to the rupee re-scale —
  // a strategy that bought its whole basket must not show "Buy the rest" because a pick fell since the plan
  let done = mvIn + got >= q, need = done ? 0 : Math.max(0, full - mvIn - got);
  if ((cp.top || {})[sym]){ const h = heldFor(it.cfg), hq = h ? h.rows.filter(r => r.sym === sym).reduce((a, r) => a + r.qty, 0) : 0, room = Math.max(0, (cp.holdQ[sym] || 0) - hq);   // zba93: a stay's top-up — never past its planned holding (the books add the top-up to the old row)
    need = Math.min(need, room); if (!room) done = true; }
  return { full: full, mvIn: mvIn, mvFrom: mvL.map(x => xfNum(x.from)).join('+'), got: got, done: done, need: need };
}
const cpSellsStarted = () => zbSoldSet().size > 0;
/* zba55: true only on the IST day the first sell basket went out — the freeze protects the slot size while baskets are in flight that day, not on the buy day after */
function cpSellDay(){ const at = Object.values(zbMarkDoc('soldReb').at || {}).map(Number).filter(Boolean); if (!at.length) return false;
  const day = t => new Date(t + 330 * 60000).toISOString().slice(0, 10); return day(Math.min.apply(null, at)) === day(Date.now()); }
/* zba41: the picks are the FINAL list for this rebalance — rebalance mode, screened on the T close itself */
function finalPicks(it){ const p = PICKS[it.id]; return !!(p && p.rows && !p.live && p.asOf === rebalWindow().tIso); }
/* After the sells the plan is frozen — but the final list lands only at ~8:45 pm, after money has moved. A strategy
   whose final screen differs is re-planned on the SAME rules (user 2026-09-29: "the list shouldn't matter"): its
   rows net of what it sold at T, the cash those sells froze in the plan (soldFx), stragglers from today's demat,
   and the pool = the plan's spare + that strategy's old leftover. Others keep their plan untouched. */
function replanInputs(P0, it){
  const h = heldFor(it.cfg), p = PICKS[it.id], o0 = P0.S[it.id]; if (!h || !p || !p.rows.length || !o0) return null;
  const PR = proceedsOf(it.id), sent = zbSentSyms('soldReb', it.id), soldFx = {}, soldXv = {};
  const rows = h.rows.map(r => { const sq = Math.min(r.qty, (PR && PR.filled && PR.filled[r.sym] != null) ? +PR.filled[r.sym] : (+sent[r.sym] || 0));
    if (sq > 0 && o0.fx && o0.fx[r.sym] != null){ const f = Math.min(1, sq / ((o0.trim || {})[r.sym] || r.qty)); soldFx[r.sym] = o0.fx[r.sym] * f; soldXv[r.sym] = (o0.xv[r.sym] || 0) * f; }   // a trimmed keep sold only its trim
    return { sym: r.sym, qty: r.qty - sq, avg: r.avg }; }).filter(r => r.qty > 0);
  return { id: it.id, num: o0.num, method: h.method, topN: it.cfg.topN || h.topN || 3, rows: rows, picks: p.rows.slice(0, it.cfg.topN || 3).map(r => r.sym),
           soldFx: soldFx, soldXv: soldXv, soldCash: !!o0.cashExit, carry: o0.carry || 0 };
}
function replanMerge(P0, R, ins){   // fold a re-plan of the strategies in `ins` into the frozen plan
  const P = JSON.parse(JSON.stringify(P0)), ids = ins.map(x => x.id);
  ins.forEach(x => { P.S[x.id] = R.S[x.id]; P.picks[x.id] = x.picks.slice(); });
  const freed = Object.keys(P.S).reduce((a, id) => a + (P.S[id].freed || 0), 0);
  P.acct = Object.assign({}, P.acct, { freed: freed, spare: R.acct.spare, short: R.acct.short, need: Math.round(freed + (P.acct.free || 0) + ((P.acct.net && P.acct.net.d) || 0) - R.acct.spare),   // the sell-day moves stay in the spare
                                        trims: (P.acct.trims || []).concat(R.acct.trims) });
  P.re = { at: Date.now(), ids: ids }; return P;
}
async function cashPlanRun(auto){
  if (CPL.busy) return;
  const say = m => { if (!auto) ktoast(m, 6000); };
  if (!Z.connected){ say('Connect Zerodha first — the plan reads your holdings, funds and Zerodha’s margin per stock'); return; }
  await zbaPull();   // zba41: plan off the NEWEST synced doc — a tab left open for hours must not re-plan from its stale copy
  if (CPL.busy) return;
  const books = uniqStrategies().filter(it => { const h = heldFor(it.cfg); return h && Array.isArray(h.rows); });   // zba53: an EMPTY book counts — on the buy day after a sell-all every slot is empty and the plan sizes from the cash
  if (!books.length){ say('No strategy books loaded yet'); return; }
  /* zba80 (user 24-Nov: Re-plan did nothing): a strategy OUTSIDE the chosen mix sells all and buys nothing, so its picks are
     never read — but "Load all picks" loads only the listed (chip) strategies, so it refused with "4 strategies have none" */
  const exclEarly = new Set(cpExclIds(books, cpOpts()));
  const hasPicks = it => !!(PICKS[it.id] && PICKS[it.id].rows);
  const noPicks = books.filter(it => !exclEarly.has(it.id) && !hasPicks(it));   // NOT LOADED only — a strategy whose screen passes no stock (#6, 23 Oct) plans as all exits → cash
  if (noPicks.length){ say('Load all picks first — ' + noPicks.length + ' strateg' + (noPicks.length === 1 ? 'y has' : 'ies have') + ' none'); return; }
  try { await mtfLevFetch(); } catch(e){} uniqStrategies().forEach(swApply);   // zba65: the chosen MTF swaps are in the picks the plan reads
  await zHoldRefresh();   // the demat decides whether the plan is still frozen (below)
  const P0 = cpDoc(), stillHeld = books.some(it => heldFor(it.cfg).rows.some(r => dematQty(r.sym) > 0));
  /* zba53: frozen only while the demat still holds a book row (an exit not yet sold, or a stay) — once everything is sold
     (sell all & re-enter, the Monday buy day) the plan re-runs from the ACTUAL cash in the account, not Friday's estimate */
  const frozen = !!(P0 && cpSellsStarted() && stillHeld && cpSellDay()), OPT = cpOpts();   // zba55: a straggler held into the buy day (STLTECH at its circuit) no longer freezes Friday's slot size — the buy day plans from the actual cash
  /* zba41: once the sells are out, re-plan ONLY on the final list (rebalance picks dated T). Live picks flip intraday and
     rebalance picks dated T−1 are yesterday's screen — re-planning on either replaced a good plan (30 Sep). */
  const changed = frozen ? books.filter(it => P0.S[it.id] && !planFor(it) && finalPicks(it)) : [];
  if (frozen && !changed.length){ const RWf = rebalWindow();
    say(books.some(it => P0.S[it.id] && !planFor(it)) ? 'Frozen — waiting for the final ' + RWf.tlab + ' close list (tonight); the plan stays as it is' : 'Frozen — the sells have started and every strategy still matches its plan'); return; }
  CPL.busy = true; CPL.at = Date.now(); say(frozen ? 'Re-planning ' + changed.map(it => '#' + (favNumOf(it.cfg) || '?')).join(' ') + ' on the final list…' : 'Working out the cash plan…');
  try {
    if (!frozen && P0 && stillHeld){   // zba41: this device sees no sold mark yet — ask Zerodha before overwriting a plan (a basket may have left from another device)
      const ob = await zFetch('/orders');
      const gone = ob.st === 200 && ((ob.j && ob.j.data) || []).some(o => o.transaction_type === 'SELL' && /^ss/.test(o.tag || '') && (+o.filled_quantity > 0 || /OPEN|PENDING/i.test(o.status || '')));
      if (gone){ say('Sell baskets have already gone out today — the plan stays as it was worked out before them'); return; }
    }
    const px = {}, pxOf = (s, fb) => { const q = liveQ(s); return (q && q.ltp != null) ? +q.ltp : fb; };
    const strats = frozen ? changed.map(it => replanInputs(P0, it)).filter(Boolean) : books.map(it => { const h = heldFor(it.cfg), topN = it.cfg.topN || h.topN || 3;
      return { id: it.id, num: favNumOf(it.cfg) || 0, method: h.method, topN: topN, rows: h.rows.map(r => ({ sym: r.sym, qty: r.qty, avg: r.avg, date: r.date || '' })), picks: hasPicks(it) ? PICKS[it.id].rows.slice(0, topN).map(r => r.sym) : [], carry: scashNow(it.id, zbRebKey(), h.rows).v }; });
    books.forEach(it => { if (hasPicks(it)) PICKS[it.id].rows.forEach(r => { px[r.sym] = pxOf(r.sym, +r.px); });
      heldFor(it.cfg).rows.forEach(r => { if (px[r.sym] == null){ const z = (Z.hraw || {})[r.sym]; px[r.sym] = pxOf(r.sym, z ? z.ltp : r.avg); } }); });
    const lev = Object.assign({}, frozen ? P0.lev : {}), need = new Set();
    strats.forEach(st => st.picks.forEach(s => { if (!(s in lev)) need.add(s); }));
    const list = [...need];
    if (list.length){
      await kiteSyms(list);
      const body = list.map(s => ({ exchange: 'NSE', tradingsymbol: ordSym(s), product: 'MTF', quantity: Math.max(1, Math.floor(1e7 / (px[s] || 1))) }));   // a ₹1 Cr probe per pick
      const mc = await zFetch('/margincalc', { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(body) });
      if (!(mc.st === 200 && mc.j && Array.isArray(mc.j.data))){ say('Zerodha’s margin check failed — plan not updated'); return; }
      list.forEach((s, i) => { const d = mc.j.data[i], tot = d && d.total != null ? +d.total : null;
        lev[s] = (tot && tot > 0) ? +((body[i].quantity * (px[s] || 0)) / tot).toFixed(3) : null; });
    }
    let P;
    if (frozen){
      const pool = (P0.acct.spare || 0) - strats.reduce((a, st) => a + ((P0.S[st.id] || {}).left || 0) - ((P0.S[st.id] || {}).carry || 0), 0);   // planCompute takes each strategy's carry back out of `free`
      const R = planCompute({ strats: strats, hraw: Z.hraw || {}, px: px, lev: lev, free: pool, buf: CP_BUF, fixP: (P0.acct || {}).slotP, fixK: (P0.acct || {}).engK, fixBase: ((P0.acct || {}).engK > 0 ? (P0.acct.slotP || 0) / P0.acct.engK : 0), cashPct: P0.cashPct, size: planSize(P0), mode: P0.mode, excl: P0.exclIds || [] });   // zba53: at the frozen slot size
      P = replanMerge(P0, R, strats); P.lev = lev; P.warn = (P0.warn || []).concat(R.warn).slice(-6);
    } else {
      const f = await zFetch('/margins'), eq = f && f.st === 200 && f.j && f.j.data && f.j.data.equity;
      if (!eq){ say('Couldn’t read your Zerodha funds — plan not updated'); return; }
      const free = (+eq.available.opening_balance || 0) + (+((eq.utilised || {}).holding_sales) || 0);
      const excl = cpExclIds(books, OPT);
      const R = planCompute({ strats: strats, hraw: Z.hraw || {}, px: px, lev: lev, free: free, buf: CP_BUF, net: true, cashPct: OPT.pct / 100, size: OPT.size, mode: OPT.mode, excl: excl });
      const pfOf = id => { const it = books.find(x => x.id === id), h = it && heldFor(it.cfg); return (h && h.pfId) || ''; };   // the books' portfolio ids: the box books each move by them
      R.xf.forEach(x => { x.fpf = pfOf(x.from); x.tpf = pfOf(x.to); });
      P = { k: zbRebKey(), at: Date.now(), live: books.some(it => hasPicks(it) && PICKS[it.id].live), picks: Object.fromEntries(strats.map(st => [st.id, st.picks])), lev: lev, S: R.S, acct: R.acct, warn: R.warn.slice(0, 6), xf: R.xf.filter(x => x.fpf && x.tpf),
            mode: OPT.mode, cashPct: OPT.size === 'exit' ? 0 : OPT.pct / 100, size: OPT.size, set: OPT.set, exclIds: excl };
    }
    const doc = zbaDoc(); doc.plan = P; doc.ts = Date.now();
    doc.scash = doc.scash || {}; Object.keys(P.S).forEach(id => { (doc.scash[id] = doc.scash[id] || {})[P.k] = P.S[id].cashV || 0; });   // zba51: next rebalance carries it
    doc.sval = doc.sval || {}; Object.keys(P.S).forEach(id => { const o = P.S[id];   // zba77: the shares it CARRIES into this rebalance (stays / kept re-picks at the plan's prices); the buys are counted at their fill price from the book
      (doc.sval[id] = doc.sval[id] || {})[P.k] = Math.max(0, Math.round((o.sharesV || 0) - Object.keys(o.buyQ || {}).reduce((a, s) => a + (o.buyQ[s] || 0) * (+(o.px || {})[s] || 0), 0))); });
    try { localStorage.setItem(ZBA_LS, JSON.stringify(doc)); } catch (e){}
    zbaPush(); CPL.at = Date.now();
    say(P.acct.short ? '⚠ Cash plan: short ' + zinr(P.acct.short) : (frozen ? 'Re-planned on the final list' : 'Cash plan ready') + ' — ' + (planSize(P) === 'exit' ? 'exits replaced with ' + zinr(P.acct.shares || 0) + ' of shares · cash ' + zinr(P.acct.spare) : (P.acct.slots || 0) + ' slots ' + (planSize(P) === 'eng' ? 'averaging ' : '× ') + zinr(P.acct.slotP || 0) + ' · cash ' + zinr(P.acct.spare) + ' (' + Math.round((P.cashPct != null ? P.cashPct : 0.1) * 100) + '% of shares)'));
    renderCards();
  } catch (e){ say('Cash plan failed: ' + (e && e.message || e)); }
  finally { CPL.busy = false; }
}
function cashPlanHTML(list){
  const P = cpDoc(), frozen = !!(P && cpSellsStarted());
  const when = P ? hhmm(new Date(P.at + 330 * 60000)) : '';
  const changed = P ? list.filter(it => P.S[it.id] && PICKS[it.id] && PICKS[it.id].rows.length && !planFor(it) && (!frozen || finalPicks(it))) : [];   // zba41: frozen → only the final list re-plans
  if (frozen && changed.length && Z.connected && !CPL.busy && Date.now() - CPL.at > 60000) setTimeout(() => cashPlanRun(true), 50);   // the final list changed after the sells → same rules, on its own
  let h = '<div class="bal"><div class="bal-h"><b>Cash plan</b><span class="sub">' +
    (P ? 'worked out ' + when + ' on ' + (P.live ? 'live' : 'rebalance') + ' picks' + (P.re ? ' · re-planned ' + hhmm(new Date(P.re.at + 330 * 60000)) + ' on the final list' : '') + (frozen ? ' · <b>frozen</b> — sell baskets have gone out' + (changed.length ? '; the final list changed for ' + changed.map(it => '#' + (favNumOf(it.cfg) || '?')).join(' ') + ' — re-planning on the same rules' : '') : ' · refreshes itself on sell day until the first sell basket')
       : (cpOpts().size === 'exit' ? 'each strategy re-buys the share value its exits sell — the rest stays cash' : cpOpts().size === 'eng' ? 'each strategy re-buys what its own exits sell, all scaled so Cash % of the shares stays back as cash' : 'every slot the same size — Cash % of the shares stays back as cash')) + '</span>' +
    cpControlsHTML(P, frozen) +
    '<span class="go"><button class="btn" id="cpGo"' + (frozen && !changed.length ? ' disabled title="Frozen: the sells have started and every strategy still matches its plan"' : '') + '>' + (P ? (frozen ? 'Re-plan changed' : 'Re-plan') : 'Plan cash') + '</button></span></div>';
  if (!P) return h + '<div class="khelp">Needs Zerodha connected and every strategy’s picks loaded. ' + cpRuleText() + '</div></div>';
  const A = P.acct, N = A.net, XF = P.xf || [], pc = Math.round((P.cashPct != null ? P.cashPct : 0.1) * 1000) / 10, mm = cpMismatch(P);
  if (mm) h += '<div class="khelp" style="margin-top:0"><b class="down">\u26a0 Controls differ from the plan</b> \u2014 ' + esc(mm) + (frozen ? ' \u00b7 frozen: the plan keeps its own settings' : ' \u00b7 press Re-plan to redo the plan with the controls as set') + '</div>';
  h += '<div class="khelp" style="margin-top:0"><b>' + (P.mode === 'all' ? 'Sell all &amp; re-enter' : 'Swap exits only') + '</b>' + (P.set ? ' · plan for <b>' + esc(P.set) + '</b>' : '') +
    (planSize(P) === 'exit' ? ' · <b>Replace exits only</b>: each strategy re-buys the share value it sells → <b>' + zinr(A.shares || 0) + '</b> in shares after (Zerodha funds ' + zinr(A.loan || 0) + ') · own money ' + zinr(A.own || 0) + ' (sells free ' + zinr(A.freed) + ' + free cash ' + zinr(A.free) + ')'
    : ' · own money <b>' + zinr(A.own || 0) + '</b> (sells free ' + zinr(A.freed) + ' + free cash ' + zinr(A.free) + (A.own - A.freed - A.free > 0 ? ' + kept re-picks' : '') + ') → <b>' + (A.slots || 0) + ' slots ' + (planSize(P) === 'eng' ? 'averaging ' + zinr(A.slotP || 0) + '</b> (each strategy re-buys what its exits sell × ' + (+A.engK || 0).toFixed(3) + ') = ' : '× ' + zinr(A.slotP || 0) + '</b> = ') + zinr(A.shares || 0) + ' in shares (Zerodha funds ' + zinr(A.loan || 0) + ')') +
    (N && N.d ? ' → moves ' + (N.d > 0 ? '+' : '−') + zinr(Math.abs(N.d)) : '') + ' → ' +
    (A.short > 0 ? '<b class="down">short ' + zinr(A.short) + '</b>' : 'cash <b class="up">' + zinr(A.spare) + '</b> = ' + (A.shares > 0 ? (Math.round(1000 * A.spare / A.shares) / 10) + '%' : pc + '%') + ' of the shares' + (planSize(P) === 'exit' ? ' (everything the buys don’t use)' : ' (target ' + pc + '%)')) + '</div>';
  /* zba47 netting: the sell-day plan's moves; each strategy card shows what is still pending (the official close can stop one) */
  if (XF.length) h += '<div class="khelp" style="margin-top:0" title="As worked out on the sell day. The sell and buy cards show what is still pending: a move stops if the official close screen changes either side.">\u21c4 <b>Netting</b> — moved between strategies at the ' + esc(rebalWindow().tlab) + ' close instead of sold and bought back: ' +
    XF.map(x => '<b>' + esc(x.sym) + '</b> ' + x.q.toLocaleString('en-IN') + ' ' + esc(xfNum(x.from)) + ' \u2192 ' + esc(xfNum(x.to))).join(' · ') + (N && N.chg ? ' · saves ≈ ' + zinr(N.chg) + ' of charges' : '') + '</div>';
  const SM = subMixes();
  const rowsH = list.map(it => { const o = P.S[it.id]; if (!o) return ''; const cur = planFor(it), n = o.num || favNumOf(it.cfg);
    const rule = o.rule === 'excl' ? '<span class="tag exit" title="Outside the chosen mix — sells everything, buys nothing; its money joins the plan">not in the plan · sells all</span>'
      : o.sellAll ? '<span class="tag warn" title="Sell all &amp; re-enter: every holding sells, every slot is bought fresh">sells all · ' + o.picks.length + ' slot' + (o.picks.length === 1 ? '' : 's') + '</span>'
      : o.picks.length ? (nw => '<span class="tag off">' + nw + ' slot' + (nw === 1 ? '' : 's') + ' × ' + zinr(planSize(P) !== 'slot' ? (o.tgt[o.picks.find(x => !(o.keep || {})[x]) || o.picks[0]] || 0) : (P.acct.slotP || 0)) + '</span>' + (nw < o.picks.length ? ' <span class="tag keep" title="The extra this strategy buys is split equally over all its stocks: each stock that stays gets a small top-up buy">' + (o.picks.length - nw) + ' top-up' + (o.picks.length - nw === 1 ? '' : 's') + ' × ' + zinr(o.topV || 0) + '</span>' : ''))(o.picks.filter(x => !(o.top || {})[x]).length) : '<span class="tag off">no new pick</span>';
    const cells = o.picks.map(s => { const kq = (o.keep || {})[s] || 0, L = (P.lev || {})[s];
      const mi = (P.xf || []).filter(x => x.to === it.id && x.sym === s).reduce((a, x) => a + x.q, 0);   // zba47: arrives by a move
      return '<b>' + esc(s) + '</b> ' + zinr(o.holdQ[s] * o.px[s]) + ' <span class="sym">' + (o.holdQ[s] || 0).toLocaleString('en-IN') + ' sh' +
        (kq ? ' · ' + kq.toLocaleString('en-IN') + ((o.top || {})[s] ? ' stay + ' + o.top[s].toLocaleString('en-IN') + ' top-up' : ' kept') : '') + (mi ? ' · ' + mi.toLocaleString('en-IN') + ' moved in' : '') + (L != null && L > 1.05 ? '' : ' · no MTF') + '</span>'; });
    (o.stays || []).forEach(s => cells.push('<span class="sym">keeps ' + esc(s) + '</span>'));
    return '<tr><td><span class="snum' + (mixMarks(it.cfg, SM).length ? ' mixc' : '') + '">#' + n + '</span></td><td style="white-space:normal;text-align:left">' + rule +
      (cur || !o.picks.length ? '' : ' <span class="tag exit" title="The screen changed since the plan was worked out — this strategy falls back to the normal sizing">picks changed</span>') +
      '<div style="margin-top:3px;line-height:1.7">' + cells.join(' &nbsp;·&nbsp; ') + '</div></td><td>' + zinr(o.freed + o.keptEq + (o.carry || 0)) + '</td><td>' + zinr(o.sharesV || 0) + '</td><td>' + zinr(o.cashV || 0) + '</td></tr>'; }).join('');
  h += '<div class="twrap"><table><thead><tr><th>#</th><th>After the rebalance</th><th title="What its sells free after Zerodha’s loan + the equity in re-picks it keeps + the cash it carried">Own money</th><th title="Its slots and stays at today’s prices">In shares</th><th title="Its share of the cash kept back: Cash % of its shares">Cash</th></tr></thead><tbody>' + rowsH + '</tbody></table></div>';
  if (P.warn && P.warn.length) h += '<div class="khelp">⚠ ' + esc(P.warn.join(' · ')) + '</div>';
  return h + '<div class="khelp">' + cpRuleText() + ' The ⚡ buy baskets on ' + esc(rebalWindow().t1lab) + ' and the table below use these quantities; a strategy whose screen changed since falls back to the normal sizing.</div></div>';
}
function cpRuleText(){
  if (planSize(cpDoc()) === 'exit' && cpOpts().size === 'exit') return 'Rule (13 Nov, <b>Replace exits only</b>): each strategy sells its exits and re-buys <b>the same share value</b> (live price × shares sold), split equally over its new picks — each bought at its full Zerodha MTF leverage, or in full cash when Zerodha won’t fund it (that extra own money comes from the free cash). A strategy with no exits buys nothing; a reset strategy’s kept re-pick stays as it is. <b>Free cash and everything the buys don’t use stay as cash</b> — no Cash % target. <b>Sell all &amp; re-enter</b>: every holding is an exit, so each strategy re-buys its whole book value. <b>Sizing</b> → Rule B (Equal slots + Cash %) brings back the default.';
  if (cpOpts().size === 'eng') return 'Rule E (27 Nov, the default): <b>the backtest engine’s sizing with the Cash % rule</b>. Each strategy’s new picks share <b>the share value its own exits sell</b> (live price × shares sold), so a strategy that grew stays bigger and one that fell stays smaller; then every slot is multiplied by one number so that the own money left as <b>cash = Cash % of everything held in shares</b> (10% → a 10% fall is covered). Each pick is bought at its full Zerodha MTF leverage (1x when Zerodha won’t fund it). When that number is above 1, a strategy that keeps some stocks splits its extra <b>equally over all its stocks</b>: each stock that stays gets a small top-up buy (1 Dec); when it is 1 or less, stocks that stay are not touched. A strategy with an empty book takes the average slot.';
  return 'Rule B (29 Oct): <b>every slot of every strategy gets the same value</b>, each pick bought at its full Zerodha MTF leverage (1x when Zerodha won’t fund it), and the slot size is set so that the own money left as <b>cash = Cash % of everything held in shares</b> (10% → a 10% fall is covered). Own money = free cash in Zerodha (incl. unsettled sale proceeds) + what the exits free after the loan + the equity in re-picks a reset strategy keeps; ACTIVE / GPECO and anything outside the strategy books stay out. An empty slot takes nothing — the picks that exist share all of it. <b>Swap exits only</b> sells just the exits (a hold strategy’s stays ride, a reset strategy’s re-pick is topped up or trimmed to the slot); <b>Sell all &amp; re-enter</b> sells every holding and buys every slot fresh on the buy day from the actual cash. <b>Plan for</b> a saved mix: a strategy outside it sells everything and buys nothing.';
}
function cpControlsHTML(P, frozen){
  const o = cpOpts(), mixes = subMixes(), dis = frozen ? ' disabled' : '';
  const opt = (v, l, cur) => '<option value="' + esc(v) + '"' + (v === cur ? ' selected' : '') + '>' + esc(l) + '</option>';
  return '<span class="cpctl" title="' + (frozen ? 'Frozen — the sells have started' : 'Changing a control re-plans at once') + '">' +
    (o.size !== 'exit' ? '<label>Cash % <input type="number" id="cpPct" min="0" max="90" step="0.5" value="' + o.pct + '"' + dis + ' title="Own money kept back as cash, as a % of everything held in shares (10 = a 10% fall is covered)"></label>' : '') +
    '<label>Plan for <select id="cpSet"' + dis + ' title="Strategies that get slots — the rest sell everything and buy nothing">' + opt('', 'All strategies', o.set) + mixes.map(m => opt(m.label, m.label, o.set)).join('') + '</select></label>' +
    '</span>';
}
/* SWAP CHECK (user 2026-10-07): per strategy, what it sells (held as MTF or cash in Zerodha) and what the cash plan buys
   (MTF or cash), and its book value now vs after the plan, both at live prices — gross, before the MTF loan. MTF → cash
   shrinks the book (the loan is repaid), cash → MTF grows it (a new loan); what you own changes only by the charges.
   Reads the plan as worked out (holdQ) and today's demat buckets (Z.hraw); a mixed holding sells its MTF shares first. */
/* zba68: the cash plan re-worked with every no-MTF pick swapped for the next-ranked MTF stock (same rule as the Swap
   button) — same free cash, cash %, mode and mix as the plan, today's prices. Nothing is saved: it only feeds the
   Swap check's "· all MTF" columns. null when the inputs are missing; .sw = { id: { newSym: oldSym } } */
function allMtfPlan(P){
  try {
    const books = uniqStrategies().filter(it => { const h = heldFor(it.cfg); return h && Array.isArray(h.rows) && PICKS[it.id] && PICKS[it.id].rows; });
    if (!books.length) return null;
    const lev = Object.assign({}, P.lev || {}), sw = {}, px = {}, pxOf = (s, fb) => { const q = liveQ(s); return (q && q.ltp != null) ? +q.ltp : fb; };
    Object.keys(MTFL.lev).forEach(s => { if (lev[s] == null && MTFL.lev[s] != null) lev[s] = +MTFL.lev[s]; });
    let wait = false;
    const strats = books.map(it => { const h = heldFor(it.cfg), topN = it.cfg.topN || h.topN || 3, pk = PICKS[it.id];
      const pp = (P.picks || {})[it.id], base = Array.isArray(pp) ? pp.slice() : pk.rows.slice(0, topN).map(r => r.sym),   // zba72: the SAVED plan's picks, not today's screen — only the no-MTF ones change
        used = new Set([...(pk.base || pk.rows).map(r => r.sym), ...pk.rows.map(r => r.sym), ...base]), po = (P.S || {})[it.id] || {};
      const picks = base.map(s => { const v = lev[s]; if (v == null || v > 1.05) return s;
        const n = swNextAlt(pk, used); if (n.wait) wait = true; if (!n.alt) return s;
        used.add(n.alt.sym); (sw[it.id] = sw[it.id] || {})[n.alt.sym] = s; return n.alt.sym; });
      pk.rows.concat(pk.alts || []).forEach(r => { if (px[r.sym] == null) px[r.sym] = pxOf(r.sym, +r.px); });
      h.rows.forEach(r => { if (px[r.sym] == null){ const z = (Z.hraw || {})[r.sym]; px[r.sym] = pxOf(r.sym, z ? z.ltp : r.avg); } });
      picks.forEach(s => { if (px[s] == null){ const z = (Z.hraw || {})[s]; px[s] = pxOf(s, (po.px || {})[s] != null ? +po.px[s] : z ? +z.ltp : 0); } });   // a planned pick no longer on today's screen: live, else the plan's price
      return { id: it.id, num: favNumOf(it.cfg) || 0, method: h.method, topN: topN, rows: h.rows.map(r => ({ sym: r.sym, qty: r.qty, avg: r.avg, date: r.date || '' })), picks: picks, carry: scashNow(it.id, P.k, h.rows).v }; });
    const R = planCompute({ strats: strats, hraw: Z.hraw || {}, px: px, lev: lev, free: (P.acct && P.acct.free) || 0, buf: CP_BUF, net: true, cashPct: P.cashPct != null ? P.cashPct : 0.1, size: planSize(P), mode: P.mode, excl: P.exclIds || [] });
    return { R: R, sw: sw, lev: lev, px: px, wait: wait };
  } catch (e){ return null; }
}
/* zba69: the This-rebalance table in two versions — 'plan' (the cash plan as saved) or 'mtf' (allMtfPlan's buys, a what-if) */
function rebVer(){ try { return localStorage.getItem('sp_reb_ver') === 'mtf' ? 'mtf' : 'plan'; } catch (e){ return 'plan'; } }
function rebMtfRows(list){
  const P = cpDoc(), AM = P && allMtfPlan(P); if (!AM) return null;
  const NUM = blockNums(list), ag = {};
  list.forEach(it => { const o = AM.R.S[it.id]; if (!o || o.excl) return; const sw = AM.sw[it.id] || {};
    (o.picks || []).forEach(s => { const q = (o.buyQ || {})[s] || 0; if (!q) return; const px = +(AM.px[s] || o.px[s] || 0);
      const a = ag[s] = ag[s] || { sym: s, px: px, amt: 0, qty: 0, from: [], capped: false, back: false, forS: [] };
      a.qty += q; a.amt += q * px; a.from.push(NUM.get(it.id)); if (sw[s]) a.forS.push(sw[s]); }); });
  return Object.values(ag).sort((a, b) => a.sym < b.sym ? -1 : a.sym > b.sym ? 1 : 0);
}
function swapCheckHTML(list){
  const P = cpDoc(); if (!P) return '';
  const H = Z.hraw || {}, LV = P.lev || {}, AM = allMtfPlan(P);
  let tAftM = 0, tCashM = 0, tBuyM = 0, tNowM = 0;
  const px = (s, o) => { const q = liveQ(s); return (q && q.ltp != null) ? +q.ltp : (H[s] && H[s].ltp) ? +H[s].ltp : (o && o.px && o.px[s]) || 0; };
  const holdKind = s => { const z = H[s]; if (!z) return { k: '?', t: 'not in Zerodha' };
    const m = (z.mq || 0), c = (z.cq || 0);
    return m && !c ? { k: 'MTF', t: 'all MTF' } : c && !m ? { k: 'cash', t: 'all cash' }
      : { k: 'MTF', t: 'mixed: ' + m.toLocaleString('en-IN') + ' MTF + ' + c.toLocaleString('en-IN') + ' cash · MTF sells first' }; };
  const kindOf = ks => { const u = [...new Set(ks)]; return !u.length ? '' : u.length === 1 ? u[0] : 'MTF + cash'; };
  let tNow = 0, tAft = 0, tSell = 0, tBuy = 0, tCash = 0; const grp = { mm: [], mc: [], cm: [], cc: [] };
  const rowsH = list.map(it => { const o = P.S[it.id], h = heldFor(it.cfg); if (!o || !h) return '';
    const n = o.num || favNumOf(it.cfg), rows = h.rows.filter(r => r.qty > 0), stays = new Set(o.stays || []);
    const exits = rows.filter(r => o.fx && o.fx[r.sym] != null);
    const buys = (o.picks || []).filter(s => (o.buyQ || {})[s] > 0);
    const cn = scashNow(it.id, P.k, rows), now = rows.reduce((a, r) => a + r.qty * px(r.sym, o), 0) + cn.v, cashA = o.cashV || 0;   // zba79: Now = shares at live price + (kept − charges − daily MTF interest)   // its carried cash counts in Now; its share of the cash kept back in After
    const aft = rows.filter(r => stays.has(r.sym)).reduce((a, r) => a + r.qty * px(r.sym, o), 0) + (o.picks || []).reduce((a, s) => a + (o.holdQ[s] || 0) * px(s, o), 0);
    const sellV = exits.reduce((a, r) => a + ((o.trim || {})[r.sym] || r.qty) * px(r.sym, o), 0), buyV = buys.reduce((a, s) => a + o.buyQ[s] * px(s, o), 0);
    tNow += now; tAft += aft; tSell += sellV; tBuy += buyV; tCash += cashA;
    const d = aft + cashA - now, sk = exits.map(r => holdKind(r.sym)), bk = buys.map(s => LV[s] != null && LV[s] > 1.05 ? 'MTF' : 'cash');
    const kind = exits.length || buys.length ? kindOf(sk.map(x => x.k)) + ' → ' + kindOf(bk) : '';
    if (exits.length || buys.length){ const se = sk.map(x => x.k), sc = se.includes('cash'), sm = se.includes('MTF'), bc = bk.includes('cash'), bm = bk.includes('MTF');
      if (sm && bm && !bc) grp.mm.push('#' + n);
      if (sm && bc) grp.mc.push((bm || sc ? 'part of #' : '#') + n);
      if (sc && bm) grp.cm.push((bc || sm ? 'part of #' : '#') + n);
      if (sc && bc && !bm && !sm) grp.cc.push('#' + n);
      if (!exits.length && bm) grp.mm.push('#' + n); }
    const sells = exits.map((r, i) => '<b>' + esc(r.sym) + '</b> <span class="sym">' + ((o.trim || {})[r.sym] ? (o.trim[r.sym]).toLocaleString('en-IN') + ' extra · ' : '') + esc(sk[i].t) + '</span>').join('<br>') || '<span class="sym">none</span>';
    const bys = buys.map((s, i) => '<b>' + esc(s) + '</b> <span class="sym">' + bk[i] + ((o.top || {})[s] ? ' · top-up ' + o.top[s].toLocaleString('en-IN') + ' sh' : '') + '</span>').join('<br>') || '<span class="sym">none</span>';
    const oM = AM && AM.R.S[it.id], swM = (AM && AM.sw[it.id]) || {};
    const buysM = oM ? (oM.picks || []).filter(s => (oM.buyQ || {})[s] > 0) : [];
    const allM = !oM ? '<span class="sym">—</span>' : buysM.map(s => { const lv = AM.lev[s];
      return '<b>' + esc(s) + '</b> <span class="sym">' + (lv != null && lv > 1.05 ? 'MTF ' + (+lv).toFixed(2) + 'x' : 'cash') + '</span>' +
        (swM[s] ? ' <span class="tag keep" title="' + esc(swM[s]) + ' has no MTF — the next-ranked stock with MTF in this strategy">for ' + esc(swM[s]) + '</span>' : ''); }).join('<br>') || '<span class="sym">none</span>';
    let mCells = '<td class="sym">—</td><td class="sym">—</td><td class="sym">—</td>';
    if (oM){ const pM = sy => +(AM.px[sy] || px(sy, o));
      const aftM = rows.filter(r => (oM.stays || []).indexOf(r.sym) >= 0).reduce((a, r) => a + r.qty * px(r.sym, o), 0) + (oM.picks || []).reduce((a, sy) => a + (oM.holdQ[sy] || 0) * pM(sy), 0);
      const cashM = oM.cashV || 0, dM = aftM + cashM - now, buyM = buysM.reduce((a, sy) => a + oM.buyQ[sy] * pM(sy), 0);
      tAftM += aftM; tCashM += cashM; tBuyM += buyM; tNowM += now;
      const chgM = !exits.length && !buysM.length ? '<span class="sym">no trades</span>' : Math.abs(dM) < 0.01 * now ? '<span class="sym">about the same</span>'
        : '<span class="' + (dM < 0 ? 'down' : 'up') + '">' + (dM < 0 ? '−' : '+') + zinr(Math.abs(dM)) + '</span>';
      mCells = '<td>' + zinr(aftM) + '</td><td>' + (cashM ? '<b>' + zinr(cashM) + '</b>' : '<span class="sym">₹0</span>') + '</td><td>' + chgM + '</td>'; }
    const chg = !exits.length && !buys.length ? '<span class="sym">no trades</span>' : Math.abs(d) < 0.01 * now ? '<span class="sym">about the same</span>'
      : '<span class="' + (d < 0 ? 'down' : 'up') + '">' + (d < 0 ? '−' : '+') + zinr(Math.abs(d)) + '</span>';
    return '<tr><td><span class="snum">#' + n + '</span></td><td style="white-space:normal;text-align:left">' + sells + '</td><td style="white-space:normal;text-align:left">' + bys + '</td>' +
      '<td style="white-space:nowrap;text-align:left">' + allM + '</td><td class="sym">' + esc(kind) + '</td><td>' + zinr(now) + ('<div class="sym">incl. ' + zinr(cn.v) + ' cash</div>') + '</td><td>' + zinr(aft) + '</td><td>' + (cashA ? '<b>' + zinr(cashA) + '</b>' : '<span class="sym">₹0</span>') + '</td><td>' + chg + (planFor(it) || !o.picks.length ? '' : ' <span class="tag exit" title="The screen changed since the plan was worked out">picks changed</span>') + '</td>' + mCells + '</tr>'; }).join('');
  if (!rowsH) return '';
  const td = tAft + tCash - tNow, none = l => l.length ? l.join(', ') : 'none in this rebalance';
  const pcS = Math.round((P.cashPct != null ? P.cashPct : 0.1) * 1000) / 10, byX = planSize(P) === 'exit', modeS = P.mode === 'all' ? 'Sell all &amp; re-enter' : 'Swap exits only';
  return '<div class="bal"><div class="bal-h"><b>Swap check</b><span class="sub">' + ((kn => kn ? kn + ' · ' : '')(swKeepNote(list))) + '<b>' + modeS + '</b>' + (P.set ? ' · plan for ' + esc(P.set) : '') + (byX ? ' · replace exits only' : ' · cash ' + pcS + '%') + ' · sell at live prices, then buy as the cash plan says · book value before the MTF loan · plan worked out ' + hhmm(new Date(P.at + 330 * 60000)) + '</span></div>' +
    '<div class="twrap"><table><thead><tr><th>#</th><th>Sells · held in Zerodha</th><th>Buys · bought with</th><th title="The saved plan\u2019s buys with every no-MTF stock swapped for the next-ranked stock that has MTF \u2014 the other picks stay as planned">Buys · all MTF</th><th>Swap</th><th>Now</th><th title="Shares after the buys, book value">After</th><th title="Its share of the cash kept back — Cash % of its shares, or with Replace exits only what its sells freed that its buys didn’t use">To cash</th><th>Change</th><th class="mtfx" title="Shares after the buys if every no-MTF pick is swapped for the next-ranked MTF stock — the plan re-worked at today’s prices, same cash % and free cash">After · all MTF</th><th class="mtfx" title="Cash kept back in the all-MTF version">To cash · all MTF</th><th class="mtfx">Change · all MTF</th></tr></thead><tbody>' + rowsH +
    '</tbody><tfoot><tr><td>Total</td><td>' + zinr(tSell) + '</td><td>' + zinr(tBuy) + '</td><td>' + (AM ? zinr(tBuyM) : '') + '</td><td></td><td>' + zinr(tNow) + '</td><td>' + zinr(tAft) + '</td><td><b>' + zinr(tCash) + '</b></td><td class="' + (td < 0 ? 'down' : td > 0 ? 'up' : '') + '">' + (td < 0 ? '−' : '+') + zinr(Math.abs(td)) + '</td>' + (AM ? '<td>' + zinr(tAftM) + '</td><td><b>' + zinr(tCashM) + '</b></td><td class="' + (tAftM + tCashM - tNowM < 0 ? 'down' : 'up') + '">' + (tAftM + tCashM - tNowM < 0 ? '−' : '+') + zinr(Math.abs(tAftM + tCashM - tNowM)) + '</td>' : '<td></td><td></td><td></td>') + '</tr></tfoot></table></div>' +
    '<div class="khelp"><b>Cash kept back: ' + zinr(tCash) + '</b> = ' + (tAft > 0 ? (Math.round(1000 * tCash / tAft) / 10) + '%' : pcS + '%') + ' of ' + zinr(tAft) + ' in shares after the buys (' + (byX ? 'what each strategy’s sells freed that its buys didn’t use' : 'target ' + pcS + '%') + '; the plan’s own-money cash is ' + zinr(P.acct.spare) + ').</div>' +
    '<div class="khelp"><b>Three kinds of swap:</b><br>' +
    '• <b>MTF → MTF</b> (' + none(grp.mm) + '): the value stays about the same — it moves only as much as the new picks’ leverage differs.<br>' +
    '• <b>MTF → cash-only</b> (' + none(grp.mc) + '): the value shrinks — the sale repays Zerodha’s loan and the new pick is bought with cash only.' + (grp.mc.length && td < 0 ? ' This is the ' + zinr(-td) + ' drop.' : '') + '<br>' +
    '• <b>Cash → MTF</b> (' + none(grp.cm) + '): the value grows — the same own money now buys with Zerodha’s loan.' +
    (grp.cc.length ? '<br>• <b>Cash → cash</b> (' + grp.cc.join(', ') + '): the value stays about the same.' : '') +
    '<br><b>To cash</b> = that strategy’s share of the cash the plan keeps back (Cash % of its shares); Change counts it. An empty slot holds no shares, so its money is simply part of this cash.' +
    '<br>What you own (value minus the loan) changes only by the charges.</div></div>';
}
/* ================= FILLS & SLIPPAGE (user 2026-09-24, world-class #3) =================
   Cloud baskets (kite-relay v2.1) follow every sent order to its fill and remember the arrival price
   the limit was pegged to, so each basket reports filled vs sent, value, slippage vs arrival (bps and
   rupees, value-weighted; positive = cost) and time to complete. With no cloud basket today the panel
   falls back to the Zerodha order book grouped by our basket tags (fills only — no arrival price). */
const dayStartIST = () => { const d = istNow(); return Date.UTC(d.getUTCFullYear(), d.getUTCMonth(), d.getUTCDate()) - 330 * 60000; };
const FILL_TERM = new Set(['COMPLETE', 'CANCELLED', 'REJECTED']);
const FILLS_OB = { at: 0, rows: null, busy: false };
/* zba59: what each strategy's BUY basket already put through Zerodha TODAY, by its own tag (sb…) and stock:
   filled shares + shares still open at the exchange. A basket stopped half-way (or cancelled on Kite) leaves these
   behind; the ⚡ dialog, the This-rebalance table and the "Buy the rest" button subtract them so nothing is bought twice. */
const OBBUY = { at: 0, by: {} };
function obBuyAgg(list){ const by = {};
  (list || []).forEach(o => { const tag = String(o.tag || ''); if (!/^sb/.test(tag) || o.transaction_type !== 'BUY') return;
    const st = String(o.status || '').toUpperCase(), f = +o.filled_quantity || 0, q = +o.quantity || 0;
    const got = FILL_TERM.has(st) ? f : Math.max(f, q);   // open / pending: the whole order is still on its way
    if (!got) return; const sym = String(o.tradingsymbol || '').replace(/-(BE|BZ|BL|SM|ST)$/, '');
    const m = by[tag] = by[tag] || {}; m[sym] = (m[sym] || 0) + got; });
  return by; }
function obGot(id, sym){ try { const m = OBBUY.by[buyTag(id)]; return m ? (m[sym] || 0) : 0; } catch (e){ return 0; } }
function obRefresh(){ FILLS_OB.at = 0; return fillsFromOrderBook(); }   // bypass the 60 s throttle — before opening a basket
function tagLabel(tag){
  if (/^ss/.test(tag)){ const it = strategies().find(x => sellTag(x.id) === tag); return it ? (((typeof strategyEnglish === 'function' && strategyEnglish(it.cfg)) || it.name || it.id) + ' \u00b7 exits') : tag; }
  if (/^sb/.test(tag)){ const it = strategies().find(x => buyTag(x.id) === tag); return it ? (((typeof strategyEnglish === 'function' && strategyEnglish(it.cfg)) || it.name || it.id) + ' \u00b7 entries') : tag; }
  return { swbasket: 'Buy baskets (in-tab)', swresid: 'Buy remaining', swexitall: 'Exit all', swreenter: 'Re-enter', swcloud: 'Cloud basket', swtest: 'Rehearsal' }[tag] || tag;
}
async function fillsFromOrderBook(){
  if (!Z.connected || FILLS_OB.busy || Date.now() - FILLS_OB.at < 60000) return;
  FILLS_OB.busy = true;
  try {
    const r = await zFetch('/orders'), list = (r.j && r.j.data) || [], by = {};
    if (r.j && Array.isArray(r.j.data)){ OBBUY.by = obBuyAgg(list); OBBUY.at = Date.now(); }
    list.forEach(o => { const tag = String(o.tag || ''); if (!/^(ss|sw)/.test(tag)) return;
      const k = tag + '|' + o.transaction_type, a = by[k] = by[k] || { label: tagLabel(tag), side: o.transaction_type, filled: 0, value: 0, open: 0, n: 0 };
      const f = +o.filled_quantity || 0, px = +o.average_price || 0; a.filled += f; a.value += f * px; a.n++;
      if (!FILL_TERM.has(String(o.status || '').toUpperCase())) a.open++; });
    FILLS_OB.rows = Object.values(by).map(a => Object.assign(a, { avg: a.filled ? a.value / a.filled : 0 })).sort((x, y) => y.value - x.value);
    FILLS_OB.at = Date.now();
  } catch(e){} finally { FILLS_OB.busy = false; }
  renderCards();
}
const cloudJobsToday = () => (CLOUD.jobs || []).filter(j => (j.created || 0) >= dayStartIST()).sort((a, b) => (b.created || 0) - (a.created || 0));
function fillsKick(){ if (!cloudJobsToday().length) fillsFromOrderBook(); }
function slipCell(f){
  if (!f || f.slipBps == null) return '<td>\u2014</td>';
  const cost = f.slipRs > 0, cls = cost ? 'down' : (f.slipRs < 0 ? 'up' : '');
  return '<td class="' + cls + '" title="value-weighted vs the arrival price each slice was pegged to">' + (cost ? 'cost ' : (f.slipRs < 0 ? 'gain ' : '')) + zinr(Math.abs(f.slipRs)) + ' \u00b7 ' + Math.abs(f.slipBps) + ' bps</td>';
}
function fillsHTML(){
  const jobs = cloudJobsToday();
  if (!jobs.length){
    const ob = FILLS_OB.rows; if (!ob || !ob.length) return '';
    const tv = ob.reduce((s, r) => s + r.value, 0);
    return '<div class="bal"><div class="bal-h"><b>Fills today</b><span class="sub">from the Zerodha order book, by basket tag \u00b7 slippage vs arrival needs a cloud basket</span></div>' +
      '<div class="twrap"><table><thead><tr><th>Basket</th><th>Side</th><th>Filled</th><th>Avg \u20b9</th><th>Value</th></tr></thead><tbody>' +
      ob.map(r => '<tr><td><b>' + esc(r.label) + '</b></td><td>' + esc(r.side) + '</td><td>' + r.filled.toLocaleString('en-IN') + (r.open ? ' <span class="sym">+' + r.open + ' open</span>' : '') + '</td><td>' + (r.avg ? r.avg.toFixed(2) : '\u2014') + '</td><td>' + zinr(r.value) + '</td></tr>').join('') +
      '</tbody><tfoot><tr><td>Total</td><td></td><td></td><td></td><td>' + zinr(tv) + '</td></tr></tfoot></table></div></div>';
  }
  let tv = 0, ts = 0, hasSlip = false;
  const rows = jobs.map(j => { const f = j.fill || {}; tv += f.value || 0; if (f.slipBps != null){ ts += f.slipRs || 0; hasSlip = true; }
    const dur = (f.firstAt && f.lastAt) ? Math.max(1, Math.round((f.lastAt - f.firstAt) / 60000)) : null;
    const st = j.status === 'running' ? (j.i + '/' + j.n + ' \u2601') : j.status;
    return '<tr><td><b>' + esc(j.label || j.id) + '</b></td><td>' + esc(j.side) + '</td><td>' + esc(st) + (f.open ? ' <span class="sym">' + f.open + ' open</span>' : '') + '</td>' +
      '<td>' + (f.filledQty || 0).toLocaleString('en-IN') + ' / ' + (f.sentQty || 0).toLocaleString('en-IN') + '</td><td>' + zinr(f.value || 0) + '</td>' + slipCell(f) +
      '<td>' + (dur != null ? dur + ' min' : '\u2014') + '</td></tr>'; }).join('');
  return '<div class="bal"><div class="bal-h"><b>Fills today</b><span class="sub">' + jobs.length + ' cloud basket' + (jobs.length === 1 ? '' : 's') + ' \u00b7 slippage = filled price vs the arrival price each slice was pegged to (positive = cost)</span></div>' +
    '<div class="twrap"><table><thead><tr><th>Basket</th><th>Side</th><th>Status</th><th>Filled / sent</th><th>Value</th><th>Slippage</th><th>Took</th></tr></thead><tbody>' + rows +
    '</tbody><tfoot><tr><td>Total</td><td></td><td></td><td></td><td>' + zinr(tv) + '</td><td class="' + (ts > 0 ? 'down' : ts < 0 ? 'up' : '') + '">' + (hasSlip ? ((ts > 0 ? 'cost ' : ts < 0 ? 'gain ' : '') + zinr(Math.abs(ts)) + (tv ? ' \u00b7 ' + Math.round(Math.abs(ts) / tv * 1e4) + ' bps' : '')) : '\u2014') + '</td><td></td></tr></tfoot></table></div></div>';
}
function renderBuyAll(list){
  const box = $('buyall'); if (!box) return;
  if (SIDE === 'sell'){ box.innerHTML = renderSellAll(list) + sinceRebHTML(list) + swapCheckHTML(list) + renderExitAll() + '<div class="khelp" style="margin:6px 4px 10px">Timing (user 2026-09-23): <b>sell the exits near the close of ' + esc(rebalWindow().tlab) + '</b> \u2014 the month-end session, on that day\u2019s near-final \u26a1 live picks \u00b7 <b>buy the entries the next morning (' + esc(rebalWindow().t1lab) + ')</b> on the official month-end close screen, funded by the captured sell proceeds. A stock kept on month-end that drops out of the final screen sells the next morning as a straggler.</div>' + fillsHTML(); wireExitAll(); fillsKick(); return; }
  const residHTML = renderResidual();
  const withPicks = list.filter(it => PICKS[it.id] && PICKS[it.id].rows.length);
  if (!withPicks.length){ box.innerHTML = renderReenter() + residHTML + sinceRebHTML(list) + fillsHTML();   /* zba78: the since-rebalance table needs only the books + Zerodha, not the picks */ wireResidGo(); wireReenter(); fillsKick(); return; }
  const agg = buyAllAgg(list), RV = rebVer(), rowsM = RV === 'mtf' ? rebMtfRows(list) : null, rows = rowsM || agg.rows;
  const SM = subMixes(), NUMS = blockNums(list), mixList = list.filter(it => mixMarks(it.cfg, SM).length);
  const mixNums = new Set(mixList.map(it => NUMS.get(it.id)));   // coloured like their blocks (🍀 The Four)
  const totAmt = rows.reduce((s, r) => s + r.amt, 0), totQty = rows.reduce((s, r) => s + (r.qty || 0), 0);
  const anyQty = rows.some(r => r.qty > 0);
  const B = BUYSLICER['__all__'];
  box.innerHTML = renderReenter() + residHTML + sinceRebHTML(list) + cashPlanHTML(list) + swapCheckHTML(list) + '<div class="bal"><div class="bal-h"><b>This rebalance · ' + rows.length + ' stocks to buy</b> <select id="rebVer" title="As planned = the saved cash plan. All MTF = the same plan with every no-MTF pick swapped for the next-ranked MTF stock (a what-if until you press Swap on the picks and Re-plan)"><option value="plan"' + (rowsM ? '' : ' selected') + '>As planned</option><option value="mtf"' + (rowsM ? ' selected' : '') + '>All MTF</option></select> <label class="sub" style="white-space:nowrap" title="Swap every no-MTF pick for the next-ranked MTF stock automatically — the cash plan, baskets and sells follow it after Re-plan. Off = only the picks you press Swap on."><input type="checkbox" id="swAutoChk"' + (swAuto() ? ' checked' : '') + '> Always all MTF</label>' +
    '<span class="sub">' + ((kn => kn ? kn + ' · ' : '')(swKeepNote(list))) + 'from ' + withPicks.length + ' ' + (withPicks.length === 1 ? 'strategy' : 'strategies') +
      (totAmt ? ' · ' + zinr(totAmt) : '') +
      (agg.missing.length ? ' · no amount set for ' + agg.missing.map(n => '#' + n).join(', ') : '') +
      (SM.length && mixNums.size ? ' · ' + SM.map(m => '<span class="snum mixc">#</span> = ' + esc(m.label)).join(', ') : '') + '</span>' +
    '<span class="go"><button class="btn" id="levGo" title="Zerodha margincalc on every entrant \u2014 catches MTF-blocked names that will need FULL cash via the auto-CNC fallback">Check leverage</button></span></div><div id="levOut"></div>' +   // Buy-all button REMOVED (user 2026-09-01): one round-robin queue for ~₹35 Cr ≈ 141 slices × 150s ≈ 6h — buy per-strategy (8 parallel ⚡ slicers) instead; the table stays as the consolidated checklist
    '<div class="twrap"><table><thead><tr><th>Stock</th><th>Strategies</th><th>Live ₹</th><th title="Zerodha’s MTF leverage today (no MTF = full cash)">MTF</th><th>Qty</th><th>Amount</th></tr></thead><tbody>' +
    rows.map(r => '<tr><td><b>' + esc(r.sym) + '</b> ' + (r.forS && r.forS.length ? '<span class="tag keep" title="' + esc(r.forS.join(', ')) + ' has no MTF — the next-ranked MTF stock">for ' + esc(r.forS.join(', ')) + '</span> ' : '') + (r.back ? '<span class="tag" style="background:color-mix(in srgb,#c98500 18%,transparent);color:#c98500" title="Sold on the month-end close but still in the official screen \u2014 restore the same quantity">buy back</span>' : (Z.held.has(r.sym) ? heldTag(r.sym, null) : '<span class="tag new">new</span>')) + '</td>' +
      '<td class="sym">' + r.from.map(n => '<span class="snum' + (mixNums.has(n) ? ' mixc' : '') + '">#' + n + '</span>').join('') + (r.from.length > 1 ? ' <b>×' + r.from.length + '</b>' : '') + '</td>' +
      '<td>₹' + (+r.px).toFixed(2) + '</td>' + levTD(r.sym) +
      '<td>' + (r.qty ? r.qty.toLocaleString('en-IN') : '—') + '</td>' +
      '<td>' + (r.amt ? zinr(r.amt) : '—') + (r.capped ? ' <span class="sym" title="capped per basket">cap</span>' : '') + '</td></tr>').join('') +
    '</tbody><tfoot><tr><td>' + esc(spTotLbl(list)) + '</td><td class="sym">' + rows.length + ' stock' + (rows.length === 1 ? '' : 's') + '</td><td></td><td></td>' +
    '<td>' + (totQty ? totQty.toLocaleString('en-IN') : '—') + '</td><td>' + (totAmt ? zinr(totAmt) : '—') + '</td></tr></tfoot></table></div>' +
    (RV === 'mtf' ? '<div class="khelp"><b>All MTF version' + (rowsM ? '' : ' — not available yet (needs the cash plan and Zerodha’s MTF check); showing the plan') + '.</b>' + (rowsM ? ' A what-if: the same free cash, cash % and mode with every no-MTF pick swapped. Nothing is saved or bought from it — to buy it, press Swap on those picks and Re-plan.' : '') + '</div>' : '') +
    '<div class="khelp">Numbered by the strategy blocks below. ' + (agg.nPlan ? '<b>' + agg.nPlan + ' strateg' + (agg.nPlan === 1 ? 'y is' : 'ies are') + ' sized by the cash plan above</b>; ' : '') + (agg.nPrev ? '<b>' + agg.nPrev + ' whose screen changed since the plan preview' + (agg.nPrev === 1 ? 's' : '') + ' at the plan’s slot size — press Re-plan</b>; ' : '') + (agg.nPlan || agg.nPrev ? 'for any other, amounts' : 'Amounts') + ' are the engine’s rebalance sizing — each new entry funded by its strategy’s EXIT proceeds: ' + (agg.nAct ? '<b>actual sell fills captured on ' + esc(rebalWindow().tlab) + '</b> for ' + agg.nAct + (agg.nEst ? ', ' : ' ') : '') + (agg.nEst ? '<b>estimated at today’s prices</b> for ' + agg.nEst + ' (no proceeds captured — the exits were sold at the month-end close) ' : '') + (agg.nAct || agg.nEst ? 'strateg' + ((agg.nAct + agg.nEst) === 1 ? 'y' : 'ies') + '; ' : '') + 'a first-ever buy with no holdings falls back to the ₹ amount in its ⚡ dialog. A stock several strategies want is bought once, for the combined amount; <b>buy back</b> = sold on the month-end close but still in the official screen.</div></div>' + fillsHTML();
  fillsKick();
  const lg = $('levGo'); if (lg) lg.onclick = () => zbLevSweep(rows);
  const rv = $('rebVer'); if (rv) rv.onchange = () => { try { localStorage.setItem('sp_reb_ver', rv.value); } catch (e){} renderCards(); };
  const sa = $('swAutoChk'); if (sa) sa.onchange = () => { swAutoSet(sa.checked); uniqStrategies().forEach(swApply); renderCards(); try { fetchLive(); } catch(e){} };   // zba81
  const cg = $('cpGo'); if (cg) cg.onclick = () => cashPlanRun(false);
  const cpc = $('cpPct'); if (cpc) cpc.onchange = () => { const v = +cpc.value; cpSetOpts({ pct: (v >= 0 && v <= 90) ? v : 10 }); renderCards(); cashPlanRun(true); };
  const cps = $('cpSet'); if (cps) cps.onchange = () => { cpSetOpts({ set: cps.value }); renderCards(); cashPlanRun(true); };
  const cpm = $('cpMode'); if (cpm) cpm.onchange = () => { cpSetOpts({ mode: cpm.value }); renderCards(); cashPlanRun(true); };
  const cpz = $('cpSize'); if (cpz) cpz.onchange = () => { cpSetOpts({ size: cpz.value }); renderCards(); cashPlanRun(true); };
  const go = $('balGo');
  if (go) go.onclick = () => {
    if (BUYSLICER['__all__']){ const S = BUYSLICER['__all__'];
      buyStop('__all__', 'Buying stopped — ' + S.i + '/' + S.n + ' slices sent, rest kept'); return; }
    buyAllStart(rows);
  };
  wireResidGo(); wireReenter();
}
function renderResidual(){
  let res = []; try { res = (zbaDoc().residual || []).filter(r => r && r.sym && +r.qty > 0); } catch(e){}
  if (!res.length) return '';
  const B = BUYSLICER['__residual__'];
  return '<div class="bal" style="border:1px solid var(--buy)"><div class="bal-h"><b>Buy the remaining \u2014 exact quantities</b>' +
    '<span class="sub">' + res.length + ' stocks \u00b7 HFCL as delivery (CNC), the rest MTF</span>' +
    '<span class="go"><button class="btn on" id="residGo">' + (B ? 'Buying ' + B.i + '/' + B.n : 'Buy remaining') + '</button></span></div>' +
    '<div class="twrap"><table><thead><tr><th>Stock</th><th>Qty</th><th>Product</th></tr></thead><tbody>' +
    res.map(r => '<tr><td><b>' + esc(r.sym) + '</b></td><td>' + Math.floor(+r.qty).toLocaleString('en-IN') + '</td><td>' + esc(r.product || 'MTF') + '</td></tr>').join('') +
    '</tbody></table></div><div class="khelp">One tap buys exactly these \u2014 sliced, NSE, limit \u22640.5% above live. HFCL routes to CNC because MTF is blocked for it.</div></div>';
}
function wireResidGo(){ const g = $('residGo'); if (!g) return;
  g.onclick = () => { if (BUYSLICER['__residual__']){ const S = BUYSLICER['__residual__']; buyStop('__residual__', 'Stopped'); return; } buyResidual(); }; }
async function buyResidual(){
  let res = []; try { res = (zbaDoc().residual || []).filter(r => r && r.sym && +r.qty > 0); } catch(e){}
  if (!res.length){ ktoast('Nothing remaining set'); return; }
  const g = $('residGo');
  if (g && g.dataset.arm !== '1'){ g.dataset.arm = '1'; g.textContent = 'Confirm buy ' + res.length + ' stocks ?';
    clearTimeout(buyResidual._t); buyResidual._t = setTimeout(() => { g.dataset.arm = ''; g.textContent = 'Buy remaining'; }, 8000); return; }
  if (g) g.dataset.arm = '';
  if (!Z.connected){ ktoast('Zerodha not connected'); return; }
  await loadTicks();
  const orders = res.map(r => { const q = liveQ(r.sym); return { variety:'regular', validity:'DAY', tag:'swresid',
    tradingsymbol: r.sym, exchange:'NSE', transaction_type:'BUY', order_type:'MARKET', quantity: Math.floor(+r.qty),
    product: (r.product || 'MTF'), _px: (q && q.ltp != null ? q.ltp : (+r.px || 0)) }; });
  let P = planBasket(orders, 'buy'); if (!P) return;
  { const A = autoSellPlan(orders, 0, true); if (A) P = A; }   // zba91 (user 30-Nov: "buy button me bhi 10 parts kar do"): 10 equal parts a stock over the next 30 minutes
  const slices = P.slices;
  if (BUYSLICER['__residual__']) buyStop('__residual__');
  BUYSLICER['__residual__'] = { slices: slices, i: 0, n: slices.length, btn: null, t: 0, gapS: P.gapS, endBy: P.endBy, note: planNote(P) };
  ktoast('Buying ' + res.length + ' remaining in ' + slices.length + ' slices (HFCL as CNC)' + planNote(P), P.how === 'normal' ? 6500 : 9000);
  buyFire('__residual__');
  renderCards();
}
/* Pre-buy leverage sweep (user 2026-09-01): /margincalc each entrant at its planned quantity.
   Leverage is MEASURED from the same response (order value \u00f7 blocked margin) \u2014 no assumed
   field. \u22641.05x = MTF refused for that scrip: the buy slicer's auto-CNC fallback will then
   need the FULL amount in cash, so see it BEFORE firing, not mid-basket. */
let LEV = null;   // last leverage sweep {at, n, blocked[]} — the rebalance wizard shows it
async function zbLevSweep(rows){
  const el = $('levOut');
  if (!Z.connected){ ktoast('Zerodha not connected'); return; }
  const flist = rows.filter(r => r.px > 0);
  if (!flist.length){ ktoast('Nothing to check \u2014 load picks first'); return; }
  if (el) el.innerHTML = '<div class="khelp">checking ' + flist.length + ' entrants\u2026</div>';
  await kiteSyms(flist.map(r => r.sym));
  const body = flist.map(r => ({ exchange: 'NSE', tradingsymbol: ordSym(r.sym), product: 'MTF',
                                 quantity: Math.max(1, r.qty || (r.amt > 0 ? Math.floor(r.amt / r.px) : 0) || 1) }));
  const { st, j } = await zFetch('/margincalc', { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(body) });
  if (st !== 200 || !j || !j.data){ if (el) el.innerHTML = '<div class="khelp down">margin check failed: ' + esc((j && j.message) || ('HTTP ' + st)) + '</div>'; return; }
  let h = '', cash = 0, val = 0; const blocked = [];
  j.data.forEach((d, i) => { const r = flist[i]; if (!r) return;
    const v = body[i].quantity * r.px, tot = (d && d.total != null) ? +d.total : null;
    const lev = (tot && tot > 0) ? v / tot : null;
    val += v; cash += (tot || 0);
    const blk = lev != null && lev <= 1.05; if (blk) blocked.push(r.sym);
    h += '<tr><td><b>' + esc(r.sym) + '</b>' + (blk ? ' <span class="tag" style="background:color-mix(in srgb,var(--down) 16%,transparent);color:var(--down)">MTF blocked \u2014 full cash</span>' : '') + '</td>' +
         '<td>' + (lev != null ? lev.toFixed(2) + 'x' : '\u2014') + '</td><td>' + zinr(tot) + '</td><td>' + zinr(v) + '</td></tr>'; });
  LEV = { at: Date.now(), n: flist.length, blocked: blocked.slice() }; renderWizard();
  if (el) el.innerHTML = '<div class="bal"><div class="twrap"><table><thead><tr><th>Entrant</th><th>Leverage</th><th>Blocks \u20b9</th><th>Order \u20b9</th></tr></thead><tbody>' + h + '</tbody></table></div>' +
    '<div class="khelp">' + (blocked.length ? '\u26a0 <b>' + blocked.join(', ') + '</b>: MTF refused \u2014 the auto-CNC fallback will need the FULL amount in cash. ' : 'No MTF-blocked entrants. ') +
    'At these quantities: order \u2248 ' + zinr(val) + ' \u00b7 blocks \u2248 ' + zinr(cash) + ' of funds.</div></div>';
}
/* ================= EXIT-ALL + RE-ENTER (user 2026-09-15) =================
   A market-crash panic path, deliberately OUTSIDE the rebalance-window lock (a fall can hit any
   day). Exit-all sells EVERY holding in the connected account (live /holdings buckets: MTF as MTF,
   demat as CNC; pledged shares can't be sold here), sliced by ADV exactly like a sell basket, and
   SNAPSHOTS what it sold to the synced row (exitSnap). Re-enter reads that snapshot and buys the
   same stocks+quantities back, whenever the user chooses. Never window-locked; always two-tap. */
function exitSnapRows(){ try { const x = zbaDoc().exitSnap; return (x && Array.isArray(x.rows) ? x.rows : []).filter(r => r && r.sym && +r.qty > 0); } catch (e){ return []; } }
function exitSnapSet(rows){ const d = zbaDoc(); d.exitSnap = { ts: Date.now(), rows: rows }; d.ts = Date.now();
  try { localStorage.setItem(ZBA_LS, JSON.stringify(d)); } catch (e){}
  clearTimeout(zbaSet._t); zbaSet._t = setTimeout(zbaPush, 1200); }
function exitAllRows(){
  const out = [];
  for (const sym in (Z.hold || {})){ const b = Z.hold[sym]; const sell = (b.mtf || 0) + (b.cnc || 0);
    if (sell <= 0) continue; const q = liveQ(sym), px = (q && q.ltp != null) ? +q.ltp : 0;
    out.push({ sym: sym, mtf: b.mtf || 0, cnc: b.cnc || 0, coll: b.coll || 0, sell: sell, px: px, val: sell * px }); }
  return out.sort((a, b) => b.val - a.val);
}
function renderExitAll(){
  const rows = exitAllRows(), n = rows.length, est = rows.reduce((s, r) => s + (r.val || 0), 0);
  const B = BUYSLICER['__exitall__'];
  const note = !Z.connected ? 'Connect Zerodha (Positions &amp; funds) to arm this.'
    : n ? 'Account <b>' + esc(Z.user || '?') + '</b> · ' + n + ' holding' + (n === 1 ? '' : 's') + (est ? ' · ≈ ' + zinr(est) : '') + ' — sold in 10 equal parts a holding over 30 minutes, limit ≤' + sliceRng() + '% below live.'
        : 'No sellable holdings in this account right now.';
  const btn = B ? '<button class="btn sell" id="exitAllGo">Selling ' + B.i + '/' + B.n + '</button>'
    : (Z.connected && n ? '<button class="btn sell" id="exitAllGo">Exit all ' + n + '</button>' : '');
  return '<div class="bal" style="border:1px solid var(--down)"><div class="bal-h">' +
    '<b style="color:var(--down)">🚨 Exit everything</b><span class="sub">' + note + ' <b>Ignores the rebalance window.</b></span>' +
    '<span class="go">' + btn + '</span></div>' +
    '<div class="khelp">One tap arms, a second within 8s fires. Every holding sells together in 10 equal parts spread over 30 minutes (squeezed to finish by 3:29 when less is left), MTF as MTF + demat as CNC; pledged shares stay. What it sells is saved so you can re-enter the same book later from the Buy side. Tap the counter to stop.</div></div>';
}
function wireExitAll(){ const g = $('exitAllGo'); if (!g) return;
  g.onclick = () => { if (BUYSLICER['__exitall__']){ const S = BUYSLICER['__exitall__']; buyStop('__exitall__', 'Exit-all stopped — ' + S.i + '/' + S.n + ' slices sent, rest kept'); return; } exitAllStart(); }; }
async function exitAllStart(){
  if (!Z.connected){ ktoast('Zerodha not connected'); return; }
  await zHoldRefresh();                                   // sell the FRESH account, not a stale render
  const rows = exitAllRows();
  if (!rows.length){ ktoast('No sellable holdings in this account'); return; }
  const est = rows.reduce((s, r) => s + (r.val || 0), 0), g = $('exitAllGo');
  if (g && g.dataset.arm !== '1'){ g.dataset.arm = '1';
    g.textContent = 'CONFIRM sell ALL ' + rows.length + ' in ' + (Z.user || 'this account') + (est ? ' ≈ ' + zinr(est) : '') + ' ?';
    clearTimeout(exitAllStart._t); exitAllStart._t = setTimeout(() => { g.dataset.arm = ''; renderCards(); }, 8000); return; }
  if (g) g.dataset.arm = '';
  await loadTicks();
  const orders = [], snap = [], pledged = [];
  rows.forEach(r => {
    const base = { variety: 'regular', validity: 'DAY', tag: 'swexitall', tradingsymbol: r.sym, exchange: 'NSE', transaction_type: 'SELL', order_type: 'MARKET', _px: r.px };
    if (r.mtf > 0){ orders.push(Object.assign({}, base, { quantity: r.mtf, product: 'MTF' })); snap.push({ sym: r.sym, qty: r.mtf, product: 'MTF' }); }
    if (r.cnc > 0){ orders.push(Object.assign({}, base, { quantity: r.cnc, product: 'CNC' })); snap.push({ sym: r.sym, qty: r.cnc, product: 'CNC' }); }
    if (r.coll > 0) pledged.push(r.sym + ' (' + r.coll + ')');
  });
  if (!orders.length){ ktoast('Nothing sellable'); return; }
  let P = planBasket(orders, 'sell'); if (!P) return;
  { const A = autoSellPlan(orders, 0, true); if (A) P = A; }   // zba90 (user 30-Nov: "exit all button me bhi 10 parts kar do"): 10 equal parts a holding over the next 30 minutes
  exitSnapSet(snap);                                     // persist the book BEFORE firing, so re-entry survives a reload
  if (pledged.length) ktoast('⚠ pledged shares NOT sold (unpledge first): ' + pledged.join(', '), 8000);
  const slices = P.slices;
  if (BUYSLICER['__exitall__']) buyStop('__exitall__');
  BUYSLICER['__exitall__'] = { slices: slices, i: 0, n: slices.length, btn: g || null, t: 0, sell: true, gapS: P.gapS, endBy: P.endBy, note: planNote(P) };
  ktoast('EXIT ALL: selling ' + rows.length + ' holdings in ' + slices.length + ' slices, limit ≤' + sliceRng() + '% below live' + planNote(P) + ' — keep this tab open; tap the counter to stop', P.how === 'normal' ? 8000 : 9000);
  buyFire('__exitall__');
  renderCards();
}
function renderReenter(){
  const rows = exitSnapRows(); if (!rows.length) return '';
  const B = BUYSLICER['__reenter__'];
  const bySym = {}; rows.forEach(r => { bySym[r.sym] = (bySym[r.sym] || 0) + Math.floor(+r.qty); });
  const syms = Object.keys(bySym).sort(), n = syms.length;
  const when = (function(){ try { const t = zbaDoc().exitSnap.ts; return t ? new Date(t).toLocaleDateString('en-GB', { day:'numeric', month:'short' }) : ''; } catch(e){ return ''; } })();
  const btn = B ? '<button class="btn on" id="reenterGo">Buying ' + B.i + '/' + B.n + '</button>'
    : '<button class="btn on" id="reenterGo">Re-enter ' + n + '</button>';
  return '<div class="bal" style="border:1px solid var(--buy)"><div class="bal-h">' +
    '<b>↩ Re-enter the exit basket</b><span class="sub">' + n + ' stock' + (n === 1 ? '' : 's') + ' you sold' + (when ? ' on ' + esc(when) : '') + ' — same quantities, bought back sliced. Ignores the rebalance window.</span>' +
    '<span class="go">' + btn + ' <button class="btn" id="reenterX" title="Forget this exit basket">✕</button></span></div>' +
    '<div class="twrap"><table><thead><tr><th>Stock</th><th>Qty to buy back</th></tr></thead><tbody>' +
    syms.map(x => '<tr><td><b>' + esc(x) + '</b></td><td>' + bySym[x].toLocaleString('en-IN') + '</td></tr>').join('') +
    '</tbody></table></div><div class="khelp">One tap arms, a second buys back exactly these — 10 equal parts a stock over 30 minutes, limit ≤' + sliceRng() + '% above live, same product as sold (MTF→MTF, demat→CNC; an MTF-blocked name auto-routes to CNC). ✕ forgets the basket.</div></div>';
}
function wireReenter(){ const g = $('reenterGo'), x = $('reenterX');
  if (x) x.onclick = () => { if (BUYSLICER['__reenter__']){ ktoast('Stop the re-entry first'); return; } exitSnapSet([]); ktoast('Exit basket forgotten'); renderCards(); };
  if (!g) return;
  g.onclick = () => { if (BUYSLICER['__reenter__']){ const S = BUYSLICER['__reenter__']; buyStop('__reenter__', 'Re-entry stopped — ' + S.i + '/' + S.n + ' slices sent, rest kept'); return; } reenterStart(); }; }
async function reenterStart(){
  const rows = exitSnapRows(); if (!rows.length){ ktoast('No saved exit basket'); return; }
  if (!Z.connected){ ktoast('Zerodha not connected'); return; }
  const g = $('reenterGo'), n = new Set(rows.map(r => r.sym)).size;
  if (g && g.dataset.arm !== '1'){ g.dataset.arm = '1'; g.textContent = 'CONFIRM buy back ' + n + ' ?';
    clearTimeout(reenterStart._t); reenterStart._t = setTimeout(() => { g.dataset.arm = ''; renderCards(); }, 8000); return; }
  if (g) g.dataset.arm = '';
  await loadTicks();
  const orders = rows.map(r => { const q = liveQ(r.sym); return { variety:'regular', validity:'DAY', tag:'swreenter',
    tradingsymbol: r.sym, exchange:'NSE', transaction_type:'BUY', order_type:'MARKET', quantity: Math.floor(+r.qty),
    product: (r.product || 'MTF'), _px: (q && q.ltp != null ? +q.ltp : 0) }; });
  let P = planBasket(orders, 'buy'); if (!P) return;
  { const A = autoSellPlan(orders, 0, true); if (A) P = A; }   // zba91 (user 30-Nov: "buy button me bhi 10 parts kar do"): 10 equal parts a stock over the next 30 minutes
  const slices = P.slices;
  if (BUYSLICER['__reenter__']) buyStop('__reenter__');
  BUYSLICER['__reenter__'] = { slices: slices, i: 0, n: slices.length, btn: g || null, t: 0, gapS: P.gapS, endBy: P.endBy, note: planNote(P) };
  ktoast('Re-entering ' + n + ' stocks in ' + slices.length + ' slices, limit ≤' + sliceRng() + '% above live' + planNote(P) + ' — tap the counter to stop; ✕ forgets it after', P.how === 'normal' ? 8000 : 9000);
  buyFire('__reenter__');
  renderCards();
}
async function buyAllStart(rows){
  const live = rows.filter(r => r.qty > 0);
  if (!live.length){ ktoast('No quantities yet — set each strategy’s ₹ amount in its ⚡ dialog first', 5200); return; }
  const go = $('balGo');
  const est = live.reduce((s, r) => s + r.qty * r.px, 0);
  if (go && go.dataset.arm !== '1'){ go.dataset.arm = '1';
    go.textContent = 'Confirm BUY ' + live.length + ' stocks ≈ ' + zinr(est) + ' ?';
    clearTimeout(buyAllStart._t); buyAllStart._t = setTimeout(() => { go.dataset.arm = ''; go.textContent = '⚡ Buy all ' + rows.length; }, 8000);
    return; }
  if (go) go.dataset.arm = '';
  await loadTicks();
  const orders = live.map(r => ({ variety: 'regular', validity: 'DAY', tag: 'swbasket', tradingsymbol: r.sym,
    exchange: 'NSE', transaction_type: 'BUY', order_type: 'MARKET', quantity: r.qty, product: 'MTF', _px: r.px }));
  if (!Z.connected || Z.directBlocked){ ktoast('Not connected for paced slices — use each strategy’s ⚡ dialog to send via the Zerodha basket', 5600); return; }
  let P = planBasket(orders, 'buy'); if (!P) return;
  { const A = autoSellPlan(orders, 0, true); if (A) P = A; }   // zba91 (user 30-Nov: "buy button me bhi 10 parts kar do"): 10 equal parts a stock over the next 30 minutes
  const slices = P.slices;
  BUYSLICER['__all__'] = { slices: slices, i: 0, n: slices.length, btn: null, t: 0, gapS: P.gapS, endBy: P.endBy, note: planNote(P) };
  ktoast('Buying all ' + live.length + ' stocks in ' + slices.length + (P.how === 'timed' ? ' slices' : ' liquidity-sized slices (1% of each stock\u2019s 10-day traded value, \u20b95L\u2013\u20b91Cr) every ' + P.gapS + 's') + ', each a limit \u2264' + sliceRng() + '% above live' + planNote(P) + ' \u2014 keep this tab open; tap the counter to stop', P.how === 'normal' ? 7000 : 9000);
  renderCards();
  buyFire('__all__');
}
$('cards').addEventListener('click', e => {
  const u = e.target.closest('[data-unbought]'); if (u){ zbSetBought(u.dataset.unbought, false); ktoast('Un-marked — it shows as not bought again'); return; }
  const l = e.target.closest('[data-load]'); if (l){ l.textContent = '⏳…'; loadPicks(l.dataset.load); return; }
  const ms = e.target.closest('[data-mtfsw]'); if (ms){ const it = uniqStrategies().find(x => x.id === ms.dataset.mtfsw); if (!it) return;   // zba65
    const on = ms.dataset.on === '1', sym = ms.dataset.sym; swSet(it, sym, on); swApply(it); renderCards(); try { fetchLive(); } catch(e){}   // the swapped-in stock's live price
    ktoast(on ? sym + ' swapped for the next MTF stock in this strategy \u2014 re-plan cash before buying' : sym + ' is back in this strategy'); return; }
  const us = e.target.closest('[data-unsold]'); if (us){ zbSetSold(us.dataset.unsold, false); ktoast('Un-marked — it shows as not sold again'); return; }
  const cp = e.target.closest('[data-capture]'); if (cp){ captureProceeds(cp.dataset.capture); return; }
  const sb = e.target.closest('[data-sellbasket]'); if (sb){
    const sid = sb.dataset.sellbasket;
    if (BUYSLICER[sid]){ const S = BUYSLICER[sid];
      buyStop(sid, 'Selling stopped — ' + S.i + '/' + S.n + ' slices sent, rest kept'); return; }
    sellBasketStart(sid); return; }
  const b = e.target.closest('[data-basket]'); if (b){
    if (BUYSLICER[b.dataset.basket]){ const B = BUYSLICER[b.dataset.basket];
      buyStop(b.dataset.basket, 'Buying stopped — ' + B.i + '/' + B.n + ' slices sent, rest kept'); return; }
    const bid = b.dataset.basket;   // zba59: read today's order book first so already-bought quantities drop out
    (Z.connected ? obRefresh() : Promise.resolve()).then(() => zBasketOpen(bid), () => zBasketOpen(bid)); }
});

/* ---------- basket dialog (identical flow to the portfolio page) ---------- */
let ZB = { rows: [] };
function ensureZbDlg(){
  if ($('zbWrap')) return;
  const w = document.createElement('div'); w.id = 'zbWrap';
  w.innerHTML = '<div class="card" id="zbDlg">' +
    '<h3 id="zbTitle"></h3><div class="sub" style="padding:0" id="zbSub"></div>' +
    '<div class="krow"><label>₹ to deploy<input id="zbAmt" type="number" min="0" step="10000" placeholder="e.g. 500000"></label>' +
    '<label id="zbVerL" style="display:none" title="As planned = the saved cash plan. All MTF = every no-MTF pick swapped for the next-ranked MTF stock (same as the This-rebalance selector)">Version<select id="zbVer"><option value="plan">As planned</option><option value="mtf">All MTF</option></select></label>' +
    '<label>Split ₹ as<select id="zbMode"><option value="value">Order value</option><option value="margin">Funds used (margin)</option></select></label></div>' +
    '<div class="krow"><label>Product<select id="zbProd"><option value="MTF">MTF (margin)</option><option value="CNC">Delivery (CNC)</option><option value="MIS">Intraday (MIS)</option></select></label>' +
    '<label>Order type<select id="zbType"><option value="MARKET">Market</option><option value="LIMIT">Limit (set price per row)</option></select></label></div>' +
    '<div class="twrap"><table id="zbTbl"></table></div>' +
    '<div class="krow" style="justify-content:flex-end">' +
    '<button class="btn" id="zbCancel">Cancel</button>' +
    '<button class="btn" id="zbKite" title="Review and confirm all of them on Zerodha’s own basket page">Kite basket</button>' +
    '<button class="btn on" id="zbGo" style="display:none">Place all ▸</button></div>' +
    '<div class="khelp">Market or limit orders, equal ₹ split across ticked rows. On <b>Limit</b>, set a price per row — the <b>Live ₹</b> column keeps updating so you can pick it. “Uses ₹” is Zerodha’s LIVE margin per order — on MTF the smaller figure your funds actually pay; “funds used” makes your amount mean exactly that. You confirm with a second click before anything is placed.</div></div>';
  document.body.appendChild(w);
  w.addEventListener('click', e => { if (e.target === w) w.classList.remove('open'); });
  $('zbCancel').onclick = () => $('zbWrap').classList.remove('open');
  $('zbAmt').addEventListener('input', () => { zbAlloc(); zbRender(); zbMarginSoon(true); });
  $('zbMode').addEventListener('change', () => { zbAlloc(); zbRender(); zbMarginSoon(true); });
  $('zbVer').addEventListener('change', () => { try { localStorage.setItem('sp_reb_ver', $('zbVer').value); } catch (e){} zbVerApply(); zbAlloc(); zbRender(); zbMarginSoon(true); });
  $('zbProd').addEventListener('change', () => { ZB.rows.forEach(r => { r.mps = 0; r.margin = null; }); zbAlloc(); zbRender(); zbMarginSoon(true); });
  $('zbType').addEventListener('change', () => { const lim = $('zbType').value === 'LIMIT';
    ZB.rows.forEach(r => { if (lim && !(r.limit > 0)) r.limit = r.px; }); zbRender(); zbArmReset(); });
  $('zbTbl').addEventListener('input', e => {
    const q = e.target.closest('input.zbq'); if (q){ const i = +q.dataset.i, r = ZB.rows[i]; r.qty = Math.max(0, Math.floor(+q.value || 0)); r.margin = null; if (r.planQ != null) r.planQ = r.qty;
      zbRowPaint(i); zbFoot(); zbArmReset(); zbMarginSoon(false); return; }
    const l = e.target.closest('input.zbl'); if (l){ ZB.rows[+l.dataset.i].limit = Math.max(0, +l.value || 0); zbArmReset(); } });
  $('zbTbl').addEventListener('change', e => { const c = e.target.closest('input[type=checkbox]'); if (!c) return;
    ZB.rows[+c.dataset.i].on = c.checked; zbAlloc(); zbRender(); zbMarginSoon(true); });
  $('zbKite').onclick = () => { const o = zbOrders(); if (!o.length){ ktoast('Nothing to buy — set an amount first'); return; }
    if (!buyLegGuard()) return;
    if (kiteSend(o)){ zbSetBought(ZB.id, true, sentMap(o)); $('zbWrap').classList.remove('open'); } };
  $('zbGo').onclick = zbPlaceAll;
}
function zbOrders(){
  const type = ($('zbType') && $('zbType').value) || 'MARKET';
  return ZB.rows.filter(r => r.on && r.qty > 0).map(r => Object.assign({ variety:'regular', validity:'DAY', tag: (ZB.id && !/^__/.test(String(ZB.id))) ? buyTag(ZB.id) : 'swbasket',
    tradingsymbol: r.sym, exchange:'NSE', transaction_type:'BUY', order_type: type,
    quantity: r.qty, product: $('zbProd').value }, type === 'LIMIT' ? { price: (r.limit > 0 ? r.limit : r.px) } : {}));
}
function zbAlloc(){
  const amt = +$('zbAmt').value || 0, mode = ($('zbMode') && $('zbMode').value) || 'value';
  const on = ZB.rows.filter(r => r.on && r.px > 0 && !r.fixed), per = on.length ? amt / on.length : 0;
  ZB.rows.forEach(r => { r.st = ''; r.msg = '';
    if (r.fixed){ r.margin = null; r.qty = r.on ? (r.backQty || r.qty) : 0; return; }   // buy-back: fixed quantity, funded by its own sale
    if (r.planQ != null){ r.margin = null; r.qty = r.on ? r.planQ : 0; return; }        // the cash plan's quantity (edits update it)
    if (!(r.on && r.px > 0)){ r.qty = 0; r.margin = null; return; }
    const perShare = (mode === 'margin' && r.mps > 0) ? r.mps : r.px;
    const cap = zbCap(r.sym), val = (cap > 0 && mode !== 'margin') ? Math.min(per, cap) : per;   // HFCL ₹1 Cr cap
    r.qty = Math.floor(val / perShare); r.margin = null; });
  if (ZB.id && amt) zbaSet(ZB.id, amt);
}
function zbFoot(){
  const rows = ZB.rows.filter(r => r.on && r.qty > 0);
  const est = rows.reduce((s, r) => s + r.qty * (r.px || 0), 0);
  const haveM = rows.length && rows.every(r => r.margin != null);
  const mar = rows.reduce((s, r) => s + (r.margin || 0), 0), chg = rows.reduce((s, r) => s + (r.chg || 0), 0);
  const f = $('zbTot'); if (f) f.innerHTML = rows.length + ' orders · ≈ <b>' + zinr(est) + '</b>' +
    (haveM ? ' · blocks ≈ <b>' + zinr(mar) + '</b> of funds' + (chg ? ' + ~₹' + Math.round(chg).toLocaleString('en-IN') + ' charges' : '') :
     (ZB.merr ? ' · <span class="down">margin check: ' + esc(ZB.merr) + '</span>' : ''));
}
function zbMarginSoon(realloc){ clearTimeout(ZB.mt); ZB.mt = setTimeout(() => zbFetchMargins(realloc), 600); }
async function zbFetchMargins(realloc){
  if (!Z.connected || !$('zbWrap') || !$('zbWrap').classList.contains('open')) return;
  const orders = zbOrders();
  if (!orders.length){ ZB.rows.forEach(r => r.margin = null); zbFoot(); return; }
  await kiteSyms(orders.map(o => o.tradingsymbol));
  const seq = ZB.mseq = (ZB.mseq || 0) + 1;
  const { st, j } = await zFetch('/margincalc', { method:'POST', headers:{ 'Content-Type':'application/json' },
    body: JSON.stringify(orders.map(o => ({ exchange:o.exchange, tradingsymbol:ordSym(o.tradingsymbol), product:o.product, quantity:o.quantity }))) });
  if (seq !== ZB.mseq || !$('zbWrap').classList.contains('open')) return;
  if (st === 0 && !ZB.mretry){ ZB.mretry = 1; setTimeout(() => zbFetchMargins(realloc), 1500); return; }
  ZB.mretry = 0;
  if (st !== 200 || !j || !j.data){ ZB.merr = (j && j.message) || ('HTTP ' + st); zbFoot(); return; }
  ZB.merr = null;
  let di = 0;
  ZB.rows.forEach(r => { if (r.on && r.qty > 0){ const d = j.data[di++] || {};
      r.margin = (d.total != null ? +d.total : null); r.chg = (d.charges && +d.charges.total) || 0;
      if (r.margin != null) r.mps = r.margin / r.qty; }
    else r.margin = null; });
  if (realloc && $('zbMode').value === 'margin'){ zbAlloc(); zbRender(); zbMarginSoon(false); return; }
  zbRender();
}
function zbArmReset(){ const b = $('zbGo'); if (b && b.dataset.arm === '1'){ b.dataset.arm = ''; b.textContent = 'Place all ▸'; } }
function zbRowPaint(i){
  const tr = $('zbTbl').querySelectorAll('tbody tr')[i], r = ZB.rows[i]; if (!tr) return;
  tr.children[5].innerHTML = r.qty ? zinr(r.qty * r.px) : '—';
  tr.children[6].innerHTML = (Z.connected && r.qty) ? '…' : '—';
}
/* live-price tick while the basket dialog is open — so you can pick a limit price */
function zbLiveTick(){
  const trs = $('zbTbl') ? $('zbTbl').querySelectorAll('tbody tr') : [];
  ZB.rows.forEach((r, i) => { const q = liveQ(r.sym); if (q && q.ltp != null){ r.px = q.ltp; r.live = true; }
    const tr = trs[i]; if (!tr) return;
    tr.children[2].innerHTML = r.px ? '₹' + (+r.px).toFixed(2) + baCell(r.sym) : '—';
    tr.children[5].innerHTML = r.qty ? zinr(r.qty * r.px) : '—'; });
  zbFoot();
}
function zbRender(){
  const lim = ($('zbType') && $('zbType').value) === 'LIMIT';
  let h = '<thead><tr><th></th><th>Pick</th><th>Live ₹</th><th class="limcol">Limit ₹</th><th>Qty</th><th>≈ Cost</th><th title="What Zerodha will actually block — its live margin API">Uses ₹</th><th title="Zerodha’s MTF leverage today (no MTF = full cash)">MTF</th><th></th></tr></thead><tbody>';
  const zit = strategies().find(x => x.id === ZB.id) || null;   // the "held by …" tag says whether a held pick is this strategy's own
  ZB.rows.forEach((r, i) => {
    const stChip = r.st === 'COMPLETE' ? '<span class="zchip ok">COMPLETE</span>'
      : r.st === 'REJECTED' ? '<span class="zchip bad" title="' + esc(r.msg) + '">REJECTED</span>'
      : r.st === 'fail' ? '<span class="zchip bad" title="' + esc(r.msg) + '">FAILED</span>'
      : r.st ? '<span class="zchip open">' + esc(r.st) + '</span>' : '';
    h += '<tr><td><input type="checkbox" data-i="' + i + '"' + (r.on ? ' checked' : '') + '></td>' +
      '<td><b>' + esc(r.sym) + '</b>' + (r.forS ? ' <span class="tag keep" title="' + esc(r.forS) + ' has no MTF — the next-ranked MTF stock">for ' + esc(r.forS) + '</span>' : '') + (r.back ? ' <span class="tag" style="background:color-mix(in srgb,#c98500 18%,transparent);color:#c98500" title="Sold on the month-end close but still in the official screen \u2014 same quantity back">buy back</span>' : r.kept ? ' <span class="tag keep">kept \u2014 riding, not re-bought</span>' : (r.topup && !(r.mvIn || r.got)) ? ' <span class="tag keep" title="Already held: the cash plan adds a few shares to it">top-up</span>' : (r.mvIn || r.got) ? ' <span class="tag keep" title="Netting: shares another strategy sells this rebalance move here at the official close instead (no trade), and shares this strategy already got this rebalance are not bought again \u2014 only the rest is bought">' + [r.mvIn ? r.mvIn.toLocaleString('en-IN') + ' move in from ' + esc(r.mvFrom) : '', r.got ? r.got.toLocaleString('en-IN') + ' already bought' : ''].filter(Boolean).join(' \u00b7 ') + '</span>' : (Z.held.has(r.sym) ? ' ' + heldTag(r.sym, zit) : '')) + (r.live ? '' : ' <span class="badge">EOD</span>') + '</td>' +
      '<td>' + (r.px ? '₹' + (+r.px).toFixed(2) + baCell(r.sym) : '—') + '</td>' +
      '<td class="limcol"><input class="zbl" type="number" min="0" step="0.05" data-i="' + i + '" value="' + ((r.limit > 0 ? r.limit : r.px) || 0).toFixed(2) + '"' + (r.on ? '' : ' disabled') + '></td>' +
      '<td><input class="zbq" type="number" min="0" step="1" data-i="' + i + '" value="' + r.qty + '"' + (r.on ? '' : ' disabled') + '></td>' +
      '<td>' + (r.qty ? zinr(r.qty * r.px) : '—') + '</td>' +
      '<td>' + (r.margin != null ? zinr(r.margin) : (Z.connected && r.qty ? '…' : '—')) + '</td>' + levTD(r.sym) +
      '<td>' + stChip + (r.st === 'REJECTED' || r.st === 'fail' ? '<div class="zmsg">' + esc(r.msg) + '</div>' : '') + '</td></tr>';
  });
  h += '</tbody><tfoot><tr><td colspan="9" style="text-align:right" id="zbTot"></td></tr></tfoot>';
  $('zbTbl').innerHTML = h; $('zbTbl').classList.toggle('lim', lim); zbFoot();
  $('zbGo').style.display = Z.connected ? '' : 'none';
}
/* zba70: the basket in two versions, like the This-rebalance table — only for a strategy the cash plan sized */
function zbVerBuild(it){
  ZB.planRows = ZB.rows; ZB.mtfRows = null; ZB.planAmt = $('zbAmt').value;
  const cp = planFor(it), P = cpDoc(), AM = (cp && !cp.excl && P) ? allMtfPlan(P) : null, o = AM && AM.R.S[it.id];
  if (o && !o.excl && Object.keys(AM.sw[it.id] || {}).length){
    const sw = AM.sw[it.id], held = heldFor(it.cfg);
    ZB.mtfSlot = (AM.R.acct || {}).slotP || 0;
    ZB.mtfRows = (o.picks || []).map(sym => { const q = liveQ(sym), px = (q && q.ltp != null) ? +q.ltp : +(AM.px[sym] || o.px[sym] || 0);
      const r = { sym: sym, px: px, limit: px, live: !!(q && q.ltp != null), on: true, qty: 0, st: '', msg: '', margin: null, mps: 0, chg: 0, forS: sw[sym] || '' };
      const kq0 = (o.keep || {})[sym];
      if ((kq0 && !((o.buyQ || {})[sym] > 0)) || (o.stays || []).indexOf(sym) >= 0){ r.on = false; r.kept = true; return r; }
      const N = planNeed(it, o, sym, px); if (!N){ r.on = false; return r; }
      if (kq0 && held){ const hq = held.rows.filter(h => h.sym === sym).reduce((a, h) => a + h.qty, 0); N.need = Math.min(N.need, Math.max(0, (o.holdQ[sym] || 0) - hq)); r.topup = true; }
      r.mvIn = N.mvIn; r.mvFrom = N.mvFrom; r.got = N.got; r.planQ = N.need; r.on = r.planQ > 0; return r; });
  }
  $('zbVerL').style.display = ZB.mtfRows ? '' : 'none';
  $('zbVer').value = ZB.mtfRows && rebVer() === 'mtf' ? 'mtf' : 'plan';
  ZB.sub0 = $('zbSub').textContent;
  zbVerApply();
}
function zbVerApply(){
  const m = !!ZB.mtfRows && $('zbVer').value === 'mtf';
  ZB.rows = m ? ZB.mtfRows : ZB.planRows;
  $('zbAmt').value = m ? Math.round(ZB.rows.reduce((a, r) => a + (r.on && r.planQ ? r.planQ * r.px : 0), 0)) : ZB.planAmt;
  $('zbSub').textContent = ZB.sub0 + (m ? ' · ALL MTF version: ' + ZB.rows.filter(r => r.forS).map(r => r.sym + ' for ' + r.forS).join(', ') + (ZB.mtfSlot ? (planSize(cpDoc()) === 'eng' ? ', slots re-worked, averaging ' : ', every slot re-worked to ') + zinr(ZB.mtfSlot) + ' (instead of the plan’s slot above)' : ', same value as the pick it replaces') + ' — the saved plan still lists the old pick (press Swap on it and Re-plan to make this the plan).' : '');
}
function zBasketOpen(id){
  const it = strategies().find(x => x.id === id), p = PICKS[id];
  if (!it || !p || !p.rows.length){ ktoast('Load the picks first'); return; }
  ensureZbDlg();
  ZB = { id, rows: p.rows.map(r => { const q = liveQ(r.sym); const px = (q && q.ltp != null) ? q.ltp : r.px;
    return { sym: r.sym, px: px, limit: px, live: !!(q && q.ltp != null),
             on: true, qty: 0, st: '', msg: '', margin: null, mps: 0, chg: 0 }; }) };
  $('zbTitle').textContent = 'Buy the basket' + (cloudOn() ? ' \u2601' : '');
  $('zbSub').textContent = ((typeof strategyEnglish === 'function' && strategyEnglish(it.cfg)) || nameWithBasis(it.name, it.cfg)) + ' — ' + p.rows.length + ' picks as of ' + p.asOf + '. You confirm before anything is placed.';
  $('zbProd').value = 'MTF';
  if ($('zbType')) $('zbType').value = 'MARKET';
  $('zbAmt').value = zbaGet(id) || '';
  /* Month 2+ engine sizing (user 2026-09-01): kept winners are untouched — untick them; the
     amount prefills to the EXITS' current value scaled entries/openSlots, so the dialog's equal
     split across the ticked rows IS the engine's per-slot funding. Reset strategies instead
     prefill the whole book's value (sell all, fresh equal split). Editable as ever. */
  (function(){
    const held = heldFor(it.cfg); if (!held) return;   // zba53: an empty book still follows the plan (buy day after a sell-all)
    const cp = planFor(it);
    if (cp && cp.excl){ ZB.rows.forEach(r => { r.on = false; r.kept = true; }); $('zbAmt').value = 0; $('zbSub').textContent += ' \u00b7 not in the cash plan \u2014 this strategy sells everything and buys nothing.'; return; }
    if (cp){   // the cash plan sized this strategy: its quantities; kept / staying rows unticked
      ZB.rows.forEach(r => {
        const kq0 = (cp.keep || {})[r.sym];
        if ((kq0 && !((cp.buyQ || {})[r.sym] > 0)) || (cp.stays || []).indexOf(r.sym) >= 0){ r.on = false; r.kept = true; return; }
        const N = planNeed(it, cp, r.sym, r.px); if (!N) return;
        if (kq0){   // zba51 top-up of a kept re-pick: never past its planned holding (the books add the top-up to the old row)
          const hq = held.rows.filter(h => h.sym === r.sym).reduce((a, h) => a + h.qty, 0);
          N.need = Math.min(N.need, Math.max(0, (cp.holdQ[r.sym] || 0) - hq)); r.topup = true; }
        r.mvIn = N.mvIn; r.mvFrom = N.mvFrom; r.got = N.got;   // zba47: moved in from another strategy / already bought this rebalance — never bought twice
        r.planQ = N.need; r.on = r.planQ > 0; });
      $('zbAmt').value = Math.round(ZB.rows.reduce((a, r) => a + (r.on && r.planQ ? r.planQ * r.px : 0), 0));
      $('zbSub').textContent += ' \u00b7 sized by the cash plan (' + (planSize(cpDoc()) === 'exit' ? 'replaces the value its exits sell' : planSize(cpDoc()) === 'eng' ? 'engine slots, cash % kept' : 'every slot ' + zinr(((cpDoc() || {}).acct || {}).slotP || 0)) + (cp.sellAll ? ', sell all & re-enter' : '') + ') \u2014 edit any quantity if needed.';
      return;
    }
    if (!held.rows.length) return;
    const RW = rebalWindow(), PR = proceedsOf(id);
    const px = h => { const q = liveQ(h.sym); return (q && q.ltp != null) ? +q.ltp : (h.avg || 0); };
    if (held.method === 'reset'){
      const all = PR ? PR.amt : held.rows.reduce((s, h) => s + h.qty * px(h), 0);
      if (all > 0) $('zbAmt').value = Math.round(all);
      $('zbSub').textContent += PR ? ' \u00b7 amount = actual sell proceeds captured on ' + RW.tlab + ' (' + zinr(PR.amt) + ').'
                                   : ' \u00b7 amount = the book\u2019s value at today\u2019s prices (no proceeds captured) \u2014 edit to your actual sell proceeds.';
      return;
    }
    const heldSet = new Set(held.rows.map(h => h.sym)), backs = rebuyRows(it, p);
    let stay = 0; ZB.rows.forEach(r => { const b = backs.find(x => x.sym === r.sym);
      if (b){ r.on = true; r.fixed = true; r.back = true; r.qty = b.qty; r.backQty = b.qty; }
      else if (heldSet.has(r.sym)){ r.on = false; r.kept = true; stay++; } });
    stay += backs.length;   // a buy-back is a stay whose shares are restored, not an open slot
    if (!stay && !PR) return;
    const pickSet = new Set(p.rows.map(r => r.sym));
    const backVal = backs.reduce((s, b) => s + ((PR && PR.val && PR.val[b.sym]) || 0), 0);
    const exitVal = PR ? Math.max(0, PR.amt - backVal) : held.rows.filter(h => !pickSet.has(h.sym)).reduce((s, h) => s + h.qty * px(h), 0);
    const openSlots = Math.max(1, (held.topN || p.rows.length) - stay);
    const entries = ZB.rows.filter(r => r.on && !r.fixed).length;
    if (exitVal > 0 && entries) $('zbAmt').value = Math.round(exitVal * entries / openSlots);
    $('zbSub').textContent += ' \u00b7 kept winners stay unticked' +
      (backs.length ? '; ' + backs.map(b => b.sym + ' \u00d7 ' + b.qty.toLocaleString('en-IN')).join(', ') + ' = buy back (sold on ' + RW.tlab + ', stayed in the final screen)' : '') +
      '; amount = ' + (PR ? 'actual sell proceeds captured on ' + RW.tlab + ' (' + zinr(exitVal) + ')' : 'the exits\u2019 value at today\u2019s prices (no proceeds captured \u2014 the exits were sold at the ' + RW.tlab + ' close)') + ' per open slot \u2014 edit if needed.';
  })();
  zbVerBuild(it);
  zbAlloc(); zbRender();
  $('zbWrap').classList.add('open');
  zbMarginSoon(true);
}
/* ---------- sliced basket buying (user 2026-08-31: "same mechanism i.e. slicing and nse only
   placement i want for my basket buying") ----------
   Mirrors the terminal's sell slicer: each stock's quantity splits into orders of at most
   ₹<slice>L, fired every <gap>s ROUND-ROBIN across the basket's stocks (so all names build
   evenly), each a LIMIT pegged ≤<rng>% ABOVE a fresh live price on the stock's real tick grid
   (tick_sizes.json + ticks learned from rejections). Knobs are the same localStorage trio the
   account view edits. Exchange is always NSE (zbOrders pins it). The strategy's ⚡ button shows
   n/N progress; tapping it mid-run stops the remaining slices. Every accepted slice's fate is
   read back from the order book, so exchange rejections surface here with their reason. */
/* ---- per-strategy ₹ amounts, synced ACROSS DEVICES (user 2026-09-01: "i should see same from
   my mobile as well as mac"). They used to live only in this browser (sw_zb_amt_<id>). Now the
   whole map lives in a TOKEN-GATED pf_feed row (<pf_token>.zbamts) — the same private channel as
   the portfolio holdings, deliberately NOT the public SETTINGS doc: position sizing must never
   sit in a world-readable store. Whole-map last-writer-wins by ts (amounts are edited by one
   person, occasionally). Boot pulls the row and applies it when newer; every edit pushes back
   (debounced). No token / offline / old browser → localStorage keeps working alone. */
const ZBA_LS = 'sw_zb_amts_v1';
const ZBA_URL = 'https://nebjnsndgrhumnkuipqy.supabase.co/rest/v1/rpc/';
const ZBA_ANON = 'sb_publishable_MDlQwiVc5deii91__UNeDg_z9r4Fk98';
const ZBA_SECRET = 'sw_owner_8Kq2Lm9Xp4Rt7v';        // same public write secret sw-sync.js ships
function zbaRow(){ try { const t = localStorage.getItem('pf_token') || ''; return t ? t + '.zbamts' : ''; } catch (e){ return ''; } }
function zbaDoc(){ try { const d = JSON.parse(localStorage.getItem(ZBA_LS) || 'null'); if (d && d.amts) return d; } catch (e){} return { ts: 0, amts: {}, caps: {}, sliceCaps: {} }; }
/* Per-stock ₹ cap applied to EACH basket that holds the stock (user 2026-09-01: HFCL lost its MTF
   leverage — 1.0x/100% margin — so cap it at ₹1 Cr/basket while every other pick stays at full
   ₹1.47 Cr, no per-strategy shrink). Lives in the same synced row (caps:{SYM:rupees}); clear it to
   remove. Order-value cap only (value mode); margin mode is left untouched. */
function zbCap(sym){ try { return +((zbaDoc().caps || {})[sym]) || 0; } catch (e){ return 0; } }
function zbaGet(id){ const v = +zbaDoc().amts[id] || 0; if (v) return v;
  try { return +(localStorage.getItem('sw_zb_amt_' + id) || 0); } catch (e){ return 0; } }      // pre-sync saves
function zbaSet(id, amt){ const d = zbaDoc(); d.amts[id] = amt; d.ts = Date.now();
  try { localStorage.setItem(ZBA_LS, JSON.stringify(d)); } catch (e){}
  try { localStorage.setItem('sw_zb_amt_' + id, String(amt)); } catch (e){}
  clearTimeout(zbaSet._t); zbaSet._t = setTimeout(zbaPush, 1500); }
async function zbaPush(){ const row = zbaRow(); if (!row || typeof CompressionStream === 'undefined') return;
  try {
    let doc = zbaDoc();
    try {   // merge with what the row holds so a one-key edit never clobbers the rest
      const r0 = await fetch(ZBA_URL + 'pf_feed_get?token=' + encodeURIComponent(row) + '&apikey=' + ZBA_ANON, { cache: 'no-store' });
      if (r0.ok){ const j0 = await r0.json();
        if (j0 && j0.z && typeof DecompressionStream !== 'undefined'){
          const by = Uint8Array.from(atob(j0.z), c => c.charCodeAt(0));
          const st0 = new Blob([by]).stream().pipeThrough(new DecompressionStream('gzip'));
          const rem0 = JSON.parse(await new Response(st0).text());
          if (rem0 && rem0.amts){ doc = zbaMerge(rem0, doc); try { localStorage.setItem(ZBA_LS, JSON.stringify(doc)); } catch (e){} }
        } }
    } catch (e){}
    const st = new Blob([JSON.stringify(doc)]).stream().pipeThrough(new CompressionStream('gzip'));
    const buf = new Uint8Array(await new Response(st).arrayBuffer());
    let b = ''; buf.forEach(x => b += String.fromCharCode(x));
    await fetch(ZBA_URL + 'pf_feed_set', { method: 'POST',
      headers: { apikey: ZBA_ANON, Authorization: 'Bearer ' + ZBA_ANON, 'Content-Type': 'application/json' },
      body: JSON.stringify({ secret: ZBA_SECRET, token: row, payload: { z: btoa(b) } }) });
  } catch (e){} }
async function zbaPull(){ const row = zbaRow(); if (!row || typeof DecompressionStream === 'undefined') return;
  try {
    const r = await fetch(ZBA_URL + 'pf_feed_get?token=' + encodeURIComponent(row) + '&apikey=' + ZBA_ANON, { cache: 'no-store' });
    if (!r.ok) return; const j = await r.json(); if (!j || !j.z) return;
    const bytes = Uint8Array.from(atob(j.z), c => c.charCodeAt(0));
    const st = new Blob([bytes]).stream().pipeThrough(new DecompressionStream('gzip'));
    const rem = JSON.parse(await new Response(st).text());
    if (rem && rem.amts) try { const b4 = JSON.stringify(cpOpts()); localStorage.setItem(ZBA_LS, JSON.stringify(zbaMerge(zbaDoc(), rem)));
      if (JSON.stringify(cpOpts()) !== b4 && typeof renderCards === 'function') renderCards(); } catch (e){}   // zba54: another device changed the plan's controls
  } catch (e){} }
/* Merge two amount docs: the newer doc's values win where both name a strategy, but a strategy
   only ONE doc names always survives — so an edit made before this device ever pulled can never
   wipe the other seven seeded amounts (whole-map last-writer-wins did exactly that). */
function zbaMerge(a, b){ const newer = (b.ts || 0) >= (a.ts || 0) ? b : a, older = newer === b ? a : b;
  return { ts: Math.max(a.ts || 0, b.ts || 0), amts: Object.assign({}, older.amts, newer.amts),
           caps: Object.assign({}, older.caps || {}, newer.caps || {}),
           sliceCaps: Object.assign({}, older.sliceCaps || {}, newer.sliceCaps || {}),
           residual: (newer.residual !== undefined ? newer.residual : older.residual),
           boughtDay: (newer.boughtDay && (!older.boughtDay || String(newer.boughtDay.d) >= String(older.boughtDay.d))) ? newer.boughtDay : older.boughtDay,
           soldDay:   (newer.soldDay   && (!older.soldDay   || String(newer.soldDay.d)   >= String(older.soldDay.d)))   ? newer.soldDay   : older.soldDay,
           exitSnap:  (newer.exitSnap !== undefined ? newer.exitSnap : older.exitSnap),
           soldReb:   zbMergeMarks(newer.soldReb, older.soldReb), boughtReb: zbMergeMarks(newer.boughtReb, older.boughtReb),
           proceeds:  zbMergeReb(newer.proceeds, older.proceeds),
           autos:     zbMergeAutos(newer.autos, older.autos),
           plan:      zbMergeReb(newer.plan, older.plan),
           cpo:       ((n, o) => (n && (!o || (+n.ts || 0) >= (+o.ts || 0))) ? n : o)(newer.cpo, older.cpo),   // zba54: the plan's controls follow their latest edit
           mtfsw:     ((n, o) => (n && (!o || (+n.ts || 0) >= (+o.ts || 0))) ? n : o)(newer.mtfsw, older.mtfsw),   // zba65: MTF swap choices follow their latest edit
           scash:     zbMergeCash(newer.scash, older.scash), sval: zbMergeCash(newer.sval, older.sval) }; }
/* per-strategy cash book (zba51): { id: { rebKey: rupees } } — every rebalance's "stays cash"; the newer doc wins per key */
function zbMergeCash(n, o){ const out = {}; [o || {}, n || {}].forEach(m => Object.keys(m).forEach(id => { out[id] = Object.assign(out[id] || {}, m[id]); })); return out; }
/* the cash strategy `id` carries INTO rebalance `k`: what its latest earlier rebalance left as cash (0 before zba51) */
function scashCarry(id, k){ const m = (zbaDoc().scash || {})[id] || {}, ks = Object.keys(m).filter(x => x < k).sort(); return ks.length ? (+m[ks[ks.length - 1]] || 0) : 0; }
/* zba77 (user 13-Nov, confirmed with numbers): a strategy's Cash and Now are worked out FROM ITS LAST REBALANCE, not from
   live prices — "now value and cash value should be last month rebalance value minus charges and daily interest".
   4-Nov example: bought ₹29.74 Cr, kept ₹2.974 Cr (10%) as cash → cash now = 2.974 Cr − 0.12% buy charges − Zerodha's MTF
   interest (₹82,321/day on ~₹20.6 Cr loan) for each calendar day AFTER the buy day; Now = ₹29.74 Cr + cash now.
   Per strategy: entry = Σ qty × buy price of its book; kept = Cash % × entry; charges = 0.12% of the rows bought at the
   last rebalance (k0 = its latest saved cash key, else every row counts); interest = its share of each MTF stock's
   Zerodha loan (mtf.value − mtf.initial_margin) × 0.04%/day × days since the later of k0 and the buy day. */
const MTF_INT_DAY = 0.0004, BUY_CHG = 0.0012;
function scashNow(id, k, rows){
  const m = (zbaDoc().scash || {})[id] || {}, ks = Object.keys(m).filter(x => x < k).sort(), k0 = ks.length ? ks[ks.length - 1] : '';
  const H = (typeof Z !== 'undefined' && Z.hraw) || {}, pct = cpOpts().pct / 100, sv = k0 ? ((zbaDoc().sval || {})[id] || {})[k0] : undefined;   // sv: saved from zba77 on
  const t = istNow(), today = Date.UTC(t.getUTCFullYear(), t.getUTCMonth(), t.getUTCDate());
  let entry = 0, fresh = 0, it = 0, loan = 0, live = 0, known = true;
  (rows || []).forEach(r => { if (!(r.qty > 0)) return; const v = r.qty * (+r.avg || 0); entry += v;
    const q = (typeof liveQ === 'function') ? liveQ(r.sym) : null, hz = H[r.sym], lp = (q && q.ltp != null) ? +q.ltp : (hz && hz.ltp) ? +hz.ltp : (+r.avg || 0); live += r.qty * lp;   // zba79: today's price
    const isNew = !k0 || (r.date && r.date > k0); if (isNew) fresh += v;
    const h = H[r.sym]; if (!h){ known = false; return; }
    const mq = (h.mq || 0) + (h.mu || 0), tot = mq + (h.cq || 0) + (h.cu || 0); if (!mq || !tot) return;
    const l = r.qty * (mq / tot) * Math.max(0, ((h.mval || 0) - (h.mim || 0)) / mq);
    const st = (r.date && (!k0 || r.date > k0)) ? r.date : k0; if (!st) return;
    const days = Math.max(0, Math.round((today - Date.parse(st + 'T00:00:00Z')) / 864e5));
    loan += l; it += l * MTF_INT_DAY * days; });
  if (sv != null) entry = sv + fresh;   // from the Nov rebalance on: carried shares at the plan's prices + this rebalance's buys at their fill price
  const kept = sv != null ? Math.round(+m[k0] || 0) : Math.round(pct * entry), chg = Math.round(BUY_CHG * fresh); it = Math.round(it);   // kept: Rule B's saved cash (Cash % of the shares); the Oct-2026 rebalance predates it → Cash % × bought (user: 2.974 Cr)
  const v = Math.max(0, kept - chg - it);
  return { k0: k0, entry: Math.round(entry), live: Math.round(live), kept: kept, chg: chg, it: it, perDay: Math.round(loan * MTF_INT_DAY), loan: Math.round(loan), v: v, now: Math.round(live) + kept - chg - it, known: known };   // zba79 (user 13-Nov): Now = today's strategy value (shares at live price + the cash kept) − charges − interest
}
/* the table the user sees: per strategy, bought → kept → − charges − interest = cash now; Now = bought + cash now */
function sinceRebHTML(list){
  const k = zbRebKey(), rs = list.map(it => { const h = heldFor(it.cfg); if (!h || !h.rows || !h.rows.some(r => r.qty > 0)) return null;
    return { n: favNumOf(it.cfg) || 0, c: scashNow(it.id, k, h.rows) }; }).filter(Boolean);
  if (!rs.length) return '';
  const T = { entry: 0, live: 0, kept: 0, chg: 0, it: 0, perDay: 0, v: 0, now: 0 }; rs.forEach(x => Object.keys(T).forEach(f => { T[f] += x.c[f]; }));
  const conn = !!(typeof Z !== 'undefined' && Z.hraw && Object.keys(Z.hraw).length), miss = rs.some(x => !x.c.known);
  const row = (lab, c) => '<tr><td>' + lab + '</td><td>' + zinr(c.entry) + '</td><td>' + zinr(c.live) + '</td><td>' + zinr(c.kept) + '</td><td>− ' + zinr(c.chg) + '</td><td>− ' + zinr(c.it) + '<div class="sym">' + zinr(c.perDay) + '/day</div></td><td><b>' + zinr(c.v) + '</b></td><td><b>' + zinr(c.now) + '</b></td></tr>';
  return '<div class="bal"><div class="bal-h"><b>Since the last rebalance</b><span class="sub">Now value = shares at today’s price + cash kept − charges − MTF interest · cash now never includes MTM profit</span></div>' +
    '<div class="twrap"><table><thead><tr><th>#</th><th title="Σ qty × buy price">Bought</th><th title="Its shares at today’s live price">Shares now</th><th title="Cash % of what was bought">Cash kept</th><th title="0.12% of what was bought at the last rebalance">Charges</th><th title="Zerodha MTF interest, 0.04% a day on its loan, for each day after the buy day">Interest</th><th>Cash now</th><th title="Shares now + cash kept − charges − interest">Now value</th></tr></thead><tbody>' +
    rs.map(x => row('#' + x.n, x.c)).join('') + '</tbody><tfoot>' + row('Total', T) + '</tfoot></table></div>' +
    (!conn ? '<div class="khelp">Connect Zerodha to count the MTF interest (it needs each stock’s loan).</div>' : miss ? '<div class="khelp">Some book stocks are not in the Zerodha holdings — their interest is not counted.</div>' : '') + '</div>';
}
function zbMergeReb(n, o){ return (n && (!o || String(n.k) >= String(o.k))) ? n : o; }
/* auto-pilot state, per rebalance: the arm switch follows its latest flip (armedAt); log lines from every device (the
   robot's and the user's) union by time — newest 60 kept */
function zbMergeAutos(N, O){
  if (!N) return O; if (!O) return N;
  const out = {};
  [...new Set([...Object.keys(O), ...Object.keys(N)])].forEach(k => { const n = N[k], o = O[k];
    if (!n || !o){ out[k] = n || o; return; }
    const sw = (+n.armedAt || 0) >= (+o.armedAt || 0) ? n : o, seen = new Set(), log = [];
    (o.log || []).concat(n.log || []).forEach(x => { const key = x.at + '|' + x.m; if (!seen.has(key)){ seen.add(key); log.push(x); } });
    log.sort((a, b) => a.at - b.at);
    out[k] = { armed: !!sw.armed, armedAt: sw.armedAt || 0, armedBy: sw.armedBy || '', log: log.slice(-60) }; });
  return out;
}
/* sold/bought marks of the SAME rebalance: union per strategy; a mark survives unless a later dated un-mark (off) beats
   when it was set (at; a mark from before 'at' existed counts as set) — the sent quantities follow the later mark */
function zbMergeMarks(n, o){
  if (!n || !o || String(n.k) !== String(o.k)) return zbMergeReb(n, o);
  const at = {}, off = {}, mx = (dst, src) => { for (const k in (src || {})) dst[k] = Math.max(+dst[k] || 0, +src[k] || 0); };
  mx(at, o.at); mx(at, n.at); mx(off, o.off); mx(off, n.off);
  const ids = [...new Set([...(o.ids || []), ...(n.ids || [])])].filter(id => (at[id] || 1) > (off[id] || 0));
  const syms = {};
  ids.forEach(id => { const na = (n.at || {})[id] || 0, oa = (o.at || {})[id] || 0, ns = (n.syms || {})[id], os = (o.syms || {})[id];
    const src = (ns && (na >= oa || !os)) ? ns : os; if (src) syms[id] = Object.assign({}, src); });
  return { k: n.k, ids: ids, syms: syms, at: at, off: off };
}

/* ================= SELL BASKETS (user 2026-09-01) =================
   Month-end mirror of the buy side. The card shows EVERY stock the strategy holds (exact
   per-strategy quantities from the portfolio feed — a shared stock sells only THIS strategy's
   share); the button sells ONLY the exits (dropped from the new picks). Stocks staying next
   month render greyed and are never touched. A RESET strategy sells everything, always —
   even a stock picked again — because reset re-enters fresh equal thirds. */
let SIDE = 'buy';                     // 'buy' | 'sell' — the top-of-panel selector
const FEED = { ts: 0, byKey: null };  // pf_feed holdings row -> per-strategy held quantities
async function feedPull(force){
  const tok = zToken(); if (!tok || typeof DecompressionStream === 'undefined') return null;
  if (!force && FEED.byKey && Date.now() - FEED.ts < 120000) return FEED.byKey;
  try {
    const r = await fetch(ZBA_URL + 'pf_feed_get?token=' + encodeURIComponent(tok) + '&apikey=' + ZBA_ANON, { cache: 'no-store' });
    if (!r.ok) return FEED.byKey;
    const j = await r.json(); if (!j || !j.z) return FEED.byKey;
    const by = Uint8Array.from(atob(j.z), c => c.charCodeAt(0));
    const st = new Blob([by]).stream().pipeThrough(new DecompressionStream('gzip'));
    const doc = JSON.parse(await new Response(st).text());
    const map = {};
    (doc.portfolios || []).forEach(pf => {
      if (!pf.strategy || pf.archived) return;
      const rows = (doc.holdings || []).filter(h => h.pf === pf.id)
        .map(h => ({ sym: String(h.sym || '').replace(/\.(NS|BO)$/, ''), qty: Math.floor(+h.qty || 0), avg: +h.avg || 0, date: String(h.date || '') }))
        .filter(h => h.sym && h.qty > 0);
      map[identityKey(pf.strategy)] = { pfId: pf.id, method: (pf.strategy.method || 'hold'),
                                        topN: (pf.strategy.topN || 3), rows: rows };
    });
    const stratIds = new Set((doc.portfolios || []).filter(pf => pf.strategy && !pf.archived).map(pf => pf.id));
    const tot = {};
    (doc.holdings || []).forEach(h => { if (!stratIds.has(h.pf)) return;
      const b = String(h.sym || '').replace(/\.(NS|BO)$/, ''); tot[b] = (tot[b] || 0) + Math.floor(+h.qty || 0); });
    FEED.symTot = tot;
    // Which STRATEGY books own each stock — the buy side's "held by …" tag names them (user 2026-09-29).
    // Strategy books only: the feed also carries plain portfolios from other demat accounts (mom's
    // CAPLIPOINT sits beside #5's), and naming those would claim shares Zerodha doesn't hold.
    const pfById = {}; (doc.portfolios || []).forEach(pf => { if (pf.strategy && !pf.archived) pfById[pf.id] = pf; });
    const own = {};
    (doc.holdings || []).forEach(h => { const pf = pfById[h.pf], q = Math.floor(+h.qty || 0); if (!pf || q <= 0) return;
      const b = baseSym(String(h.sym || '').replace(/\.(NS|BO)$/, '')), L = own[b] = own[b] || [], ex = L.find(x => x.pfId === pf.id);
      if (ex) ex.qty += q; else L.push({ pfId: pf.id, key: identityKey(pf.strategy), name: pf.name || pf.id, qty: q }); });
    FEED.own = own;
    FEED.ts = Date.now(); FEED.byKey = map;
    cloudTags(); kiteSyms(Object.keys(tot));
    renderCards();   // both sides: the sell view reads the books, the buy side's "held by …" tags read FEED.own
  } catch (e){}
  return FEED.byKey;
}
function heldFor(cfg){ try { return (FEED.byKey || {})[identityKey(cfg)] || null; } catch (e){ return null; } }
/* "held by …" (user 2026-09-29). The bare "held" tag only meant "somewhere in your Zerodha account", so
   CPPLUS read "held" on #7's card while only #4's book owned it — and #7 still buys its own. Zerodha
   (Z.held) stays the gate for showing the tag; the owners come from the portfolio feed, numbered like
   the strategy blocks. */
function favNumOf(cfg){ let o = []; try { o = JSON.parse(localStorage.getItem('bt_fav_strategies') || '[]'); } catch(e){}
  let i = o.indexOf(identityKey(cfg)); if (i < 0 && typeof ruleKey === 'function') i = o.indexOf(ruleKey(cfg)); return i + 1; }
/* ONE number per strategy block, used by the block badges AND the This-rebalance table (user 2026-09-29: the table
   said CPPLUS came from "#2 #5 #6 #8" — list POSITIONS — while the badges carry the ★ number, so the table's #2
   was the block badged #1). A favourite keeps its ★ number; any other block shown (All / Private / ✓ chips)
   continues after the last ★ number. */
/* A saved Mixer mix that is PART of the ★ set (user 2026-09-29: "🍀 The Four" = 4 of the 8) marks its blocks — a
   coloured card, a ring on the number and the mix's name — and its numbers in the This-rebalance table, so the
   smaller set stands out among the eight. A mix holding every ★ (The Eight) marks nothing. */
function subMixes(){
  let mixes = [], favs = []; try { mixes = JSON.parse(localStorage.getItem('mix_presets_v1') || '[]'); favs = JSON.parse(localStorage.getItem('bt_fav_strategies') || '[]'); } catch(e){}
  const F = new Set(Array.isArray(favs) ? favs : []);
  return (Array.isArray(mixes) ? mixes : []).filter(m => m && m.label && Array.isArray(m.sel) && m.sel.length && m.sel.length < F.size && m.sel.every(k => F.has(k)))
    .map(m => ({ label: String(m.label), keys: new Set(m.sel) }));
}
function mixMarks(cfg, SM){ return (SM || subMixes()).filter(m => m.keys.has(identityKey(cfg)) || (typeof ruleKey === 'function' && m.keys.has(ruleKey(cfg)))); }
const mixChips = mk => mk.map(m => '<span class="tag mix" title="In your saved mix “' + esc(m.label) + '”">' + esc(m.label) + '</span>').join('');
function blockNums(list){
  let favN = 0; try { favN = JSON.parse(localStorage.getItem('bt_fav_strategies') || '[]').length; } catch(e){}
  const m = new Map(); let k = 0;
  list.forEach(it => { const n = favNumOf(it.cfg); m.set(it.id, n || favN + (++k)); });
  return m;
}
function heldTag(sym, it){
  const own = FEED.own ? (FEED.own[baseSym(sym)] || []) : null;
  if (!own) return '<span class="tag keep" title="In your Zerodha account — your strategy books have not loaded yet">held</span>';
  if (!own.length) return '<span class="tag keep" title="In your Zerodha account, but no strategy holds it">held · no strategy</span>';
  const me = it ? identityKey(it.cfg) : null, all = uniqStrategies();
  const who = own.map(o => { const s = o.key ? all.find(x => identityKey(x.cfg) === o.key) : null;
      const full = String((s && ((typeof strategyEnglish === 'function' && strategyEnglish(s.cfg)) || s.name)) || o.name), cut = full.indexOf(' · ');
      return { me: !!me && o.key === me, n: s ? favNumOf(s.cfg) : 0, full: full, short: cut > 0 ? full.slice(0, cut) + '…' : full, qty: o.qty }; })
    .sort((a, b) => (b.me - a.me) || ((a.n || 99) - (b.n || 99)));
  // the name after a #number hides on phones (.hbn): at 375px it pushed the price column off-screen
  const one = w => w.me ? 'this strategy' : w.n ? '#' + w.n + '<span class="hbn"> ' + esc(w.short) + '</span>' : esc(w.short);
  const lbl = who.length === 1 ? one(who[0])
    : who.every(w => w.me || w.n) ? who.map(w => w.me ? 'this' : '#' + w.n).join(' + ')
    : one(who[0]) + ' +' + (who.length - 1);
  const tip = 'In your Zerodha account, held by ' + who.map(w => (w.me ? 'this strategy: ' : '') + (w.n ? '#' + w.n + ' ' : '') + w.full + ' (' + w.qty.toLocaleString('en-IN') + ' sh)').join('; ') +
    (it && !who.some(w => w.me) ? ' — not this strategy’s shares, so it buys its own' : '');
  return '<span class="tag keep" title="' + esc(tip) + '">held by ' + lbl + '</span>';
}
function zbSoldSet(){ return new Set(zbMarkDoc('soldReb').ids); }
function zbSetSold(id, on, sent){ zbMarkReb('soldReb', id, on, sent); }
function edgeRows(cfg, all){ return all.slice(0, (cfg.topN || 3) + 3).map((r, i) => ({ sym: r.sym, rank: i + 1, v: cfg.sortBy ? fieldVal(r, cfg.sortBy) : null })); }
/* Shares of `sym` that OTHER strategies still own: each one's ledger quantity minus what it already SENT
   to Zerodha this rebalance (its actual fills once captured). `it` may sell only what the demat holds
   BEYOND these — so a re-armed basket can never eat another strategy's shares (user 2026-09-23), a
   keeper is protected without needing its picks loaded, and an exit that never filled still shows as
   remaining. (Shares held outside every strategy book look like an unfilled exit; the persisted sold
   mark is what guards those — the button does not re-arm by itself.) */
function keeperQty(sym, it){
  const me = identityKey(it.cfg); let q = 0;
  uniqStrategies().forEach(o => { if (identityKey(o.cfg) === me) return;
    const hb = heldFor(o.cfg); if (!hb) return;
    const row = hb.rows.find(h => h.sym === sym); if (!row) return;
    const PR = proceedsOf(o.id), sent = zbSentSyms('soldReb', o.id);
    const gone = (PR && PR.filled && PR.filled[sym] != null) ? +PR.filled[sym] : (+sent[sym] || 0);
    q += Math.max(0, row.qty - gone); });
  return q;
}
/* zba40 (user 2026-09-30): another strategy's sell basket that sent this stock is still running (in this tab
   or on the cloud box). Its unsold shares still sit in the demat, and keeperQty counts them as gone (they
   were sent), so an already-sold strategy would read them as its own leftovers ("Sell remaining") and a
   tap would race that basket. Two strategies selling IDEA at once did exactly that on 30 Sep. */
function sellingElsewhere(sym, it){
  const me = identityKey(it.cfg);
  return uniqStrategies().some(o => identityKey(o.cfg) !== me && BUYSLICER[o.id] && BUYSLICER[o.id].sell && (+zbSentSyms('soldReb', o.id)[sym] || 0) > 0);
}
function dematQty(sym){ const b = Z.hold[sym]; return b ? (b.mtf + b.cnc) : 0; }   // pledged shares excluded: not sellable
/* Borderline for a HELD stock on the sell day (mirror of borderMap, user 2026-09-23): a STAY at the cut
   can drop out by the close, an EXIT just outside (rank N+1 on a price-sensitive sort, or failing a
   price-sensitive filter by a whisker) can climb back in. Sell the clear exits first, these last. */
function heldBorder(it, p, h, stays, fv){
  const cfg = it.cfg, N = cfg.topN || 3, band = PS_BAND[cfg.sortBy];
  if (stays){ const r = p.rows.find(x => x.sym === h.sym); return (r && r.bd) || null; }
  const notes = [], e = p.edge || [], me = e.find(x => x.sym === h.sym), nth = e.find(x => x.rank === N);
  if (me && nth && band != null && me.rank === N + 1 && me.v != null && nth.v != null && Math.abs(me.v - nth.v) <= band)
    notes.push('rank #' + (N + 1) + ' vs #' + N + ': ' + cfg.sortBy + ' gap ' + Math.abs(me.v - nth.v).toFixed(1) + ' \u2014 could re-enter by the close');
  (cfg.filters || []).forEach(f => { if (!(f.field in PS_BAND) || !fv) return; const v = fv[f.field];
    if (v != null && !passOp(v, f.op, f.val) && Math.abs(v - f.val) <= PS_BAND[f.field])
      notes.push('fails ' + f.field + ' ' + f.op + ' ' + f.val + ' by ' + Math.abs(v - f.val).toFixed(1) + ' \u2014 could pass by the close'); });
  return notes.length ? notes.join(' \u00b7 ') : null;
}
/* Per-strategy order tag (Kite: alphanumeric, ≤20 chars) so the day's SELL fills can be attributed back
   to the strategy that sold them — the actual proceeds then fund that strategy's T+1 buys (Option A). */
function sellTag(id){ return ('ss' + String(id).replace(/[^a-zA-Z0-9]/g, '')).slice(0, 20); }
function buyTag(id){ return ('sb' + String(id).replace(/[^a-zA-Z0-9]/g, '')).slice(0, 20); }   // per-strategy BUY tag (ledger in the cloud, 2026-09-24): the box attributes each fill to its strategy exactly
function proceedsOf(id){ try { const P = zbaDoc().proceeds; return (P && P.k === zbRebKey() && P.by && P.by[id]) ? P.by[id] : null; } catch(e){ return null; } }
async function captureProceeds(id, quiet){
  if (!Z.connected && !cloudOn()) return;
  const tag = sellTag(id); let amt = 0, n = 0, src = 'order book'; const filled = {}, val = {};
  if (Z.connected){ const ob = await zFetch('/orders');
    if (ob.st === 200 && ob.j && ob.j.data) ob.j.data.forEach(o => { if (o.transaction_type !== 'SELL' || o.tag !== tag) return; const fq = +o.filled_quantity || 0; if (fq <= 0) return;
      const v = fq * (+o.average_price || 0); amt += v; n++; const k = baseSym(o.tradingsymbol); filled[k] = (filled[k] || 0) + fq; val[k] = (val[k] || 0) + v; }); }
  if (!n){ const c = await proceedsFromCloud(id);   // v4: yesterday's cloud basket still knows its fills (Kite's order book is today-only)
    if (!c){ if (!quiet) ktoast('No SELL fills found for this strategy yet \u2014 nothing captured', 5000); return; }
    amt = c.amt; n = c.n; Object.assign(filled, c.filled); Object.assign(val, c.val); src = 'cloud basket fills'; }
  try { const d = zbaDoc(); const P = (d.proceeds && d.proceeds.k === zbRebKey()) ? d.proceeds : { k: zbRebKey(), by: {} };
    P.by[id] = { amt: Math.round(amt), n: n, filled: filled, val: val, at: Date.now() }; d.proceeds = P; d.ts = Date.now();
    localStorage.setItem(ZBA_LS, JSON.stringify(d)); clearTimeout(zbaSet._t); zbaSet._t = setTimeout(zbaPush, 1200); } catch(e){}
  if (!quiet) ktoast('Captured ' + zinr(amt) + ' of actual sell proceeds (' + n + ' fill' + (n === 1 ? '' : 's') + ', ' + src + ') \u2014 this funds the strategy\u2019s ' + rebalWindow().t1lab + ' buys', 6500);
  renderCards();
}
/* the strategy's finished SELL cloud jobs of this rebalance (from the session before T on) -> per-order fills */
async function proceedsFromCloud(id){
  const t0 = Date.parse(zbRebKey() + 'T00:00:00+05:30') - 4 * 86400e3;
  const jobs = (CLOUD.jobs || []).filter(j => jobSid(j.id) === id && j.side === 'SELL' && j.status !== 'running' && j.fill && j.fill.filledQty > 0 && (j.created || 0) >= t0);
  if (!jobs.length) return null;
  let amt = 0, n = 0; const filled = {}, val = {};
  for (const j of jobs){ const r = await zFetch('/jobs/' + encodeURIComponent(j.id)); const sent = (r.j && r.j.job && r.j.job.sent) || [];
    sent.forEach(o => { const fq = +o.filled || 0; if (fq <= 0) return; const v = fq * (+o.avg || 0); amt += v; n++; const k = baseSym(o.sym); filled[k] = (filled[k] || 0) + fq; val[k] = (val[k] || 0) + v; }); }
  return n ? { amt: amt, n: n, filled: filled, val: val } : null;
}
function sellRuntime(exitRows){
  let mx = 0, tot = 0;
  exitRows.forEach(r => { const px = (r.px != null ? r.px : (r.h.avg || 0)), q = r.h.qty || 0;
    if (!(px > 0) || !(q > 0)) return;
    const n = Math.max(1, Math.min(q, Math.max(AUTO_SELL_PARTS, Math.ceil(q / 80000)))); mx = Math.max(mx, n); tot += n; });   // zba89: the Sell button's 10 equal parts
  if (!tot) return null;
  const mins = 30;                                                                                                             // spread over 30 minutes (autoSellPlan)
  const t = 15 * 60 + 28 - mins;
  return { tot: tot, mins: mins, startBy: (t > 9 * 60 && mins > 3) ? (Math.floor(t / 60) + ':' + String(t % 60).padStart(2, '0')) : null };
}
function livePicksOk(p){ return !!(p && p.live && p.liveTs && Date.now() - p.liveTs < 180000); }
/* Rebalance legs (user 2026-09-23, replaces the T-1 / T convention): SELL the exits near the
   close of T = the month-end session, on that day's near-final ⚡ live picks (the T-close screen
   only bakes ~20:45 IST). BUY the entries the NEXT session (T+1) in the morning, on the official
   T-close screen (Rebalance picks). The buy leg stays armed two more weekdays as a buffer (no NSE
   holiday calendar here — a holiday on T+1 must not strand the buys); sells on those days are
   STRAGGLERS only (held stocks that dropped out of the official screen but were not sold on T).
   Any other day the view is informational. Sessions skip weekends AND NSE trading holidays
   (docs/nse_holidays.json — the exchange's holiday master, one list per year, refreshed each
   December; a year with no list falls back to weekends only and the wizard says so). The window
   is keyed by T (tIso): the sold / bought marks live for the whole window, not a calendar day. */
const HOL = { set: new Set(), years: [], loaded: false };
async function loadHolidays(){
  try { const r = await fetch('./nse_holidays.json', { cache: 'no-store' }); const d = await r.json();
    HOL.set = new Set(Object.values(d.holidays || {}).flatMap(y => Object.keys(y))); HOL.years = (d.years || Object.keys(d.holidays || {})).map(String); HOL.loaded = true; }
  catch(e){ HOL.loaded = false; }
  renderCards();
}
const isoDay = d => d.toISOString().slice(0, 10);
const isOff = d => d.getUTCDay() % 6 === 0 || HOL.set.has(isoDay(d));      // weekend or NSE holiday
function rebalWindow(){
  const now = new Date(Date.now() + 330 * 60000);
  const y = now.getUTCFullYear(), m = now.getUTCMonth();
  const wk = isOff;
  const lastTD = (yy, mm) => { let t = new Date(Date.UTC(yy, mm + 1, 0)); while (wk(t)) t = new Date(t.getTime() - 864e5); return t; };
  const nextTD = d => { let t = new Date(d.getTime() + 864e5); while (wk(t)) t = new Date(t.getTime() + 864e5); return t; };
  const d0 = Date.UTC(y, m, now.getUTCDate());
  const iso = d => d.toISOString().slice(0, 10);
  const EXT = { '2026-10-30': '2026-11-10' };   // zba57: user extended the Oct-2026 buy leg (nothing bought 31 Oct-4 Nov); zba61: closed after the 4-Nov buys — keyed by T, value = last buy day
  const legs = t => { const t1 = nextTD(t), t2 = nextTD(t1); let t3 = nextTD(t2); const x = EXT[iso(t)]; if (x && Date.parse(x + 'T00:00:00Z') > +t3) t3 = new Date(x + 'T00:00:00Z'); return { t: t, t1: t1, t3: t3 }; };
  let L = legs(lastTD(y, m - 1));                                        // last month's buy leg can spill into this month
  if (!(d0 >= +L.t && d0 <= +L.t3)) L = legs(lastTD(y, m));
  const lab = d => d.toLocaleDateString('en-GB', { day: 'numeric', month: 'short', timeZone: 'UTC' });
  const sellIn = d0 === +L.t, buyIn = d0 >= +L.t1 && d0 <= +L.t3;
  const yrs = [...new Set([iso(L.t).slice(0, 4), iso(L.t3).slice(0, 4)])], calMissing = yrs.filter(yy => !HOL.years.includes(yy));
  return { in: sellIn || buyIn, sellIn: sellIn, buyIn: buyIn, planned: d0 === +L.t1,
           tIso: iso(L.t), t1Iso: iso(L.t1), tlab: lab(L.t), t1lab: lab(L.t1), t3lab: lab(L.t3),
           calYears: HOL.years.slice(), calMissing: calMissing, calLoaded: HOL.loaded };
}
/* exit rows for one strategy: the card's table AND the sell-side summary read this */
function sellExits(it){
  const RW = rebalWindow();
  const held = heldFor(it.cfg), p = PICKS[it.id];
  const isReset = !!(held && held.method === 'reset');
  const pickSet = (p && p.rows.length) ? new Set(p.rows.map(r => r.sym)) : null;
  const cols = pickCols(it.cfg), fmap = (held && held.rows.length) ? factorMap(it) : {};
  const cpAll = planSellsAll(it);   // zba53: Sell all & re-enter, or a strategy outside the chosen mix — every held row is an exit
  const sent = zbSentSyms('soldReb', it.id), cpKeep = (isReset && !cpAll) ? planKeeps(it) : null;   // cash plan: a reset strategy keeps a re-picked stock
  const cpTrim = (isReset && !cpAll) ? planTrims(it) : {};   // …and sells only the shares above its backtest slot
  /* the screen each leg trusts: T = today's live picks (the T-close screen bakes only this evening);
     T+1.. = the OFFICIAL T-close screen (rebalance mode, dated exactly T) — stragglers are judged on it */
  let legOk = true, legMsg = '';
  if (!isReset && p && RW.sellIn && marketOpen() && !livePicksOk(p)){ legOk = false;
    legMsg = p.live ? 'Live picks are stale \u2014 refresh them' : 'Switch to \u26a1 Live picks \u2014 the ' + RW.tlab + ' close screen bakes only this evening'; }
  /* buy days judge EVERY strategy on the official T-close screen — a reset strategy too, since the cash plan keeps its
     re-picks (5 Oct: on a buffer day #4's keeps were judged on the 1 Oct screen and its kept CPPLUS read as dropped) */
  if (p && RW.buyIn && (p.live || p.asOf !== RW.tIso)){ legOk = false;
    legMsg = p.live ? 'Switch to Rebalance picks \u2014 stragglers are judged on the official ' + RW.tlab + ' close screen' : 'Waiting for the ' + RW.tlab + ' close in the data (picks are as of ' + p.asOf + ') \u2014 refresh picks'; }
  const rows = (held && held.rows.length) ? held.rows.map(h0 => {
      const fresh0 = !!(h0.date && h0.date >= RW.tIso), kp = (!fresh0 && cpKeep && cpKeep.has(h0.sym) && cpTrim[h0.sym] != null && cpTrim[h0.sym] < h0.qty) ? cpTrim[h0.sym] : 0;
      const h = kp ? Object.assign({}, h0, { qty: h0.qty - kp }) : h0;   // a trimmed keep: only the extra is this row's sell
      const q = liveQ(h.sym), px = (q && q.ltp != null) ? +q.ltp : null;
      const zh = Z.connected ? Z.hold[h.sym] : null;
      const zt = zh ? (zh.mtf + zh.cnc + (zh.coll || 0)) : null;
      const lt = (FEED.symTot || {})[h.sym];
      const mism = (zt != null && lt != null && zt !== lt) ? (zt - lt) : null;   // demat vs strategy-ledger, both ways
      /* a row opened on/after T is THIS rebalance's new book — never an exit of it (the box's ledger rule, 'fresh'): after
         the books update, a reset strategy's fresh buys read as exits and a buffer day offered to sell #4's new
         AEGISLOG + SYRMA (dry rehearsal, 5 Oct) */
      const fresh = !!(h.date && h.date >= RW.tIso);
      const stays = fresh || (cpAll ? false : isReset ? !!(cpKeep && cpKeep.has(h.sym)) && !kp : !!(pickSet && pickSet.has(h.sym)));
      const fv = pickFV(fmap[h.sym], cols);
      const keep = Z.connected ? keeperQty(h.sym, it) + kp : null;   // other strategies' shares + the part of this row it keeps
      const busy = Z.connected && !stays && (+sent[h.sym] || 0) > 0 && sellingElsewhere(h.sym, it);   // zba40: another basket is still selling it — nothing of ours to offer until it ends
      const mvL = stays ? [] : xfOut(it.id, h.sym), mv = xfSum(mvL);   // zba47 netting: shares that move to another strategy at the close — kept, never sold
      const remain = (Z.connected && !stays) ? (busy ? 0 : Math.max(0, Math.min(h.qty - mv, dematQty(h.sym) - keep - mv))) : null;   // shares still to sell
      const bd = (!isReset && p && p.live && RW.sellIn) ? heldBorder(it, p, h, stays, fv) : null;
      return { h: h, px: px, mism: mism, stays: stays, val: px != null ? h.qty * px : null, fv: fv, keep: keep, remain: remain, sent: +sent[h.sym] || 0, bd: bd, mv: mv, mvTo: mvL.map(x => ({ to: x.to, q: x.q })), kp: kp };
    }) : [];
  const exits = rows.filter(r => !r.stays);
  return { held, p, isReset, pickSet, cols, rows, exits, est: exits.reduce((s, r) => s + (r.px != null ? Math.max(0, r.h.qty - (r.mv || 0)) * r.px : 0), 0), known: !!(pickSet || isReset || cpAll), legOk, legMsg, RW };
}
function renderSellAll(list){
  let nEx = 0, est = 0, nKnown = 0, nUnknown = 0, nBook = 0;
  list.forEach(it => { const x = sellExits(it); if (!x.held || !x.rows.length) return; nBook++;
    if (x.known){ nKnown++; nEx += x.exits.length; est += x.est; } else nUnknown++; });
  return '<div class="bal"><div class="bal-h"><b>This rebalance · ' + nEx + ' exit' + (nEx === 1 ? '' : 's') + ' to sell</b>' +
    '<span class="sub">' + (nBook ? ('across ' + nKnown + ' of ' + nBook + ' strateg' + (nBook === 1 ? 'y' : 'ies') + ' with a book' + (est ? ' · ≈ ' + zinr(est) : '') +
      (nUnknown ? ' · ' + nUnknown + ' need picks loaded' : '')) : 'no strategy book in this browser yet') + ' · ' + esc(spTotLbl(list)) + '</span></div></div>';
}
function sellCardHTML(it, disp, favNum){
  const X = sellExits(it), RW = X.RW, held = X.held, p = X.p, isReset = X.isReset, pickSet = X.pickSet;
  const kept = isReset ? X.rows.filter(r => r.stays || r.kp).map(r => r.h.sym) : [];   // a reset strategy's re-picks the cash plan keeps (a trimmed one keeps its slot)
  const isSold = zbSoldSet().has(it.id), PR = proceedsOf(it.id);
  let body = '', btn = '';
  if (!held) body = '<div class="khelp">No holdings feed in this browser yet (needs the pf token) \u2014 or this strategy has no live book.</div>';
  else if (!held.rows.length) body = '<div class="khelp">Nothing held under this strategy.</div>';
  else {
    const rows = X.rows, exits = X.exits, est = X.est;
    const nMv = exits.filter(r => r.mv > 0).length, mvTxt = nMv ? ' · ' + nMv + ' stock' + (nMv === 1 ? '' : 's') + ' partly or wholly moving to another strategy at the close (not sold)' : '';
    const todo = exits.filter(r => r.remain == null ? (r.mv || 0) < r.h.qty : r.remain > 0);      // shares still to sell (demat-aware; a wholly moved exit has none)
    const rt = (pickSet || isReset) && todo.length ? sellRuntime(todo.map(r => ({ h: { sym: r.h.sym, qty: (r.remain != null ? r.remain : r.h.qty), avg: r.h.avg }, px: r.px }))) : null;
    const rtTxt = rt ? ' \u00b7 \u2248 ' + rt.tot + ' slice' + (rt.tot === 1 ? '' : 's') + ' (10 equal parts a stock), spread over ~' + rt.mins + ' min' + (rt.startBy ? ' \u2014 start by ' + rt.startBy + ' for the full spread before 3:28' : '') : '';
    body = '<div class="twrap"><table><thead><tr><th>Stock</th><th>Held</th><th>Live \u20b9</th><th title="Zerodha’s MTF leverage today (no MTF = full cash)">MTF</th><th>Value</th>' + pickColHead(X.cols) + '<th></th></tr></thead><tbody>' +
      rows.map(r => '<tr' + (r.stays ? ' style="opacity:.45"' : '') + '><td><b>' + esc(r.h.sym) + '</b>' + nameTag(r.h.sym) +
        (r.bd ? ' <span class="tag" style="background:color-mix(in srgb,#c98500 18%,transparent);color:#c98500" title="' + esc(r.bd) + '">borderline</span>' : '') + '</td>' +
        '<td>' + r.h.qty.toLocaleString('en-IN') + (r.sent ? ' <span class="sym" title="sent to Zerodha this rebalance">sent ' + r.sent.toLocaleString('en-IN') + '</span>' : '') + '</td>' +
        '<td>' + (r.px != null ? '\u20b9' + r.px.toFixed(2) + baCell(r.h.sym) : '\u2014') + '</td>' + levTD(r.h.sym) +
        '<td>' + (r.val != null ? zinr(r.val) : '\u2014') + '</td>' + pickColCells(X.cols, r, true) +
        '<td>' + (r.mism != null ? '<span class="tag" style="background:color-mix(in srgb,#c98500 18%,transparent);color:#c98500" title="Zerodha demat holds ' + (r.h.qty + r.mism) + ' vs ' + r.h.qty + ' in the strategy ledger \u2014 sold already, or bonus/split/rename? The sell quantity is capped at what the demat holds beyond the keeping strategies.">demat ' + (r.mism > 0 ? '+' : '') + r.mism + '</span> ' : '') +
        (r.mv > 0 ? '<span class="tag keep" title="Netting: these shares move to ' + esc(r.mvTo.map(m => xfNum(m.to)).join(' + ')) + ' at the official ' + esc(RW.tlab) + ' close instead of being sold and bought back \u2014 that strategy buys that many fewer; only the difference trades. The books record the move when they are updated.">\u2192 ' + r.mvTo.map(m => esc(xfNum(m.to)) + ' ' + m.q.toLocaleString('en-IN')).join(', ') + ' move</span> ' : '') +
        (r.kp ? '<span class="tag keep" title="Backtest re-weight: this re-pick grew above its equal slot, so only the extra shares sell; ' + r.kp.toLocaleString('en-IN') + ' stay">keeps ' + r.kp.toLocaleString('en-IN') + ' \u00b7 sells extra</span> ' : '') +
        (r.stays ? '<span class="tag keep">stays \u2014 not sold</span>'
                : (pickSet || isReset
                    ? (r.remain === 0 ? ((r.mv || 0) >= r.h.qty ? '' : '<span class="tag keep" title="Zerodha holds none of these beyond what the keeping strategies own (and the shares moving to another strategy)">sold \u2713</span>')
                       : '<span class="tag" style="background:color-mix(in srgb,var(--down) 16%,transparent);color:var(--down)">' + (isReset ? 'reset \u2014 sell' : (RW.buyIn ? 'STRAGGLER \u2014 sell' : 'EXIT \u2014 sell')) + (r.remain != null && r.remain < r.h.qty ? ' ' + r.remain.toLocaleString('en-IN') : '') + '</span>')
                    : '<span class="badge">load picks</span>')) + '</td></tr>').join('') +
      '</tbody></table></div>' +
      '<div class="khelp">' + (isReset
        ? (kept.length ? 'Reset strategy: sells its basket and re-enters fresh \u2014 except ' + kept.join(', ') + ', picked again: the cash plan keeps those shares (no sell-and-buy-back; the old MTF loan stays), then tops each up or trims it to an equal slot as the backtest does.' : 'Reset strategy: the whole basket sells every rebalance and re-enters fresh \u2014 even a stock picked again.') + ' Sells near the ' + RW.tlab + ' close; re-enters the morning of ' + RW.t1lab + '.' + rtTxt + mvTxt
        : (pickSet ? todo.length + ' ' + (RW.buyIn ? 'straggler' : 'exit') + (todo.length === 1 ? '' : 's') + ' to sell' + (est && !RW.buyIn ? ' \u2248 ' + zinr(est) : '') + rtTxt + mvTxt + ' \u00b7 greyed rows stay for next month and are never sold.'
                   : 'Load the picks (\ud83c\udfaf) first \u2014 without them the exits are unknown, so nothing can be sold.')) +
      (rows.some(r => r.bd) ? '<br>\u26a0 <b>borderline</b> = could still flip by the close (hover for the numbers) \u2014 sell the clear exits first, these last (~3:25 IST). A borderline stay you keep shows up on ' + RW.t1lab + ' as a straggler if it drops out.' : '') +
      (PR ? '<br>\u2713 Actual sell proceeds captured: <b>' + zinr(PR.amt) + '</b> (' + PR.n + ' fill' + (PR.n === 1 ? '' : 's') + ', ' + new Date(PR.at).toTimeString().slice(0, 5) + ') \u2014 funds the ' + RW.t1lab + ' buys.' : (isSold && RW.sellIn ? '<br>Proceeds are captured from the order book ~2 min after the basket finishes; tap \u21bb proceeds to redo it (before midnight \u2014 Kite forgets yesterday\u2019s orders).' : '')) +
      (!X.legOk && pickSet ? '<br>\u26a0 <b>' + esc(X.legMsg) + '</b> \u2014 selling is locked until then.' : '') + '</div>';
    const B = BUYSLICER[it.id];
    if (B && B.sell) btn = '<button class="btn sell" data-sellbasket="' + esc(it.id) + '">Selling ' + B.i + '/' + B.n + '</button>';
    else if ((pickSet || isReset) && exits.length && !RW.in) btn = '<span class="tag off" title="Sell baskets act only on the rebalance window \u2014 exits near the ' + esc(RW.tlab) + ' close (month-end), stragglers from ' + esc(RW.t1lab) + '. Until then this list is informational.">Locked \u00b7 arms ' + esc(RW.tlab) + '</span>';
    else if ((pickSet || isReset) && exits.length && !X.legOk) btn = '<span class="tag warn" title="' + esc(X.legMsg) + '">' + (RW.buyIn ? 'Rebalance picks required' : 'Live picks required') + '</span>';
    else if (isSold && !todo.length) btn = '<button class="btn" disabled style="opacity:.5;cursor:not-allowed;color:var(--down)" title="Sold this rebalance \u2014 click the \u2713 sold chip to re-enable">\u2713 Sold</button>';
    else if ((pickSet || isReset) && exits.length && !todo.length && nMv) btn = '<span class="tag keep" title="Every exit moves to another strategy at the close (netting) \u2014 no sell basket needed">Nothing to sell \u00b7 moves at the close</span>';
    else if ((pickSet || isReset) && todo.length) btn = '<button class="btn sell" data-sellbasket="' + esc(it.id) + '">Sell ' + (isSold || RW.buyIn ? 'remaining ' : (isReset && !kept.length ? 'all ' : '')) + todo.length + (isReset ? (kept.length ? ' \u00b7 keeps ' + kept.join(', ') : '') : (todo.length === 1 ? ' exit' : ' exits')) + '</button>';
  }
  const mk = mixMarks(it.cfg);
  return '<div class="sblk' + (mk.length ? ' mixed' : '') + '"><div class="shead">' + (favNum(it.cfg) ? '<span class="snum' + (mk.length ? ' mixn' : '') + '" style="font-size:11px;background:var(--down);color:#fff;border-color:var(--down);padding:1px 6px;margin:0 4px 0 0">#' + favNum(it.cfg) + '</span>' : '') +
    '<span class="nm2" title="Code-name: ' + esc(nameWithBasis(it.name, it.cfg)) + '">' + esc(disp) + '</span>' + mixChips(mk) +
    (isSold ? '<span class="tag keep" data-unsold="' + esc(it.id) + '" title="Sell basket sent this rebalance (' + esc(RW.tlab) + ') \u2014 click if that was cancelled" style="cursor:pointer">\u2713 sold</span>' : '') +
    (isSold && Z.connected && RW.sellIn ? '<span class="tag" data-capture="' + esc(it.id) + '" title="Re-read today\u2019s order book for this strategy\u2019s SELL fills" style="cursor:pointer">\u21bb proceeds</span>' : '') +
    '<span class="sym">' + (held ? esc(held.pfId + ' \u00b7 ' + held.method) : '') + (p ? ' \u00b7 picks as of ' + esc(p.asOf) + (p.live ? ' + live' : '') : '') + '</span>' +
    '<span style="margin-left:auto;display:flex;gap:6px">' +
    '<button class="btn" data-load="' + esc(it.id) + '">' + (p ? 'Refresh picks' : 'Picks') + '</button>' + btn + '</span></div>' + body + '</div>';
}
async function sellBasketStart(id, opts){
  opts = opts || {};   // auto: the armed auto-pilot (no confirm tap) · dry: build the exact orders, send nothing
  const it = strategies().find(x => x.id === id); if (!it) return { err: 'unknown strategy' };
  const X = sellExits(it), held = X.held, isReset = X.isReset, p = X.p, RW = X.RW;
  if (!held || !held.rows.length){ ktoast('No holdings on record for this strategy'); return { err: 'no holdings on record' }; }
  if (!isReset && (!p || !p.rows.length)){ ktoast('Load the picks first \u2014 exits are unknown without them'); return { err: 'picks not loaded' }; }
  if (!RW.in && !opts.dry){ ktoast('\ud83d\udd12 Sell baskets act only on the rebalance window \u2014 exits near the ' + RW.tlab + ' close (month-end), stragglers from ' + RW.t1lab + '. Nothing sent.', 7500); if (!opts.dry) return { err: 'outside the rebalance window' }; }
  if (!X.legOk){ ktoast('\u26a0 ' + X.legMsg + ' \u2014 selling is locked until then', 7500); return { err: X.legMsg }; }
  if (!Z.connected){ ktoast('Zerodha not connected'); return { err: 'Zerodha not connected' }; }
  if (!opts.dry && closeGuard('sell')) return { err: 'NSE closed' };
  const btn = document.querySelector('[data-sellbasket="' + id + '"]');
  if (btn && btn.dataset.arm !== '1' && !opts.auto && !opts.dry){
    const todo0 = X.exits.filter(r => r.remain == null ? (r.mv || 0) < r.h.qty : r.remain > 0);
    if (!todo0.length){ ktoast(X.exits.length ? (X.exits.every(r => (r.mv || 0) >= r.h.qty) ? 'Nothing to sell \u2014 every exit moves to another strategy at the close' : 'Nothing left to sell \u2014 Zerodha holds none of these exits beyond what the keeping strategies own') : 'Nothing to sell \u2014 every holding stays next month'); return; }
    btn.dataset.arm = '1';
    const keptC = isReset ? X.rows.filter(r => r.stays || r.kp).map(r => r.h.sym) : [];
    btn.textContent = 'Confirm SELL ' + todo0.length + (isReset ? (keptC.length ? ' (keeps ' + keptC.join(', ') + ')' : ' (reset: all)') : ' exit' + (todo0.length === 1 ? '' : 's')) + ' ?';
    clearTimeout(sellBasketStart._t); sellBasketStart._t = setTimeout(() => { btn.dataset.arm = ''; renderCards(); }, 8000); return; }
  if (btn) btn.dataset.arm = '';
  await loadTicks();
  await zHoldRefresh();                 // fresh per-product buckets right before selling
  const X2 = sellExits(it), todo = X2.exits.filter(r => r.remain > 0);   // remaining quantities off the fresh demat
  const moves = X2.exits.filter(r => r.mv > 0).map(r => ({ sym: r.h.sym, q: r.mv, to: r.mvTo.map(m => xfNum(m.to)).join('+') }));   // zba47 netting: kept for another strategy
  if (!todo.length){ ktoast(moves.length && X2.exits.every(r => (r.mv || 0) >= r.h.qty) ? 'Nothing to sell \u2014 every exit moves to another strategy at the close' : 'Nothing left to sell \u2014 Zerodha holds none of these exits beyond what the keeping strategies own', 6000); renderCards(); return { nothing: true, moves: moves }; }
  const orders = [], short = [], sent = {};
  todo.forEach(r => {
    const h = r.h, px = (r.px != null ? r.px : (h.avg || 0));
    const bk = Z.hold[h.sym] || { mtf: 0, cnc: 0 };
    /* MTF position first, then demat (CNC) — except a stock partly moving to another strategy (zba47): its cash shares sell
       first and the MTF ones stay, so the buyer gets the funded position it would have bought on MTF */
    let mq, cq;
    if ((r.mv || 0) > 0){ cq = Math.min(r.remain, bk.cnc); mq = Math.min(r.remain - cq, bk.mtf); }
    else { mq = Math.min(r.remain, bk.mtf); cq = Math.min(r.remain - mq, bk.cnc); }
    if (r.remain < h.qty - (r.mv || 0)) short.push(h.sym + ' (' + (h.qty - (r.mv || 0) - r.remain) + (r.keep ? ' kept by other strategies' : ' not in demat') + ')');
    const base = { variety: 'regular', validity: 'DAY', tag: sellTag(id), tradingsymbol: h.sym,
                   exchange: 'NSE', transaction_type: 'SELL', order_type: 'MARKET', _px: px };
    if (mq > 0) orders.push(Object.assign({}, base, { quantity: mq, product: 'MTF' }));
    if (cq > 0) orders.push(Object.assign({}, base, { quantity: cq, product: 'CNC' }));
    if (mq + cq > 0) sent[h.sym] = mq + cq;
  });
  if (!orders.length){ ktoast('Zerodha shows no sellable shares for these exits \u2014 nothing sent', 6000); return { nothing: true }; }
  let P = opts.dry ? fitPlan(orders) : planBasket(orders, 'sell'); if (!P) return { err: 'NSE closed' };
  if (opts.autoPlan){ const A = autoSellPlan(orders, opts.dry ? opts.at : 0); if (A) P = A; }
  else if (!opts.auto && !opts.dry){ const A = autoSellPlan(orders, 0, true); if (A) P = A; }   // zba89: the hand Sell button — 10 equal parts over the next 30 minutes   // zba88: the auto-pilot's 14:45–15:15 schedule   // the clock: slices + gaps that finish by 15:29 (a dry rehearsal sizes them any time)
  if (opts.dry) return { dry: true, orders: orders.map(o => ({ sym: o.tradingsymbol, qty: o.quantity, product: o.product })), slices: P.slices.length, short: short, moves: moves, how: P.how, gapS: P.gapS, rounds: P.R };
  if (short.length) ktoast('\u26a0 selling fewer shares than the ledger for ' + short.join(', '), 7000);
  const slices = P.slices;
  if (BUYSLICER[id]) buyStop(id);
  BUYSLICER[id] = { slices: slices, i: 0, n: slices.length, btn: btn || null, t: 0, sell: true, gapS: P.gapS, endBy: P.endBy, note: planNote(P) };
  zbSetSold(id, true, sent);
  ktoast('Selling ' + todo.length + ' stock' + (todo.length === 1 ? '' : 's') + ' in ' + slices.length +
    ' slices \u2014 each a limit \u2264' + sliceRng() + '% BELOW live on NSE, MTF shares as MTF, demat as CNC' + planNote(P) + '; tap the counter to stop', P.how === 'normal' ? 7000 : 9000);
  buyFire(id);
  renderCards();
  return { sent: todo.length, slices: slices.length };
}

const TICKMEM = {};
let TICKS_LOADED = false;
function loadTicks(){
  if (TICKS_LOADED) return Promise.resolve(); TICKS_LOADED = true;
  return fetch('./tick_sizes.json', { cache: 'no-store' }).then(r => r.json())
    .then(d => { const t = (d && d.t) || {}; for (const k in t) if (!(k in TICKMEM)) TICKMEM[k] = t[k]; })
    .catch(() => { TICKS_LOADED = false; });
}
function tickFromMsg(m){ const x = /TICK\s*\[\s*([0-9.]+)\s*\]/i.exec(m || '') || /tick size for this scrip?t is\s*([0-9.]+)/i.exec(m || ''); return x ? parseFloat(x[1]) || 0 : 0; }
const sliceLakh = () => { const v = parseFloat(localStorage.getItem('sw_sell_slice_lakh')) || 25; return v > 0 ? v : 25; };
const sliceGap  = () => { const v = parseInt(localStorage.getItem('sw_sell_gap_s'), 10); return (v >= 3 && v <= 900) ? v : 150; };
const sliceRng  = () => { const v = parseFloat(localStorage.getItem('sw_sell_rng_pct')); return (v >= 0 && v <= 5) ? v : 0.5; };
function buyLimitPx(sym, px){ const t = TICKMEM[sym] || 0.05; return +((Math.ceil(px * (1 + sliceRng() / 100) / t)) * t).toFixed(2); }
function sellLimitPx(sym, px){ const t = TICKMEM[sym] || 0.05; return +((Math.floor(px * (1 - sliceRng() / 100) / t)) * t).toFixed(2); }
function freshLtp(sym){
  const w = (function(){ try { return (localStorage.getItem('live_worker_url') || '').trim(); } catch(e){ return ''; } })();
  if (!w) return Promise.resolve(null);
  const sep = w.includes('?') ? '&' : '?';
  return fetch(w + sep + 'symbols=' + encodeURIComponent(sym), { cache: 'no-store' }).then(r => r.json())
    .then(d => { const q = d && d.data && d.data[sym]; return (q && q.ltp != null) ? +q.ltp : null; }).catch(() => null);
}
const BUYSLICER = {};   // strategy id -> {slices, i, n, btn, t}
/* Liquidity-sized slices (user 2026-09-01: "instead of 25 lakhs, do it according to avg volume").
   A flat ₹25L was both too timid for ₹1,000-Cr/day names (ATHERENERG) and too chunky for
   ₹18-Cr/day ones (CAPLIPOINT). Per-stock cap = 1% of the 10-day average traded value from the
   engine's turnover series (₹ lakh/day, already loaded on this tab), clamped to ₹5L–₹1Cr.
   ~1% of ADV every 150s ≈ 1.5× the market's own per-beat volume — small, and the ≤0.5% limit
   band still bounds price. No turnover data (fresh listing, odd symbol) → the ₹L knob as before. */
const ADVCAP = {};
function advSliceCap(sym){
  if (sym in ADVCAP) return ADVCAP[sym];
  const baked = +((zbaDoc().sliceCaps || {})[sym]) || 0;   // live-liquidity cap baked at market open (see zbamts row)
  if (baked > 0){ ADVCAP[sym] = baked; return baked; }
  let cap = sliceLakh() * 1e5;                                   // fallback: the flat knob
  try {
    let tkr = null; for (const t in META){ if ((META[t].symbol || t) === sym){ tkr = t; break; } }
    if (tkr){ let sum = 0, n = 0;
      for (let off = dayOff(SF.end); off > dayOff(SF.end) - 20 && n < 10; off--){
        const v = turnoverAt(tkr, off); if (v > 0){ sum += v; n++; } }
      if (n) cap = Math.min(100e5, Math.max(5e5, 0.01 * (sum / n) * 1e5));   // 1% of ADV10, ₹5L–₹1Cr
    }
  } catch (e){}
  ADVCAP[sym] = cap; return cap;
}
function buySlices(orders, maxParts){
  const per = {};
  orders.forEach(o => { const cap = advSliceCap(o.tradingsymbol);
    const px = o._px || o.price || 0;
    let chunk = Math.min(80000, px > 0 ? Math.max(1, Math.floor(cap / px)) : o.quantity);   // hard 80k-share cap: Zerodha refuses single orders >=1,00,000 (5-level market-depth limit)
    /* squeezed by the 15:30 close (fitPlan): at most maxParts slices per order — never over 80,000 shares or ₹1 Cr a slice */
    if (maxParts > 0) chunk = Math.max(chunk, Math.min(Math.ceil(o.quantity / maxParts), 80000, px > 0 ? Math.max(1, Math.floor(1e7 / px)) : o.quantity));
    const list = []; let q = o.quantity;
    while (q > 0){ const take = Math.min(chunk, q); q -= take; list.push(Object.assign({}, o, { quantity: take })); }
    per[o.tradingsymbol + '|' + (o.product || '')] = list; });
  const out = []; let more = true, round = 0;       // round-robin; TAG each slice with its round #
  while (more){ more = false; for (const k in per){ const l = per[k]; if (l.length){ const sl = l.shift(); sl._round = round; out.push(sl); if (l.length) more = true; } } round++; }
  return out;
}
/* ================= THE 15:30 CLOSE (user 2026-09-29: "if I don't get time to sell my stocks and I click on sell at 3:25 it
   should always check how much time is left for the closure of the market and plan the slices accordingly") =================
   NSE's normal market closes at 15:30:00 IST. Every basket — sell or buy, cloud or this tab — plans backwards from 15:29:00
   (the last slice's send-by; a minute is left for status reads and a tick retry), preferring in this order:
     1. the usual liquidity-sized slices, sliceGap() apart, when they finish in time;
     2. the same slices with shorter gaps (never under 10 s);
     3. fewer, BIGGER slices — each order cut into k parts, k shrinking until it fits (never over 80,000 shares or ₹1 Cr);
     4. the biggest allowed slices back to back.
   endBy travels with a cloud job: the box re-fits its gaps after every round and fires nothing after 15:30 (kite-relay v4.3).
   The in-tab slicer does the same (gapFor, buyFire). From 15:29:30 until 09:00 no basket starts at all (closeGuard). */
const SEND_BY_S = 15 * 3600 + 29 * 60, LAST_CALL_S = SEND_BY_S + 30, OPEN_S = 9 * 3600, MIN_GAP_S = 10;
const istSecOf = t => { const d = new Date(t + 330 * 60000); return d.getUTCHours() * 3600 + d.getUTCMinutes() * 60 + d.getUTCSeconds(); };
const sendByMs = t => Math.floor((t + 330 * 60000) / 864e5) * 864e5 - 330 * 60000 + SEND_BY_S * 1000;   // that IST day's 15:29:00
const sliceSecs = () => cloudOn() ? 3.3 : 5.5;   // one slice's own send time: the box ≈ place + 1.8 s status read + 1.1 s; this tab adds a price read + 3 s spacing
const planRounds = sl => new Set(sl.map(s => s._round)).size;
function fitPlan(orders, now){
  now = now || Date.now();
  const endBy = sendByMs(now), budget = (endBy - now) / 1000, gap0 = sliceGap(), per = sliceSecs();
  const dur = (sl, g) => Math.max(0, planRounds(sl) - 1) * g + sl.length * per;
  const s0 = buySlices(orders), n0 = s0.length;
  const P = (slices, gapS, how) => ({ slices, gapS: Math.max(3, Math.round(gapS)), how, endBy, n0, R: planRounds(slices), left: Math.max(0, Math.round(budget)) });
  if (dur(s0, gap0) <= budget) return P(s0, gap0, 'normal');
  const R0 = planRounds(s0);
  if (R0 > 1){ const g = Math.floor((budget - n0 * per) / (R0 - 1)); if (g >= MIN_GAP_S) return P(s0, Math.min(gap0, g), 'gaps'); }
  for (let k = R0 - 1; k >= 1; k--){
    const sl = buySlices(orders, k), R = planRounds(sl);
    if (R === 1){ if (sl.length * per <= budget) return P(sl, gap0, 'bigger'); break; }
    const g = Math.floor((budget - sl.length * per) / (R - 1)); if (g >= MIN_GAP_S) return P(sl, Math.min(gap0, g), 'bigger');
  }
  return P(buySlices(orders, 1), 3, 'burst');
}
/* zba88 (user 2026-11-30: "aage se mujhe selling bhi auto pilot karni hai … 2.45 se 3.15 k beech 30 mins me 10 times split
   hokar"): the AUTO-PILOT's sell leg sells every exit in 10 equal parts spread from 14:45 to 15:15 IST — each order cut into
   10 (more only if a part would pass Zerodha's 80,000-share single-order limit), one round of all stocks, then a wait sized
   so the LAST round goes out by 15:15. Started late it squeezes the waits (never under 10 s); with under two minutes of the
   window left it returns null and the usual close-fitting plan (fitPlan, done by 15:29) takes over. The hand Sell buttons are
   unchanged (liquidity-sized slices). endBy stays the 15:29 exchange guard so a slow round is never dropped at 15:15. */
const AUTO_SELL_FROM_S = 14 * 3600 + 45 * 60, AUTO_SELL_TO_S = 15 * 3600 + 15 * 60, AUTO_SELL_PARTS = 10;
function eqSlices(orders, parts){
  const per = {};
  orders.forEach(o => { const n = Math.max(1, Math.min(o.quantity, Math.max(parts, Math.ceil(o.quantity / 80000))));
    const base = Math.floor(o.quantity / n), extra = o.quantity - base * n, list = [];
    for (let i = 0; i < n; i++) list.push(Object.assign({}, o, { quantity: base + (i < extra ? 1 : 0) }));
    per[o.tradingsymbol + '|' + (o.product || '')] = list; });
  const out = []; let more = true, round = 0;
  while (more){ more = false; for (const k in per){ const l = per[k]; if (l.length){ const sl = l.shift(); sl._round = round; out.push(sl); if (l.length) more = true; } } round++; }
  return out;
}
/* zba89 (user 30-Nov: "manual sell button me bhi 10 parts kar do"): hand = true is a strategy's own Sell button — the same 10
   equal parts, spread over the 30 minutes from the tap (or up to the 15:29 send-by when less is left). */
function autoSellPlan(orders, now, hand){
  now = now || Date.now(); const s = istSecOf(now);
  const FROM = hand ? s : AUTO_SELL_FROM_S, TO = hand ? Math.min(s + 1800, SEND_BY_S) : AUTO_SELL_TO_S;
  if (s >= TO - 120 || s < OPEN_S) return null;
  const slices = eqSlices(orders, AUTO_SELL_PARTS), R = planRounds(slices), per = sliceSecs();
  const budget = TO - Math.max(s, FROM), roundDur = slices.length / R * per;
  const gap = R > 1 ? Math.floor((budget - R * roundDur) / (R - 1)) : 0;
  if (R > 1 && gap < MIN_GAP_S) return null;
  const lastBy = (x => { const h = Math.floor(x / 3600), m = Math.floor(x % 3600 / 60); return (h > 12 ? h - 12 : h) + ':' + String(m).padStart(2, '0'); })(TO);
  return { slices, gapS: Math.max(3, gap), how: 'timed', hand: !!hand, lastBy: lastBy, endBy: sendByMs(now), n0: slices.length, R, left: Math.max(0, Math.round(budget)) };
}
function planNote(P){
  if (!P || P.how === 'normal') return '';
  if (P.how === 'timed') return ' · ' + (P.hand ? '' : 'auto-pilot: ') + P.R + ' equal parts, ' + P.gapS + ' s apart, last by ' + (P.lastBy || '3:15');
  const m = Math.floor(P.left / 60), s = P.left % 60, left = m ? m + ' min' + (s ? ' ' + s + ' s' : '') : s + ' s';
  return ' · ⏱ ' + left + ' to the 3:30 close — ' + (P.how === 'gaps' ? 'gaps cut to ' + P.gapS + ' s'
    : P.how === 'bigger' ? 'bigger slices (' + P.n0 + ' → ' + P.slices.length + ')' + (P.R > 1 ? ', ' + P.gapS + ' s apart' : ', one round')
    : 'everything back to back in ' + P.slices.length + ' slice' + (P.slices.length === 1 ? '' : 's'));
}
function closeGuard(verb){
  const s = istSecOf(Date.now());
  if (s >= OPEN_S && s < LAST_CALL_S) return false;
  ktoast('⏰ NSE closes at 3:30 — ' + (s >= LAST_CALL_S ? 'too late to ' + verb + ' today. Nothing was sent; ' + verb + ' them next session.' : 'nothing is sent before 9:00.'), 8000);
  return true;
}
/* build a basket's plan against the clock — null (after a toast) when NSE is shut. Call it BEFORE any side effect. */
function planBasket(orders, verb){ return closeGuard(verb) ? null : fitPlan(orders); }
/* the in-tab slicer's wait before its next round: the job's gap, cut so the rounds left still fit before endBy */
function gapFor(B){
  const base = B.gapS || sliceGap();
  if (!B.endBy) return base;
  const rest = B.slices.slice(B.i), R = new Set(rest.map(s => s._round)).size || 1;
  const fit = ((B.endBy - Date.now()) / 1000 - rest.length * 5.5) / R;
  return fit >= base ? base : Math.max(3, Math.floor(fit));
}
/* A slice's live price: Zerodha's own, from its order-margin calculator — a 1-share CNC MARKET buy is priced at the current
   LTP (measured 2026-09-29: CHENNPETRO 1436.9, INFY 1015.4, HFCL-BE 216.21 = Kite's last_price). The free Kite 'Personal'
   app refuses /quote (403 PermissionException), the margin calculator it allows. Fallback: the Yahoo quote (~15 min old).
   A price 20%+ away from the one the basket was planned at is distrusted (same guard as the box). */
async function sliceLtp(sym, planned){
  const r = await zFetch('/margincalc', { method: 'POST', headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify([{ exchange: 'NSE', tradingsymbol: ordSym(sym), transaction_type: 'BUY', variety: 'regular', product: 'CNC', order_type: 'MARKET', quantity: 1 }]) });
  const d = r.st === 200 && r.j && r.j.data && r.j.data[0], v = d ? Math.round((+d.var || +d.total || 0) * 100) / 100 : 0;
  if (v > 0 && !(planned > 0 && Math.abs(v / planned - 1) > 0.2)) return v;
  return await freshLtp(sym);
}
/* ================= CLOUD SLICER (user 2026-09-23: "execution that survives the tab") =================
   The slicer can run on the static-IP relay VM (kite-relay.js v2) instead of this tab: the tab submits
   the whole sliced basket ONCE (POST /jobs through the worker), the VM fires the slices on its own clock
   with the same rules (fresh LTP, limit ≤rng% off on the tick grid, tick / MTF→CNC retries, skip-and-
   continue), and EVERY device sees the counter and can Stop (GET /jobs, POST /jobs/<id>/stop). Falls back
   to in-tab slicing when the worker or VM is not upgraded (GET /jobs → 404/503) or the ☁ toggle is off.
   A job id carries the strategy id (slug~stamp) so any device maps it back to its card. The same
   per-strategy sell tags travel with the slices, so proceeds capture is unchanged. */
const CLOUD = { ok: null, at: 0, seen: {}, timer: null };
/* 'live' = the box prices every round off Zerodha's current price (Kite quote if the app ever gets market data, else the
   order-margin calculator — kite-relay v4.3); 'page' = the old way, the Yahoo quote captured when the basket was sent */
const PX_SRC = 'live';
const cloudWanted = () => { try { return localStorage.getItem('sw_cloud_slicer') !== '0'; } catch(e){ return true; } };
const cloudOn = () => !!CLOUD.ok && cloudWanted();
async function cloudProbe(force){
  if (!force && CLOUD.at && Date.now() - CLOUD.at < 600000) return CLOUD.ok;
  const r = await zFetch('/jobs');
  CLOUD.ok = !!(r.st === 200 && r.j && r.j.ok && r.j.v >= 2); CLOUD.at = Date.now(); CLOUD.v = (r.j && +r.j.v) || 0;
  if (CLOUD.ok){ cloudApply(r.j.jobs || []); cloudTags(); ledgerStatus(); }
  cloudChip(); return CLOUD.ok;
}
const jobSlug = s => String(s).replace(/[^\w.:-]/g, '-').slice(0, 60);
function jobSid(jobId){ const pre = String(jobId).split('~')[0];
  if (/^__/.test(pre)) return pre;
  const it = strategies().find(x => jobSlug(x.id) === pre); return it ? it.id : pre; }
async function cloudSubmit(id){
  const B = BUYSLICER[id]; if (!B || !B.slices || !B.slices.length) return;
  await kiteSyms(B.slices.map(s => s.tradingsymbol));   // today's Zerodha names before the basket leaves
  const it = strategies().find(x => x.id === id);
  const label = it ? ((typeof strategyEnglish === 'function' && strategyEnglish(it.cfg)) || it.name || id) : ({ __exitall__: 'Exit all', __reenter__: 'Re-enter', __residual__: 'Buy remaining', __all__: 'Buy all' }[id] || id);
  const jobId = jobSlug(id) + '~' + Date.now().toString(36);
  const body = { id: jobId, label: String(label).slice(0, 80), device: ((navigator.platform || '') + ' ' + new Date().toTimeString().slice(0, 5)).slice(0, 40),
    pfId: ((typeof heldFor === 'function' && it && heldFor(it.cfg)) || {}).pfId || '', sid: String(id),   // v4: the box books this basket's fills to that portfolio
    gapS: B.gapS || sliceGap(), rngPct: sliceRng(), peg: 'touch', partPct: partPct(),
    endBy: B.endBy || 0, pxSrc: PX_SRC,   // v4.3 box: the last slice's send-by (15:29 IST) + where each round's price comes from
    slices: B.slices.map(s => ({ tradingsymbol: ordSym(s.tradingsymbol), transaction_type: s.transaction_type, quantity: s.quantity, product: s.product,
      tag: s.tag, px: +s._px || 0, tick: TICKMEM[s.tradingsymbol] || 0.05, round: s._round })) };
  let r = null;
  for (let k = 0; k < 2 && !(r && r.st === 200); k++)
    r = await zFetch('/jobs', { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(body) });   // same id twice = idempotent
  if (!(r && r.st === 200 && r.j && r.j.ok)){
    const why = (r && r.j && (r.j.error || r.j.message)) || ('HTTP ' + (r && r.st));
    if (r && (r.st === 404 || r.st === 502 || r.st === 503 || r.st === 0)){ CLOUD.ok = false; cloudChip(); }
    delete BUYSLICER[id]; renderCards();
    ktoast('☁ Cloud slicer refused (' + why + ') — NOTHING was sent. Tap again to ' + (CLOUD.ok ? 'retry' : 'slice in this tab instead') + '.', 9000); return; }
  Object.assign(B, { remote: true, jobId: jobId, i: r.j.job.i, n: r.j.job.n, slices: [] });
  CLOUD.seen[jobId] = 'running';
  ktoast('☁ Sent to the cloud slicer — ' + B.n + ' slices keep firing even if this tab closes; each a limit ≤' + sliceRng() + '% off ' + (CLOUD.v >= 4.3 && PX_SRC === 'live' ? 'Zerodha’s live price' : 'the live price') +
    (B.endBy && CLOUD.v >= 4.3 ? ', all sent by 3:29' : '') + (B.note || '') + '; any device can stop it', B.note ? 10000 : 8000);
  cloudLoop(true); renderCards();
}
/* zba40 (user 2026-09-30, phone screenshot): when a sell basket ends, re-read Zerodha. The card otherwise
   keeps offering "Sell remaining N" off the holdings read just before the sale, because nothing re-read
   them afterwards. Twice: ~3 s after the end, and a minute later for limit tails that fill late. */
const HOLD_AFTER = { a: 0, b: 0 };
function holdAfterSell(){
  clearTimeout(HOLD_AFTER.a); clearTimeout(HOLD_AFTER.b);
  const go = () => { if (Z.connected) zHoldRefresh().then(() => renderCards()).catch(() => {}); };
  HOLD_AFTER.a = setTimeout(go, 3000); HOLD_AFTER.b = setTimeout(go, 60000);
}
function cloudApply(jobs){
  CLOUD.jobs = jobs;                                                                        // the fills panel reads these
  let changed = false;
  jobs.forEach(j => {
    const sid = jobSid(j.id), was = CLOUD.seen[j.id];
    if (j.status === 'running'){
      const B = BUYSLICER[sid];
      if (B && !B.remote) return;                                                           // this tab is slicing that one locally
      if (!B || B.jobId !== j.id){ BUYSLICER[sid] = { remote: true, jobId: j.id, i: j.i, n: j.n, sell: j.side === 'SELL', btn: null, t: 0, slices: [] }; changed = true; }
      else if (B.i !== j.i || B.n !== j.n){ B.i = j.i; B.n = j.n; changed = true; }
    } else if (was === 'running'){
      const B = BUYSLICER[sid]; if (B && B.jobId === j.id){ delete BUYSLICER[sid]; changed = true; }
      ktoast('☁ ' + (j.side === 'SELL' ? 'Sell' : 'Buy') + ' basket ' + j.status + ' — ' + j.i + '/' + j.n + ' slices sent' +
        (j.failed && j.failed.length ? ' · FAILED (' + (j.side === 'SELL' ? 'sell' : 'buy') + ' separately): ' + j.failed.join(', ') : ''), 8000);
      if (j.side === 'SELL' && !/^__/.test(sid) && j.status === 'done') setTimeout(() => captureProceeds(sid), 120000);   // actual proceeds fund the T+1 buys
      if (j.side === 'SELL') holdAfterSell();                                               // zba40: the card shows what Zerodha holds now
    }
    CLOUD.seen[j.id] = j.status;
  });
  if (changed) renderCards();
}
function cloudLoop(now){
  clearTimeout(CLOUD.timer);
  const anyRemote = Object.values(BUYSLICER).some(B => B.remote);
  const tick = async () => {
    if (!document.hidden && cloudWanted() && zWorker() && zToken()){
      const r = await zFetch('/jobs');
      if (r.st === 200 && r.j && r.j.ok){ if (!CLOUD.ok){ CLOUD.ok = true; cloudChip(); } cloudApply(r.j.jobs || []); }
    }
    cloudLoop();
  };
  CLOUD.timer = setTimeout(tick, now ? 800 : (anyRemote ? 5000 : 30000));
}
function cloudChip(){ const b = $('spCloud'); if (!b) return;
  b.textContent = '☁ ' + (CLOUD.ok === null ? 'cloud?' : !CLOUD.ok ? 'cloud n/a' : cloudWanted() ? 'cloud on' : 'cloud off');
  b.classList.toggle('on', cloudOn());
  b.title = CLOUD.ok === false ? 'Cloud slicer not reachable (worker / Oracle box not upgraded?) — baskets slice in this tab'
          : cloudWanted() ? 'Baskets run on the Oracle box and keep going if this tab closes — tap to switch to in-tab slicing'
          : 'In-tab slicing — tap to run baskets on the Oracle box'; }
/* ================= LEDGER IN THE CLOUD (user "go" 2026-09-24, world-class #6) =================
   The strategy books' master copy is the cloud holdings row; the Oracle box (kite-relay.js v4 +
   ledger_core.js) reconciles it from the fills after each rebalance. This tab: (1) tells the box which
   order tag belongs to which ledger portfolio, (2) shows the box's fills-capture status in the wizard,
   (3) opens the reconcile PLAN from the box and applies it only on a second tap. The Mac pulls the result
   at its next Publish; nothing here writes holdings.json. */
function cloudTags(){
  if (!cloudOn() || !FEED.byKey || Date.now() - (CLOUD.tagsAt || 0) < 6 * 3600e3) return;
  const tags = {};
  uniqStrategies().forEach(it => { const h = heldFor(it.cfg); if (h && h.pfId){ tags[sellTag(it.id)] = h.pfId; tags[buyTag(it.id)] = h.pfId; } });
  if (!Object.keys(tags).length) return;
  CLOUD.tagsAt = Date.now();
  zFetch('/ledger/tags', { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ tags: tags }) }).catch(() => {});
}
async function ledgerStatus(force){
  if (!cloudWanted() || !zWorker() || !zToken()) return;
  if (!force && (LST.busy || Date.now() - LST.at < 300000)) return;
  LST.busy = true;
  try { const r = await zFetch('/ledger/status'); if (r.st === 200 && r.j && r.j.ok){ LST.j = r.j; LST.at = Date.now(); renderWizard(); } }
  catch(e){} finally { LST.busy = false; }
}
async function ledgerCapture(){
  const r = await zFetch('/ledger/capture', { method: 'POST' });
  if (r.st === 200 && r.j && r.j.ok){ ktoast('\u2713 Order book captured on the box: ' + r.j.orders + ' fill' + (r.j.orders === 1 ? '' : 's') + ' for ' + r.j.date, 6000); LST.at = 0; ledgerStatus(true); }
  else ktoast('Capture failed: ' + ledgerErr(r), 7000);
}
function ledgerErr(r){
  const c = r && r.j && r.j.code, m = (r && r.j && (r.j.error || r.j.message)) || ('HTTP ' + (r && r.st));
  if (c === 'NO_PF') return 'the box has not seen the portfolio token yet \u2014 it arrives with every call; try again in a moment';
  if (c === 'NO_LEG' || c === 'NO_MODEL') return m + ' (the official screen lands with the nightly model at 22:30 IST \u2014 reconcile after that)';
  if (c === 'CAP') return m;
  if (r && r.st === 404) return 'the worker or the box is not upgraded for the ledger (404) \u2014 deploy kite-worker.js and kite-relay.js v4';
  return m;
}
function pfName(pf){ try { const k = Object.keys(FEED.byKey || {}).find(x => FEED.byKey[x].pfId === pf); const it = k && uniqStrategies().find(x => identityKey(x.cfg) === k);
  return it ? ((typeof strategyEnglish === 'function' && strategyEnglish(it.cfg)) || it.name || pf) : pf; } catch(e){ return pf; } }
const LD = { reb: '', plan: null, t: 0 };
function ensureLdDlg(){
  if ($('ldWrap')) return;
  const w = document.createElement('div'); w.id = 'ldWrap';
  w.innerHTML = '<div class="card" id="ldDlg"><h3 id="ldTitle"></h3><div class="sub" id="ldSub"></div><div id="ldBody"></div>' +
    '<div class="krow" style="justify-content:flex-end"><button class="btn" id="ldCancel">Close</button><button class="btn on" id="ldGo" style="display:none">Apply to the books</button></div></div>';
  document.body.appendChild(w);
  w.addEventListener('click', e => { if (e.target === w) w.classList.remove('open'); });
  $('ldCancel').onclick = () => $('ldWrap').classList.remove('open');
  $('ldGo').onclick = ledgerApply;
}
const bsym = v => String(v || '').replace(/\.(NS|BO)$/, '');
function ledgerPlanHTML(P){
  const RW = rebalWindow(), n = v => (+v).toLocaleString('en-IN');
  let h = '<div class="sub">' + esc(P.src) + ' \u00b7 fills ' + esc(P.window[0]) + ' \u2192 ' + esc(P.window[1]) + ': <b>' + P.fills.orders + '</b> filled order' + (P.fills.orders === 1 ? '' : 's') +
    ' (' + P.fills.tagged + ' tagged to a strategy' + (P.fills.fromJobs ? ', ' + P.fills.fromJobs + ' from cloud baskets' : '') + ')' +
    (P.snapshots.length ? ' \u00b7 order-book snapshots: ' + esc(P.snapshots.join(', ')) : ' \u00b7 <b class="warn">no order-book snapshot in the window yet</b>') +
    (P.applied ? ' \u00b7 applied before: ' + P.applied.runs + ' run' + (P.applied.runs === 1 ? '' : 's') + ', last ' + esc(P.applied.at || '') : '') + '</div>';
  if (P.consistent) h += '<p style="margin:10px 0 4px"><b>\u2713 The books already match the official ' + esc(RW.tlab) + ' screen.</b> Nothing to write.</p>';
  if (P.trades.length) h += '<h4>Trades to book (' + P.trades.length + ')</h4><div class="twrap"><table><thead><tr><th>Strategy</th><th>Stock</th><th>Qty</th><th>Bought \u2192 sold</th><th>P&amp;L</th></tr></thead><tbody>' +
    P.trades.map(t => '<tr><td>' + esc(pfName(t.pf)) + '</td><td>' + esc(t.invSym) + '</td><td>' + n(t.qty) + '</td><td>' + (+t.openPx).toFixed(2) + ' \u2192 ' + (+t.closePx).toFixed(2) + '</td><td class="' + (t.pnl >= 0 ? 'up' : 'down') + '">' + (t.pnl >= 0 ? '+' : '\u2212') + zinr(Math.abs(t.pnl)) + ' (' + (t.gainPct >= 0 ? '+' : '') + (+t.gainPct).toFixed(1) + '%)</td></tr>').join('') + '</tbody></table></div>';
  if (P.opened.length) h += '<h4>Rows to open (' + P.opened.length + ')</h4><div class="twrap"><table><thead><tr><th>Strategy</th><th>Stock</th><th>Qty</th><th>Avg \u20b9</th><th>Date</th></tr></thead><tbody>' +
    P.opened.map(r => '<tr><td>' + esc(pfName(r.pf)) + '</td><td>' + esc(bsym(r.sym)) + '</td><td>' + n(r.qty) + '</td><td>' + (+r.avg).toFixed(2) + '</td><td>' + esc(r.date) + '</td></tr>').join('') + '</tbody></table></div>';
  if (P.changed.length) h += '<h4>Rows changed</h4><div class="sub">' + P.changed.map(c => esc(pfName(c.pf)) + ' ' + esc(bsym(c.sym)) + ' \u2192 ' + n(c.qty) + ' @ ' + (+c.avg).toFixed(2)).join(' \u00b7 ') + '</div>';
  if (P.removed.length) h += '<h4>Rows closed</h4><div class="sub">' + P.removed.map(c => esc(pfName(c.pf)) + ' ' + esc(bsym(c.sym)) + ' \u00d7 ' + n(c.qty)).join(' \u00b7 ') + '</div>';
  if (Object.keys(P.proceeds || {}).length) h += '<div class="sub" style="margin-top:8px">Attributed sell proceeds: ' + Object.keys(P.proceeds).map(k => esc(pfName(k)) + ' ' + zinr(P.proceeds[k])).join(' \u00b7 ') + '</div>';
  if (P.topups.length) h += '<div class="sub">Tagged top-ups: ' + esc(P.topups.join(', ')) + '</div>';
  if ((P.moves || []).length) h += '<div class="sub">\u21c4 Moved between strategies at the official close (netting, inside the trades and rows above): ' + P.moves.map(m => esc(pfName(m.fpf)) + ' \u2192 ' + esc(pfName(m.tpf)) + ' ' + esc(m.sym) + ' \u00d7 ' + n(m.q) + ' @ ' + (+m.px).toFixed(2)).join(' \u00b7 ') + '</div>';
  if (P.ignored.length) h += '<div class="sub">Ignored (not a strategy exit or entry): ' + esc(P.ignored.join(', ')) + '</div>';
  if (P.warnings.length) h += '<h4 class="warn">Warnings (' + P.warnings.length + ')</h4>' + P.warnings.map(w => '<div class="sub warn">\u26a0 ' + esc(w) + '</div>').join('');
  h += '<div class="khelp">Computed on the box from the cloud holdings row, the official ' + esc(RW.tlab) + ' screen and every fill it captured. Applying writes the new books to the cloud row and this rebalance\u2019s closed trades to its trade log; the Mac pulls both at its next Publish. Re-applying later books only what is new (stragglers, repairs).</div>';
  return h;
}
async function ledgerOpen(){
  ensureLdDlg(); const RW = rebalWindow(); LD.reb = RW.tIso; LD.plan = null;
  $('ldTitle').textContent = 'Reconcile the strategy books \u2014 ' + RW.tlab; $('ldSub').textContent = 'Reading the fills and the official screen from the box\u2026';
  $('ldBody').innerHTML = ''; const g = $('ldGo'); g.style.display = 'none'; g.dataset.arm = ''; g.disabled = false; g.textContent = 'Apply to the books';
  $('ldWrap').classList.add('open');
  const r = await zFetch('/ledger/plan?reb=' + encodeURIComponent(LD.reb));
  if (r.st !== 200 || !r.j || !r.j.ok){ $('ldSub').textContent = ''; $('ldBody').innerHTML = '<p class="warn">\u26a0 ' + esc(ledgerErr(r)) + '</p>'; return; }
  LD.plan = r.j; $('ldSub').textContent = r.j.consistent ? '' : 'Nothing is written until you confirm.'; $('ldBody').innerHTML = ledgerPlanHTML(r.j);
  if (!r.j.consistent) g.style.display = '';
}
async function ledgerApply(){
  const g = $('ldGo'), P = LD.plan; if (!P || g.disabled) return;
  if (!g.dataset.arm){ g.dataset.arm = '1'; g.textContent = 'Tap again to write ' + P.trades.length + ' trade' + (P.trades.length === 1 ? '' : 's') + ' + ' + P.opened.length + ' row' + (P.opened.length === 1 ? '' : 's');
    clearTimeout(LD.t); LD.t = setTimeout(() => { g.dataset.arm = ''; g.textContent = 'Apply to the books'; }, 8000); return; }
  clearTimeout(LD.t); g.disabled = true; g.textContent = 'Writing\u2026';
  const r = await zFetch('/ledger/apply?reb=' + encodeURIComponent(LD.reb), { method: 'POST' });
  g.disabled = false; g.dataset.arm = ''; g.textContent = 'Apply to the books';
  if (r.st !== 200 || !r.j || !r.j.ok){ ktoast('Not written: ' + ledgerErr(r), 9000); return; }
  $('ldWrap').classList.remove('open');
  ktoast(r.j.written ? '\u2713 Books written on the box \u2014 ' + r.j.trades.length + ' trade' + (r.j.trades.length === 1 ? '' : 's') + ' booked, ' + r.j.opened.length + ' row' + (r.j.opened.length === 1 ? '' : 's') + ' opened' + (r.j.error ? ' \u00b7 ' + r.j.error : '') : '\u2713 Books already matched \u2014 nothing written', 9000);
  LST.at = 0; ledgerStatus(true); FEED.ts = 0; await feedPull(true); renderCards();
}
function buyStop(id, msg){ const B = BUYSLICER[id]; if (!B) return; clearTimeout(B.t);
  if (B.remote && B.jobId){ zFetch('/jobs/' + encodeURIComponent(B.jobId) + '/stop', { method: 'POST' }); CLOUD.seen[B.jobId] = 'stopped'; }   // stops it on the VM, from any device
  if (B.sell) holdAfterSell();                                                              // zba40: done or stopped, re-read what is actually left
  delete BUYSLICER[id];
  if (msg) ktoast(msg, 6500); renderCards(); }
/* A per-stock failure SKIPS that stock (drops its remaining slices) and continues the rest,
   instead of killing the whole basket (user 2026-09-01). Failed names are reported at the end. */
function buySkipStock(id, o0, reason){
  const B = BUYSLICER[id]; if (!B) return;
  (B.failed = B.failed || []).push(o0.tradingsymbol);
  const head = B.slices.slice(0, B.i), tail = B.slices.slice(B.i).filter(x => x.tradingsymbol !== o0.tradingsymbol);
  B.slices = head.concat(tail); B.n = B.slices.length;
  ktoast(o0.tradingsymbol + ' failed (' + reason + ') — skipped, continuing with the rest', 5200);
  if (B.i >= B.slices.length){ buyDone(id); return; }
  if (B.btn) B.btn.textContent = (B.sell ? 'Selling ' : 'Buying ') + B.i + '/' + B.n;
  B.t = setTimeout(() => buyFire(id), 1000);
}
function buyDone(id){ const B = BUYSLICER[id]; if (!B) return;
  if (B.sell && !/^__/.test(id)) setTimeout(() => captureProceeds(id), 120000);   // Option A: actual proceeds fund the T+1 buys
  const f = B.failed && B.failed.length ? [...new Set(B.failed)] : [];
  buyStop(id, 'Basket done — ' + B.n + ' slices sent' + (f.length ? (B.sell ? ' · FAILED (sell separately): ' : ' · FAILED (buy separately): ') + f.join(', ') : ' (unfilled tails rest at their limits)')); }
function buyFire(id){
  const B = BUYSLICER[id]; if (!B) return;
  if (B.remote) return;                                                                         // cloud job: the VM fires it, cloudLoop keeps the counter
  if (cloudOn() && B.i === 0 && !B.cloudTried && B.slices && B.slices.length){ B.cloudTried = 1; cloudSubmit(id); return; }
  if (B.i === 0 && !B.symsOk && B.slices && B.slices.length){ B.symsOk = 1; kiteSyms(B.slices.map(s => s.tradingsymbol)).then(() => buyFire(id)); return; }
  if (B.i >= B.slices.length){ buyDone(id); return; }
  if (B.endBy && Date.now() >= B.endBy + 60000){                                                // 15:30: the exchange would reject the rest
    const left = [...new Set(B.slices.slice(B.i).map(s => s.tradingsymbol))];
    buyStop(id, '⏰ Market closed at 3:30 — ' + (B.n - B.i) + ' slice' + (B.n - B.i === 1 ? '' : 's') + ' not sent (' + left.join(', ') + '). ' + (B.sell ? 'Sell' : 'Buy') + ' them next session.'); return; }
  const o0 = B.slices[B.i];
  sliceLtp(o0.tradingsymbol, o0._px).then(ltp => {
    const px = (ltp || o0._px || 0), o = Object.assign({}, o0); delete o._px;
    if (px > 0 && sliceRng() > 0){ o.order_type = 'LIMIT'; o.price = (o.transaction_type === 'SELL' ? sellLimitPx : buyLimitPx)(o.tradingsymbol, px); }
    o.tradingsymbol = ordSym(o.tradingsymbol);   // today's Zerodha name (HFCL → HFCL-BE); the price above used our symbol's tick
    zFetch('/order', { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(o) }).then(res => {
      const st = res.st, j = res.j, msg = (j && j.message) || ('HTTP ' + st);
      if (st === 200 && j && j.data && j.data.order_id){
        const oid = j.data.order_id;
        B.t = setTimeout(() => { zFetch('/orders').then(ob => {
          const row = ((ob.j && ob.j.data) || []).filter(x => x.order_id === oid).pop();
          const ost = ((row && row.status) || '').toUpperCase(), omsg = (row && row.status_message) || '';
          if (ost === 'REJECTED'){
            const tk = tickFromMsg(omsg);
            if (tk > 0 && !o0._tickRetry){ TICKMEM[o0.tradingsymbol] = tk; o0._tickRetry = 1;
              ktoast(o0.tradingsymbol + ': tick is ' + tk + ' — re-pricing and retrying', 4200);
              B.t = setTimeout(() => buyFire(id), 1200); return; }
            buySkipStock(id, o0, 'rejected: ' + (omsg || 'no reason')); return;
          }
          B.i++; if (B.btn) B.btn.textContent = (B.sell ? 'Selling ' : 'Buying ') + B.i + '/' + B.n;
          if (B.i >= B.slices.length) buyDone(id);
          else { const sameRound = B.slices[B.i] && B.slices[B.i]._round === o0._round;   // o0 = slice just filled
                 const wait = sameRound ? 3 : Math.max(3, gapFor(B) - 2);                 // gap ONLY between rounds (shorter near the close)
                 B.t = setTimeout(() => buyFire(id), wait * 1000); }
        }); }, 1800);
      }
      else if (ipBlocked(msg) || st === 0){ Z.directBlocked = true;
        buyStop(id, 'Static-IP rule — remaining slices need the Zerodha basket popup: reopen ⚡ and use "Kite basket"'); }
      else {
        if (o0.transaction_type !== 'SELL' && /MTF/i.test(msg) && /(block|not allowed|not permitted|blocked)/i.test(msg) && !o0._cncRetry){ o0._cncRetry = 1; o0.product = 'CNC';
          ktoast(o0.tradingsymbol + ': MTF blocked - buying as CNC (delivery) instead', 4500);
          B.t = setTimeout(() => buyFire(id), 1000); return; }
        const tk = tickFromMsg(msg);
        if (tk > 0 && !o0._tickRetry){ TICKMEM[o0.tradingsymbol] = tk; o0._tickRetry = 1;
          ktoast(o0.tradingsymbol + ': tick is ' + tk + ' (Zerodha) — re-pricing and retrying', 4200);
          B.t = setTimeout(() => buyFire(id), 1200); return; }
        buySkipStock(id, o0, msg); }
    });
  });
}
function buyLegGuard(){
  const RW = rebalWindow();
  if (!RW.buyIn){ ktoast('🔒 Buy baskets act only on the morning after month-end — ' + RW.t1lab + ' (buffer to ' + RW.t3lab + '), on the official ' + RW.tlab + ' close screen. Nothing placed.', 7500); return false; }
  const leg = buyLeg(PICKS[ZB.id], RW);
  if (!leg.ok){ ktoast('⚠ ' + leg.msg + ' — buying is locked until then', 7500); return false; }
  return true;
}
function sentMap(orders){ const m = {}; orders.forEach(o => { m[o.tradingsymbol] = (m[o.tradingsymbol] || 0) + (+o.quantity || 0); }); return m; }
async function zbPlaceAll(opts){
  opts = (opts && opts.auto) ? opts : {};   // the button passes a click event; the armed auto-pilot passes {auto:true} (no confirm tap)
  if (!buyLegGuard()) return { err: 'buy leg locked' };
  const orders = zbOrders();
  if (!orders.length){ ktoast('Nothing to buy — set an amount first'); return { nothing: true }; }
  const b = $('zbGo'), est = orders.reduce((s, o) => { const r = ZB.rows.find(x => x.sym === o.tradingsymbol); return s + o.quantity * ((r && r.px) || 0); }, 0);
  if (b.dataset.arm !== '1' && !opts.auto){ b.dataset.arm = '1';
    b.textContent = 'Confirm ' + orders.length + ' BUY orders ≈ ' + zinr(est) + ' ?';
    clearTimeout(ZB.t); ZB.t = setTimeout(zbArmReset, 8000); return { armed: true }; }
  b.dataset.arm = '';
  if (Z.directBlocked){ if (opts.auto) return { err: 'direct orders are blocked from this connection — needs the cloud slicer' };
    if (kiteSend(orders)){ zbSetBought(ZB.id, true, sentMap(orders)); $('zbWrap').classList.remove('open'); } return { popup: true }; }
  await loadTicks();
  orders.forEach(o => { const r = ZB.rows.find(x => x.sym === o.tradingsymbol); o._px = (r && r.px) || o.price || 0; });
  let P = planBasket(orders, 'buy'); if (!P) return { err: 'NSE closed' };
  { const A = autoSellPlan(orders, 0, true); if (A) P = A; }   // zba91: the hand ⚡ Buy button — 10 equal parts over the next 30 minutes · zba92 (user 30-Nov "Yes, 10 parts"): the auto-pilot's 09:30 buy leg too
  const slices = P.slices;
  if (BUYSLICER[ZB.id]) buyStop(ZB.id);
  BUYSLICER[ZB.id] = { slices: slices, i: 0, n: slices.length, btn: null, t: 0, gapS: P.gapS, endBy: P.endBy, note: planNote(P) };
  zbSetBought(ZB.id, true, sentMap(orders));
  $('zbWrap').classList.remove('open');
  ktoast('Buying in ' + slices.length + (P.how === 'timed' ? ' slices' : ' liquidity-sized slices (1% of the stock\u2019s 10-day traded value, \u20b95L\u2013\u20b91Cr each) every ' + P.gapS + 's') + ', each a limit \u2264' + sliceRng() + '% above live' + planNote(P) + ' \u2014 keep this tab open; tap the \u26a1 counter to stop', P.how === 'normal' ? 6500 : 9000);
  renderCards();
  const sentId = ZB.id; buyFire(sentId);
  return { sent: orders.length, slices: slices.length };
}
function kiteSend(orders){
  const key = (function(){ try { return localStorage.getItem('pf_kite_key') || ''; } catch(e){ return ''; } })();
  if (!key){ ktoast('No Kite API key in this browser — save it in Positions & funds → Connect', 5000); return false; }
  if (orders.length > 10){ ktoast('Zerodha baskets take at most 10 orders — send in parts'); return false; }
  const w = window.open('about:blank', 'kite_basket');
  if (!w){ ktoast('Your browser blocked the Zerodha tab — allow pop-ups, then send again', 5200); return false; }
  const f = document.createElement('form');
  f.method = 'post'; f.action = 'https://kite.zerodha.com/connect/basket'; f.target = 'kite_basket'; f.style.display = 'none';
  const a = document.createElement('input'); a.type = 'hidden'; a.name = 'api_key'; a.value = key;
  const b = document.createElement('input'); b.type = 'hidden'; b.name = 'data'; b.value = JSON.stringify(orders.map(o => Object.assign({}, o, { tradingsymbol: ordSym(o.tradingsymbol) })));
  f.append(a, b); document.body.appendChild(f); f.submit(); f.remove();
  ktoast(orders.length + ' orders sent — review and confirm in the Zerodha tab', 4000);
  return true;
}

function modeLabel(){ const mb = $('spMode'); if (mb){ mb.textContent = PICKMODE === 'live' ? 'Live picks' : 'Rebalance picks'; mb.classList.toggle('on', PICKMODE === 'live'); } }
async function pickModeSet(mode){   // the Live / Rebalance picks switch — awaitable for the auto-pilot
  if (mode !== 'live' && mode !== 'reb') return;
  if (mode !== PICKMODE){ PICKMODE = mode; try { localStorage.setItem('sp_pick_mode', PICKMODE); } catch(e){} }
  modeLabel();
  const ids = Object.keys(PICKS);
  if (ids.length && await ensureEngine()){
    for (const id of ids){ const it = strategies().find(x => x.id === id); if (it) await screenPick(it); }
    renderCards(); fetchLive();
  }
}
/* ================= AUTO-PILOT (approved by the user 2026-09-29; built Oct 2026) =================
   The robot (scripts/rebalance_autopilot.mjs, GitHub Actions, dispatched 14:40 IST on T (first sell order 14:45, zba88) and 09:30 on T+1, plus watch
   passes) opens this page with the pf token and calls window.spAuto. It drives the SAME code as the buttons — one source
   of truth, so the robot and the manual flow cannot disagree:
     prepare(leg)  the checklist's own fixes (cloud slicer, Live/Rebalance picks, fresh picks, the cash plan) until green
     preview(leg)  what each ⭐ strategy would sell / buy right now — sends nothing
     run(leg)      sends the baskets: T = every strategy's exits; T+1 = stragglers first, then every strategy's buys
     watch()       the cloud jobs' progress; captures a finished sell basket's proceeds
   NOTHING is sent unless the user ARMED this rebalance on this panel (doc.autos[T].armed); dry:true builds the exact
   orders through the same code and sends nothing. Never twice: the synced sold/bought marks (merged per strategy) AND
   today's jobs on the box are both checked before a basket goes out. The robot cannot arm itself (no arm on window). */
const AUTO_GAP_MS = 45000;   // between strategies' baskets: five baskets that share a stock don't all hit it in the same minute
const autoSleep = ms => new Promise(r => setTimeout(r, ms));
/* state per rebalance (keyed by its T date) in the synced row: an arm for next month can never be clobbered by this
   month's log lines, and vice versa */
function autoDocFor(k){ const A = zbaDoc().autos || {}, a = A[k]; return a ? Object.assign({ log: [] }, a, { k: k }) : { k: k, armed: false, armedAt: 0, log: [] }; }
function autoDoc(){ return autoDocFor(zbRebKey()); }   // the rebalance whose legs run now
function autoSave(a, now){ const d = zbaDoc(), A = Object.assign({}, d.autos || {});
  A[a.k] = { armed: !!a.armed, armedAt: a.armedAt || 0, armedBy: a.armedBy || '', log: (a.log || []).slice(-60) };
  Object.keys(A).sort().slice(0, -3).forEach(k => delete A[k]);   // keep the last three rebalances
  d.autos = A; d.ts = Date.now(); try { localStorage.setItem(ZBA_LS, JSON.stringify(d)); } catch(e){}
  clearTimeout(zbaSet._t); if (now) return zbaPush(); zbaSet._t = setTimeout(zbaPush, 800); }
function autoLog(m, lvl){ const a = autoDoc(); a.log = (a.log || []).concat([{ at: Date.now(), m: String(m).slice(0, 240), l: lvl || 'i' }]).slice(-60); autoSave(a); renderAuto(); }
/* the rebalance the Arm switch applies to: the one running on its T / T+1 days, else the NEXT one — on a buffer day
   (T+2, T+3) the month just done is over, so arming means next month */
function autoTarget(){ const RW = rebalWindow();
  if (!(RW.buyIn && !RW.planned)) return { k: RW.tIso, tlab: RW.tlab, t1lab: RW.t1lab };
  const t0 = new Date(RW.tIso + 'T00:00:00Z'), lab = d => d.toLocaleDateString('en-GB', { day: 'numeric', month: 'short', timeZone: 'UTC' });
  let t = new Date(Date.UTC(t0.getUTCFullYear(), t0.getUTCMonth() + 2, 0)); while (isOff(t)) t = new Date(t.getTime() - 864e5);
  let t1 = new Date(t.getTime() + 864e5); while (isOff(t1)) t1 = new Date(t1.getTime() + 864e5);
  return { k: t.toISOString().slice(0, 10), tlab: lab(t), t1lab: lab(t1) }; }
function autoSetArmed(on, why, k){ const tg = k ? { k: k } : autoTarget(), a = autoDocFor(tg.k); a.armed = !!on; a.armedAt = Date.now();
  a.armedBy = ((navigator.userAgent || '').match(/iPhone|iPad|Android|Macintosh|Windows|Linux/) || ['a device'])[0];
  a.log = (a.log || []).concat([{ at: a.armedAt, m: why || (on ? 'Armed for the ' + (tg.tlab || tg.k) + ' rebalance' : 'Disarmed'), l: on ? 'ok' : 'i' }]).slice(-60);
  autoSave(a, true); renderAuto(); }
/* the ⭐ strategies that hold a book — exactly the ones the rebalance trades */
function autoList(){ const favs = loadFavs(); return uniqStrategies().filter(it => isFavCfg(favs, it.cfg) && heldFor(it.cfg)); }
/* zba94 (user 31 Dec 2026, after the first real sell leg: all five passes stopped at "NOT ready — open: picks", nothing sent):
   the cash plan is set to a saved mix (Plan for → 🍀 The Four), so "Load picks" screens only the listed (mix) strategies
   (zba63) — but the robot waited for fresh picks on EVERY ⭐ strategy with a book (8), which could never turn green. Same
   mismatch zba80 fixed for the cash plan. A strategy OUTSIDE the chosen mix sells every held row and buys nothing, so its
   picks are never read: the robot no longer waits for them, and its buy loop skips it. Its sells (if its book still holds
   shares) go out as before. No mix chosen → nothing is excluded and every ⭐ strategy is waited for, as before. */
function autoExcl(){ try { return new Set(cpExclIds(autoList(), cpOpts())); } catch(e){ return new Set(); } }
async function autoJobs(){ const r = await zFetch('/jobs'); const all = (r && r.st === 200 && r.j && r.j.jobs) || [], day = istNow().toISOString().slice(0, 10);
  return all.filter(j => new Date((+j.created || 0) + 330 * 60000).toISOString().slice(0, 10) === day); }
const autoJobFor = (jobs, id, side, running) => jobs.find(j => String(j.id).split('~')[0] === jobSlug(id) && j.side === side &&
  (running ? j.status === 'running' : j.status !== 'stopped'));
function autoStatus(){
  let W = null; try { W = wizardSteps(); } catch(e){}
  const a = autoDoc(), RW = rebalWindow();
  const steps = W ? W.steps.map(x => ({ k: x.k, st: x.st, act: x.act })) : [];   // keys + states only: labels carry amounts, the robot's logs are public
  return { v: 1, leg: W ? W.leg : 'off', k: a.k, armed: !!a.armed, armedAt: a.armedAt || 0, tIso: RW.tIso, t1Iso: RW.t1Iso, sellIn: RW.sellIn, buyIn: RW.buyIn,
           connected: !!Z.connected, cloud: cloudOn(), strategies: autoList().length, steps: steps, blockers: steps.filter(x => x.st === 'bad').map(x => x.k),
           cp: cpOpts(), planned: (P => P ? { mode: P.mode, set: P.set || '', size: planSize(P), pct: Math.round((P.cashPct != null ? P.cashPct : 0.1) * 1000) / 10, at: P.at } : null)(cpDoc()) };   // zba54: the synced controls + what the stored plan used
}
async function autoPrepare(leg, maxMs, opts){
  opts = opts || {};   // dry: a rehearsal saves nothing — no cash plan is worked out (it would be written to the synced row)
  const until = Date.now() + (maxMs || 6 * 60000), want = leg === 'sell' ? 'live' : 'reb';
  if (!cloudWanted()){ try { localStorage.setItem('sw_cloud_slicer', '1'); } catch(e){} cloudChip(); }
  try { await cloudProbe(true); } catch(e){}
  while (Date.now() < until){
    if (!autoList().length){ await autoSleep(3000); continue; }                  // the ⭐ list + books are still arriving
    if (PICKMODE !== want) await pickModeSet(want);
    const T = rebalWindow().tIso, X = autoExcl();   // zba94: a strategy outside the plan's mix needs no picks
    const stale = autoList().filter(it => { if (X.has(it.id)) return false; const p = PICKS[it.id]; if (!p || !p.rows.length) return true;
      return want === 'live' ? !livePicksOk(p) : (p.live || p.asOf !== T); });
    if (stale.length){ await loadAllPicks();
      /* zba94: Load picks covers the LISTED (chip) strategies only — screen any strategy the leg needs that it left out */
      for (const it of autoList()){ if (X.has(it.id) || (PICKS[it.id] && PICKS[it.id].rows)) continue;
        if (!await ensureEngine()) break; await screenPick(it); } }
    if (leg === 'sell' && !opts.dry && Z.connected && !cpSellsStarted() && !CPL.busy && Date.now() - CPL.at > 120000) await cashPlanRun(true);
    const need = autoNeed(leg, opts.dry);
    if (!need.length && (leg !== 'sell' || cpDoc() || opts.dry)) return Object.assign(autoStatus(), { ready: true, need: [] });
    await autoSleep(5000);
  }
  return Object.assign(autoStatus(), { ready: false, need: autoNeed(leg, opts.dry) });
}
/* readiness for THE LEG BEING RUN (not the checklist's idea of today — a rehearsal of the sell leg on a buy day must not
   wait for the buy-day screen): Zerodha, cloud slicer, books, and every ⭐ strategy's picks in the leg's mode — sell =
   live and fresh (< 3 min), buy = the official close screen dated T. A dry rehearsal accepts loaded picks in the right
   mode at any freshness / date (the market may be shut, T may be weeks away). */
function autoNeed(leg, dry){
  const L = autoList(), T = rebalWindow().tIso, X = autoExcl();   // zba94: outside the plan's mix → picks not needed
  const picksOk = L.length > 0 && L.every(it => { if (X.has(it.id)) return true; const p = PICKS[it.id]; if (!p || !p.rows.length) return false;
    if (leg === 'sell') return p.live && (dry || livePicksOk(p));
    return !p.live && (dry || p.asOf === T); });
  return [!Z.connected && 'zerodha', !cloudOn() && 'cloud', !L.length && 'books', !picksOk && 'picks'].filter(Boolean);
}
const autoTodo = it => { const X = sellExits(it); return { X: X, todo: X.known ? X.exits.filter(r => r.remain == null ? (r.mv || 0) < r.h.qty : r.remain > 0) : [] }; };
/* the ⚡ dialog's own sizing: open it, read its orders, close it — the exact rows a buy would send */
function autoBuyOrders(it){
  if (!PICKS[it.id] || !PICKS[it.id].rows.length) return { err: 'picks not loaded' };
  zBasketOpen(it.id);
  if (!ZB || ZB.id !== it.id) return { err: 'basket did not open' };
  const orders = zbOrders().map(o => ({ sym: o.tradingsymbol, qty: o.quantity, product: o.product }));
  return { orders: orders, planned: !!planFor(it), moved: (ZB.rows || []).filter(r => r.mvIn > 0).length };
}
const autoClose = () => { const w = $('zbWrap'); if (w) w.classList.remove('open'); };
/* zba95 (1 Jan 2027, buy morning: "#8 buy: no cash plan for these picks" with nothing to say WHY): the alert line now shows
   what the robot screened against what the plan was worked out on, and each screened pick's MTF leverage answer ("?" =
   Zerodha gave none), so a list that moved and an MTF swap that could not be applied can be told apart. Message text only. */
function autoWhy(it){
  try { const P = cpDoc(), p = PICKS[it.id] || {}, n = it.cfg.topN || 3;
    const now = (p.rows || []).slice(0, n).map(r => r.sym), plan = (P && P.picks && P.picks[it.id]) || [];
    const lv = s => s + ' ' + (levKnown(s) ? (+MTFL.lev[s]).toFixed(2) + 'x' : '?');
    const scr = (p.base || []).slice(0, n).map(r => lv(r.sym)), alt = (p.alts || []).slice(0, 3).map(r => lv(r.sym));
    return ' (now ' + now.join(', ') + ' · plan ' + plan.join(', ') + ' · screen ' + scr.join(', ') + ' · next ' + alt.join(', ') + ')';
  } catch(e){ return ''; }
}
async function autoPreview(leg){
  const RW = rebalWindow(), out = { leg: leg, tIso: RW.tIso, t1Iso: RW.t1Iso, sellIn: RW.sellIn, buyIn: RW.buyIn, rows: [] }, X = autoExcl();   // zba94
  for (const it of autoList()){
    const row = { id: it.id, num: favNumOf(it.cfg) || 0, name: it.name || '', sells: [], buys: [], note: '' };
    const T = autoTodo(it);
    row.sells = T.todo.map(r => ({ sym: r.h.sym, qty: r.remain != null ? r.remain : r.h.qty - (r.mv || 0) }));
    row.moves = T.X.exits.filter(r => r.mv > 0).map(r => ({ sym: r.h.sym, qty: r.mv, to: r.mvTo.map(m => xfNum(m.to)).join('+') }));   // zba47 netting
    if (!T.X.legOk) row.note = T.X.legMsg || '';
    if (leg === 'buy' && !X.has(it.id)){ const b = autoBuyOrders(it); autoClose();
      if (b.err) row.note = (row.note ? row.note + ' · ' : '') + b.err; else { row.buys = b.orders; if (!b.planned) row.note = (row.note ? row.note + ' · ' : '') + 'no cash plan — dialog sizing'; } }
    out.rows.push(row);
  }
  return out;
}
/* zba87 (user 2026-11-30, after TECHM's 1:1 bonus read −51% on its ex-date: "Yes, add that"): the auto-pilot does not run while
   a stock it is about to act on — a ⭐ strategy's current pick or a holding it would sell — shows a move of a third down / half
   up that no split or bonus on NSE's list explains. Two readings: the live price against the last stored close (the engine's
   liveSuspects) and the last stored close against the one before it (a bar baked without its factor). A real crash looks the
   same, so nothing is decided for the user: the run stops, says which stock, and the hand buttons stay as they were. */
function autoBigMoves(){
  const want = new Set();
  for (const it of autoList()){
    const p = PICKS[it.id]; if (p) for (const r of (p.rows || [])){ if (r.tkr) want.add(r.tkr); if (r.sym) want.add(r.sym); }
    try { for (const r of (sellExits(it).exits || [])) if (r.h && r.h.sym) want.add(r.h.sym); } catch(e){}
  }
  const out = [], seen = new Set(), pc = x => (x >= 1 ? '+' : '') + ((x - 1) * 100).toFixed(0) + '%';
  const sus = typeof liveSuspects === 'function' ? liveSuspects() : [];
  for (const x of sus) if (want.has(x.sym) && !seen.has(x.sym)){ seen.add(x.sym); out.push(x.sym + ' ' + pc(x.r) + ' live against the last close'); }
  const liveSet = new Set((typeof LIVE_BAR !== 'undefined' && LIVE_BAR && LIVE_BAR.syms) || []);
  for (const sym of want){
    if (seen.has(sym)) continue;
    const s = (typeof SERIES !== 'undefined' && SERIES) ? SERIES[sym] : null; if (!s || !s.p) continue;
    const n = s.p.length - (liveSet.has(sym) ? 1 : 0); if (n < 2 || !(s.p[n - 2] > 0)) continue;
    if (s.d[n - 1] - s.d[n - 2] > 10) continue;                       // back from a long halt — not a one-day move
    const r = s.p[n - 1] / s.p[n - 2];
    if (r <= 0.67 || r >= 1.5){ seen.add(sym); out.push(sym + ' ' + pc(r) + ' on its last stored day'); }
  }
  return out;
}
const autoAt1445 = () => Math.floor((Date.now() + 330 * 60000) / 864e5) * 864e5 - 330 * 60000 + AUTO_SELL_FROM_S * 1000;   // today's 14:45:00 IST
async function autoRun(leg, opts){
  opts = opts || {}; const dry = !!opts.dry, RW = rebalWindow(), a = autoDoc();
  const out = { leg: leg, dry: dry, at: Date.now(), done: [], skipped: [], errors: [] };
  const fail = m => { out.errors.push(m); if (!dry) autoLog('Stopped: ' + m, 'bad'); return out; };
  if (!dry && !a.armed) return fail('not armed for the ' + RW.tlab + ' rebalance');
  if (!dry && leg === 'sell' && !RW.sellIn) return fail('today is not the sell day (' + RW.tlab + ')');
  if (!dry && leg === 'buy' && !RW.buyIn) return fail('today is not a buy day (' + RW.t1lab + ' to ' + RW.t3lab + ')');
  if (dry && !(leg === 'sell' ? RW.sellIn : RW.buyIn)) out.note = 'rehearsal — today is not the ' + leg + ' day, so this shows what would go out if it were';
  if (!Z.connected) return fail('Zerodha is not connected — log in to Kite');
  if (!dry && !cloudOn()) return fail('the cloud slicer is off');
  { const big = autoBigMoves(); if (big.length) return fail('unexplained big move, no split or bonus on record — ' + big.slice(0, 5).join('; ') + (big.length > 5 ? ' +' + (big.length - 5) + ' more' : '') + '. Nothing was sent; check the stock and place today\'s orders by hand if the move is real'); }
  if (!dry && leg === 'sell'){ const w = AUTO_SELL_FROM_S - istSecOf(Date.now());       // zba88: the robot is dispatched at 14:40 and gets ready; the first order waits for 14:45
    if (w > 0 && w <= 20 * 60){ autoLog('Sell leg ready — first orders at 2:45 pm, 10 parts to 3:15', 'i'); await autoSleep(w * 1000); } }
  const jobs = await autoJobs(), list = autoList(), gap = opts.gapMs != null ? opts.gapMs : AUTO_GAP_MS;
  const num = it => '#' + (favNumOf(it.cfg) || '?');
  let first = true;
  const pace = async () => { if (!first && !dry && gap > 0) await autoSleep(gap); first = false; };
  // 1. sells: T = the exits; T+1 = stragglers left over (judged on the official close screen)
  for (const it of list){
    const T = autoTodo(it); if (!T.todo.length) continue;
    if (!T.X.legOk){ out.skipped.push(num(it) + ' sell: ' + T.X.legMsg); continue; }
    if (autoJobFor(jobs, it.id, 'SELL', true)){ out.skipped.push(num(it) + ' sell: a sell basket is still running'); continue; }
    if (leg === 'sell' && (zbSoldSet().has(it.id) || autoJobFor(jobs, it.id, 'SELL'))){ out.skipped.push(num(it) + ' sell: already sent today'); continue; }
    await pace();
    const r = await sellBasketStart(it.id, dry ? { dry: true, autoPlan: leg === 'sell', at: autoAt1445() } : { auto: true, autoPlan: leg === 'sell' });
    if (r && r.err) out.errors.push(num(it) + ' sell: ' + r.err);
    else if (r && (r.sent || r.dry)) out.done.push({ id: it.id, num: num(it), side: 'SELL', stocks: dry ? r.orders.length : r.sent, slices: r.slices, orders: dry ? r.orders : undefined });
  }
  // 2. buys (T+1 to T+3): each strategy's ⚡ basket, sized by the frozen cash plan
  if (leg === 'buy'){
    const X = autoExcl();   // zba94: a strategy outside the plan's mix buys nothing
    for (const it of list){
      if (X.has(it.id)) continue;
      if (zbBoughtSet().has(it.id) || autoJobFor(jobs, it.id, 'BUY')){ out.skipped.push(num(it) + ' buy: already sent'); continue; }
      const b = autoBuyOrders(it);
      if (b.err){ autoClose(); out.errors.push(num(it) + ' buy: ' + b.err); continue; }
      if (!b.orders.length){ autoClose();                                          // nothing to buy (kept every stock, or it all moves in)
        /* zba47: a strategy whose buys all arrive by moves sends no basket — mark it done, or a later pass would re-size it at
           that moment's price and chase small top-ups for three days */
        if (!dry && b.moved && b.planned){ zbSetBought(it.id, true, {}); out.skipped.push(num(it) + ' buy: nothing to buy — it all moves in from another strategy (marked done)'); }
        continue; }
      if (!b.planned){ autoClose(); out.errors.push(num(it) + ' buy: no cash plan for these picks — not sized, left for you' + autoWhy(it)); continue; }
      if (dry){ autoClose(); out.done.push({ id: it.id, num: num(it), side: 'BUY', stocks: b.orders.length, orders: b.orders }); continue; }
      await pace();
      zBasketOpen(it.id);                                                          // fresh live prices at send time
      const r = await zbPlaceAll({ auto: true }); autoClose();
      if (r && r.err) out.errors.push(num(it) + ' buy: ' + r.err);
      else if (r && r.sent) out.done.push({ id: it.id, num: num(it), side: 'BUY', stocks: r.sent, slices: r.slices });
    }
  }
  if (!dry){
    autoLog((leg === 'sell' ? 'Sell leg: ' : 'Buy leg: ') + out.done.length + ' basket' + (out.done.length === 1 ? '' : 's') + ' sent' +
      (out.done.length ? ' (' + out.done.map(d => d.num + ' ' + d.side.toLowerCase()).join(', ') + ')' : '') +
      (out.errors.length ? ' · ' + out.errors.length + ' problem' + (out.errors.length === 1 ? '' : 's') + ': ' + out.errors.join('; ') : ''), out.errors.length ? 'warn' : 'ok');
    if (leg === 'buy'){   // every strategy that has something to buy is marked bought → the month is done: disarm
      const XL = autoExcl(), left = list.filter(it => !XL.has(it.id) && !zbBoughtSet().has(it.id) && (() => { const b = autoBuyOrders(it); autoClose(); return !b.err && b.orders.length; })());
      if (!left.length) autoSetArmed(false, 'All buys sent — the auto-pilot disarmed itself until you arm the next rebalance', zbRebKey());
    }
  }
  return out;
}
async function autoWatch(){
  const jobs = await autoJobs(), out = { at: Date.now(), jobs: [], captured: [] };
  for (const j of jobs){
    const it = uniqStrategies().find(x => jobSlug(x.id) === String(j.id).split('~')[0]);
    out.jobs.push({ num: it ? (favNumOf(it.cfg) || 0) : 0, side: j.side, status: j.status, i: j.i, n: j.n, failed: (j.failed || []).length,
                    open: (j.fill && j.fill.open) || 0, needsAuth: !!j.needsAuth });
    if (it && j.side === 'SELL' && j.status === 'done' && !proceedsOf(it.id)){ try { await captureProceeds(it.id, true); if (proceedsOf(it.id)) out.captured.push(it.id); } catch(e){} }
  }
  return out;
}
window.spAuto = { v: 1, status: autoStatus, prepare: autoPrepare, preview: autoPreview, run: autoRun, watch: autoWatch, log: autoLog, flush: () => zbaPush() };
/* ---- the auto-pilot box on the panel: state, Preview, Arm (two taps) / Disarm, the robot's last lines ---- */
var AUTO_PV = null;   // var: renderWizard can draw the box before this line runs
function renderAuto(){
  let box = $('spAutoBox');
  if (!box){ const wz = $('spWizard') || $('spChips'); if (!wz) return; box = document.createElement('div'); box.id = 'spAutoBox'; wz.insertAdjacentElement('beforebegin', box); }
  const RW = rebalWindow(), tg = autoTarget(), a = autoDocFor(tg.k), cur = autoDoc(), t = d => hhmm(new Date(d + 330 * 60000));
  const state = a.armed ? '<span class="tag keep">ARMED · ' + esc(tg.tlab) + '</span>' : '<span class="tag off">OFF</span>';
  const lg = (tg.k === cur.k ? a.log : (cur.log || []).concat(a.log || [])) || [];
  const lines = lg.slice().sort((x, y) => x.at - y.at).slice(-5).reverse().map(x => '<div class="sym">' + t(x.at) + ' · ' + esc(x.m) + '</div>').join('');
  let pv = '';
  if (AUTO_PV){ const P = AUTO_PV;
    pv = '<div class="khelp" style="margin-top:6px">Preview ' + (P.leg === 'buy' ? 'of the buy leg' : 'of the sell leg') + ((P.leg === 'sell' && !P.sellIn) || (P.leg === 'buy' && !P.buyIn) ? ' — a rehearsal: today is not that day, so this is what would go out if it were' : '') + ':</div>' +
      P.rows.map(r => '<div class="sym">#' + r.num + ' ' + (r.sells.length ? 'sell ' + r.sells.map(x => esc(x.sym) + ' ' + x.qty.toLocaleString('en-IN')).join(', ') : 'no sells') +
        ((r.moves || []).length ? ' · move ' + r.moves.map(x => esc(x.sym) + ' ' + x.qty.toLocaleString('en-IN') + ' \u2192 ' + esc(x.to)).join(', ') : '') +
        (P.leg === 'buy' ? ' · ' + (r.buys.length ? 'buy ' + r.buys.map(x => esc(x.sym) + ' ' + x.qty.toLocaleString('en-IN') + (x.product === 'CNC' ? ' (cash)' : '')).join(', ') : 'no buys') : '') +
        (r.note ? ' · <i>' + esc(r.note) + '</i>' : '') + '</div>').join(''); }
  box.innerHTML = '<div class="bal"><div class="bal-h"><b>Auto-pilot</b> ' + state + '<span class="sub">sells 14:45\u201315:15 in 10 parts on ' + esc(tg.tlab) + ' · buys from 09:30 in 10 parts on ' + esc(tg.t1lab) +
    ' · you still log in to Zerodha that morning</span><span class="go">' +
    '<button class="btn" id="spAutoPv">Preview</button> ' +
    (a.armed ? '<button class="btn" id="spAutoOff">Disarm</button>' : '<button class="btn on" id="spAutoArm">Arm for ' + esc(tg.tlab) + '</button>') + '</span></div>' +
    '<div class="khelp">When armed, a robot runs the same steps you do on this panel — live picks, the cash plan, each strategy’s sell basket on the sell day, then stragglers and each strategy’s buy basket next morning — and alerts your phone. Nothing is sent while it is OFF; it disarms itself after the buys.</div>' +
    (lines ? '<div style="margin-top:4px">' + lines + '</div>' : '') + pv + '</div>';
  const arm = $('spAutoArm');
  if (arm) arm.onclick = () => { if (arm.dataset.arm !== '1'){ arm.dataset.arm = '1'; arm.textContent = 'Confirm: arm the ' + tg.tlab + ' rebalance?';
      clearTimeout(renderAuto._t); renderAuto._t = setTimeout(renderAuto, 8000); return; }
    autoSetArmed(true, null, tg.k); ktoast('Auto-pilot armed for the ' + tg.tlab + ' rebalance', 4500); };
  const off = $('spAutoOff'); if (off) off.onclick = () => { autoSetArmed(false, null, tg.k); ktoast('Auto-pilot disarmed', 3000); };
  const pb = $('spAutoPv'); if (pb) pb.onclick = async () => { pb.disabled = true; pb.textContent = 'Working…';
    try { AUTO_PV = await autoPreview(RW.buyIn ? 'buy' : 'sell'); } catch(e){ ktoast('Preview failed: ' + (e && e.message || e), 5000); }
    renderAuto(); };
}
/* zba82 (user 27-Nov: "whenever I open the terminal it should replan on its own, instead of me clicking Re-plan"):
   once per panel open — wait for Zerodha, the strategy list and the books, load the picks, then run the cash plan
   silently. It only WRITES THE PLAN (no order leaves). It stands back where a silent re-plan could move a plan in use:
   · buy baskets of this rebalance have gone out  → the slots still to buy keep their size
   · buy leg, Swap exits only, sells done          → the buys go out on the sell day's plan (Re-plan stays a button)
   · buy leg (Sell all & re-enter), picks not the final T-close list → no silent plan on a live screen
   · sell day before the first sell, Rebalance picks selected → yesterday's screen never plans the sells
   · the auto-pilot's own headless page             → it loads and plans for itself
   The sell-day freeze stays cashPlanRun's own. window.__spOpenReplan = what it did, for checks. */
async function openReplan(){
  const R = window.__spOpenReplan = { at: Date.now(), did: '', why: '' }, stop = (why, msg) => { R.why = why; if (msg) ktoast(msg, 6000); renderCards(); };
  const hasBook = it => { const h = heldFor(it.cfg); return h && Array.isArray(h.rows); };
  const until = Date.now() + 90000;
  try { if (navigator.webdriver) return stop('robot'); } catch (e){}   // the auto-pilot's headless page plans for itself (autoRun)
  while (Date.now() < until && !(Z.connected && uniqStrategies().some(hasBook))) await new Promise(r => setTimeout(r, 1500));
  if (!Z.connected) return stop('zerodha-not-connected');
  await zbaPull();
  const books = uniqStrategies().filter(hasBook);
  if (!books.length) return stop('no-books');
  if (zbBoughtSet().size) return stop('buys-started');
  const RW = rebalWindow();
  if (RW.sellIn && !cpSellsStarted() && PICKMODE !== 'live') return stop('sell-day-not-live');
  { const P0 = cpDoc(); if (RW.buyIn && P0 && cpSellsStarted() && P0.mode !== 'all') return stop('buy-leg-plan-kept'); }   // Swap exits only: the buys go out on the sell day's plan
  if (CPL.busy) return stop('busy');
  const before = (cpDoc() || {}).at || 0, re0 = ((cpDoc() || {}).re || {}).at || 0;
  try {
    await loadAllPicks();
    const excl = new Set(cpExclIds(books, cpOpts()));
    for (const it of books){ if (!excl.has(it.id) && !(PICKS[it.id] && PICKS[it.id].rows)){ if (!await ensureEngine()) return stop('no-market-data'); await screenPick(it); } }   // zba80: Load picks covers the listed strategies only
    if (RW.buyIn && books.some(it => !excl.has(it.id) && !finalPicks(it))) return stop('buy-leg-not-final', 'Buy days: the plan was not redone on its own — the loaded picks are not the final ' + RW.tlab + ' close list');
    await cashPlanRun(true);
  } catch (e){ return stop('error: ' + (e && e.message || e)); }
  const P = cpDoc(), done = !!P && (P.at > before || ((P.re || {}).at || 0) > re0);
  R.did = done ? 'planned' : ''; R.why = done ? '' : 'plan-unchanged';
  if (done) ktoast(P.acct.short ? '\u26a0 Cash plan redone on opening: short ' + zinr(P.acct.short) : 'Cash plan redone on opening \u2014 cash ' + zinr(P.acct.spare), 5000);
  renderCards();
}
/* ---------- boot ---------- */
(async function boot(){
  const ch = $('spChips');
  if (ch) ch.onclick = e => { const b = e.target.closest('[data-spf]'); if (!b) return;
    const k = b.dataset.spf;
    if (k === 'fav'){ FAVONLY = true; SP_FILT = 'fav'; } else if (k === 'mix'){ FAVONLY = true; SP_FILT = ''; } else if (k === 'all'){ FAVONLY = false; SP_FILT = ''; } else SP_FILT = k;   // zba63: 'fav' now means the whole ★ set, past the plan's mix
    try { localStorage.setItem('sp_fav_only', FAVONLY ? '1' : '0'); } catch(e){}
    renderCards(); };
  const mb = $('spMode');
  if (mb) mb.onclick = () => pickModeSet(PICKMODE === 'live' ? 'reb' : 'live');
  try { if (!rebalWindow().in) PICKMODE = 'live'; } catch(e){}   // zba62/63 (user 11-Nov): outside a rebalance window the Buy side opens on Live picks — a saved 'reb' from the buy leg no longer pins it
  modeLabel();
  const sb2 = $('spSide');
  const sLbl = () => { if (sb2){ sb2.textContent = SIDE === 'sell' ? 'Sell side' : 'Buy side'; sb2.classList.toggle('on', SIDE === 'sell'); } };
  if (sb2) sb2.onclick = async () => {
    SIDE = SIDE === 'sell' ? 'buy' : 'sell'; sLbl(); renderCards();
    if (SIDE === 'sell'){ await feedPull(true); renderCards(); fetchLive(); }
  };
  sLbl();
  if (sb2 && !$('spCloud')){ const cb = document.createElement('button'); cb.id = 'spCloud'; cb.className = 'btn'; cb.style.marginLeft = '4px';
    cb.onclick = () => { try { localStorage.setItem('sw_cloud_slicer', cloudWanted() ? '0' : '1'); } catch(e){} cloudChip(); if (cloudWanted()) cloudProbe(true); };
    sb2.insertAdjacentElement('afterend', cb); cloudChip(); }
  if (!$('spWizardCss')){ const st = document.createElement('style'); st.id = 'spWizardCss';
    st.textContent = '.wz .wz-row{display:flex;align-items:center;gap:8px;padding:5px 4px;border-top:1px solid color-mix(in srgb,currentColor 9%,transparent)}.wz .wz-ic{width:18px;text-align:center;font-weight:700;flex:none}.wz .wz-l{flex:1;min-width:0;font-size:12.5px;line-height:1.35}.wz .wz-b{margin-left:auto;white-space:nowrap;flex:none}.wz-ok .wz-ic{color:var(--up)}.wz-bad .wz-ic{color:var(--down)}.wz-warn .wz-ic{color:#c98500}.wz-info .wz-ic,.wz-off .wz-ic{opacity:.55}';
    document.head.appendChild(st); }
  document.addEventListener('click', e => { const b = e.target.closest('#spWizard [data-wz]'); if (b) wizardAct(b.dataset.wz); });
  loadHolidays();
  cloudLoop();
  document.addEventListener('visibilitychange', () => { if (!document.hidden){ cloudLoop(true); zbaPull(); } });   // a phone opened mid-basket updates at once (zba41: and takes the newest synced plan)
  renderCards();
  refreshFavsFromSettings();
  zbaPull();   // synced \u20b9 amounts (token-gated row) \u2014 lands before any basket dialog opens
  feedPull();  // per-strategy held quantities \u2014 the sell view + engine-sized buys read these
  if (window.btSync){ try { await btSync.pullStrategies(); renderCards(); } catch(e){} }
  openReplan();   // zba82
})();
  };
})();