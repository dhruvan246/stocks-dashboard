/* Stock Screener add-on (runbook §214j). One global: SWSCR.
   - merge(DATA): adds this site's own ratios (docs/screener_extra.json, built by scripts/build_screener_extra.py)
     to the base file's stocks by symbol, and hides any listed ratio that no stock has a value for.
   - pass(stock,row): one criterion. A row compares a ratio with a number (row.value) or with ANOTHER ratio (row.vs).
   - PRESETS: ready-made screens. Loaded by screener-builder.html, screener.html and screener-my-screens.html. */
(function () {
  'use strict';
  var BASE_KEYS = {};          // ratios that came with the base file: the only ones a backtest has history for
  var INFO = { asof: null, added: 0, hidden: [] };

  function isNum(v) { return typeof v === 'number' && isFinite(v); }

  function valid(r) {
    if (!r || !r.metric) return false;
    if (r.vs) return true;
    return r.value !== '' && r.value !== null && r.value !== undefined && !isNaN(parseFloat(r.value));
  }

  function pass(s, r) {
    var v = s[r.metric];
    if (!isNum(v)) return false;
    var x = r.vs ? s[r.vs] : parseFloat(r.value);
    if (!isNum(x)) return false;
    switch (r.op) {
      case '>':  return v > x;
      case '>=': return v >= x;
      case '<':  return v < x;
      case '<=': return v <= x;
      case '=':  return Math.abs(v - x) < 1e-9;
      case '!=': return Math.abs(v - x) >= 1e-9;
      default:   return false;
    }
  }

  /* Rows are folded left to right, exactly as the pages always did: (((r1 j2 r2) j3 r3) …). */
  function matchAll(s, rows) {
    if (!rows.length) return false;
    var res = true;
    for (var i = 0; i < rows.length; i++) {
      var p = pass(s, rows[i]);
      if (i === 0) res = p; else if (rows[i].join === 'OR') res = res || p; else res = res && p;
    }
    return res;
  }

  function usedKeys(rows) {
    var out = [];
    (rows || []).forEach(function (r) {
      if (r.metric && out.indexOf(r.metric) < 0) out.push(r.metric);
      if (r.vs && out.indexOf(r.vs) < 0) out.push(r.vs);
    });
    return out;
  }

  /* What a criterion compares against, as text: the number, or the other ratio's label. */
  function rhsText(r, labelOf) { return r.vs ? labelOf(r.vs) : String(r.value); }

  /* A backtest replays the base file's history, which holds neither the own-data ratios nor ratio-vs-ratio rows. */
  function canBacktest(rows) {
    return (rows || []).every(function (r) { return !r.vs && BASE_KEYS[r.metric]; });
  }

  function merge(DATA) {
    (DATA.metrics || []).forEach(function (m) { BASE_KEYS[m.key] = 1; });
    return fetch('./screener_extra.json', { cache: 'no-store' })
      .then(function (r) { return r.ok ? r.json() : null; })
      .catch(function () { return null; })
      .then(function (X) {
        if (X && X.stocks && Array.isArray(X.metrics)) {
          var have = {};
          (DATA.metrics || []).forEach(function (m) { have[m.key] = 1; });
          (DATA.stocks || []).forEach(function (s) {
            var e = X.stocks[s.symbol];
            if (!e) return;
            for (var k in e) if (!(k in s) && isNum(e[k])) s[k] = e[k];
          });
          X.metrics.forEach(function (m) {
            if (m && m.key && !have[m.key]) { DATA.metrics.push(m); INFO.added++; }
          });
          INFO.asof = X.asof || null;
        }
        // a listed ratio with no value for any stock can only ever return nothing: leave it out of the pickers
        var live = {};
        (DATA.stocks || []).forEach(function (s) { for (var k in s) if (isNum(s[k])) live[k] = 1; });
        DATA.metrics = (DATA.metrics || []).filter(function (m) {
          if (live[m.key]) return true;
          INFO.hidden.push(m.label || m.key);
          return false;
        });
        return INFO;
      });
  }

  function R(metric, op, value, join) { return { metric: metric, op: op, value: String(value), join: join || 'AND' }; }
  function V(metric, op, vs, join) { return { metric: metric, op: op, value: '', vs: vs, join: join || 'AND' }; }

  /* The 28 of NSE Market Lens's 37 preset screens (read 2026-12-28) that these ratios can express, with NSE's own
     thresholds. Left out: 8 that need dividend payout / cover, price-to-book, profit before tax or price bands, and
     "Low Market Cap + 52W Breakout" (market cap under ₹500 cr never occurs inside the Nifty 500). */
  var PRESETS = [
    { g: 'Growth at a discount', n: 'Low Price + High EPS', d: 'Price under ₹100 with EPS above ₹20.',
      rows: [R('close', '<', 100), R('eps_ttm', '>', 20)] },
    { g: 'Growth at a discount', n: 'High Promoter Holding + High EPS', d: 'Promoters own over 51% and EPS is above ₹30.',
      rows: [R('promoter_pct', '>', 51), R('eps_ttm', '>', 30)] },
    { g: 'Income + safety', n: 'High Dividend Yield + High Promoter Holding', d: 'Yield above 4% and promoters own over 60%.',
      rows: [R('dividend_yield_pct', '>', 4), R('promoter_pct', '>', 60)] },
    { g: 'Income + safety', n: 'High Dividend Yield + Low P/E', d: 'Yield above 4% with P/E under 20.',
      rows: [R('dividend_yield_pct', '>', 4), R('pe_ttm', '<', 20)] },
    { g: 'Income + safety', n: 'Momentum + Low Float', d: 'Over 30 lakh shares traded, under 20% held outside promoters, price above its 200-day average.',
      rows: [R('vol_lakh', '>', 30), R('nonprom_pct', '<', 20), V('close', '>', 'dma200')] },
    { g: 'Highs, lows and crossovers', n: '52-Week High', d: 'Closed at or above its 52-week high, market cap over ₹1,000 cr.',
      rows: [V('close', '>=', 'hi52'), R('market_cap_cr', '>', 1000)] },
    { g: 'Highs, lows and crossovers', n: '52-Week Low', d: 'Closed at or below its 52-week low, market cap over ₹1,000 cr.',
      rows: [V('close', '<=', 'lo52'), R('market_cap_cr', '>', 1000)] },
    { g: 'Highs, lows and crossovers', n: 'All-Time High', d: 'Closed at or above its all-time high, market cap over ₹1,000 cr.',
      rows: [V('close', '>=', 'ath'), R('market_cap_cr', '>', 1000)] },
    { g: 'Highs, lows and crossovers', n: 'All-Time Low', d: 'Closed at or below its all-time low, market cap over ₹1,000 cr.',
      rows: [V('close', '<=', 'atl'), R('market_cap_cr', '>', 1000)] },
    { g: 'Highs, lows and crossovers', n: 'Golden Cross', d: '50-day average above the 200-day average, market cap over ₹1,000 cr.',
      rows: [V('dma50', '>', 'dma200'), R('market_cap_cr', '>', 1000)] },
    { g: 'Highs, lows and crossovers', n: 'Death Cross', d: '50-day average below the 200-day average, market cap over ₹1,000 cr.',
      rows: [V('dma50', '<', 'dma200'), R('market_cap_cr', '>', 1000)] },
    { g: 'Momentum + breakout', n: 'Pullback (Trend Continuation)', d: 'Price above its 200-day average and above the day\'s VWAP, over 15 lakh shares traded.',
      rows: [V('close', '>', 'dma200'), V('close', '>', 'vwap'), R('vol_lakh', '>', 15)] },
    { g: 'Momentum + breakout', n: 'High Return Over 1 Month + High Volume', d: 'Up over 10% in a month with over 10 lakh shares traded. (NSE\'s own volume threshold is unclear; 10 lakh is used here.)',
      rows: [R('ret_1m', '>', 10), R('vol_lakh', '>', 10)] },
    { g: 'Momentum + breakout', n: 'Low Debt + High Return Over 1 Year', d: 'Debt ratio under 0.5 and up over 30% in a year.',
      rows: [R('debt_to_equity', '<', 0.5), R('ret_1y', '>', 30)] },
    { g: 'Momentum + breakout', n: 'High EPS + High Return Over 3 Years', d: 'EPS above ₹25 and up over 25% in three years.',
      rows: [R('eps_ttm', '>', 25), R('ret_3y', '>', 25)] },
    { g: 'Momentum + breakout', n: 'High Volume + High Return Over 1 Year', d: 'Over 10 lakh shares traded and up over 25% in a year.',
      rows: [R('vol_lakh', '>', 10), R('ret_1y', '>', 25)] },
    { g: 'Momentum + breakout', n: 'High Return Over 5 Years + Low Volatility', d: 'Up over 25% in five years. (NSE\'s volatility limit of 1000 excludes nothing; it is kept as NSE has it.)',
      rows: [R('ret_5y', '>', 25), R('volat_a', '<', 1000)] },
    { g: 'Quality + safety', n: 'High Dividend Yield + High Return Over 1 Year', d: 'Yield above 5% and up over 15% in a year.',
      rows: [R('dividend_yield_pct', '>', 5), R('ret_1y', '>', 15)] },
    { g: 'Quality + safety', n: 'Blue Chips + Low Volatility', d: 'Annualised volatility under 20%, market cap over ₹1,000 cr, price above the day\'s VWAP.',
      rows: [R('volat_a', '<', 20), R('market_cap_cr', '>', 1000), V('close', '>', 'vwap')] },
    { g: 'Quality + safety', n: 'High Public Holding + High Profits', d: 'Net profit over ₹2 cr, debt ratio under 0.5, over 25% held outside promoters.',
      rows: [R('np_ttm_cr', '>', 2), R('debt_to_equity', '<', 0.5), R('nonprom_pct', '>', 25)] },
    { g: 'Quality + safety', n: 'High Promoter Holding + High Return Over 3 Years', d: 'Promoters own over 60% and the stock is up over 30% in three years.',
      rows: [R('promoter_pct', '>', 60), R('ret_3y', '>', 30)] },
    { g: 'Quality + safety', n: 'High Promoter Holding + Low Debt', d: 'Promoters own over 50% and the debt ratio is under 0.5.',
      rows: [R('promoter_pct', '>', 50), R('debt_to_equity', '<', 0.5)] },
    { g: 'Quality + safety', n: 'Low Debt + High Net Profit', d: 'Debt ratio under 0.5 and net profit over ₹1 cr.',
      rows: [R('debt_to_equity', '<', 0.5), R('np_ttm_cr', '>', 1)] },
    { g: 'Quality + safety', n: 'High Volume + Low Volatility', d: 'Over 10 lakh shares traded, market cap over ₹500 cr, daily volatility under 3%.',
      rows: [R('vol_lakh', '>', 10), R('market_cap_cr', '>', 500), R('volat_d', '<', 3)] },
    { g: 'Quality + safety', n: 'High EPS + Low Volatility', d: 'EPS above ₹30 with daily volatility under 15%.',
      rows: [R('eps_ttm', '>', 30), R('volat_d', '<', 15)] },
    { g: 'Value growth', n: 'High EPS + High Return Over 5 Years', d: 'EPS above ₹30 and up over 30% in five years.',
      rows: [R('eps_ttm', '>', 30), R('ret_5y', '>', 30)] },
    { g: 'Value growth', n: 'Low P/E + High Return Over 1 Year', d: 'P/E under 15 and up over 30% in a year.',
      rows: [R('pe_ttm', '<', 15), R('ret_1y', '>', 30)] },
    { g: 'Value growth', n: 'High EPS + Low P/E', d: 'EPS above ₹30 with P/E under 15.',
      rows: [R('eps_ttm', '>', 30), R('pe_ttm', '<', 15)] }
  ];

  window.SWSCR = { merge: merge, pass: pass, matchAll: matchAll, valid: valid, usedKeys: usedKeys, rhsText: rhsText,
                   canBacktest: canBacktest, PRESETS: PRESETS, info: INFO };
})();
