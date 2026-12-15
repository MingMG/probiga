/* 今天看什么：把研究票池、策略候选、AI 建议、聚宽选股合成一张按股票去重的表，并标出真实持仓。
 * 只读页面，不产生任何委托。各来源的完整页面仍在原 tab id 下（daily-pool / trading-v3-candidates / recommended / jq-picks）。
 */
(function (root) {
    'use strict';

    var SOURCES = [
        { key: 'relay', label: '首板进攻策略' },
        { key: 'coil', label: '低位吸筹策略' },
        { key: 'pool', label: '研究票池' },
        { key: 'strat', label: '策略选出' },
        { key: 'ai', label: 'AI 建议' },
        { key: 'jq', label: '聚宽' }
    ];
    var REGIME_LABELS = {
        TREND_UP: '趋势向上', THEME_ROTATION: '题材轮动', RANGE: '区间震荡',
        PANIC_RECOVERY: '恐慌修复', RISK_OFF: '风险收缩', DATA_BLOCKED: '数据未就绪'
    };
    // shortcut: only the first 5 JoinQuant strategies are merged, raise if more strategies are synced.
    var JQ_STRATEGY_LIMIT = 5;
    var QUOTE_BATCH = 80;

    var state = { seq: 0, container: null, opts: null, data: null, filter: defaultFilter() };

    function defaultFilter() {
        return { src: 'all', held: '', cnt: 0, sec: '', chg: '', sort: 'cnt' };
    }
    function esc(value) {
        return String(value == null ? '' : value)
            .replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;')
            .replace(/"/g, '&quot;').replace(/'/g, '&#39;');
    }
    function code6(value) {
        var c = String(value == null ? '' : value).split('.')[0].trim();
        return /^\d{6}$/.test(c) && c !== '000000' ? c : '';
    }
    function num(value) {
        if (value == null || value === '') return null;
        var n = Number(value);
        return isFinite(n) ? n : null;
    }
    function errText(err) {
        return String((err && err.message) || err || '读取失败');
    }

    /* ---------- 各来源 → 统一行 {code, name, reason, sector} ---------- */
    function extractPool(res) {
        if (!res || res.error && !(res.data || []).length || res.status && res.status !== 'ok') {
            return { error: (res && res.error) || '研究票池暂不可用', rows: [] };
        }
        var rows = (res.data || []).filter(function (r) { return r && r.source === 'daily_pool'; }).map(function (r) {
            var card = r.decision_card || {};
            return { code: r.stock_code, name: r.stock_name, reason: (card.logic && card.logic.summary) || r.reason || '' };
        });
        return { rows: rows, date: res.selected_date || '' };
    }
    function extractOffensive(res) {
        if (!res || res.error || (res.status && res.status !== 'ok')) {
            return { rows: [], date: '' };
        }
        var rows = (res.validated_strategy_pool || []).filter(function (r) {
            return r && r.source === 'midcap_first_board_relay' && String(r.status || '') === 'PUBLISHED';
        }).map(function (r) {
            var p = r.payload || {};
            return {
                code: r.stock_code,
                name: r.stock_name,
                sector: p.industry_name || '',
                reason: r.reason || '中小盘非一字首板温和接力（2026样本外+11.50%）'
            };
        });
        return { rows: rows, date: res.selected_date || '' };
    }
    function extractValidated(res) {
        if (!res || res.error || (res.status && res.status !== 'ok')) {
            return { rows: [], date: '' };
        }
        var rows = (res.validated_strategy_pool || []).filter(function (r) {
            return r && r.source === 'low_chase_coil_flow' && String(r.status || '') === 'PUBLISHED';
        }).map(function (r) {
            return {
                code: r.stock_code,
                name: r.stock_name,
                reason: r.reason || '低位温和吸筹主升（2026样本外+1.25%）'
            };
        });
        return { rows: rows, date: res.selected_date || '' };
    }
    function extractTactical(quantRes) {
        var item = quantRes && Array.isArray(quantRes.data) && quantRes.data.length ? quantRes.data[0] : null;
        if (!item) return null;
        var fv = item.factor_validation_json || {};
        if (typeof fv === 'string') {
            try { fv = JSON.parse(fv); } catch (e) { fv = {}; }
        }
        var tr = fv && fv.tactical_review;
        if (!tr || tr.status !== 'READY') return null;
        var vet = tr.strategy_vetting || {};
        var byCode = Object.create(null);
        (vet.approved_executable || []).forEach(function (x) {
            var c = code6(x && x.stock_code);
            if (c) byCode[c] = { status: 'approved', rank: 0, label: '✅ 复盘通过', plan: x.position_plan || '', trigger: x.trigger_condition || '', stop: x.invalidation_condition || '', reason: x.logic_price_match || '' };
        });
        (vet.watch_only_overflow || []).forEach(function (x) {
            var c = code6(x && x.stock_code);
            if (c && !byCode[c]) byCode[c] = { status: 'overflow', rank: 1, label: '🕒 替补', plan: x.position_plan || '', trigger: x.trigger_condition || '', reason: x.logic_price_match || '' };
        });
        (vet.vetoed_by_review || []).forEach(function (x) {
            var c = code6(x && x.stock_code);
            if (c && !byCode[c]) byCode[c] = { status: 'vetoed', rank: 3, label: '🚫 已否决', plan: '0 元', reason: x.veto_reason || '' };
        });
        return {
            reviewDate: tr.review_date || item.review_date || '',
            regimeLabel: (tr.market_regime && tr.market_regime.regime_label) || '',
            slotBudget: vet.slot_budget || {},
            approved: vet.approved_executable || [],
            overflow: vet.watch_only_overflow || [],
            vetoed: vet.vetoed_by_review || [],
            btWatchCount: ((tr.ecology_scouting || {}).backtest_failed_watch || []).length,
            byCode: byCode
        };
    }
    function extractStrategy(envelope, tradeDate, poolTruth) {
        var data = envelope && envelope.data && !Array.isArray(envelope.data) ? envelope.data : null;
        if (!data) return { error: (envelope && (envelope.error || envelope.detail)) || '策略结果暂不可用', rows: [] };
        var truth = typeof poolTruth === 'function' ? poolTruth(data, tradeDate, tradeDate) : { ready: true };
        // Candidates of an unverified or stale run are not today's picks; report why instead of listing them.
        if (!truth || !truth.ready) return { error: (truth && truth.reason) || '策略结果未就绪', rows: [], date: data.trade_date || '' };
        var rows = (data.items || []).filter(function (r) { return r && r.is_strategy_candidate === true; }).map(function (r) {
            var plan = r.action_plan || {};
            var features = r.features || {};
            return {
                code: r.stock_code,
                name: r.stock_name,
                reason: plan.label || (r.reasons || [])[0] || '',
                sector: features.theme_name || ''
            };
        });
        return { rows: rows, date: data.trade_date || '' };
    }
    function extractAi(res) {
        if (!res || res.error) return { error: (res && res.error) || 'AI 建议暂不可用', rows: [] };
        var rows = (res.data || []).map(function (r) {
            return { code: r.stock_code, name: r.short_name, reason: r.recommend_reason || r.reason || '' };
        });
        return { rows: rows, date: res.date || '' };
    }
    function extractJq(results) {
        var rows = [], dates = [], errors = [];
        (results || []).forEach(function (res) {
            if (!res || res.error) { errors.push((res && res.error) || '读取失败'); return; }
            if (res.date && dates.indexOf(res.date) < 0) dates.push(res.date);
            (res.picks || []).forEach(function (p) {
                rows.push({ code: p.stock_code, name: p.short_name, reason: (res.strategy_name ? res.strategy_name + '：' : '') + (p.reason || '') });
            });
        });
        if (!rows.length && errors.length) return { error: errors[0], rows: [] };
        return { rows: rows, date: dates.join(' / ') };
    }

    /* ---------- 合并与筛选（纯函数，便于测试） ---------- */
    function mergeRows(sources, holdings) {
        var byCode = Object.create(null), order = [];
        SOURCES.forEach(function (s) {
            ((sources[s.key] || {}).rows || []).forEach(function (r) {
                var c = code6(r.code);
                if (!c) return;
                var m = byCode[c];
                if (!m) {
                    m = byCode[c] = { code: c, name: '', src: [], reasons: [], sector: '', held: false };
                    order.push(m);
                }
                if (m.src.indexOf(s.key) < 0) m.src.push(s.key);
                if (r.reason && m.reasons.length < 3 && m.reasons.indexOf(r.reason) < 0) m.reasons.push(r.reason);
                if (!m.sector && r.sector) m.sector = r.sector;
                if (!m.name && r.name) m.name = r.name;
            });
        });
        var heldByCode = Object.create(null);
        (holdings || []).forEach(function (h) { var c = code6(h.stock_code); if (c) heldByCode[c] = h; });
        order.forEach(function (m) {
            var h = heldByCode[m.code];
            m.held = !!h;
            if (h && !m.sector) m.sector = h.industry_name || '';
            if (!m.name) m.name = (h && (h.display_name || h.short_name)) || m.code;
        });
        return order;
    }
    function filterRows(rows, f, quotes) {
        quotes = quotes || {};
        function chg(r) { var q = quotes[r.code]; return q ? num(q.change_pct) : null; }
        return rows.filter(function (r) {
            if (f.src !== 'all' && r.src.indexOf(f.src) < 0) return false;
            if (f.held === 'y' && !r.held) return false;
            if (f.held === 'n' && r.held) return false;
            if (r.src.length < (Number(f.cnt) || 0)) return false;
            if (f.sec && r.sector !== f.sec) return false;
            var c = chg(r);
            if (f.chg === 'up' && !(c > 0)) return false;
            if (f.chg === 'down' && !(c < 0)) return false;
            return true;
        }).sort(function (a, b) {
            var ca = chg(a), cb = chg(b);
            if (f.sort === 'chg') return (cb == null ? -Infinity : cb) - (ca == null ? -Infinity : ca);
            var va = a.vetting ? a.vetting.rank : 2;
            var vb = b.vetting ? b.vetting.rank : 2;
            if (va !== vb) return va - vb;
            return b.src.length - a.src.length || (cb == null ? -Infinity : cb) - (ca == null ? -Infinity : ca);
        });
    }

    /* ---------- 读取 ---------- */
    function settle(promise, timeoutLabel) {
        return promise.then(function (v) { return v; }, function (e) { return { error: (timeoutLabel ? timeoutLabel + '：' : '') + errText(e) }; });
    }
    function fetchJq(request) {
        return settle(request('/api/strategy/picks/list', 15000)).then(function (meta) {
            if (meta.error) return [meta];
            var names = (meta.strategies || []).map(function (s) { return s.strategy_name; }).filter(Boolean).slice(0, JQ_STRATEGY_LIMIT);
            if (!names.length) return [];
            return Promise.all(names.map(function (name) {
                return settle(request('/api/strategy/picks/data?strategy_name=' + encodeURIComponent(name), 15000));
            }));
        });
    }
    function fetchQuotes(request, codes) {
        var batches = [];
        for (var i = 0; i < codes.length; i += QUOTE_BATCH) batches.push(codes.slice(i, i + QUOTE_BATCH));
        return Promise.all(batches.map(function (batch) {
            return settle(request('/api/hot-data/stock-sparklines?codes=' + encodeURIComponent(batch.join(',')), 15000));
        })).then(function (parts) {
            var items = {}, dates = {};
            parts.forEach(function (p) {
                Object.keys((p && p.items) || {}).forEach(function (k) {
                    var it = p.items[k];
                    if (!it) return;
                    items[k] = it;
                    if (it.trade_date) dates[it.trade_date] = (dates[it.trade_date] || 0) + 1;
                });
            });
            var tradeDate = Object.keys(dates).sort(function (a, b) { return dates[b] - dates[a]; })[0] || '';
            return { items: items, tradeDate: tradeDate };
        });
    }

    function load(container, opts) {
        var seq = ++state.seq;
        state.container = container;
        state.opts = opts;
        var request = opts.request, tradeDate = opts.tradeDate || '';
        bindEvents(container);
        if (!state.data) container.innerHTML = '<div class="loading">正在汇总今天值得看的股票…</div>';
        if (opts.status) opts.status('正在汇总今天看什么…');
        var dateQs = encodeURIComponent(tradeDate);
        return Promise.all([
            settle(request('/api/v3/overview?compact=true&trade_date=' + dateQs, 20000)),
            settle(request('/api/screener/candidates?daily_pool_date=current', 20000)),
            settle(request('/api/v3/stock-pool?trade_date=' + dateQs, 20000)),
            settle(request('/api/hot-data/recommended-stocks?trade_date=' + dateQs, 30000)),
            fetchJq(request),
            settle(request('/api/portfolio/list', 15000)),
            settle(request('/api/hot-data/daily-review/quant', 15000)),
            settle(request('/api/v3/paper-ledger', 15000))
        ]).then(function (r) {
            if (seq !== state.seq) return;
            var sources = {
                relay: extractOffensive(r[1]),
                coil: extractValidated(r[1]),
                pool: extractPool(r[1]),
                strat: extractStrategy(r[2], tradeDate, opts.poolTruth),
                ai: extractAi(r[3]),
                jq: extractJq(r[4])
            };
            var tactical = extractTactical(r[6]);
            var paperData = (r[7] && !r[7].error && r[7].data) ? r[7].data : null;
            var portfolio = r[5] || {};
            var portfolioOk = !portfolio.error && Array.isArray(portfolio.data);
            var holdings = portfolioOk ? portfolio.data.filter(function (h) { return Number(h && h.shares || 0) > 0; }) : [];
            var risks = portfolioOk && typeof opts.holdingRisks === 'function' ? opts.holdingRisks(portfolio).holdingRisks : [];
            var rows = mergeRows(sources, holdings);
            if (tactical && tactical.byCode) {
                rows.forEach(function (m) {
                    var v = tactical.byCode[m.code];
                    if (v) m.vetting = v;
                });
            }
            state.data = {
                tradeDate: tradeDate, overview: r[0], sources: sources, rows: rows, quotes: {}, quoteDate: '',
                tactical: tactical, paper: paperData,
                portfolio: { ok: portfolioOk, error: portfolio.error || '', holdings: holdings, risks: risks }
            };
            render();
            return fetchQuotes(request, rows.map(function (m) { return m.code; })).then(function (q) {
                if (seq !== state.seq) return;
                state.data.quotes = q.items;
                state.data.quoteDate = q.tradeDate;
                renderTable();
                if (opts.status) opts.status('今天看什么已更新');
            });
        }).catch(function (e) {
            if (seq !== state.seq) return;
            container.innerHTML = '<div class="loading">汇总失败：' + esc(errText(e)) + '</div>';
            if (opts.status) opts.status('今天看什么读取失败', true);
        });
    }

    /* ---------- 渲染 ---------- */
    function conclusionHtml(d) {
        var env = d.overview || {};
        var run = (env.data && env.data.run) || null;
        var tac = d.tactical || null;
        var paper = d.paper || null;
        var multi = d.rows.filter(function (m) { return m.src.length >= 2; }).length;
        var h = '<section class="st-card st-conclusion"><div class="st-kicker">今日结论（策略池 × 复盘排雷 × 模拟盘）</div>';
        if (tac) {
            var appText = tac.approved.length
                ? tac.approved.map(function (x) { return x.short_name + '(' + x.stock_code + ') ' + (x.position_plan || ''); }).join('；')
                : '今日无通过审查的可执行单';
            h += '<div class="st-headline">' + esc(tac.regimeLabel || '结构分化') + '｜✅ 复盘通过：' + esc(appText) + '</div>';
            h += '<div class="st-muted">硬卡名额：' + esc((tac.slotBudget && tac.slotBudget.reason) || '最多 2 只')
                + '｜替补 ' + tac.overflow.length + ' 只｜已否决 ' + tac.vetoed.length + ' 只'
                + (tac.btWatchCount ? '｜回测失败短线已硬拦截 ' + tac.btWatchCount + ' 条（禁买）' : '') + '</div>';
        } else if (!run) {
            h += '<div class="st-headline">今日策略结论暂不可用</div><div class="st-muted">' + esc(env.error || '没有可用的决策批次') + '，下面的股票仍按各来源实际结果列出。</div>';
        } else {
            var regimeCode = run.dominant_regime || (run.regime && run.regime.dominant_state) || '';
            var regime = REGIME_LABELS[regimeCode] || regimeCode || '未知';
            var cap = num(run.risk_asset_cap != null ? run.risk_asset_cap : run.regime && run.regime.risk_asset_cap);
            var capText = cap == null ? '未给出' : Math.round(cap * 100) + '%';
            h += '<div class="st-headline">市场状态「' + esc(regime) + '」，建议仓位不超过 ' + esc(capText) + '</div>';
        }
        if (paper) {
            var pSum = paper.summary || {};
            var pCash = num(pSum.canonical_cash_balance != null ? pSum.canonical_cash_balance : (pSum.cash_balance != null ? pSum.cash_balance : (paper.account && paper.account.cash_balance)));
            var pPos = pSum.v2_position_count != null ? Number(pSum.v2_position_count) : (paper.positions || []).length;
            var activeOrders = (paper.orders || []).filter(function (o) {
                var st = String((o && o.status) || '').toUpperCase();
                var srcOk = !o.ledger_source || o.ledger_source === 'V2_CANONICAL';
                return srcOk && (st === 'RISK_APPROVED' || st === 'QUEUED' || st === 'PARTIALLY_FILLED');
            });
            var ordTxt = activeOrders.length
                ? activeOrders.slice(0, 4).map(function (o) {
                    var amt = num(o.limit_price) != null && num(o.quantity) != null ? ((Number(o.limit_price) * Number(o.quantity)) / 10000).toFixed(2) + '万' : '';
                    return esc(o.stock_code) + ' ' + esc(o.side) + (amt ? ' 约' + amt : '') + '（' + esc(o.quantity) + '股@' + esc(o.limit_price) + '）';
                }).join('、')
                : '当前无活动挂单';
            h += '<div style="margin-top:8px;padding:7px 10px;border-radius:6px;background:rgba(15,23,42,0.55);border:1px solid #334155;font-size:12px;color:#cbd5e1">'
                + '<b>🤖 20万模拟盘（paper-main-v2）</b>：可用 <b>' + (pCash != null ? (pCash / 10000).toFixed(2) + '万' : '—') + '</b>'
                + '｜持仓 <b>' + pPos + '</b> 只｜有效挂单 <b>' + activeOrders.length + '</b> 笔：' + ordTxt + '</div>';
        }
        h += '<div class="st-stats">'
            + '<span>共选出 <b>' + d.rows.length + '</b> 只</span>'
            + '<span>2 个以上来源同时选中 <b>' + multi + '</b> 只</span>'
            + (tac ? '<span>复盘数据日 <b>' + esc(tac.reviewDate) + '</b></span>' : (run ? '<span>决策数据日 <b>' + esc(run.trade_date || '-') + '</b></span>' : ''))
            + '</div></section>';
        return h;
    }
    function holdingsHtml(d) {
        var p = d.portfolio;
        var h = '<section class="st-card st-holdings"><span class="st-badge-soft">我的真实持仓</span>';
        if (!p.ok) {
            h += '<span class="st-warn">持仓读取失败，暂时不能标出哪些已持有：' + esc(p.error || '无数据') + '</span>';
        } else {
            var selected = d.rows.filter(function (m) { return m.held; }).length;
            h += '<span>持有 <b>' + p.holdings.length + '</b> 只</span><span>今天被选中 <b>' + selected + '</b> 只</span>';
            if (p.risks.length) {
                var names = p.risks.slice(0, 3).map(function (r) { return r.display_name || r.short_name || r.stock_code; }).join('、');
                h += '<span class="st-warn">⚠ ' + p.risks.length + ' 只有风险提示：' + esc(names) + (p.risks.length > 3 ? ' 等' : '') + '</span>';
            } else if (p.holdings.length) {
                h += '<span class="st-muted">持仓暂无风险提示</span>';
            }
        }
        h += '<button type="button" class="st-link" data-st-nav="portfolio">去持仓页看明细 →</button></section>';
        return h;
    }
    function sourceStatusHtml(d) {
        return '<div class="st-source-status">' + SOURCES.map(function (s) {
            var src = d.sources[s.key];
            var text = src.error ? '<span class="st-warn">' + esc(src.error) + '</span>' : src.rows.length + ' 只' + (src.date ? '（' + esc(src.date) + '）' : '');
            return '<span><b>' + esc(s.label) + '</b> ' + text + '</span>';
        }).join('') + '</div>';
    }
    function filtersHtml(d) {
        var f = state.filter;
        var sectors = [];
        d.rows.forEach(function (m) { if (m.sector && sectors.indexOf(m.sector) < 0) sectors.push(m.sector); });
        sectors.sort();
        if (f.sec && sectors.indexOf(f.sec) < 0) f.sec = '';
        function opt(value, label, current) { return '<option value="' + esc(value) + '"' + (String(current) === String(value) ? ' selected' : '') + '>' + esc(label) + '</option>'; }
        var chips = [{ key: 'all', label: '全部' }].concat(SOURCES).map(function (s) {
            return '<button type="button" class="st-chip' + (f.src === s.key ? ' active' : '') + '" data-st-src="' + s.key + '">' + esc(s.label) + '</button>';
        }).join('');
        return '<div class="st-chips">' + chips + '</div>'
            + '<div class="st-filters">'
            + '<select data-st-filter="held" aria-label="持仓">' + opt('', '持仓：全部', f.held) + opt('y', '只看已持有', f.held) + opt('n', '只看没持有', f.held) + '</select>'
            + '<select data-st-filter="cnt" aria-label="被选中次数">' + opt(0, '被选中：不限', f.cnt) + opt(2, '2 个来源以上', f.cnt) + opt(3, '3 个来源以上', f.cnt) + '</select>'
            + '<select data-st-filter="sec" aria-label="板块">' + opt('', '板块：不限', f.sec) + sectors.map(function (s) { return opt(s, s, f.sec); }).join('') + '</select>'
            + '<select data-st-filter="chg" aria-label="涨跌">' + opt('', '涨跌：不限', f.chg) + opt('up', '只看上涨', f.chg) + opt('down', '只看下跌', f.chg) + '</select>'
            + '<select data-st-filter="sort" aria-label="排序">' + opt('cnt', '排序：被选中次数', f.sort) + opt('chg', '排序：涨幅', f.sort) + '</select>'
            + '<button type="button" class="st-link" data-st-reset="1">清空条件</button>'
            + '<span class="st-count" data-st-count></span>'
            + '</div>';
    }
    function render() {
        var d = state.data, c = state.container;
        if (!d || !c) return;
        c.innerHTML = '<div class="st-page">' + conclusionHtml(d) + holdingsHtml(d) + sourceStatusHtml(d) + filtersHtml(d)
            + '<div class="st-table-wrap"><table class="st-table"><thead><tr><th>股票</th><th>板块/题材</th><th>来源</th><th>为什么选它</th><th class="st-num" data-st-chg-head>涨跌</th><th class="st-num">操作</th></tr></thead><tbody data-st-body></tbody></table></div>'
            + '<div class="st-muted st-foot">同一只股票被多个来源选中时只显示一行。仅供研究参考，不会自动下单。各来源的完整内容在上方「完整明细」里。</div></div>';
        renderTable();
    }
    function renderTable() {
        var d = state.data, c = state.container;
        if (!d || !c) return;
        var body = c.querySelector('[data-st-body]');
        if (!body) return;
        var labels = {};
        SOURCES.forEach(function (s) { labels[s.key] = s.label; });
        var list = filterRows(d.rows, state.filter, d.quotes);
        body.innerHTML = list.length ? list.map(function (m) {
            var q = d.quotes[m.code];
            var chg = q ? num(q.change_pct) : null;
            var chgCls = chg == null ? '' : chg > 0 ? 'red' : chg < 0 ? 'green' : 'gray';
            var reason = m.reasons.join('；');
            var v = m.vetting || null;
            var vetTag = '';
            if (v) {
                var vBg = v.status === 'approved' ? '#14532d' : (v.status === 'overflow' ? '#1e3a8a' : '#7f1d1d');
                var vFg = v.status === 'approved' ? '#86efac' : (v.status === 'overflow' ? '#93c5fd' : '#fecaca');
                vetTag = '<span style="display:inline-block;margin-left:4px;padding:1px 6px;border-radius:4px;font-size:11px;font-weight:600;background:' + vBg + ';color:' + vFg + '">' + esc(v.label) + '</span>';
                if (v.status === 'vetoed' && v.reason) reason = '【复盘否决】' + v.reason + (reason ? '｜' + reason : '');
                else if (v.status === 'approved' && v.plan) reason = '【' + v.plan + '】' + (v.trigger ? v.trigger + '｜' : '') + reason;
            }
            return '<tr>'
                + '<td><button type="button" class="st-stock" data-st-stock="' + m.code + '">' + esc(m.name) + ' <small>' + m.code + '</small></button>' + (m.held ? '<span class="st-held">已持有</span>' : '') + vetTag + '</td>'
                + '<td class="st-muted">' + esc(m.sector || '—') + '</td>'
                + '<td>' + m.src.map(function (k) { return '<span class="st-tag">' + esc(labels[k]) + '</span>'; }).join('') + '</td>'
                + '<td class="st-reason" title="' + esc(reason) + '">' + esc(reason || '—') + '</td>'
                + '<td class="st-num ' + chgCls + '">' + (chg == null ? '—' : (chg > 0 ? '+' : '') + chg.toFixed(2) + '%') + '</td>'
                + '<td class="st-num">' + (m.held
                    ? '<button type="button" class="st-link" data-st-nav="portfolio">看持仓</button>'
                    : '<button type="button" class="st-link" data-st-watch="' + m.code + '">加自选</button>') + '</td>'
                + '</tr>';
        }).join('') : '<tr><td colspan="6" class="st-empty">' + (d.rows.length ? '没有符合条件的股票' : '今天各来源都还没有选出股票') + '</td></tr>';
        var count = c.querySelector('[data-st-count]');
        if (count) count.textContent = '共 ' + list.length + ' 只';
        var head = c.querySelector('[data-st-chg-head]');
        if (head) head.textContent = d.quoteDate ? '涨跌（' + d.quoteDate + '）' : '涨跌';
        c.querySelectorAll('[data-st-src]').forEach(function (b) { b.classList.toggle('active', b.getAttribute('data-st-src') === state.filter.src); });
    }

    function bindEvents(container) {
        if (container._stBound) return;
        container._stBound = true;
        container.addEventListener('click', function (event) {
            var t = event.target.closest ? event.target.closest('button') : null;
            if (!t || !container.contains(t)) return;
            var opts = state.opts || {};
            if (t.hasAttribute('data-st-src')) { state.filter.src = t.getAttribute('data-st-src'); renderTable(); }
            else if (t.hasAttribute('data-st-reset')) { state.filter = defaultFilter(); render(); }
            else if (t.hasAttribute('data-st-nav') && opts.navigate) opts.navigate(t.getAttribute('data-st-nav'));
            else if (t.hasAttribute('data-st-stock') && opts.openStock) opts.openStock(t.getAttribute('data-st-stock'));
            else if (t.hasAttribute('data-st-watch') && typeof root.pfAddWithCode === 'function') root.pfAddWithCode(t.getAttribute('data-st-watch'));
        });
        container.addEventListener('change', function (event) {
            var key = event.target && event.target.getAttribute && event.target.getAttribute('data-st-filter');
            if (!key) return;
            state.filter[key] = key === 'cnt' ? Number(event.target.value) || 0 : event.target.value;
            renderTable();
        });
    }

    var api = {
        load: load,
        mergeRows: mergeRows,
        filterRows: filterRows,
        extractPool: extractPool,
        extractOffensive: extractOffensive,
        extractValidated: extractValidated,
        extractTactical: extractTactical,
        extractStrategy: extractStrategy,
        extractAi: extractAi,
        extractJq: extractJq
    };
    if (typeof module !== 'undefined' && module.exports) module.exports = api;
    if (root) root.StrategyToday = api;
})(typeof window !== 'undefined' ? window : globalThis);
