/* 今天看什么：把研究票池、策略候选、AI 建议、聚宽选股合成一张按股票去重的表，并标出真实持仓。
 * 只读页面，不产生任何委托。各来源的完整页面仍在原 tab id 下（daily-pool / trading-v3-candidates / recommended / jq-picks）。
 */
(function (root) {
    'use strict';

    var SOURCES = [
        { key: 'cockpit_a', label: '统一四赛道·短线/主线' },
        { key: 'cockpit_b', label: '统一四赛道·波段/主升浪' },
        { key: 'relay', label: '短线观察·首板' },
        { key: 'coil', label: '低位吸筹策略' },
        { key: 'pool', label: '研究票池' },
        { key: 'strat', label: '策略选出' },
        { key: 'ai', label: 'AI 建议' }
    ];
    var REGIME_LABELS = {
        TREND_UP: '趋势向上', THEME_ROTATION: '题材轮动', RANGE: '区间震荡',
        PANIC_RECOVERY: '恐慌修复', RISK_OFF: '风险收缩', DATA_BLOCKED: '数据未就绪'
    };
    // shortcut: only the first 5 JoinQuant strategies are merged, raise if more strategies are synced.
    var JQ_STRATEGY_LIMIT = 5;
    var QUOTE_BATCH = 80;

    var state = { seq: 0, container: null, opts: null, data: null, stage: 'close', filter: defaultFilter() };

    function defaultFilter() {
        return { src: 'all', held: '', cnt: 0, sec: '', chg: '', changed: false, sort: 'cnt' };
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
            return {
                code: r.stock_code,
                name: r.short_name,
                reason: r.recommend_reason || r.reason || '',
                style_bucket: r.style_bucket || '',
                style_bucket_label: r.style_bucket_label || '',
                capital_flow_breakdown: r.capital_flow_breakdown || null,
                selected_window_label: r.selected_window_label || '',
                watch_window_label: r.watch_window_label || '',
                watch_status: r.watch_status || '',
                is_intraday_new: !!r.is_intraday_new,
                new_badge_label: r.new_badge_label || '',
                news_alert_badge: r.news_alert_badge || '',
                news_alert_direction: r.news_alert_direction || '',
                live_news_alerts: Array.isArray(r.live_news_alerts) ? r.live_news_alerts : []
            };
        });
        return { rows: rows, date: res.close_trade_date || res.date || '' };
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

    function isStName(name) {
        return /ST|退$/i.test(String(name || '').replace(/\s+/g, ''));
    }
    function extractCockpitTrack(cockpit, key) {
        if (!cockpit || cockpit.error || cockpit.status !== 'ok') return { rows: [], date: '' };
        var pb = cockpit.playbooks || {};
        var list = key === 'a' ? (pb.dragons || []) : (pb.pullbacks || []);
        var rows = list.filter(function (x) { return x && !isStName(x.stock_name); }).map(function (x) {
            var thTxt = (x.ai_themes || []).map(function (t) { return '🔥' + t.name; }).join(' ');
            return {
                code: x.stock_code,
                name: x.stock_name,
                sector: x.industry || '',
                reason: [x.role || x.engine_label || '', x.trigger || '', thTxt].filter(Boolean).join(' ｜ '),
                style_bucket: x.style_bucket || (key === 'a' ? 'ELASTIC' : 'STEADY'),
                style_bucket_label: x.style_bucket_label || (key === 'a' ? '⚡ 弹性试错' : '🛡️ 稳健趋势'),
                capital_flow_breakdown: x.capital_flow_breakdown || null,
                selected_window_label: x.selected_window_label || '',
                watch_window_label: x.watch_window_label || '',
                watch_status: x.watch_status || '',
                is_intraday_new: !!x.is_intraday_new,
                new_badge_label: x.new_badge_label || '',
                news_alert_badge: x.news_alert_badge || '',
                news_alert_direction: x.news_alert_direction || '',
                live_news_alerts: Array.isArray(x.live_news_alerts) ? x.live_news_alerts : []
            };
        });
        return { rows: rows, date: cockpit.trade_date || '' };
    }
    /* ---------- 合并与筛选（纯函数，便于测试） ---------- */
    function mergeRows(sources, holdings) {
        var byCode = Object.create(null), order = [];
        SOURCES.forEach(function (s) {
            ((sources[s.key] || {}).rows || []).forEach(function (r) {
                var c = code6(r.code);
                if (!c || isStName(r.name)) return;
                var m = byCode[c];
                if (!m) {
                    m = byCode[c] = {
                        code: c, name: '', src: [], reasons: [], sector: '', held: false,
                        style_bucket: '', style_bucket_label: '', capital_flow_breakdown: null,
                        selected_window_label: '', watch_window_label: '', watch_status: '',
                        is_intraday_new: false, new_badge_label: '',
                        news_alert_badge: '', news_alert_direction: '', live_news_alerts: []
                    };
                    order.push(m);
                }
                if (m.src.indexOf(s.key) < 0) m.src.push(s.key);
                if (r.reason && m.reasons.length < 3 && m.reasons.indexOf(r.reason) < 0) m.reasons.push(r.reason);
                if (!m.sector && r.sector) m.sector = r.sector;
                if (!m.name && r.name) m.name = r.name;
                if (!m.style_bucket && r.style_bucket) m.style_bucket = r.style_bucket;
                if (!m.style_bucket_label && r.style_bucket_label) m.style_bucket_label = r.style_bucket_label;
                if ((!m.capital_flow_breakdown || !m.capital_flow_breakdown.available) && r.capital_flow_breakdown && r.capital_flow_breakdown.available) {
                    m.capital_flow_breakdown = r.capital_flow_breakdown;
                }
                if (!m.selected_window_label && r.selected_window_label) m.selected_window_label = r.selected_window_label;
                if (!m.watch_window_label && r.watch_window_label) m.watch_window_label = r.watch_window_label;
                if (!m.watch_status && r.watch_status) m.watch_status = r.watch_status;
                if (r.is_intraday_new) m.is_intraday_new = true;
                if (!m.new_badge_label && r.new_badge_label) m.new_badge_label = r.new_badge_label;
                if (r.news_alert_badge && (!m.news_alert_badge || r.news_alert_direction === 'RISK')) {
                    m.news_alert_badge = r.news_alert_badge;
                    m.news_alert_direction = r.news_alert_direction || '';
                }
                if (Array.isArray(r.live_news_alerts) && r.live_news_alerts.length && !m.live_news_alerts.length) {
                    m.live_news_alerts = r.live_news_alerts;
                }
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
    function filterRows(rows, f, quotes, evoByCode) {
        quotes = quotes || {};
        evoByCode = evoByCode || {};
        function chg(r) { var q = quotes[r.code]; return q ? num(q.change_pct) : null; }
        return rows.filter(function (r) {
            if (f.src !== 'all' && r.src.indexOf(f.src) < 0) return false;
            if (f.held === 'y' && !r.held) return false;
            if (f.held === 'n' && r.held) return false;
            if (r.src.length < (Number(f.cnt) || 0)) return false;
            if (f.sec && r.sector !== f.sec) return false;
            if (f.changed && !evoByCode[r.code]) return false;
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
        if (!state.data) container.innerHTML = '<div class="loading">正在汇总票池与动态变化…</div>';
        if (opts.status) opts.status('正在加载票池…');
        var dateQs = encodeURIComponent(tradeDate);
        var poolParam = tradeDate ? ('trade_date=' + dateQs) : 'daily_pool_date=current';
        return Promise.all([
            settle(request('/api/v3/overview?compact=true' + (tradeDate ? '&trade_date=' + dateQs : ''), 20000)),
            settle(request('/api/screener/candidates?' + poolParam, 20000)),
            Promise.resolve(null),
            settle(request('/api/hot-data/recommended-stocks' + (tradeDate ? '?trade_date=' + dateQs : ''), 30000)),
            settle(request('/api/portfolio/list', 15000)),
            settle(request('/api/hot-data/daily-review/quant' + (tradeDate ? '?review_date=' + dateQs : ''), 15000)),
            Promise.resolve(null),
            settle(request('/api/strategy-center/solo-cockpit' + (tradeDate ? '?trade_date=' + dateQs : ''), 15000)),
            settle(request('/api/live-broker/status', 10000))
        ]).then(function (r) {
            if (seq !== state.seq) return;
            var cockpitData = (r[7] && !r[7].error && r[7].status === 'ok') ? r[7] : null;
            var liveBroker = (r[8] && !r[8].error && r[8].status === 'ok') ? r[8] : null;
            var sources = {
                cockpit_a: extractCockpitTrack(cockpitData, 'a'),
                cockpit_b: extractCockpitTrack(cockpitData, 'b'),
                relay: extractOffensive(r[1]),
                coil: extractValidated(r[1]),
                pool: extractPool(r[1]),
                strat: { rows: [], date: '', hidden: true },
                ai: extractAi(r[3])
            };
            var tactical = extractTactical(r[5]);
            var paperData = (r[6] && !r[6].error && r[6].data) ? r[6].data : null;
            var portfolio = r[4] || {};
            var portfolioOk = !portfolio.error && Array.isArray(portfolio.data);
            var holdings = portfolioOk ? portfolio.data.filter(function (h) { return Number(h && h.shares || 0) > 0; }) : [];
            var gjPositions = (liveBroker && liveBroker.account && Array.isArray(liveBroker.account.positions)) ? liveBroker.account.positions : [];
            var existingCodes = Object.create(null);
            holdings.forEach(function (h) { var c = code6(h && h.stock_code); if (c) existingCodes[c] = true; });
            gjPositions.forEach(function (gp) {
                var c = code6(gp && gp.stock_code);
                if (c && Number(gp.qty || 0) > 0 && !existingCodes[c]) {
                    holdings.push({
                        stock_code: c,
                        short_name: gp.stock_name || c,
                        shares: Number(gp.qty || 0),
                        cost_price: Number(gp.avg_price || 0),
                        source: 'GUOJIN_REAL'
                    });
                    existingCodes[c] = true;
                }
            });
            if (gjPositions.length) portfolioOk = true;
            var risks = portfolioOk && !portfolio.error && typeof opts.holdingRisks === 'function' ? opts.holdingRisks(portfolio).holdingRisks : [];
            var rows = mergeRows(sources, holdings);
            if (tactical && tactical.byCode) {
                rows.forEach(function (m) {
                    var v = tactical.byCode[m.code];
                    if (v) m.vetting = v;
                });
            }
            var resolvedDate = (cockpitData && (cockpitData.close_trade_date || cockpitData.trade_date)) || (r[3] && !r[3].error && (r[3].close_trade_date || r[3].date)) || tradeDate || (sources.pool && sources.pool.date) || (tactical && tactical.reviewDate) || '';
            var applicableDate = (cockpitData && cockpitData.applicable_trade_date) || (r[3] && !r[3].error && r[3].applicable_trade_date) || '';
            state.data = {
                tradeDate: resolvedDate, applicableTradeDate: applicableDate, overview: r[0], sources: sources, rows: rows, quotes: {}, quoteDate: '',
                tactical: tactical, paper: paperData, cockpit: cockpitData, liveBroker: liveBroker, evolution: null,
                portfolio: { ok: portfolioOk, error: portfolio.error || '', holdings: holdings, risks: risks }
            };
            render();
            var codesParam = rows.map(function (m) { return m.code; }).slice(0, 120).join(',');
            var evoUrl = '/api/strategy-pool/evolution?trade_date=' + encodeURIComponent(resolvedDate) + (codesParam ? '&codes=' + encodeURIComponent(codesParam) : '');
            return Promise.all([
                fetchQuotes(request, rows.map(function (m) { return m.code; })),
                settle(request(evoUrl, 15000))
            ]).then(function (res2) {
                if (seq !== state.seq) return;
                var q = res2[0] || { items: {}, tradeDate: '' };
                var evo = res2[1] && !res2[1].error ? res2[1] : null;
                state.data.quotes = q.items;
                state.data.quoteDate = q.tradeDate;
                state.data.evolution = evo;
                if (evo && evo.trade_date && !state.data.tradeDate) state.data.tradeDate = evo.trade_date;
                render();
                if (opts.status) opts.status('票池已更新');
            });
        }).catch(function (e) {
            if (seq !== state.seq) return;
            container.innerHTML = '<div class="loading">汇总失败：' + esc(errText(e)) + '</div>';
            if (opts.status) opts.status('票池读取失败', true);
        });
    }

    /* ---------- 渲染 ---------- */
    function conclusionHtml(d) {
        var cockpit = d.cockpit || null;
        var paper = d.paper || null;
        var lb = d.liveBroker || null;
        var multi = d.rows.filter(function (m) { return m.src.length >= 2; }).length;
        var h = '<section class="st-card st-conclusion"><div style="display:flex;justify-content:space-between;align-items:center;gap:8px;flex-wrap:wrap">'
            + '<div class="st-kicker">今日统一结论（与「🎯 我的实战交易台」100% 同源 · 已过滤 ST 股）</div>'
            + '<button type="button" class="st-link" data-st-nav="my-cockpit" style="font-weight:700">🎯 去我的实战交易台体检/下单 →</button></div>';
        if (cockpit) {
            var mk = cockpit.market || {};
            var ut = cockpit.unified_truth || {};
            var mt = ut.market_truth || {};
            var mtGate = mt.no_trade_gate || {};
            var mtLanes = (ut.action_pool || {}).lanes || {};
            var effCap = cockpit.effective_position_cap_pct != null ? cockpit.effective_position_cap_pct : mk.position_cap_pct;
            var singleCap = cockpit.effective_single_cap_pct != null ? cockpit.effective_single_cap_pct : mk.single_stock_cap_pct;
            var light = String(mtGate.light || mk.light || 'YELLOW').toUpperCase();
            var lightIcon = light === 'RED' ? '🔴' : (light === 'GREEN' ? '🟢' : '🟡');
            var closeTd = cockpit.close_trade_date || cockpit.trade_date || d.tradeDate || '-';
            var appTd = cockpit.applicable_trade_date || d.applicableTradeDate || '';
            var laneNames = { short_term: '短线', swing: '波段', main_wave: '主升浪', mainline: '主线' };
            var activeList = (cockpit.active_styles || []).map(function (k) { return laneNames[k] || k; });
            var laneSummary = ['short_term', 'swing', 'main_wave', 'mainline'].map(function (k) {
                return laneNames[k] + ' ' + ((mtLanes[k] || []).length) + ' 只';
            }).join('｜');
            var polMix = (cockpit.action_policy && cockpit.action_policy.style_mix_label) || (mtGate && mtGate.style_mix_label) || '';
            h += '<div class="st-headline">' + lightIcon + ' ' + esc(mtGate.headline || mk.headline || (mk.cycle || '市场研判')) + '</div>';
            h += '<div class="st-muted">情绪周期：<b>' + esc(mk.cycle || '—') + '</b>｜生效总仓上限 <b>≤' + esc(effCap != null ? effCap + '%' : '—') + '</b>'
                + (singleCap != null ? '（单票 ≤' + esc(singleCap) + '%）' : '')
                + (polMix ? '｜风格配比：<b>' + esc(polMix) + '</b>' : '')
                + '｜开放赛道：<b>' + esc(activeList.length ? activeList.join(' / ') : '全部冻结（停手空仓）') + '</b></div>';
            h += '<div class="st-muted">统一四赛道：' + esc(laneSummary)
                + '｜依据收盘数据：<b>' + esc(closeTd) + '</b>' + (appTd ? ' → 适用交易日：<b>' + esc(appTd) + '</b>' : '') + '</div>';
        } else {
            h += '<div class="st-headline">正在同步实战交易台统一结论…</div>';
        }
        if (lb && lb.account && lb.account.synced) {
            var acc = lb.account;
            h += '<div style="margin-top:8px;padding:7px 10px;border-radius:6px;background:#ecfdf5;border:1px solid #86efac;font-size:12px;color:#14532d">'
                + '<b>🏦 国金实盘（' + esc(lb.account_mask || '已同步') + '）</b>：总资产 <b>¥' + Number(acc.total_asset || 0).toFixed(2) + '</b>'
                + '｜可用现金 <b>¥' + Number(acc.cash || 0).toFixed(2) + '</b>'
                + '｜持仓 <b>' + Number(acc.position_count || 0) + '</b> 只'
                + '｜总开关：<b>' + (lb.live_switch_enabled ? '🔥 已开启' : '🔒 已关闭（模拟/只读）') + '</b></div>';
        }
        var upl = cockpit && (cockpit.unified_paper_ledger || (cockpit.shadow_ledger && cockpit.shadow_ledger.unified_paper_ledger));
        if (upl) {
            var navVal = Number(upl.nav != null ? upl.nav : 1).toFixed(4);
            var retVal = Number(upl.cum_return_pct || 0);
            var retStr = (retVal >= 0 ? '+' : '') + retVal.toFixed(2) + '%';
            var eqVal = Number(upl.total_equity != null ? upl.total_equity : 100000).toFixed(0);
            var cashPct = Number(upl.cash_pct != null ? upl.cash_pct : 100).toFixed(1);
            h += '<div style="margin-top:6px;padding:6px 10px;border-radius:6px;background:#f0fdfa;border:1px solid #99f6e4;font-size:12px;color:#115e59">'
                + '<b>🧪 主模拟盘（100%对应本主票池 · 09:26竞价确认建仓）</b>：净值 <b>' + esc(navVal) + '</b>（累计 <b>' + esc(retStr) + '</b>）'
                + '｜总资产 <b>¥' + esc(eqVal) + '</b>｜现金 <b>' + esc(cashPct) + '%</b>'
                + '｜模拟持仓 <b>' + Number(upl.open_positions_count || 0) + '</b> 只 / 已平仓 <b>' + Number(upl.closed_trades_count || 0) + '</b> 笔'
                + '｜空仓避险 <b>' + Number(upl.cash_defense_days || 0) + '</b> 天</div>';
        }
        h += '<div class="st-stats">'
            + '<span>共选出 <b>' + d.rows.length + '</b> 只（已剔除 ST）</span>'
            + '<span>2 个以上来源同时选中 <b>' + multi + '</b> 只</span>'
            + '<span>依据收盘数据 <b>' + esc(d.tradeDate || '-') + '</b>' + (d.applicableTradeDate ? ' → 适用交易日 <b>' + esc(d.applicableTradeDate) + '</b>' : '') + '</span>'
            + '</div></section>';
        return h;
    }
    function holdingsHtml(d) {
        var p = d.portfolio;
        var lb = d.liveBroker || null;
        var gjPos = (lb && lb.account && Array.isArray(lb.account.positions)) ? lb.account.positions : [];
        var h = '<section class="st-card st-holdings"><span class="st-badge-soft">我的真实持仓</span>';
        if (!p.ok && !gjPos.length) {
            h += '<span class="st-warn">持仓读取失败：' + esc(p.error || '无数据') + '</span>';
        } else {
            var selected = d.rows.filter(function (m) { return m.held; }).length;
            h += '<span>持有 <b>' + p.holdings.length + '</b> 只</span>';
            if (gjPos.length) {
                var gjDesc = gjPos.slice(0, 3).map(function (gp) {
                    return esc(gp.stock_code + ' ' + (gp.stock_name || '') + '(' + (gp.qty || 0) + '股)');
                }).join('、');
                h += '<span style="color:#15803d;font-weight:600">🏦 国金实盘：' + gjDesc + '</span>';
            }
            h += '<span>今天被选中 <b>' + selected + '</b> 只</span>';
            if (p.risks.length) {
                var names = p.risks.slice(0, 3).map(function (r) { return r.display_name || r.short_name || r.stock_code; }).join('、');
                h += '<span class="st-warn">⚠ ' + p.risks.length + ' 只有风险提示：' + esc(names) + (p.risks.length > 3 ? ' 等' : '') + '</span>';
            } else if (p.holdings.length) {
                h += '<span class="st-muted">持仓已接入交易台防套牢监测</span>';
            }
        }
        h += '<button type="button" class="st-link" data-st-nav="portfolio">去实盘持仓明细 →</button></section>';
        return h;
    }
    function sourceStatusHtml(d) {
        return '<div class="st-source-status">' + SOURCES.filter(function (s) {
            var src = d.sources[s.key] || {};
            return !src.hidden && !(s.key === 'strat' && (!src.rows || !src.rows.length));
        }).map(function (s) {
            var src = d.sources[s.key] || { rows: [] };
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
        var chips = [{ key: 'all', label: '全部' }].concat(SOURCES.filter(function (s) {
            var src = (d.sources && d.sources[s.key]) || {};
            return !src.hidden && !(s.key === 'strat' && (!src.rows || !src.rows.length));
        })).map(function (s) {
            return '<button type="button" class="st-chip' + (f.src === s.key ? ' active' : '') + '" data-st-src="' + s.key + '">' + esc(s.label) + '</button>';
        }).join('');
        return '<div class="st-chips">' + chips + '</div>'
            + '<div class="st-filters">'
            + '<select data-st-filter="held" aria-label="持仓">' + opt('', '持仓：全部', f.held) + opt('y', '只看已持有', f.held) + opt('n', '只看没持有', f.held) + '</select>'
            + '<select data-st-filter="cnt" aria-label="被选中次数">' + opt(0, '被选中：不限', f.cnt) + opt(2, '2 个来源以上', f.cnt) + opt(3, '3 个来源以上', f.cnt) + '</select>'
            + '<select data-st-filter="sec" aria-label="板块">' + opt('', '板块：不限', f.sec) + sectors.map(function (s) { return opt(s, s, f.sec); }).join('') + '</select>'
            + '<select data-st-filter="chg" aria-label="涨跌">' + opt('', '涨跌：不限', f.chg) + opt('up', '只看上涨', f.chg) + opt('down', '只看下跌', f.chg) + '</select>'
            + '<select data-st-filter="sort" aria-label="排序">' + opt('cnt', '排序：被选中次数', f.sort) + opt('chg', '排序：涨幅', f.sort) + '</select>'
            + '<button type="button" class="st-chip' + (f.changed ? ' active' : '') + '" data-st-changed="1">只看有变化</button>'
            + '<button type="button" class="st-link" data-st-reset="1">清空条件</button>'
            + '<span class="st-count" data-st-count></span>'
            + '</div>';
    }
    function dateAndEvolutionHtml(d) {
        var evo = d.evolution || null;
        var curDate = d.tradeDate || (evo && evo.trade_date) || '';
        var avail = (evo && Array.isArray(evo.available_dates) && evo.available_dates.length) ? evo.available_dates.slice(0, 6) : (curDate ? [curDate] : []);
        var dtObj = /^\d{4}-\d{2}-\d{2}$/.test(curDate) ? new Date(curDate + 'T00:00:00') : null;
        var isWeekend = !!(dtObj && (dtObj.getDay() === 0 || dtObj.getDay() === 6));
        var h = '<section class="st-card" style="padding:12px 14px;margin-bottom:10px;">';
        h += '<div style="display:flex;justify-content:space-between;align-items:center;gap:10px;flex-wrap:wrap;">';
        h += '<div style="display:flex;align-items:center;gap:8px;flex-wrap:wrap;">'
            + '<span style="font-size:15px;font-weight:800;color:#0f172a;">票池</span>'
            + '<span style="padding:2px 8px;border-radius:999px;background:' + (isWeekend ? '#fef3c7;color:#92400e;' : '#dbeafe;color:#1d4ed8;') + 'font-size:12px;font-weight:700;">' + (isWeekend ? ('非交易日（周末）：' + esc(curDate)) : ('数据日：' + esc(curDate || '最新'))) + '</span>'
            + '<span style="font-size:12px;color:#64748b;">' + (isWeekend ? '当前所选日期为周末休市，下方仅作最近交易日复盘参考' : '收盘初版 → 晚间新闻/公告排雷 → 外盘联动盘前版（纯真实数据，未产出标待产出）') + '</span>'
            + '</div>';
        h += '<div style="display:flex;align-items:center;gap:6px;flex-wrap:wrap;">';
        avail.forEach(function (dt) {
            var active = dt === curDate;
            h += '<button type="button" data-st-pick-date="' + esc(dt) + '" style="padding:3px 8px;border-radius:6px;font-size:11px;cursor:pointer;border:1px solid '
                + (active ? '#2563eb;background:#2563eb;color:#fff;font-weight:700;' : '#cbd5e1;background:#fff;color:#334155;') + '">' + esc(dt.slice(5)) + '</button>';
        });
        h += '<input type="date" data-st-date value="' + esc(curDate) + '" style="padding:2px 6px;border:1px solid #cbd5e1;border-radius:6px;font-size:12px;color:#0f172a;">';
        h += '</div></div>';

        var stages = (evo && evo.stages) || {
            close: { label: '① 收盘初版', time_label: (curDate || '') + ' 15:00', status: d.rows.length ? 'READY' : 'PENDING', summary: d.rows.length ? ('收盘票池 ' + d.rows.length + ' 只') : '加载中…' },
            evening: { label: '② 晚间新闻/公告', time_label: '20:00+', status: 'PENDING', summary: evo ? '暂无异动' : '正在核对晚间公告与快讯…' },
            premarket: { label: '③ 外盘联动·盘前版', time_label: '次日 08:30', status: 'PENDING', summary: evo ? '待次日 08:30 产出' : '正在核对外围快照…' }
        };
        var stageOrder = ['close', 'evening', 'premarket'];
        h += '<div style="display:grid;grid-template-columns:repeat(auto-fit,minmax(210px,1fr));gap:8px;margin-top:10px;">';
        stageOrder.forEach(function (key) {
            var st = stages[key] || {};
            var isReady = st.status === 'READY';
            var active = state.stage === key;
            var badgeBg = isReady ? '#dcfce7' : '#f1f5f9';
            var badgeFg = isReady ? '#166534' : '#64748b';
            h += '<button type="button" data-st-stage="' + key + '" style="text-align:left;padding:9px 11px;border-radius:8px;cursor:pointer;border:1.5px solid '
                + (active ? '#2563eb;background:#eff6ff;' : '#e2e8f0;background:#fff;') + '">'
                + '<div style="display:flex;justify-content:space-between;align-items:center;gap:6px;">'
                + '<span style="font-size:12px;font-weight:800;color:#0f172a;">' + esc(st.label || key) + '</span>'
                + '<span style="padding:1px 6px;border-radius:999px;font-size:10px;font-weight:700;background:' + badgeBg + ';color:' + badgeFg + ';">' + (isReady ? '已产出' : (isWeekend ? '休市' : '待产出')) + '</span>'
                + '</div>'
                + '<div style="font-size:11px;color:#475569;margin-top:4px;line-height:1.45;">' + esc(st.summary || '—') + '</div>'
                + '<div style="font-size:10px;color:#94a3b8;margin-top:2px;">' + esc(st.time_label || '') + '</div>'
                + '</button>';
        });
        h += '</div>';

        if (evo && state.stage === 'evening') {
            var evs = evo.evening_events || [];
            h += '<div style="margin-top:10px;padding:9px 11px;border-radius:8px;background:#f8fafc;border:1px solid #e2e8f0;">';
            h += '<div style="font-size:12px;font-weight:700;color:#0f172a;margin-bottom:6px;">晚间公告与快讯变动（仅展示本票池真实命中记录，共 ' + evs.length + ' 条）</div>';
            if (!evs.length) {
                h += '<div style="font-size:12px;color:#64748b;">当前票池在收盘后暂无命中的公告或快讯异动。</div>';
            } else {
                h += evs.slice(0, 12).map(function (ev) {
                    var bg = ev.signal === 'drop' ? '#fee2e2' : (ev.signal === 'up' ? '#dcfce7' : '#e2e8f0');
                    var fg = ev.signal === 'drop' ? '#b91c1c' : (ev.signal === 'up' ? '#166534' : '#334155');
                    var link = ev.detail_url ? (' <a href="' + esc(ev.detail_url) + '" target="_blank" rel="noopener" style="color:#2563eb;font-size:11px;">原文</a>') : '';
                    return '<div style="display:flex;align-items:baseline;gap:6px;padding:3px 0;border-bottom:1px dashed #e2e8f0;font-size:12px;">'
                        + '<span style="padding:1px 5px;border-radius:4px;font-size:10px;font-weight:700;background:' + bg + ';color:' + fg + ';white-space:nowrap;">' + esc(ev.badge || '') + '</span>'
                        + '<button type="button" class="st-stock" data-st-stock="' + esc(ev.stock_code) + '" style="font-size:12px;white-space:nowrap;">' + esc(ev.stock_code) + '</button>'
                        + '<span style="color:#1e293b;flex:1;">' + esc(ev.headline || '') + link + '</span>'
                        + '<span style="color:#94a3b8;font-size:11px;white-space:nowrap;">' + esc((ev.time || '').slice(5, 16)) + '</span>'
                        + '</div>';
                }).join('');
            }
            h += '</div>';
        } else if (evo && state.stage === 'premarket') {
            var gm = evo.global_market || {};
            var items = gm.items || [];
            h += '<div style="margin-top:10px;padding:9px 11px;border-radius:8px;background:#f8fafc;border:1px solid #e2e8f0;">';
            h += '<div style="display:flex;justify-content:space-between;align-items:center;gap:8px;margin-bottom:6px;flex-wrap:wrap;">'
                + '<span style="font-size:12px;font-weight:700;color:#0f172a;">外盘联动快照（真实采集）</span>'
                + '<span style="font-size:11px;color:#64748b;">' + esc(gm.known_at ? ('采集时间 ' + gm.known_at) : '待产出') + '</span>'
                + '</div>';
            if (!items.length) {
                h += '<div style="font-size:12px;color:#64748b;">' + esc(gm.summary || '外盘尚未收盘或盘前快照尚未采集（待次日 08:30 产出）') + '</div>';
            } else {
                h += '<div style="display:flex;gap:8px;flex-wrap:wrap;">' + items.map(function (it) {
                    var cp = num(it.change_pct);
                    var col = cp == null ? '#64748b' : (cp > 0 ? '#dc2626' : (cp < 0 ? '#16a34a' : '#475569'));
                    var cpTxt = cp == null ? '—' : ((cp > 0 ? '+' : '') + cp.toFixed(2) + '%');
                    return '<div style="padding:5px 9px;border-radius:6px;background:#fff;border:1px solid #e2e8f0;font-size:12px;">'
                        + '<span style="color:#334155;font-weight:600;">' + esc(it.name || it.symbol) + '</span> '
                        + '<strong style="color:' + col + ';">' + esc(cpTxt) + '</strong>'
                        + '</div>';
                }).join('') + '</div>';
            }
            h += '</div>';
        }
        h += '</section>';
        return h;
    }
    function capitalFlowCellHtml(cf) {
        if (!cf || !cf.available) {
            return '<span class="st-muted" style="font-size:11px">—</span>';
        }
        var m = num(cf.main_net);
        var cls = m == null ? '' : (m > 0 ? 'red' : (m < 0 ? 'green' : 'gray'));
        var mColor = m == null ? '#64748b' : (m > 0 ? '#dc2626' : (m < 0 ? '#16a34a' : '#475569'));
        var tip = (cf.detail_label || '') + (cf.flow_time ? ' · ' + cf.flow_time : '') + ' · ' + (cf.disclaimer || '仅供参考，结合量价防拆单');
        return '<div title="' + esc(tip) + '" style="line-height:1.35">'
            + '<div style="font-weight:700;font-size:12px;color:' + mColor + '" class="' + cls + '">' + esc(cf.main_label || '主力 —') + '</div>'
            + '<div style="font-size:10.5px;color:#64748b;white-space:nowrap">' + esc(cf.detail_label || '') + '</div>'
            + '<div style="font-size:9.5px;color:#94a3b8">' + esc(cf.flow_time || '') + ' · 仅供参考，结合量价防拆单</div>'
            + '</div>';
    }
    function render() {
        var d = state.data, c = state.container;
        if (!d || !c) return;
        c.innerHTML = '<div class="st-page">' + dateAndEvolutionHtml(d) + conclusionHtml(d) + holdingsHtml(d) + sourceStatusHtml(d) + filtersHtml(d)
            + '<div class="st-table-wrap"><table class="st-table"><thead><tr><th>股票 / 风格</th><th>板块/题材</th><th>来源</th><th>主力资金（5档）</th><th>为什么选它</th><th class="st-num" data-st-chg-head>涨跌</th><th class="st-num">操作</th></tr></thead><tbody data-st-body></tbody></table></div>'
            + '<div class="st-muted st-foot">主视图聚焦 1 套统一主票池 + 1 个主模拟盘 + 实盘持仓。资金流向仅供参考，谨防拆单失真，结合量价看。不会自动下单。</div></div>';
        renderTable();
    }
    function renderTable() {
        var d = state.data, c = state.container;
        if (!d || !c) return;
        var body = c.querySelector('[data-st-body]');
        if (!body) return;
        var labels = {};
        SOURCES.forEach(function (s) { labels[s.key] = s.label; });
        var evoByCode = (d.evolution && d.evolution.by_code) || {};
        var list = filterRows(d.rows, state.filter, d.quotes, evoByCode);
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
            var ev = evoByCode[m.code] || null;
            var evTag = '';
            if (ev) {
                var eBg = ev.signal === 'drop' ? '#fee2e2' : (ev.signal === 'up' ? '#dcfce7' : '#e2e8f0');
                var eFg = ev.signal === 'drop' ? '#b91c1c' : (ev.signal === 'up' ? '#166534' : '#334155');
                var eIcon = ev.signal === 'drop' ? '⚠ ' : (ev.signal === 'up' ? '⚡ ' : '📄 ');
                evTag = '<span title="' + esc((ev.time || '') + ' ' + (ev.headline || '')) + '" style="display:inline-block;margin-left:4px;padding:1px 6px;border-radius:4px;font-size:11px;font-weight:600;background:' + eBg + ';color:' + eFg + '">' + eIcon + esc(ev.badge || '动态') + '</span>';
                if (ev.headline) reason = '【' + (ev.badge || '晚间动态') + '】' + ev.headline + (reason ? '｜' + reason : '');
            }
            var winBadges = '';
            if (m.selected_window_label || m.watch_window_label || m.new_badge_label || m.news_alert_badge) {
                var wStatus = String(m.watch_status || '').toUpperCase();
                var wStyle = wStatus === 'EXPIRED_REVIEW'
                    ? 'background:#f1f5f9;color:#64748b;border:1px solid #cbd5e1'
                    : (wStatus === 'ACTIVE_TODAY'
                        ? 'background:#dcfce7;color:#166534;border:1px solid #86efac'
                        : 'background:#eff6ff;color:#1d4ed8;border:1px solid #bfdbfe');
                var wIcon = wStatus === 'EXPIRED_REVIEW' ? '📼 ' : '👀 ';
                var nDir = String(m.news_alert_direction || '').toUpperCase();
                var nStyle = nDir === 'RISK'
                    ? 'background:#fee2e2;color:#991b1b;border:1px solid #f87171;font-weight:700'
                    : 'background:#dcfce7;color:#166534;border:1px solid #86efac;font-weight:700';
                var nTitle = (m.live_news_alerts || []).map(function (h) {
                    return '[' + (h.direction || '') + ' ' + (h.publish_time || '') + '] ' + (h.title || '');
                }).join('\n');
                winBadges = '<div style="margin-top:4px;display:flex;flex-wrap:wrap;gap:4px;">'
                    + (m.new_badge_label ? '<span style="display:inline-block;padding:1px 6px;border-radius:4px;font-size:10.5px;font-weight:700;background:#ede9fe;color:#5b21b6;border:1px solid #c4b5fd">' + esc(m.new_badge_label) + '</span>' : '')
                    + (m.news_alert_badge ? '<span title="' + esc(nTitle) + '" style="display:inline-block;padding:1px 6px;border-radius:4px;font-size:10.5px;' + nStyle + '">' + esc(m.news_alert_badge) + '</span>' : '')
                    + (m.selected_window_label ? '<span style="display:inline-block;padding:1px 6px;border-radius:4px;font-size:10.5px;font-weight:600;background:#f8fafc;color:#475569;border:1px solid #cbd5e1">🕒 ' + esc(m.selected_window_label) + '</span>' : '')
                    + (m.watch_window_label ? '<span style="display:inline-block;padding:1px 6px;border-radius:4px;font-size:10.5px;font-weight:600;' + wStyle + '">' + wIcon + esc(m.watch_window_label) + '</span>' : '')
                    + '</div>';
            }
            var sbTag = '';
            if (m.style_bucket_label) {
                var isEl = m.style_bucket === 'ELASTIC';
                var sbStyle = isEl
                    ? 'background:#fef3c7;color:#92400e;border:1px solid #fcd34d'
                    : 'background:#eff6ff;color:#1d4ed8;border:1px solid #bfdbfe';
                sbTag = '<span style="display:inline-block;margin-left:4px;padding:1px 6px;border-radius:999px;font-size:10.5px;font-weight:700;' + sbStyle + '">' + esc(m.style_bucket_label) + '</span>';
            }
            return '<tr>'
                + '<td><button type="button" class="st-stock" data-st-stock="' + m.code + '">' + esc(m.name) + ' <small>' + m.code + '</small></button>' + sbTag + (m.held ? '<span class="st-held">已持有</span>' : '') + vetTag + evTag + winBadges + '</td>'
                + '<td class="st-muted">' + esc(m.sector || '—') + '</td>'
                + '<td>' + m.src.map(function (k) { return '<span class="st-tag">' + esc(labels[k]) + '</span>'; }).join('') + '</td>'
                + '<td>' + capitalFlowCellHtml(m.capital_flow_breakdown) + '</td>'
                + '<td class="st-reason" title="' + esc(reason) + '">' + esc(reason || '—') + '</td>'
                + '<td class="st-num ' + chgCls + '">' + (chg == null ? '—' : (chg > 0 ? '+' : '') + chg.toFixed(2) + '%') + '</td>'
                + '<td class="st-num">' + (m.held
                    ? '<button type="button" class="st-link" data-st-nav="portfolio">看持仓</button>'
                    : '<button type="button" class="st-link" data-st-watch="' + m.code + '">加自选</button>') + '</td>'
                + '</tr>';
        }).join('') : '<tr><td colspan="7" class="st-empty">' + (d.rows.length ? '没有符合条件的股票' : '今天各来源都还没有选出股票') + '</td></tr>';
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
            else if (t.hasAttribute('data-st-changed')) { state.filter.changed = !state.filter.changed; render(); }
            else if (t.hasAttribute('data-st-stage')) { state.stage = t.getAttribute('data-st-stage'); render(); }
            else if (t.hasAttribute('data-st-pick-date')) {
                var picked = t.getAttribute('data-st-pick-date');
                if (picked && state.container && state.opts) {
                    var dp = document.getElementById('datePicker');
                    if (dp) dp.value = picked;
                    load(state.container, Object.assign({}, state.opts, { tradeDate: picked }));
                }
            }
            else if (t.hasAttribute('data-st-reset')) { state.filter = defaultFilter(); render(); }
            else if (t.hasAttribute('data-st-nav') && opts.navigate) opts.navigate(t.getAttribute('data-st-nav'));
            else if (t.hasAttribute('data-st-stock') && opts.openStock) opts.openStock(t.getAttribute('data-st-stock'));
            else if (t.hasAttribute('data-st-watch') && typeof root.pfAddWithCode === 'function') root.pfAddWithCode(t.getAttribute('data-st-watch'));
        });
        container.addEventListener('change', function (event) {
            if (event.target && event.target.hasAttribute && event.target.hasAttribute('data-st-date')) {
                var picked = event.target.value;
                if (picked && state.container && state.opts) {
                    var dp = document.getElementById('datePicker');
                    if (dp) dp.value = picked;
                    load(state.container, Object.assign({}, state.opts, { tradeDate: picked }));
                }
                return;
            }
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
