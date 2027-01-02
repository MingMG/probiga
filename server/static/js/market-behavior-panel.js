/* Five-Dimension Market Behavior & Capital Context Panel (P0-P3)
 * Read-only environmental deduction & regulatory anomaly dashboard mounted in Solo Cockpit.
 */
(function (root) {
    'use strict';

    var STYLE_ID = 'mb-behavior-panel-styles';
    var state = {
        mountEl: null,
        tradeDate: '',
        data: null,
        loading: false,
        error: '',
        seq: 0,
        detailOpen: false
    };

    function esc(s) {
        return String(s == null ? '' : s)
            .replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;')
            .replace(/"/g, '&quot;').replace(/'/g, '&#39;');
    }

    function fmtSigned(v, unit, d) {
        if (v == null || isNaN(Number(v))) return '—';
        var n = Number(v);
        return (n > 0 ? '+' : '') + n.toFixed(d == null ? 1 : d) + (unit || '%');
    }

    function fmtNum(v, d) {
        if (v == null || isNaN(Number(v))) return '—';
        return Number(v).toFixed(d == null ? 1 : d);
    }

    function toneCls(t) {
        if (t === 'danger') return 'mb-tone-danger';
        if (t === 'warning') return 'mb-tone-warn';
        if (t === 'safe') return 'mb-tone-safe';
        return 'mb-tone-neutral';
    }

    function pctCls(v) {
        if (v == null || isNaN(Number(v))) return 'mb-flat';
        var n = Number(v);
        return n > 0.005 ? 'mb-up' : (n < -0.005 ? 'mb-dn' : 'mb-flat');
    }

    function ensureStyles() {
        if (typeof document === 'undefined' || document.getElementById(STYLE_ID)) return;
        var st = document.createElement('style');
        st.id = STYLE_ID;
        st.textContent = [
            '.mb-card{background:#fff;border:1px solid #dbe4f0;border-left:4px solid #0f766e;border-radius:12px;padding:13px 15px;margin-bottom:13px;box-shadow:0 1px 4px rgba(15,23,42,.04);font-family:inherit;color:#0f172a}',
            '.mb-head{display:flex;justify-content:space-between;align-items:center;gap:8px;flex-wrap:wrap;margin-bottom:10px}',
            '.mb-title{font-size:15.5px;font-weight:800;color:#0f172a;display:flex;align-items:center;gap:7px;flex-wrap:wrap}',
            '.mb-note-pill{font-size:11px;font-weight:600;color:#0f766e;background:#f0fdfa;border:1px solid #99f6e4;border-radius:999px;padding:2px 8px}',
            '.mb-btn{border:1px solid #cbd5e1;background:#fff;color:#1e293b;border-radius:7px;padding:4px 10px;font-size:12px;font-weight:600;cursor:pointer}',
            '.mb-btn:hover{background:#f8fafc;border-color:#94a3b8}',
            '.mb-strip{display:grid;grid-template-columns:repeat(auto-fit,minmax(170px,1fr));gap:8px;margin-bottom:10px}',
            '.mb-pill-box{border:1px solid #e2e8f0;border-radius:9px;padding:8px 10px;background:#f8fafc}',
            '.mb-pill-k{font-size:11px;color:#64748b;font-weight:700;display:flex;justify-content:space-between;align-items:center;gap:4px}',
            '.mb-pill-v{font-size:13px;font-weight:800;color:#0f172a;margin-top:3px;line-height:1.3}',
            '.mb-pill-sub{font-size:11px;color:#475569;margin-top:3px;line-height:1.35}',
            '.mb-badge{display:inline-flex;align-items:center;gap:3px;font-size:10.5px;font-weight:700;padding:1px 6px;border-radius:999px;white-space:nowrap}',
            '.mb-tone-safe{background:#dcfce7;color:#166534;border:1px solid #bbf7d0}',
            '.mb-tone-warn{background:#fef3c7;color:#92400e;border:1px solid #fde68a}',
            '.mb-tone-danger{background:#fee2e2;color:#991b1b;border:1px solid #fecaca}',
            '.mb-tone-neutral{background:#f1f5f9;color:#475569;border:1px solid #cbd5e1}',
            '.mb-up{color:#dc2626;font-weight:700}',
            '.mb-dn{color:#16a34a;font-weight:700}',
            '.mb-flat{color:#64748b;font-weight:600}',
            '.mb-exec{display:grid;grid-template-columns:minmax(0,1.45fr) minmax(0,1fr);gap:10px;margin-bottom:8px}',
            '@media(max-width:860px){.mb-exec{grid-template-columns:1fr}}',
            '.mb-qbox{background:#f8fafc;border:1px solid #e2e8f0;border-radius:9px;padding:9px 11px;font-size:12px;line-height:1.55}',
            '.mb-qrow{margin-bottom:4px}',
            '.mb-qrow:last-child{margin-bottom:0}',
            '.mb-fbox{background:#fffbeb;border:1px solid #fde68a;border-radius:9px;padding:9px 11px;font-size:12px;line-height:1.55;color:#78350f}',
            '.mb-fbox ul{margin:4px 0 0;padding-left:16px}',
            '.mb-anom-strip{background:#fef2f2;border:1px solid #fecaca;border-radius:8px;padding:7px 10px;margin-bottom:8px;font-size:12px;color:#991b1b;display:flex;flex-wrap:wrap;align-items:center;gap:6px}',
            '.mb-chip{display:inline-flex;align-items:center;gap:4px;padding:2px 8px;border-radius:6px;background:#fff;border:1px solid #fca5a5;color:#991b1b;font-size:11.5px;font-weight:700;cursor:pointer}',
            '.mb-chip:hover{background:#fee2e2}',
            '.mb-chip-inst{background:#eff6ff;border-color:#bfdbfe;color:#1d4ed8}',
            '.mb-chip-inst:hover{background:#dbeafe}',
            '.mb-grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(310px,1fr));gap:10px;margin-top:10px}',
            '.mb-subcard{background:#f8fafc;border:1px solid #e2e8f0;border-radius:9px;padding:10px 11px;font-size:12px;line-height:1.55}',
            '.mb-subcard h4{margin:0 0 6px;font-size:13px;font-weight:800;color:#0f172a;display:flex;justify-content:space-between;align-items:center;gap:6px}',
            '.mb-tbl{width:100%;border-collapse:collapse;font-size:11.5px;margin-top:5px}',
            '.mb-tbl th,.mb-tbl td{padding:4px 5px;border-bottom:1px solid #e2e8f0;text-align:left}',
            '.mb-tbl th{color:#64748b;font-weight:700;background:#f1f5f9}',
            '.mb-muted{font-size:11px;color:#64748b;margin-top:5px;line-height:1.45}'
        ].join('');
        document.head.appendChild(st);
    }

    function renderHtml(data) {
        var cal = data.funding_calendar || {};
        var cap = data.market_capacity || {};
        var game = data.capital_game || {};
        var reg = data.regulatory_env || {};
        var mig = data.profit_migration || {};
        var qs = data.five_questions || [];
        var fals = data.falsification_conditions || [];
        var meta = data.empirical_meta || {};

        var lhb = game.lhb_seats || {};
        var mvr = game.main_vs_retail || {};
        var sp = game.selling_pressure || {};
        var etfs = (game.broad_etfs && game.broad_etfs.items) || [];
        var np = game.notice_pressure || {};
        var mf = game.margin_feed || {};
        var anoms = reg.anomaly_stocks || [];
        var highAnoms = anoms.filter(function (a) { return a.level === 'TRIGGERED' || a.level === 'DANGER'; });

        var hotNames = (mig.hot_styles || []).slice(0, 2).map(function (s) {
            var v = s.avg_next_5d_pct != null ? s.avg_next_5d_pct : s.avg_next_10d_pct;
            return s.short + ' ' + fmtSigned(v, '%', 2);
        }).join(' · ') || '暂无领跑风格';

        var stripHtml = '<div class="mb-strip">' +
            '<div class="mb-pill-box">' +
            '  <div class="mb-pill-k"><span>📅 ① 资金日历</span><span class="mb-badge ' + toneCls(cal.tone) + '">' + esc(cal.today_bias || '常规') + '</span></div>' +
            '  <div class="mb-pill-v">' + esc(((cal.active_windows || []).slice(0, 2).map(function (w) { return w.label; }).join(' + ')) || '常规交易窗口') + '</div>' +
            '  <div class="mb-pill-sub">' + esc(cal.next_trade_date ? ('下日 ' + cal.next_trade_date) : '—') + ((cal.upcoming_events && cal.upcoming_events[0]) ? (' · ' + esc(cal.upcoming_events[0].label)) : '') + '</div>' +
            '</div>' +
            '<div class="mb-pill-box">' +
            '  <div class="mb-pill-k"><span>💧 ② 市场容量</span><span class="mb-badge ' + toneCls(cap.tone) + '">' + esc(fmtSigned(cap.vs_20d_pct, '%', 1)) + ' vs 20日</span></div>' +
            '  <div class="mb-pill-v">' + (cap.available ? (fmtNum(cap.amount_wan_yi, 2) + ' 万亿') : '—') + '</div>' +
            '  <div class="mb-pill-sub">' + esc(cap.tier_label || '—') + (cap.top50_share_pct != null ? (' · Top50占 ' + fmtNum(cap.top50_share_pct, 1) + '%') : '') + '</div>' +
            '</div>' +
            '<div class="mb-pill-box">' +
            '  <div class="mb-pill-k"><span>⚖️ ③ 资金博弈</span><span class="mb-badge ' + toneCls(game.tone) + '">' + esc(sp.label ? sp.label.split('（')[0] : '常态') + '</span></div>' +
            '  <div class="mb-pill-v">主力 <span class="' + pctCls(mvr.today_main_yi) + '">' + fmtSigned(mvr.today_main_yi, '亿', 1) + '</span></div>' +
            '  <div class="mb-pill-sub">机构专用龙虎榜 <span class="' + pctCls(lhb.inst_today_net_yi) + '">' + fmtSigned(lhb.inst_today_net_yi, '亿', 2) + '</span> · 炸板率 ' + fmtNum(sp.broken_zt_rate_pct, 1) + '%</div>' +
            '</div>' +
            '<div class="mb-pill-box">' +
            '  <div class="mb-pill-k"><span>🚨 ④ 监管温度</span><span class="mb-badge ' + toneCls(reg.tone) + '">' + esc((reg.label || '常态').split('（')[0]) + '</span></div>' +
            '  <div class="mb-pill-v">最高 ' + esc(reg.max_streak || 0) + ' 连板 · 异动 ' + esc((reg.triggered_count || 0) + (reg.danger_count || 0)) + ' 只</div>' +
            '  <div class="mb-pill-sub">涨停 ' + esc(reg.zt_count || 0) + ' / 跌停 ' + esc(reg.dt_count || 0) + ' · 触发 ' + esc(reg.triggered_count || 0) + ' / 逼近 ' + esc(reg.danger_count || 0) + '</div>' +
            '</div>' +
            '<div class="mb-pill-box">' +
            '  <div class="mb-pill-k"><span>🔄 ⑤ 赚钱效应迁移</span><span class="mb-badge ' + toneCls(mig.tone) + '">5日 vs 10日</span></div>' +
            '  <div class="mb-pill-v">' + esc(hotNames) + '</div>' +
            '  <div class="mb-pill-sub">' + esc((mig.matched_regimes && mig.matched_regimes[0]) ? mig.matched_regimes[0].label : '144模型实盘风格跟踪') + '</div>' +
            '</div>' +
            '</div>';

        var anomStrip = '';
        if (highAnoms.length) {
            anomStrip = '<div class="mb-anom-strip">' +
                '<b>🚨 严重异动红线直达（10日+100% / 30日+200%，近7年触发后次日大跌≤-7%概率 23.6%）：</b>' +
                highAnoms.slice(0, 6).map(function (a) {
                    var metricTxt = (a.dev_10d != null && a.dev_10d >= 80) ? ('10日偏离' + fmtSigned(a.dev_10d, '%', 0)) : ('30日偏离' + fmtSigned(a.dev_30d, '%', 0));
                    return '<button type="button" class="mb-chip" data-sc-kline="' + esc(a.code) + '" data-sc-name="' + esc(a.name) + '" title="' + esc(a.reason || '') + '">' +
                        esc(a.short_label || '异动') + ' ' + esc(a.name) + '(' + esc(a.code) + ') ' + esc(metricTxt) + '</button>';
                }).join('') +
                '</div>';
        }

        var execHtml = '<div class="mb-exec">' +
            '<div class="mb-qbox">' +
            qs.map(function (item) {
                return '<div class="mb-qrow"><b>' + esc(item.q) + '</b> ' + esc(item.a) + '</div>';
            }).join('') +
            '</div>' +
            '<div class="mb-fbox">' +
            '<b>🛑 次日证伪条件（出现以下任一条，说明今日推演失效，立即切换防守）：</b>' +
            '<ul>' + fals.map(function (f) { return '<li>' + esc(f) + '</li>'; }).join('') + '</ul>' +
            '</div>' +
            '</div>';

        // Detailed expandable 5-dimension evidence grid
        var calRows = (cal.active_windows || []).concat(cal.upcoming_events || []).slice(0, 6);
        var calCard = '<div class="mb-subcard">' +
            '<h4><span>📅 资金日历与 7 年实证（IS 2020-24 vs OOS 2025-26）</span><span class="mb-badge ' + toneCls(cal.tone) + '">' + esc(cal.today_bias || '常规') + '</span></h4>' +
            (calRows.length ? (
                '<table class="mb-tbl"><thead><tr><th>窗口</th><th>全7年(n)</th><th>量能较20日</th><th>红盘胜率(样本外)</th></tr></thead><tbody>' +
                calRows.map(function (w) {
                    var a = w.all || {}, o = w.oos_25_26 || {};
                    var tagPrefix = w.date ? (w.date.slice(5) + ' ') : '当日 ';
                    return '<tr><td><b>' + esc(tagPrefix + w.label) + '</b></td><td>' + esc(a.n || 0) + '次</td>' +
                        '<td class="' + pctCls(a.amt_vs_20d_pct) + '">' + fmtSigned(a.amt_vs_20d_pct, '%', 1) + '</td>' +
                        '<td>' + fmtNum(a.pos_day_rate, 1) + '% <span style="color:#64748b">(OOS ' + (o.n ? (fmtNum(o.pos_day_rate, 0) + '%/n=' + o.n) : '—') + ')</span></td></tr>';
                }).join('') + '</tbody></table>'
            ) : '<div class="mb-muted">近10个交易日内无显著节假日/季末日历节点。</div>') +
            '<div class="mb-muted">📌 限售解禁：' + esc((cal.lifting && cal.lifting.status_label) || '暂未采集') + '</div>' +
            '</div>';

        var capEmp = cap.empirical_7y || {};
        var capAll = capEmp.all || {}, capOos = capEmp.oos_25_26 || {};
        var capCard = '<div class="mb-subcard">' +
            '<h4><span>💧 市场容量分档与模式承载力</span><span class="mb-badge ' + toneCls(cap.tone) + '">' + esc(cap.tier_label || '—') + '</span></h4>' +
            '<div>当日成交 <b>' + fmtNum(cap.amount_wan_yi, 2) + ' 万亿</b>（5日均 ' + fmtNum((cap.avg_5d_yi || 0) / 10000, 2) + ' 万亿 · 20日均 ' + fmtNum((cap.avg_20d_yi || 0) / 10000, 2) + ' 万亿 · 环比 <span class="' + pctCls(cap.vs_prev_pct) + '">' + fmtSigned(cap.vs_prev_pct, '%', 1) + '</span>）</div>' +
            '<div style="margin-top:4px">前50活跃股成交占比 <b>' + fmtNum(cap.top50_share_pct, 1) + '%</b> · 历史同档中位 ' + fmtNum(capAll.top50_share_med, 1) + '%</div>' +
            '<div style="margin-top:4px"><b>承载力：</b>' + esc(cap.supported_mainlines || '') + '</div>' +
            '<div style="margin-top:4px"><b>7年同档(n=' + esc(capAll.n || 0) + ', OOS n=' + esc(capOos.n || 0) + ')模式表现（T+1开→T+3收）：</b>' +
            '首阴 <span class="' + pctCls(capOos.dip_o3 != null ? capOos.dip_o3 : capAll.dip_o3) + '">' + fmtSigned(capOos.dip_o3 != null ? capOos.dip_o3 : capAll.dip_o3, '%', 2) + '</span> · ' +
            '突破 <span class="' + pctCls(capOos.brk_o3 != null ? capOos.brk_o3 : capAll.brk_o3) + '">' + fmtSigned(capOos.brk_o3 != null ? capOos.brk_o3 : capAll.brk_o3, '%', 2) + '</span> · ' +
            '连板接力 <span class="' + pctCls(capOos.relay_o3 != null ? capOos.relay_o3 : capAll.relay_o3) + '">' + fmtSigned(capOos.relay_o3 != null ? capOos.relay_o3 : capAll.relay_o3, '%', 2) + '</span></div>' +
            '<div class="mb-muted">' + esc(cap.style_guidance || '') + '</div>' +
            '</div>';

        var etfRowsHtml = etfs.map(function (e) {
            if (!e.available) return '<tr><td>' + esc(e.name) + '</td><td colspan="3" style="color:#94a3b8">当日无数据</td></tr>';
            return '<tr><td><b>' + esc(e.name) + '</b> <span style="color:#64748b">' + esc(e.code) + '</span></td>' +
                '<td class="' + pctCls(e.change_pct) + '">' + fmtSigned(e.change_pct, '%', 2) + '</td>' +
                '<td>' + fmtNum(e.amount_yi, 1) + '亿 (' + fmtNum(e.vol_ratio_20d, 2) + 'x)</td>' +
                '<td><span class="mb-badge ' + toneCls(e.tone) + '">' + esc(e.signal.split('（')[0]) + '</span></td></tr>';
        }).join('');

        var instChips = (lhb.top_inst_buys || []).map(function (x) {
            return '<button type="button" class="mb-chip mb-chip-inst" data-sc-kline="' + esc(x.code) + '" data-sc-name="' + esc(x.name) + '">买 ' + esc(x.name) + ' +' + fmtNum(x.net_yi, 2) + '亿</button>';
        }).concat((lhb.top_inst_sells || []).map(function (x) {
            return '<button type="button" class="mb-chip" data-sc-kline="' + esc(x.code) + '" data-sc-name="' + esc(x.name) + '">卖 ' + esc(x.name) + ' ' + fmtNum(x.net_yi, 2) + '亿</button>';
        })).join(' ');

        var gameCard = '<div class="mb-subcard">' +
            '<h4><span>⚖️ 客观资金博弈（仅硬证据，不编造心理）</span><span class="mb-badge ' + toneCls(game.tone) + '">' + esc(mvr.label ? mvr.label.split('（')[0] : '常态') + '</span></h4>' +
            '<div>• <b>主力 vs 散户：</b>今日主力 <span class="' + pctCls(mvr.today_main_yi) + '">' + fmtSigned(mvr.today_main_yi, '亿', 1) + '</span> / 散户 <span class="' + pctCls(mvr.today_retail_yi) + '">' + fmtSigned(mvr.today_retail_yi, '亿', 1) + '</span>（5日累计主力 <span class="' + pctCls(mvr.sum_5d_main_yi) + '">' + fmtSigned(mvr.sum_5d_main_yi, '亿', 1) + '</span>）</div>' +
            '<div>• <b>龙虎榜机构专用席位：</b>今日 <span class="' + pctCls(lhb.inst_today_net_yi) + '">' + fmtSigned(lhb.inst_today_net_yi, '亿', 2) + '</span>（5日 ' + fmtSigned(lhb.inst_5d_net_yi, '亿', 2) + '）；非机构/游资/营业部今日 <span class="' + pctCls(lhb.non_inst_today_net_yi) + '">' + fmtSigned(lhb.non_inst_today_net_yi, '亿', 2) + '</span></div>' +
            (instChips ? '<div style="margin-top:4px;display:flex;flex-wrap:wrap;gap:5px">' + instChips + '</div>' : '') +
            '<div style="margin-top:5px">• <b>兑现抛压：</b>炸板 ' + esc(sp.broken_zt_count || 0) + '/' + esc((sp.zt_count || 0) + (sp.broken_zt_count || 0)) + ' (' + fmtNum(sp.broken_zt_rate_pct, 1) + '%) · 冲高回落≥4% <b>' + esc(sp.intraday_fade_count || 0) + '</b>只 · 大跌≤-7% <b>' + esc(sp.crash_le_neg7_count || 0) + '</b>只</div>' +
            '<div>• <b>公告压力：</b>' + esc(np.label || '暂不可用') + '</div>' +
            '<div>• <b>两融余额：</b>' + esc(mf.status_label || '暂未采集') + '</div>' +
            '<table class="mb-tbl"><thead><tr><th>核心宽基ETF（二级成交）</th><th>涨跌</th><th>成交(较20日)</th><th>量能信号</th></tr></thead><tbody>' + etfRowsHtml + '</tbody></table>' +
            '<div class="mb-muted">' + esc((game.broad_etfs && game.broad_etfs.note) || '') + '</div>' +
            '</div>';

        var regCard = '<div class="mb-subcard">' +
            '<h4><span>🚨 动态监管温度与严重异动红线</span><span class="mb-badge ' + toneCls(reg.tone) + '">' + esc((reg.label || '常态').split('（')[0]) + '</span></h4>' +
            '<div>连板高度 <b>' + esc(reg.max_streak || 0) + ' 板</b>（3板及以上 ' + esc(reg.streak_ge3_count || 0) + ' 只）' +
            ((reg.streak_leaders && reg.streak_leaders.length) ? (' · 前排：' + reg.streak_leaders.slice(0, 3).map(function (l) { return esc(l.name) + '(' + l.streak + '板)'; }).join('、')) : '') + '</div>' +
            (anoms.length ? (
                '<table class="mb-tbl"><thead><tr><th>股票(点看K线)</th><th>状态</th><th>10日偏离</th><th>30日偏离</th></tr></thead><tbody>' +
                anoms.slice(0, 8).map(function (a) {
                    return '<tr><td><button type="button" class="mb-btn" style="padding:1px 6px;font-size:11px" data-sc-kline="' + esc(a.code) + '" data-sc-name="' + esc(a.name) + '">' + esc(a.name) + ' ' + esc(a.code) + '</button></td>' +
                        '<td><span class="mb-badge ' + toneCls(a.tone) + '">' + esc(a.short_label || a.level) + '</span></td>' +
                        '<td class="' + pctCls(a.dev_10d) + '">' + fmtSigned(a.dev_10d, '%', 1) + '</td>' +
                        '<td class="' + pctCls(a.dev_30d) + '">' + fmtSigned(a.dev_30d, '%', 1) + '</td></tr>';
                }).join('') + '</tbody></table>'
            ) : '<div class="mb-muted">今日全市场暂无触发或逼近 10日+100% / 30日+200% 严重异动红线的非ST个股。</div>') +
            '<div class="mb-muted">📊 ' + esc((reg.empirical_7y_anomaly && reg.empirical_7y_anomaly.summary) || '') + '</div>' +
            '</div>';

        var styleRows = mig.style_rows || [];
        var migCard = '<div class="mb-subcard">' +
            '<h4><span>🔄 赚钱效应迁移（144模型 5日 vs 10日斜率）</span><span class="mb-badge ' + toneCls(mig.tone) + '">' + esc((mig.matched_regimes && mig.matched_regimes[0]) ? mig.matched_regimes[0].label.split('（')[0] : '跟踪中') + '</span></h4>' +
            (styleRows.length ? (
                '<table class="mb-tbl"><thead><tr><th>交易流派</th><th>近5日次日均</th><th>近10日次日均</th><th>动能趋势</th></tr></thead><tbody>' +
                styleRows.map(function (s) {
                    return '<tr><td><b>' + esc(s.short || s.name) + '</b></td>' +
                        '<td class="' + pctCls(s.avg_next_5d_pct) + '">' + fmtSigned(s.avg_next_5d_pct, '%', 2) + '</td>' +
                        '<td class="' + pctCls(s.avg_next_10d_pct) + '">' + fmtSigned(s.avg_next_10d_pct, '%', 2) + '</td>' +
                        '<td><span class="mb-badge ' + toneCls(s.trend_tone) + '">' + esc(s.trend || '—') + '</span></td></tr>';
                }).join('') + '</tbody></table>'
            ) : '<div class="mb-muted">144模型流派统计暂未就绪。</div>') +
            ((mig.matched_regimes || []).map(function (mr) {
                return '<div style="margin-top:6px;padding:5px 7px;background:#fff;border:1px solid #e2e8f0;border-radius:6px"><b>' + esc(mr.label) + '（7年 n=' + esc((mr.all || {}).n || 0) + ', OOS n=' + esc((mr.oos_25_26 || {}).n || 0) + '）：</b>' + esc(mr.takeaway || '') + '</div>';
            }).join('')) +
            '<div class="mb-muted">' + esc(mig.basis_note || '') + '</div>' +
            '</div>';

        return '<section class="mb-card" id="mbBehaviorCard">' +
            '<div class="mb-head">' +
            '  <div class="mb-title">' +
            '    <span>🧭 资金行为与市场推演（五维驾驶舱）</span>' +
            '    <span style="font-size:12px;font-weight:600;color:#64748b">' + esc(data.trade_date || '') + ' · 7年实证(' + esc(meta.start || '2020') + '~' + esc(meta.end || '2026') + ', IS ' + esc(meta.is_days || 1211) + '日 / OOS ' + esc(meta.oos_days || 485) + '日)</span>' +
            '    <span class="mb-note-pill">只读环境推演 · 不改写 Plan B 买卖仓位</span>' +
            '  </div>' +
            '  <div style="display:flex;align-items:center;gap:6px">' +
            '    <button type="button" class="mb-btn" data-mb-refresh="1">↻ 刷新推演</button>' +
            '  </div>' +
            '</div>' +
            stripHtml +
            anomStrip +
            execHtml +
            '<details id="mbDetailsDrawer"' + (state.detailOpen ? ' open' : '') + ' style="margin-top:6px">' +
            '  <summary style="cursor:pointer;font-size:12.5px;font-weight:700;color:#0f766e">📊 展开五维完整证据（资金日历7年表 · 容量承载 · 龙虎榜机构专用/宽基ETF · 异动红线名单 · 8大风格5日迁移）</summary>' +
            '  <div class="mb-grid">' + calCard + capCard + gameCard + regCard + migCard + '</div>' +
            '</details>' +
            '</section>';
    }

    function renderMount() {
        var el = state.mountEl;
        if (!el) return;
        ensureStyles();
        if (state.loading && !state.data) {
            el.innerHTML = '<section class="mb-card"><div style="font-size:13px;color:#475569">🧭 正在加载「资金行为与市场推演（五维驾驶舱）」…</div></section>';
            return;
        }
        if (state.error && !state.data) {
            el.innerHTML = '<section class="mb-card" style="border-left-color:#dc2626">' +
                '<div class="mb-head"><div class="mb-title">🧭 资金行为与市场推演加载失败</div>' +
                '<button type="button" class="mb-btn" data-mb-refresh="1">🔄 重试加载</button></div>' +
                '<div style="font-size:12.5px;color:#991b1b">' + esc(state.error) + '</div></section>';
            bindEvents(el);
            return;
        }
        if (!state.data) return;
        el.innerHTML = renderHtml(state.data);
        bindEvents(el);
    }

    function bindEvents(el) {
        var refBtn = el.querySelector('[data-mb-refresh]');
        if (refBtn) {
            refBtn.addEventListener('click', function () {
                loadData(true);
            });
        }
        var drw = el.querySelector('#mbDetailsDrawer');
        if (drw) {
            drw.addEventListener('toggle', function () {
                state.detailOpen = !!drw.open;
            });
        }
        el.querySelectorAll('[data-sc-kline]').forEach(function (btn) {
            btn.addEventListener('click', function () {
                var code = btn.getAttribute('data-sc-kline');
                var name = btn.getAttribute('data-sc-name') || code;
                if (typeof root.openKlineModal === 'function') {
                    root.openKlineModal(code, name);
                } else if (typeof root.openStockDetail === 'function') {
                    root.openStockDetail(code);
                }
            });
        });
    }

    function loadData(force) {
        var mySeq = ++state.seq;
        state.loading = true;
        state.error = '';
        if (!state.data) renderMount();
        var qs = [];
        if (state.tradeDate) qs.push('date=' + encodeURIComponent(state.tradeDate));
        if (force) qs.push('force=true');
        var url = '/api/market/behavior-context' + (qs.length ? ('?' + qs.join('&')) : '');
        fetch(url, { cache: 'no-store' })
            .then(function (r) {
                if (!r.ok) throw new Error('服务返回状态 ' + r.status);
                return r.json();
            })
            .then(function (d) {
                if (mySeq !== state.seq) return;
                if (!d || d.status !== 'ok') throw new Error((d && d.detail) || '推演数据格式异常');
                state.data = d;
                state.loading = false;
                renderMount();
            })
            .catch(function (err) {
                if (mySeq !== state.seq) return;
                state.loading = false;
                state.error = '暂时无法获取五维市场推演（' + String((err && err.message) || '网络异常') + '），可点击重试，不影响上方交易操作。';
                renderMount();
            });
    }

    function mount(el, opts) {
        if (!el) return;
        var td = String((opts && opts.tradeDate) || '').trim();
        var needFetch = !state.data || (td && state.data.trade_date !== td);
        state.mountEl = el;
        if (td) state.tradeDate = td;
        renderMount();
        if (needFetch) {
            loadData(false);
        }
    }

    var api = { mount: mount, renderHtml: renderHtml };
    root.MarketBehaviorPanel = api;
    if (typeof module !== 'undefined' && module.exports) {
        module.exports = api;
    }
})(typeof window !== 'undefined' ? window : globalThis);
