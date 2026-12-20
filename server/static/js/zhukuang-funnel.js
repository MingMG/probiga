/* Standalone Zhukuang Blind Trend Funnel Review & 30-Day Paper Scorecard Tab.
 * Strictly separated from the 4-lane strategies and general 18:15 review.
 * No WeCom push during the 30-trading-day paper observation window.
 */
(function (root) {
    'use strict';

    function esc(v) {
        return String(v == null ? '' : v)
            .replace(/&/g, '&amp;')
            .replace(/</g, '&lt;')
            .replace(/>/g, '&gt;')
            .replace(/"/g, '&quot;');
    }

    function fmtNum(v, digits) {
        if (v == null || v === '' || isNaN(Number(v))) return '-';
        return Number(v).toFixed(digits == null ? 2 : digits);
    }

    function fmtPct(v) {
        if (v == null || v === '' || isNaN(Number(v))) return '-';
        var n = Number(v);
        return (n > 0 ? '+' : '') + n.toFixed(2) + '%';
    }

    function pctColor(v) {
        var n = Number(v);
        if (isNaN(n) || n === 0) return '#64748b';
        return n > 0 ? '#dc2626' : '#16a34a';
    }

    function stockLink(code, name) {
        var c = String(code || '').split('.')[0];
        var label = esc(name || c) + ' <span style="color:#64748b;font-size:11px">' + esc(c) + '</span>';
        if (/^\d{6}$/.test(c)) {
            return '<a href="javascript:void(0)" onclick="if(window.openStockDetail)openStockDetail(\'' + c + '\')" style="color:#1d4ed8;text-decoration:none;font-weight:600">' + label + '</a>';
        }
        return label;
    }

    function lightStyle(light) {
        if (light === 'RED') {
            return { bg: '#fef2f2', border: '#ef4444', badge: '#dc2626', text: '红灯休整 · 只复盘不开新仓' };
        }
        if (light === 'YELLOW') {
            return { bg: '#fffbeb', border: '#f59e0b', badge: '#d97706', text: '黄灯控仓 · 观察轻仓低吸' };
        }
        return { bg: '#f0fdf4', border: '#22c55e', badge: '#16a34a', text: '绿灯趋势 · 正常缩量低吸观察' };
    }

    function renderScorecard(sc) {
        sc = sc || {};
        var tracked = Number(sc.tracked_days || 0);
        var target = Number(sc.target_days || 30);
        var pctDone = Math.min(100, Math.round(tracked / Math.max(1, target) * 100));
        var hf = sc.horizons_fillable || {};
        var ref = sc.backtest_reference || {};
        var ref25 = ref.in_sample_2025 || {};
        var ref26 = ref.out_of_sample_2026 || {};
        var recent = sc.recent_signals || [];

        var horizonCols = ['1d', '3d', '5d', '10d'].map(function (h) {
            var item = hf[h] || {};
            return '<div style="padding:10px 12px;border:1px solid #e2e8f0;border-radius:8px;background:#fff">' +
                '<div style="font-size:12px;color:#64748b">可成交 ' + h + ' 净收益</div>' +
                '<div style="font-size:18px;font-weight:700;margin-top:4px;color:' + pctColor(item.mean_pct) + '">' + fmtPct(item.mean_pct) + '</div>' +
                '<div style="font-size:11px;color:#64748b;margin-top:2px">胜率 ' + (item.win_rate_pct != null ? item.win_rate_pct + '%' : '-') + ' ｜ 超额 ' + fmtPct(item.excess_pct) + ' ｜ n=' + (item.n || 0) + '</div>' +
                '</div>';
        }).join('');

        var recentRows = recent.length
            ? recent.slice(0, 15).map(function (r) {
                var stMap = {
                    FILLABLE_OPEN: '可成交',
                    PENDING_NEXT_DAY: '待次日开盘',
                    ONE_WORD_ZT: '一字涨停跳过',
                    OPEN_ZT: '开盘涨停跳过',
                    OPEN_CHASE_VETO: '高开追高否决',
                    OPEN_ABOVE_BAND: '超买点跳过',
                    GAP_DOWN_SKIP: '低开破位跳过',
                    SUSPENDED: '停牌跳过'
                };
                return '<tr>' +
                    '<td style="padding:6px 8px">' + esc(r.signal_date) + '</td>' +
                    '<td style="padding:6px 8px">' + stockLink(r.stock_code, r.stock_name) + '</td>' +
                    '<td style="padding:6px 8px">' + esc(r.primary_sector || '-') + '</td>' +
                    '<td style="padding:6px 8px">' + esc(stMap[r.status] || r.status) + '</td>' +
                    '<td style="padding:6px 8px;color:' + pctColor(r.open_pct) + '">' + fmtPct(r.open_pct) + '</td>' +
                    '<td style="padding:6px 8px;color:' + pctColor(r.ret_3d) + '">' + fmtPct(r.ret_3d) + '</td>' +
                    '<td style="padding:6px 8px;color:' + pctColor(r.ret_5d) + '">' + fmtPct(r.ret_5d) + '</td>' +
                    '</tr>';
            }).join('')
            : '<tr><td colspan="7" style="padding:12px;text-align:center;color:#94a3b8">模拟跟踪刚启动，待后续交易日自动累积真实次日验证记录</td></tr>';

        return '<section style="background:#f8fafc;border:1px solid #cbd5e1;border-radius:12px;padding:16px;margin-bottom:16px">' +
            '<div style="display:flex;justify-content:space-between;align-items:center;flex-wrap:wrap;gap:8px;margin-bottom:10px">' +
            '<div><strong style="font-size:15px">📊 独立模拟成绩单（30 个交易日真盘跟踪期）</strong>' +
            '<span style="margin-left:8px;padding:2px 8px;border-radius:999px;background:#e0f2fe;color:#0369a1;font-size:12px;font-weight:600">仅模拟观察 · 暂不发企微推送</span></div>' +
            '<div style="font-size:12px;color:#475569">进度：<strong>' + tracked + ' / ' + target + ' 交易日</strong>（' + pctDone + '%）｜ 累计信号 ' + (sc.total_signals || 0) + ' 笔（可成交 ' + (sc.fillable_signals || 0) + ' 笔）</div>' +
            '</div>' +
            '<div style="height:8px;background:#e2e8f0;border-radius:999px;overflow:hidden;margin-bottom:12px">' +
            '<div style="width:' + pctDone + '%;height:100%;background:#2563eb"></div></div>' +
            '<div style="display:grid;grid-template-columns:repeat(auto-fit,minmax(170px,1fr));gap:10px;margin-bottom:12px">' + horizonCols + '</div>' +
            '<div style="padding:10px 12px;border-radius:8px;background:#fff;border:1px dashed #cbd5e1;font-size:12px;color:#334155;margin-bottom:12px">' +
            '<strong>历史回测冻结基线（V2 缩量回踩低吸）：</strong>' +
            '2025 牛市（样本内）组合 <strong>' + fmtPct(ref25.portfolio_return_pct) + '</strong> / 回撤 ' + fmtPct(ref25.max_drawdown_pct) + ' / 胜率 ' + fmtNum(ref25.win_rate_pct, 1) + '% / 盈亏比 ' + fmtNum(ref25.profit_loss_ratio, 2) +
            ' ｜ 2026 熊市（全A -13.7%，冻结盲测）组合 <strong>' + fmtPct(ref26.portfolio_return_pct) + '</strong>（跑赢全A ' + fmtPct(ref26.excess_return_pct) + '）/ 回撤 ' + fmtPct(ref26.max_drawdown_pct) + ' / 3日 ' + fmtPct(ref26.fillable_3d_pct) + ' / 5日 ' + fmtPct(ref26.fillable_5d_pct) + '（' + esc(ref26.gates_passed || '') + '）' +
            '</div>' +
            '<details><summary style="cursor:pointer;font-size:12px;color:#334155;font-weight:600">展开近期模拟信号真实兑现明细（最近 ' + recent.length + ' 笔）</summary>' +
            '<div style="overflow-x:auto;margin-top:8px"><table style="width:100%;border-collapse:collapse;font-size:12px;background:#fff">' +
            '<thead><tr style="background:#f1f5f9;text-align:left"><th style="padding:6px 8px">信号日</th><th style="padding:6px 8px">股票</th><th style="padding:6px 8px">共振板块</th><th style="padding:6px 8px">次日开盘状态</th><th style="padding:6px 8px">次日开盘</th><th style="padding:6px 8px">3日净收益</th><th style="padding:6px 8px">5日净收益</th></tr></thead>' +
            '<tbody>' + recentRows + '</tbody></table></div></details>' +
            '</section>';
    }

    function renderReverseTable(title, items, emptyText) {
        var rows = (items || []).map(function (it) {
            return '<tr>' +
                '<td style="padding:6px 8px">' + stockLink(it.stock_code, it.stock_name) + '</td>' +
                '<td style="padding:6px 8px">' + fmtNum(it.close, 2) + '</td>' +
                '<td style="padding:6px 8px;color:' + pctColor(it.change_pct) + ';font-weight:600">' + fmtPct(it.change_pct) + '</td>' +
                '<td style="padding:6px 8px">' + fmtNum(it.vol_ratio_5d, 2) + 'x</td>' +
                '<td style="padding:6px 8px;font-size:11px;color:#475569">' + esc((it.sectors || []).slice(0, 2).join(' / ') || '-') + '</td>' +
                '</tr>';
        }).join('');
        if (!rows) {
            rows = '<tr><td colspan="5" style="padding:12px;text-align:center;color:#94a3b8">' + esc(emptyText) + '</td></tr>';
        }
        return '<div style="flex:1;min-width:300px;background:#fff;border:1px solid #e2e8f0;border-radius:10px;padding:12px">' +
            '<div style="font-weight:700;font-size:13px;margin-bottom:8px">' + esc(title) + '</div>' +
            '<div style="overflow-x:auto"><table style="width:100%;border-collapse:collapse;font-size:12px">' +
            '<thead><tr style="background:#f8fafc;text-align:left"><th style="padding:6px 8px">股票</th><th style="padding:6px 8px">收盘</th><th style="padding:6px 8px">涨跌</th><th style="padding:6px 8px">5日量比</th><th style="padding:6px 8px">板块</th></tr></thead>' +
            '<tbody>' + rows + '</tbody></table></div></div>';
    }

    function renderDailyView(data, onPickDate) {
        var daily = data.daily;
        var sc = data.scorecard || {};
        var dates = data.available_dates || [];
        var dateOptions = dates.map(function (d) {
            return '<option value="' + esc(d) + '"' + (d === data.trade_date ? ' selected' : '') + '>' + esc(d) + '</option>';
        }).join('');

        var header = '<div style="display:flex;justify-content:space-between;align-items:center;flex-wrap:wrap;gap:10px;margin-bottom:14px">' +
            '<div><h2 style="margin:0;font-size:18px">🧺 竹筐盲选复盘（独立策略与独立复盘）</h2>' +
            '<div style="font-size:12px;color:#64748b;margin-top:3px">与四类策略及通用 18:15 复盘完全隔离 ｜ 每日清零去锚定 ｜ 缩量回踩 20 日线低吸观察</div></div>' +
            '<div style="display:flex;align-items:center;gap:8px">' +
            (dates.length ? '<label style="font-size:12px;color:#475569">复盘日期：<select id="zkDateSelect" style="padding:4px 8px;border:1px solid #cbd5e1;border-radius:6px;font-size:12px">' + dateOptions + '</select></label>' : '') +
            '<button type="button" id="zkRefreshBtn" style="padding:5px 12px;border:1px solid #cbd5e1;border-radius:6px;background:#fff;cursor:pointer;font-size:12px">刷新</button>' +
            '</div></div>';

        if (!daily) {
            return header + renderScorecard(sc) +
                '<div style="padding:24px;text-align:center;background:#fff;border:1px solid #e2e8f0;border-radius:10px;color:#64748b">暂无已持久化的每日竹筐复盘记录，待收盘后定时任务自动生成。</div>';
        }

        var gate = daily.market_gate || {};
        var ls = lightStyle(gate.light);
        var counts = daily.funnel_counts || {};
        var rev = daily.reverse_sort_review || {};
        var res = daily.resonance || {};
        var focus = daily.focus || [];
        var backup = daily.backup || [];

        var gateBanner = '<div style="background:' + ls.bg + ';border:1px solid ' + ls.border + ';border-radius:10px;padding:12px 16px;margin-bottom:16px">' +
            '<div style="display:flex;align-items:center;flex-wrap:wrap;gap:10px">' +
            '<span style="background:' + ls.badge + ';color:#fff;padding:3px 10px;border-radius:999px;font-size:12px;font-weight:700">' + esc(ls.text) + '</span>' +
            '<span style="font-size:13px;font-weight:600;color:#0f172a">' + esc(daily.trade_date) + ' ｜ ' + esc(gate.cycle_label || gate.cycle || '-') + ' ｜ 两市成交 ' + fmtNum(gate.turnover_wan_yi, 2) + ' 万亿 ｜ 上涨占比 ' + fmtNum(gate.up_pct, 1) + '% ｜ 涨停 ' + (gate.limit_up_count || 0) + ' / 跌停 ' + (gate.limit_down_count || 0) + '</span>' +
            '</div>' +
            '<div style="font-size:12px;color:#334155;margin-top:6px">判定依据：' + esc((gate.reasons || []).join('；') || '-') + ' ｜ 模拟仓位上限：<strong>' + fmtNum(gate.strategy_position_cap_pct, 0) + '%</strong> ｜ 冷宫池：' + (daily.cold_pool_size || 0) + ' 只（刷新于 ' + esc(daily.cold_pool_refreshed_date || '-') + '）</div>' +
            '</div>';

        // Funnel pipeline bar
        var funnelBar = '<div style="display:grid;grid-template-columns:repeat(auto-fit,minmax(130px,1fr));gap:8px;margin-bottom:16px">' +
            [
                ['1. 干净冷宫池', counts.cold_pool || 0, '剔ST/雷区/高波妖股'],
                ['2. 日线缩量回踩', counts.pass_daily || 0, '20日上升+缩量≤0.85'],
                ['3. 周线趋势过滤', counts.pass_weekly || 0, '站上20周线无强压'],
                ['4. 月线中低位', counts.pass_monthly || 0, '3年分位≤65%'],
                ['5. 今日备胎池', (backup || []).length, '每日清零盲筛'],
                ['6. 潜力关注', (focus || []).length, '四维优选(模拟观察)']
            ].map(function (step) {
                return '<div style="background:#fff;border:1px solid #e2e8f0;border-radius:8px;padding:10px 12px">' +
                    '<div style="font-size:11px;color:#64748b">' + esc(step[0]) + '</div>' +
                    '<div style="font-size:20px;font-weight:700;color:#0f172a;margin:2px 0">' + step[1] + '</div>' +
                    '<div style="font-size:11px;color:#94a3b8">' + esc(step[2]) + '</div></div>';
            }).join('') + '</div>';

        // Reverse-sort review
        var reverseSection = '<section style="margin-bottom:16px">' +
            '<div style="font-size:14px;font-weight:700;margin-bottom:8px">🔄 反向排序复盘视角 · <span style="color:#2563eb">' + esc(rev.mode_label || '-') + '</span></div>' +
            '<div style="display:flex;gap:12px;flex-wrap:wrap">' +
            renderReverseTable('📉 普涨/分化看跌幅榜：缩量回踩均线（性价比低吸）', rev.pullback_top, '当日非该视角或无符合条件标的') +
            renderReverseTable('📈 普跌/分化看涨幅榜：逆势抗跌有还手', rev.resilient_top, '当日非该视角或无符合条件标的') +
            '</div></section>';

        // Resonance: Horizontal sectors + Vertical persistent cores
        var secRows = (res.resonance_sectors || []).map(function (s) {
            return '<tr>' +
                '<td style="padding:6px 8px;font-weight:600">' + esc(s.sector) + (s.is_resonance_mainline ? ' <span style="background:#fee2e2;color:#b91c1c;padding:1px 6px;border-radius:4px;font-size:11px">盲选共振</span>' : '') + '</td>' +
                '<td style="padding:6px 8px">' + s.hit_count + ' 只</td>' +
                '<td style="padding:6px 8px">' + (s.above_ma20 ? '✅ 站上20日线' : '⚠️ 20日线下') + '</td>' +
                '<td style="padding:6px 8px;color:' + pctColor(s.ret_5d) + '">' + fmtPct(s.ret_5d) + '</td>' +
                '<td style="padding:6px 8px">' + (s.old_actor_120d || 0) + ' 天</td>' +
                '</tr>';
        }).join('') || '<tr><td colspan="5" style="padding:12px;text-align:center;color:#94a3b8">当日备胎分散，未形成 ≥2 只板块聚类</td></tr>';

        var corePills = (res.persistent_cores || []).map(function (c) {
            return '<span style="display:inline-block;padding:4px 10px;margin:0 6px 6px 0;background:#eff6ff;border:1px solid #bfdbfe;border-radius:999px;font-size:12px">' +
                stockLink(c.stock_code, c.stock_name) + ' · 近5日<strong>' + c.hits_5d + '</strong>次 / 近10日<strong>' + c.hits_10d + '</strong>次</span>';
        }).join('') || '<span style="color:#94a3b8;font-size:12px">近 5/10 日暂无重复命中核心（需连续运行数日后累积）</span>';

        var resonanceSection = '<section style="display:flex;gap:12px;flex-wrap:wrap;margin-bottom:16px">' +
            '<div style="flex:2;min-width:340px;background:#fff;border:1px solid #e2e8f0;border-radius:10px;padding:12px">' +
            '<div style="font-weight:700;font-size:13px;margin-bottom:8px">🧭 横向板块共振反推（≥3 只备胎触发盲选共振主线：' + (res.mainline_resonance_count || 0) + ' 条）</div>' +
            '<table style="width:100%;border-collapse:collapse;font-size:12px">' +
            '<thead><tr style="background:#f8fafc;text-align:left"><th style="padding:6px 8px">板块</th><th style="padding:6px 8px">备胎命中</th><th style="padding:6px 8px">板块趋势</th><th style="padding:6px 8px">近5日</th><th style="padding:6px 8px">120日老演员</th></tr></thead>' +
            '<tbody>' + secRows + '</tbody></table></div>' +
            '<div style="flex:1;min-width:260px;background:#fff;border:1px solid #e2e8f0;border-radius:10px;padding:12px">' +
            '<div style="font-weight:700;font-size:13px;margin-bottom:8px">🔁 纵向持续走强核心（多日清零重复命中）</div>' +
            '<div>' + corePills + '</div></div></section>';

        // Focus (3-5) & Backup (10-20)
        var focusRows = focus.map(function (f) {
            var bd = f.score_breakdown || {};
            var tp = f.trade_plan || {};
            return '<tr>' +
                '<td style="padding:8px">' + stockLink(f.stock_code, f.stock_name) + '<div style="font-size:11px;color:#64748b">' + esc(f.primary_sector || f.industry || '-') + '</div></td>' +
                '<td style="padding:8px"><strong>' + fmtNum(f.score_4d, 1) + '</strong><div style="font-size:11px;color:#64748b">额' + fmtNum(bd.turnover_cap, 0) + '/板' + fmtNum(bd.sector_trend, 0) + '/老' + fmtNum(bd.old_actor_memory, 0) + '/蹲' + fmtNum(bd.squat_quality, 0) + '</div></td>' +
                '<td style="padding:8px">' + fmtNum(f.close, 2) + '<div style="font-size:11px;color:' + pctColor(f.change_pct) + '">' + fmtPct(f.change_pct) + '</div></td>' +
                '<td style="padding:8px">' + fmtNum(f.vol_ratio_5d, 2) + 'x<div style="font-size:11px;color:#64748b">离20日 ' + fmtPct(f.bias_ma20_pct) + '</div></td>' +
                '<td style="padding:8px">' + fmtNum((f.month_pos_3y || 0) * 100, 0) + '%<div style="font-size:11px;color:#64748b">市值 ' + fmtNum(f.float_cap_yi, 0) + '亿</div></td>' +
                '<td style="padding:8px;font-size:11px;color:#334155">' + (gate.no_trade ? '<span style="color:#dc2626;font-weight:700">红灯冻结 · 仅观察</span>' : ('低吸带 ' + esc((tp.dip_buy_band || []).join('~')) + ' ｜ 止损 ' + fmtNum(tp.hard_stop_pct, 0) + '% ｜ 5日复评')) + '</td>' +
                '</tr>';
        }).join('') || '<tr><td colspan="6" style="padding:14px;text-align:center;color:#94a3b8">当日无达到四维优选门槛的标的（严格宁缺毋滥）</td></tr>';

        var backupRows = backup.map(function (b) {
            return '<tr>' +
                '<td style="padding:6px 8px">' + stockLink(b.stock_code, b.stock_name) + '</td>' +
                '<td style="padding:6px 8px">' + fmtNum(b.health_score, 1) + '</td>' +
                '<td style="padding:6px 8px">' + fmtNum(b.close, 2) + '</td>' +
                '<td style="padding:6px 8px;color:' + pctColor(b.change_pct) + '">' + fmtPct(b.change_pct) + '</td>' +
                '<td style="padding:6px 8px">' + fmtNum(b.vol_ratio_5d, 2) + 'x</td>' +
                '<td style="padding:6px 8px">' + fmtPct(b.bias_ma20_pct) + '</td>' +
                '<td style="padding:6px 8px">' + fmtNum((b.month_pos_3y || 0) * 100, 0) + '%</td>' +
                '<td style="padding:6px 8px;font-size:11px;color:#475569">' + esc((b.sectors || []).slice(0, 2).join(' / ') || b.industry || '-') + '</td>' +
                '</tr>';
        }).join('') || '<tr><td colspan="8" style="padding:12px;text-align:center;color:#94a3b8">当日无通过日→周→月三级盲筛的备胎</td></tr>';

        var focusSection = '<section style="background:#fff;border:1px solid #e2e8f0;border-radius:10px;padding:14px;margin-bottom:16px">' +
            '<div style="font-weight:700;font-size:14px;margin-bottom:8px">🎯 四维优选潜力关注（' + focus.length + ' 只 · 模拟跟踪观察）</div>' +
            '<div style="overflow-x:auto"><table style="width:100%;border-collapse:collapse;font-size:12px">' +
            '<thead><tr style="background:#f8fafc;text-align:left"><th style="padding:8px">股票 / 主板块</th><th style="padding:8px">四维分</th><th style="padding:8px">收盘 / 涨跌</th><th style="padding:8px">量比 / 乖离</th><th style="padding:8px">3年位置 / 市值</th><th style="padding:8px">次日观察纪律</th></tr></thead>' +
            '<tbody>' + focusRows + '</tbody></table></div></section>';

        var backupSection = '<section style="background:#fff;border:1px solid #e2e8f0;border-radius:10px;padding:14px">' +
            '<details open><summary style="cursor:pointer;font-weight:700;font-size:14px">📋 今日盲筛备胎池（' + backup.length + ' 只 · 每日盘后清零重选）</summary>' +
            '<div style="overflow-x:auto;margin-top:8px"><table style="width:100%;border-collapse:collapse;font-size:12px">' +
            '<thead><tr style="background:#f8fafc;text-align:left"><th style="padding:6px 8px">股票</th><th style="padding:6px 8px">结构分</th><th style="padding:6px 8px">收盘</th><th style="padding:6px 8px">涨跌</th><th style="padding:6px 8px">5日量比</th><th style="padding:6px 8px">20日乖离</th><th style="padding:6px 8px">3年分位</th><th style="padding:6px 8px">板块</th></tr></thead>' +
            '<tbody>' + backupRows + '</tbody></table></div></details></section>';

        return header + renderScorecard(sc) + gateBanner + funnelBar + reverseSection + resonanceSection + focusSection + backupSection;
    }

    function load(tradeDate, container, opts) {
        opts = opts || {};
        if (!container) return Promise.resolve();
        container.innerHTML = '<div class="loading">正在加载竹筐盲选复盘与 30 日模拟成绩单…</div>';
        var url = '/api/strategy-center/zhukuang-funnel' + (tradeDate ? ('?trade_date=' + encodeURIComponent(tradeDate)) : '');
        return fetch(url, { credentials: 'same-origin' })
            .then(function (r) {
                if (!r.ok) throw new Error('HTTP ' + r.status);
                return r.json();
            })
            .then(function (data) {
                container.innerHTML = renderDailyView(data);
                if (typeof opts.status === 'function') {
                    opts.status('竹筐盲选复盘已加载（' + (data.trade_date || '待生成') + ' · 仅模拟跟踪）', false);
                }
                var sel = container.querySelector('#zkDateSelect');
                if (sel) {
                    sel.addEventListener('change', function () {
                        load(sel.value, container, opts);
                    });
                }
                var btn = container.querySelector('#zkRefreshBtn');
                if (btn) {
                    btn.addEventListener('click', function () {
                        load(sel ? sel.value : tradeDate, container, opts);
                    });
                }
            })
            .catch(function (err) {
                container.innerHTML = '<div class="loading" style="color:#dc2626">加载竹筐盲选复盘失败：' + esc(err && err.message ? err.message : err) + '</div>';
            });
    }

    root.ZhukuangFunnel = { load: load };
})(window);
