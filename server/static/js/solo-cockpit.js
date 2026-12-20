/* Solo-Trader Single-Screen A-Share Cockpit (read-only advisory + WeCom holding alert) */
(function (global) {
    'use strict';

    function esc(s) {
        return String(s == null ? '' : s)
            .replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;')
            .replace(/"/g, '&quot;').replace(/'/g, '&#39;');
    }

    function fmtNum(v, d) {
        if (v == null || v === '' || isNaN(Number(v))) return '—';
        return Number(v).toFixed(d == null ? 2 : d);
    }

    function fmtPct(v) {
        if (v == null || v === '' || isNaN(Number(v))) return '—';
        var n = Number(v);
        var cls = n > 0 ? '#ef4444' : (n < 0 ? '#16a34a' : '#64748b');
        return '<span style="color:' + cls + ';font-weight:600">' + (n > 0 ? '+' : '') + n.toFixed(2) + '%</span>';
    }

    function badge(text, tone) {
        var styles = {
            safe: 'background:#dcfce7;color:#166534;border:1px solid #86efac',
            danger: 'background:#fee2e2;color:#991b1b;border:1px solid #fca5a5',
            warning: 'background:#fef3c7;color:#92400e;border:1px solid #fcd34d',
            neutral: 'background:#f1f5f9;color:#475569;border:1px solid #cbd5e1'
        };
        return '<span style="display:inline-block;padding:2px 8px;border-radius:999px;font-size:12px;font-weight:600;white-space:nowrap;flex-shrink:0;' + (styles[tone] || styles.neutral) + '">' + esc(text) + '</span>';
    }

    var currentTradeDate = '';

    function stockLink(code, name) {
        return '<a href="javascript:void(0)" data-sc-diag="' + esc(code) + '" style="color:#2563eb;font-weight:600;text-decoration:none" title="点击秒诊明日怎么走">' +
            esc(code) + ' ' + esc(name || '') + '</a>' +
            ' <a href="javascript:void(0)" data-sc-kline="' + esc(code) + '" data-sc-name="' + esc(name || '') + '" style="font-size:11px;color:#64748b;text-decoration:none;margin-left:3px" title="查看K线">[K线]</a>';
    }

    function runDiagnosis(code, rootEl) {
        var clean = String(code || '').trim().slice(0, 6);
        var out = rootEl.querySelector('#scDiagOut');
        if (!out) return;
        if (!/^\d{6}$/.test(clean)) {
            out.innerHTML = '<div style="color:#b91c1c;font-size:13px">请输入 6 位股票代码（例如 002368、002371）</div>';
            return;
        }
        var inp = rootEl.querySelector('#scDiagInput');
        if (inp) inp.value = clean;
        out.innerHTML = '<div style="color:#64748b;font-size:13px">正在秒诊 ' + esc(clean) + ' …</div>';
        var url = '/api/strategy-center/stock-diagnosis/' + encodeURIComponent(clean) +
            (currentTradeDate ? '?trade_date=' + encodeURIComponent(currentTradeDate) : '');
        fetch(url, { cache: 'no-store' }).then(function (r) { return r.json(); }).then(function (d) {
            if (!d || d.status !== 'ok') {
                out.innerHTML = '<div style="color:#b91c1c;font-size:13px">' + esc((d && d.error) || '诊断失败') + '</div>';
                return;
            }
            var m = d.metrics || {}, diag = d.diagnosis || {}, scs = d.scenarios || [];
            out.innerHTML =
                '<div style="background:#f8fafc;border:1px solid #e2e8f0;border-radius:10px;padding:12px;margin-top:8px">' +
                '<div style="display:flex;justify-content:space-between;align-items:center;flex-wrap:wrap;gap:6px;margin-bottom:8px">' +
                '<strong style="font-size:15px">' + esc(d.stock_code + ' ' + d.stock_name) + ' <span style="font-weight:400;color:#64748b;font-size:12px">(' + esc(d.industry) + ' · ' + esc(d.trade_date) + ')</span></strong>' +
                badge(diag.label || '已诊断', diag.severity || 'neutral') +
                '</div>' +
                '<div style="display:grid;grid-template-columns:repeat(auto-fit,minmax(120px,1fr));gap:6px;font-size:12px;margin-bottom:8px">' +
                '<div>收盘：<b>' + fmtNum(m.close) + '</b> (' + fmtPct(m.change_pct) + ')</div>' +
                '<div>成交额：<b>' + fmtNum(m.amount_yi, 1) + '亿</b></div>' +
                '<div>5日量比：<b>' + (m.vol_ratio_5d == null ? '—' : fmtNum(m.vol_ratio_5d) + 'x') + '</b></div>' +
                '<div>MA5 / MA20：<b>' + fmtNum(m.ma5) + ' / ' + fmtNum(m.ma20) + '</b></div>' +
                '<div>支撑 / 压力：<b>' + fmtNum(m.support_ref) + ' / ' + fmtNum(m.resistance_20d) + '</b></div>' +
                '<div>硬止损位：<b style="color:#b91c1c">' + fmtNum(m.hard_stop) + '</b></div>' +
                '</div>' +
                '<div style="font-size:12px;color:#0f172a;margin-bottom:6px"><b>核心结论：</b>' + esc(diag.action || '') + '</div>' +
                '<ul style="margin:0;padding-left:18px;font-size:12px;color:#334155;line-height:1.6">' +
                scs.map(function (s) { return '<li>' + esc(s) + '</li>'; }).join('') +
                '</ul></div>';
        }).catch(function () {
            out.innerHTML = '<div style="color:#b91c1c;font-size:13px">网络请求失败，请稍后重试</div>';
        });
    }

    function sendHoldingNotify(btn) {
        if (!btn) return;
        btn.disabled = true;
        btn.textContent = '推送中…';
        var url = '/api/strategy-center/holding-guard/notify' +
            (currentTradeDate ? '?trade_date=' + encodeURIComponent(currentTradeDate) : '');
        fetch(url, { method: 'POST' }).then(function (r) { return r.json(); }).then(function (d) {
            btn.disabled = false;
            btn.textContent = (d && d.sent) ? '✅ 已推送到企微' : ('⚠️ ' + ((d && d.reason) || '未配置企微Webhook'));
            setTimeout(function () { btn.textContent = '📲 推送持仓预警到企微'; }, 4000);
        }).catch(function () {
            btn.disabled = false;
            btn.textContent = '❌ 推送失败';
            setTimeout(function () { btn.textContent = '📲 推送持仓预警到企微'; }, 3000);
        });
    }

    function render(data, container, opts) {
        currentTradeDate = String(data.trade_date || '');
        var mk = data.market || {}, aw = data.all_weather || {}, awReg = aw.regime || {};
        var sec = data.sector_rotation || {}, pb = data.playbooks || {}, hg = data.holdings_guard || {};
        var dragons = pb.dragons || [], pullbacks = pb.pullbacks || [], holdings = hg.items || [];
        var nuc = mk.nuclear_feedback || [];

        var cardStyle = 'background:#fff;border:1px solid #e2e8f0;border-radius:12px;padding:16px;margin-bottom:14px;box-shadow:0 1px 2px rgba(15,23,42,.04)';
        var thStyle = 'text-align:left;padding:8px 6px;border-bottom:1px solid #e2e8f0;font-size:12px;color:#475569;white-space:nowrap';
        var tdStyle = 'padding:8px 6px;border-bottom:1px solid #f1f5f9;font-size:12.5px;vertical-align:top';

        var html = '<div style="max-width:1360px;margin:0 auto;padding:4px 0 24px">';

        // Row 1: Market Regime + Instant Stock Diagnosis
        html += '<div style="display:grid;grid-template-columns:repeat(auto-fit,minmax(360px,1fr));gap:14px;margin-bottom:14px">';
        // Left: Market & Style Router
        var posTone = mk.position_cap_pct <= 20 ? 'danger' : (mk.position_cap_pct <= 40 ? 'warning' : 'safe');
        html += '<section style="' + cardStyle + ';margin-bottom:0">' +
            '<div style="display:flex;justify-content:space-between;align-items:center;gap:8px;margin-bottom:10px">' +
            '<div><div style="font-size:11px;color:#64748b;font-weight:600">STEP 1 · 今日能不能干（' + esc(currentTradeDate) + '）</div>' +
            '<h3 style="margin:2px 0 0;font-size:17px">' + esc(mk.cycle || '—') + ' · ' + esc(mk.style_route || '') + '</h3></div>' +
            badge('总仓位上限 ≤ ' + esc(mk.position_cap_pct) + '%', posTone) +
            '</div>' +
            '<p style="margin:0 0 10px;font-size:13px;color:#0f172a;line-height:1.55;background:#f8fafc;padding:8px 10px;border-radius:8px;border-left:3px solid #2563eb">' + esc(mk.headline || '') + '</p>' +
            '<div style="display:grid;grid-template-columns:repeat(4,1fr);gap:8px;font-size:12px;margin-bottom:10px">' +
            '<div><span style="color:#64748b">成交额</span><br><b>' + fmtNum(mk.total_amount_yi, 0) + '亿</b></div>' +
            '<div><span style="color:#64748b">红盘率</span><br><b>' + fmtNum(mk.breadth_pct, 1) + '%</b> (' + esc(mk.up_count) + '/' + esc(mk.down_count) + ')</div>' +
            '<div><span style="color:#64748b">涨停 / 跌停</span><br><b style="color:#ef4444">' + esc(mk.limit_up) + '</b> / <b style="color:#16a34a">' + esc(mk.limit_down) + '</b></div>' +
            '<div><span style="color:#64748b">等权指数/MA60</span><br><b>' + fmtNum(awReg.eq_idx, 1) + ' / ' + fmtNum(awReg.eq_ma60, 1) + '</b></div>' +
            '</div>' +
            '<div style="font-size:12px;color:#475569;margin-bottom:10px">全天候双引擎（2年+30.5%）：' + badge(aw.action_label || '—', aw.action === 'CASH_PROTECT' ? 'warning' : 'safe') + '</div>' +
            (nuc.length ? '<div style="font-size:12px;color:#991b1b;margin-bottom:10px">⚠️ 核按钮大面警示：' + nuc.slice(0, 4).map(function (x) { return esc(x.short_name) + '(' + fmtNum(x.pct, 1) + '%, ' + fmtNum(x.amt_yi, 1) + '亿)'; }).join(' · ') + '</div>' : '') +
            '<div style="display:flex;gap:8px;flex-wrap:wrap">' +
            '<button type="button" onclick="switchTab(\'early-briefing\')" style="padding:5px 10px;border:1px solid #cbd5e1;border-radius:6px;background:#fff;cursor:pointer;font-size:12px">🌅 盘前早报</button>' +
            '<button type="button" onclick="switchTab(\'review\')" style="padding:5px 10px;border:1px solid #cbd5e1;border-radius:6px;background:#fff;cursor:pointer;font-size:12px">📚 每日复盘</button>' +
            '<button type="button" onclick="switchTab(\'review-deduction\')" style="padding:5px 10px;border:1px solid #cbd5e1;border-radius:6px;background:#fff;cursor:pointer;font-size:12px">🎬 复盘视频</button>' +
            '<button type="button" onclick="switchTab(\'intraday-flow\')" style="padding:5px 10px;border:1px solid #cbd5e1;border-radius:6px;background:#fff;cursor:pointer;font-size:12px">🌊 盘中分时轮动</button>' +
            '</div></section>';

        // Right: Instant Stock Diagnosis (<300ms)
        html += '<section style="' + cardStyle + ';margin-bottom:0">' +
            '<div style="font-size:11px;color:#64748b;font-weight:600">STEP 2 · 极速个股秒诊（&lt;0.3秒 · 明天怎么走）</div>' +
            '<h3 style="margin:2px 0 8px;font-size:17px">输入 6 位代码，直接看支撑/压力/止损与明日三剧本</h3>' +
            '<form id="scDiagForm" style="display:flex;gap:8px">' +
            '<input id="scDiagInput" maxlength="6" placeholder="输入6位代码如 002368 / 002371" style="flex:1;padding:8px 10px;border:1px solid #cbd5e1;border-radius:8px;font-size:13px">' +
            '<button type="submit" style="padding:8px 16px;border:none;border-radius:8px;background:#2563eb;color:#fff;font-weight:600;cursor:pointer;font-size:13px">秒诊</button>' +
            '</form>' +
            '<div id="scDiagOut" style="margin-top:8px;font-size:12.5px;color:#64748b">提示：点击下方任意股票代码也可直接秒诊；或点右下角 AI 浮窗做深度对话。</div>' +
            '</section>';
        html += '</div>';

        // Row 2: Sector Rotation (Leading vs Lagging)
        html += '<section style="' + cardStyle + '">' +
            '<div style="font-size:11px;color:#64748b;font-weight:600;margin-bottom:6px">STEP 3 · 板块强弱轮动（一眼看清谁在领涨、谁在砸盘）</div>' +
            '<div style="display:grid;grid-template-columns:repeat(auto-fit,minmax(320px,1fr));gap:12px">' +
            '<div><div style="font-size:12.5px;font-weight:700;color:#b91c1c;margin-bottom:6px">🔥 领涨主线 Top 5</div><div style="display:flex;flex-wrap:wrap;gap:6px">' +
            (sec.leading || []).map(function (s) {
                return '<div style="background:#fef2f2;border:1px solid #fecaca;border-radius:8px;padding:6px 10px;font-size:12px"><b>' + esc(s.industry) + '</b> ' + fmtPct(s.avg_pct) + ' · 涨停' + esc(s.limit_up_cnt) + ' · 净流' + fmtNum(s.net_inflow_yi, 1) + '亿</div>';
            }).join('') + '</div></div>' +
            '<div><div style="font-size:12.5px;font-weight:700;color:#15803d;margin-bottom:6px">🧊 砸盘领跌 Top 3</div><div style="display:flex;flex-wrap:wrap;gap:6px">' +
            (sec.lagging || []).map(function (s) {
                return '<div style="background:#f0fdf4;border:1px solid #bbf7d0;border-radius:8px;padding:6px 10px;font-size:12px"><b>' + esc(s.industry) + '</b> ' + fmtPct(s.avg_pct) + ' · 净流' + fmtNum(s.net_inflow_yi, 1) + '亿</div>';
            }).join('') + '</div></div>' +
            '</div></section>';

        // Row 3: Holdings Guard (Real + Paper V2)
        html += '<section style="' + cardStyle + '">' +
            '<div style="display:flex;justify-content:space-between;align-items:center;flex-wrap:wrap;gap:8px;margin-bottom:8px">' +
            '<div><div style="font-size:11px;color:#64748b;font-weight:600">STEP 4 · 我的持仓防套牢体检（拿得住 vs 高开低走 / 放量滞涨 / 破位死扛）</div>' +
            '<h3 style="margin:2px 0 0;font-size:16px">当前监测 ' + esc(hg.count || 0) + ' 只持仓 · 危险预警 ' + esc(hg.alert_count || 0) + ' 只</h3></div>' +
            '<button type="button" id="scPushWecomBtn" style="padding:6px 12px;border:1px solid #2563eb;border-radius:8px;background:#eff6ff;color:#1d4ed8;font-weight:600;cursor:pointer;font-size:12px">📲 推送持仓预警到企微</button>' +
            '</div>';
        if (holdings.length) {
            html += '<div style="overflow-x:auto"><table style="width:100%;border-collapse:collapse"><thead><tr>' +
                '<th style="' + thStyle + '">股票 / 来源</th><th style="' + thStyle + '">现价 / 涨跌</th><th style="' + thStyle + '">成本 / 浮盈</th><th style="' + thStyle + '">5日量比 / MA5 / MA20</th><th style="' + thStyle + '">防套牢诊断</th><th style="' + thStyle + '">明确应对计划</th>' +
                '</tr></thead><tbody>' +
                holdings.map(function (h) {
                    return '<tr><td style="' + tdStyle + '">' + stockLink(h.stock_code, h.stock_name) + '<br><span style="font-size:11px;color:#64748b">' + esc(h.source === 'REAL' ? '真实持仓' : '模拟盘V2') + (h.qty ? ' · ' + h.qty + '股' : '') + '</span></td>' +
                        '<td style="' + tdStyle + '"><b>' + fmtNum(h.close) + '</b><br>' + fmtPct(h.change_pct) + '</td>' +
                        '<td style="' + tdStyle + '">' + (h.cost_price ? fmtNum(h.cost_price) + '<br>' + fmtPct(h.pnl_pct) : '—') + '</td>' +
                        '<td style="' + tdStyle + '">' + (h.vol_ratio_5d == null ? '—' : fmtNum(h.vol_ratio_5d) + 'x') + '<br><span style="color:#64748b">' + fmtNum(h.ma5) + ' / ' + fmtNum(h.ma20) + '</span></td>' +
                        '<td style="' + tdStyle + '">' + badge(h.label, h.severity) + '</td>' +
                        '<td style="' + tdStyle + ';max-width:340px">' + esc(h.action) + '</td></tr>';
                }).join('') + '</tbody></table></div>';
        } else {
            html += '<div style="font-size:13px;color:#64748b">当前暂无持仓记录；可在「自选股」中标记持仓股即可自动接入防套牢监测。</div>';
        }
        html += '</section>';

        // Row 3.5: 2-Year Empirical Backtest Proof Scorecard
        var bt = data.backtest_scorecard || {};
        var btRows = bt.rows || [];
        if (btRows.length) {
            html += '<section style="' + cardStyle + '">' +
                '<div style="display:flex;justify-content:space-between;align-items:center;flex-wrap:wrap;gap:8px;margin-bottom:8px">' +
                '<div><div style="font-size:11px;color:#64748b;font-weight:600">📊 2 年全市场实证回测绩效对比（' + esc(bt.period || '2024-12-20 ~ 2026-12-18') + ' · ' + esc(bt.trading_days || 484) + ' 交易日）</div>' +
                '<h3 style="margin:2px 0 0;font-size:16px">不拍脑袋选股：只保留 2 年样本内外双正的赚钱引擎</h3></div>' +
                '<span style="font-size:11.5px;color:#64748b">' + esc(bt.cost_model || '') + '</span>' +
                '</div>' +
                '<div style="overflow-x:auto"><table style="width:100%;border-collapse:collapse"><thead><tr>' +
                '<th style="' + thStyle + '">策略 / 轨道</th><th style="' + thStyle + '">胜率 / 盈亏比</th><th style="' + thStyle + '">IS (2025)</th><th style="' + thStyle + '">OOS (2026)</th><th style="' + thStyle + '">2年累计收益</th><th style="' + thStyle + '">最大回撤</th><th style="' + thStyle + '">实盘状态与纪律</th>' +
                '</tr></thead><tbody>' +
                btRows.map(function (b) {
                    var dim = b.tone === 'danger' ? 'opacity:0.72;background:#fef2f2' : '';
                    return '<tr style="' + dim + '"><td style="' + tdStyle + '"><b>' + esc(b.name) + '</b><br><span style="font-size:11px;color:#64748b">' + esc(b.note || '') + '</span></td>' +
                        '<td style="' + tdStyle + ';white-space:nowrap">' + esc(b.win_rate) + '<br><span style="color:#64748b;font-size:11px">' + esc(b.avg_ret) + '</span></td>' +
                        '<td style="' + tdStyle + ';white-space:nowrap"><b>' + esc(b.is_2025) + '</b></td>' +
                        '<td style="' + tdStyle + ';white-space:nowrap"><b>' + esc(b.oos_2026) + '</b></td>' +
                        '<td style="' + tdStyle + ';white-space:nowrap"><b>' + esc(b.cum_2y) + '</b></td>' +
                        '<td style="' + tdStyle + ';white-space:nowrap;color:#b91c1c"><b>' + esc(b.max_dd) + '</b></td>' +
                        '<td style="' + tdStyle + ';white-space:nowrap">' + badge(b.status, b.tone) + '</td></tr>';
                }).join('') + '</tbody></table></div></section>';
        }

        // Row 4: 2Y-Verified Dual-Track Individual Stock Pool + 09:26 Auction Light
        html += '<section style="' + cardStyle + '">' +
            '<div style="font-size:11px;color:#64748b;font-weight:600;margin-bottom:4px">STEP 5 · 实证双轨 A 股个股精选池（含 09:26 竞价红绿灯 · 仅供研究不自动下单）</div>' +
            '<h3 style="margin:0 0 10px;font-size:16px">轨道 A：实盘冠军主线身位龙（2年实证：胜率 52.1% / 笔均 +0.57% · 严守隔日不板即兑现，禁拿3天）</h3>' +
            '<div style="overflow-x:auto;margin-bottom:16px"><table style="width:100%;border-collapse:collapse"><thead><tr>' +
            '<th style="' + thStyle + '">股票 / 行业</th><th style="' + thStyle + '">身位角色</th><th style="' + thStyle + '">收盘 / 成交 / 换手 / 净流</th><th style="' + thStyle + '">09:26 竞价灯</th><th style="' + thStyle + '">触发条件</th><th style="' + thStyle + '">卖点铁律</th>' +
            '</tr></thead><tbody>' +
            (dragons.length ? dragons.map(function (x) {
                var lt = x.auction_light || {};
                return '<tr><td style="' + tdStyle + '">' + stockLink(x.stock_code, x.stock_name) + '<br><span style="font-size:11px;color:#64748b">' + esc(x.industry) + '</span></td>' +
                    '<td style="' + tdStyle + '"><b>' + esc(x.role) + '</b></td>' +
                    '<td style="' + tdStyle + '"><b>' + fmtNum(x.close) + '</b> (' + fmtPct(x.change_pct) + ')<br><span style="color:#64748b">' + fmtNum(x.amount_yi, 1) + '亿 · 换' + fmtNum(x.turnover_pct, 1) + '% · 净' + fmtNum(x.net_inflow_yi, 1) + '亿</span></td>' +
                    '<td style="' + tdStyle + '">' + badge(lt.label || '待竞价', lt.tone || 'neutral') + '</td>' +
                    '<td style="' + tdStyle + '">' + esc(x.trigger) + '</td>' +
                    '<td style="' + tdStyle + '">' + esc(x.stop_rule) + '</td></tr>';
            }).join('') : '<tr><td colspan="6" style="' + tdStyle + ';color:#64748b">当日无符合 5亿+ 连板条件的非 ST 标的</td></tr>') +
            '</tbody></table></div>' +
            '<h3 style="margin:0 0 10px;font-size:16px">轨道 B：2年实证正收益 · 全天候双引擎（A1 低波强趋势 / A2 冰点反攻 · +30.5% / 回撤 -9.2%）</h3>' +
            '<div style="overflow-x:auto"><table style="width:100%;border-collapse:collapse"><thead><tr>' +
            '<th style="' + thStyle + '">股票 / 行业 / 引擎</th><th style="' + thStyle + '">收盘 / 涨跌</th><th style="' + thStyle + '">成交额 / 5日量比 / 20日涨</th><th style="' + thStyle + '">09:26 竞价灯</th><th style="' + thStyle + '">入场纪律</th><th style="' + thStyle + '">止盈止损铁律</th>' +
            '</tr></thead><tbody>' +
            (pullbacks.length ? pullbacks.map(function (x) {
                var lt = x.auction_light || {};
                return '<tr><td style="' + tdStyle + '">' + stockLink(x.stock_code, x.stock_name) + '<br><span style="font-size:11px;color:#64748b">' + esc(x.industry) + (x.engine_label ? ' · ' + esc(x.engine_label) : '') + '</span></td>' +
                    '<td style="' + tdStyle + '"><b>' + fmtNum(x.close) + '</b><br>' + fmtPct(x.change_pct) + '</td>' +
                    '<td style="' + tdStyle + '">' + fmtNum(x.amount_yi, 1) + '亿 · <b>' + (x.vol_ratio_5d == null ? '—' : fmtNum(x.vol_ratio_5d) + 'x') + '</b><br><span style="color:#64748b">20日 ' + fmtPct(x.chg_20d_pct) + '</span></td>' +
                    '<td style="' + tdStyle + '">' + badge(lt.label || '待竞价', lt.tone || 'neutral') + '</td>' +
                    '<td style="' + tdStyle + '">' + esc(x.trigger) + '</td>' +
                    '<td style="' + tdStyle + '">' + esc(x.stop_rule) + '</td></tr>';
            }).join('') : '<tr><td colspan="6" style="' + tdStyle + ';background:#fffbeb;color:#92400e;font-weight:600">🛡️ 当前大盘处于弱势防守区（等权全A &lt; MA60 且非冰点反攻日），轨道 B 严格执行空仓防守（绝不抄底下跌中继）；原“裸缩量回踩MA5”经2年实证亏 -32.0% 已淘汰。</td></tr>') +
            '</tbody></table></div></section>';

        html += '</div>';
        container.innerHTML = html;

        // Bind events
        var form = container.querySelector('#scDiagForm');
        if (form) {
            form.addEventListener('submit', function (ev) {
                ev.preventDefault();
                var v = (container.querySelector('#scDiagInput') || {}).value || '';
                runDiagnosis(v, container);
            });
        }
        var pushBtn = container.querySelector('#scPushWecomBtn');
        if (pushBtn) {
            pushBtn.addEventListener('click', function () { sendHoldingNotify(pushBtn); });
        }
        container.addEventListener('click', function (ev) {
            var diagEl = ev.target && ev.target.closest ? ev.target.closest('[data-sc-diag]') : null;
            if (diagEl) {
                runDiagnosis(diagEl.getAttribute('data-sc-diag'), container);
                var box = container.querySelector('#scDiagForm');
                if (box && box.scrollIntoView) box.scrollIntoView({ behavior: 'smooth', block: 'center' });
                return;
            }
            var klEl = ev.target && ev.target.closest ? ev.target.closest('[data-sc-kline]') : null;
            if (klEl) {
                var kCode = klEl.getAttribute('data-sc-kline');
                var kName = klEl.getAttribute('data-sc-name');
                if (opts && typeof opts.openChart === 'function') {
                    opts.openChart(kCode, kName);
                } else if (typeof global.openStockDetail === 'function') {
                    global.openStockDetail(kCode);
                }
            }
        });
    }

    global.SoloCockpit = {
        load: function (dateStr, container, opts) {
            if (!container) return;
            container.innerHTML = '<div class="loading">正在加载我的实战交易台（情绪周期 / 板块轮动 / 三战法精选 / 持仓体检）…</div>';
            var td = String(dateStr || '').slice(0, 10);
            var url = '/api/strategy-center/solo-cockpit' + (/^\d{4}-\d{2}-\d{2}$/.test(td) ? '?trade_date=' + encodeURIComponent(td) : '');
            return fetch(url, { cache: 'no-store' })
                .then(function (r) { return r.json(); })
                .then(function (d) {
                    if (!d || d.status !== 'ok') {
                        container.innerHTML = '<div class="loading" style="color:#b91c1c">加载我的实战交易台失败：' + esc((d && d.reason) || '未知错误') + '</div>';
                        return;
                    }
                    render(d, container, opts || {});
                    if (opts && typeof opts.status === 'function') opts.status('已更新');
                })
                .catch(function (err) {
                    container.innerHTML = '<div class="loading" style="color:#b91c1c">请求失败：' + esc(err && err.message || err) + '</div>';
                });
        }
    };
})(window);
