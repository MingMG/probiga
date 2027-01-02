/* ProBigA V3 'Follow the Market' 4-Gear Interactive Desk
 * Mounted cleanly inside 🎯 今日交易 (SoloCockpit):
 *   - 4-Gear Causal Chain Bar (① 天气 -> ② 板块5阶段 -> ③ 3桶选股 -> ④ 持仓拿/跑)
 *   - Gear ② 5-Stage Sector Radar (3-day rank trajectory + turnover share + ebb/trap blocking)
 *   - Gear ③ Click-linked 3-Bucket Stock Picker (紫光基因抗跌核心 / 刚放量未加速中军 / 早盘领涨先锋)
 *     with 1-click Hide 688/Landmine/Pullback>=4%, 2/2 Full-Slot Lock, K-line, Ask AI & 3s Quick-Trade
 *   - Gear ④ Holding Card Overlay (upgrades SoloCockpit holding cards with Sector Stage, Relative-to-Sector
 *     Lagging Alert & Empirically-Calibrated Rule 3 Hold-vs-Exit Command)
 *   - Gear ⑤ One-Screen 6-Line Copyable Brief + Honest 2025/2026 OOS Backtest Evidence Disclosure
 */
(function (global) {
    'use strict';

    var state = {
        mountEl: null,
        rootEl: null,
        ctx: {},
        data: null,
        selectedSector: '',
        bucketsData: null,
        activeBucket: 'all',
        hideTraps: true,
        reqSeq: 0,
        secSeq: 0
    };

    function esc(s) {
        return String(s == null ? '' : s)
            .replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;')
            .replace(/"/g, '&quot;').replace(/'/g, '&#39;');
    }

    function fmtNum(v, d) {
        if (v == null || v === '' || isNaN(Number(v))) return '—';
        return Number(v).toFixed(d == null ? 2 : d);
    }

    function fmtSigned(v, suffix) {
        if (v == null || v === '' || isNaN(Number(v))) return '—';
        var n = Number(v);
        return (n > 0 ? '+' : '') + n.toFixed(2) + (suffix == null ? '%' : suffix);
    }

    function toneClr(v) {
        if (v == null || isNaN(Number(v))) return '#64748b';
        return Number(v) > 0 ? '#dc2626' : (Number(v) < 0 ? '#16a34a' : '#64748b');
    }

    function ensureStyles() {
        if (typeof document === 'undefined' || document.getElementById('fmV3Styles')) return;
        var st = document.createElement('style');
        st.id = 'fmV3Styles';
        st.textContent = [
            '.fm-card{background:#fff;border:1px solid #e2e8f0;border-radius:12px;padding:15px 16px;margin-bottom:13px;box-shadow:0 1px 2px rgba(15,23,42,.04);min-width:0}',
            '.fm-chain{display:grid;grid-template-columns:repeat(4,minmax(0,1fr));gap:8px;margin-bottom:13px}',
            '.fm-chain-step{background:#fff;border:1px solid #cbd5e1;border-radius:10px;padding:9px 11px;min-width:0}',
            '.fm-chain-step.is-on{border-color:#2563eb;background:#f8fbff}',
            '.fm-chain-step.is-red{border-color:#dc2626;background:#fef2f2}',
            '.fm-grid{display:grid;grid-template-columns:minmax(0,5fr) minmax(0,7fr);gap:13px;margin-bottom:13px;align-items:start}',
            '.fm-sec-btn{width:100%;text-align:left;border:1px solid #e2e8f0;border-radius:10px;background:#f8fafc;padding:10px 12px;cursor:pointer;transition:all .12s;margin-bottom:8px;display:block}',
            '.fm-sec-btn:hover{border-color:#2563eb;background:#f8fbff}',
            '.fm-sec-btn.is-sel{border:2px solid #2563eb;background:#eff6ff}',
            '.fm-stk{border:1px solid #e2e8f0;border-radius:10px;background:#f8fafc;padding:10px 12px;margin-bottom:8px;min-width:0}',
            '.fm-stk.is-muted{opacity:.72;border-style:dashed}',
            '.fm-badge{display:inline-flex;align-items:center;padding:2px 8px;border-radius:999px;font-size:11.5px;font-weight:700;white-space:nowrap;border:1px solid #cbd5e1;background:#fff;color:#475569}',
            '.fm-badge.bull,.fm-badge.safe{background:#dcfce7;border-color:#86efac;color:#166534}',
            '.fm-badge.warn,.fm-badge.warning{background:#fef3c7;border-color:#fcd34d;color:#92400e}',
            '.fm-badge.danger{background:#fee2e2;border-color:#fca5a5;color:#991b1b}',
            '.fm-badge.info{background:#eff6ff;border-color:#bfdbfe;color:#1d4ed8}',
            '.fm-brief-grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(240px,1fr));gap:8px}',
            '.fm-brief-item{background:#f8fafc;border:1px solid #e2e8f0;border-radius:8px;padding:8px 10px;font-size:12px}',
            '.fm-hold-cmd{margin-top:8px;padding:8px 10px;border-radius:8px;font-size:12px;line-height:1.55;border:1px solid #cbd5e1;background:#f8fafc}',
            '.fm-hold-cmd.safe{background:#f0fdf4;border-color:#86efac;color:#166534}',
            '.fm-hold-cmd.warning{background:#fffbeb;border-color:#fcd34d;color:#92400e}',
            '.fm-hold-cmd.danger{background:#fef2f2;border-color:#fca5a5;color:#991b1b}',
            '@media (max-width:960px){.fm-chain{grid-template-columns:repeat(2,minmax(0,1fr))}.fm-grid{grid-template-columns:1fr}}'
        ].join('\n');
        document.head.appendChild(st);
    }

    function showToast(msg) {
        if (typeof document === 'undefined') return;
        var old = document.getElementById('fmV3Toast');
        if (old) old.remove();
        var t = document.createElement('div');
        t.id = 'fmV3Toast';
        t.style.cssText = 'position:fixed;left:50%;bottom:24px;transform:translateX(-50%);z-index:10060;padding:8px 16px;border-radius:999px;background:#0f172a;color:#f8fafc;font-size:12.5px;font-weight:600;box-shadow:0 10px 28px rgba(15,23,42,.35);pointer-events:none';
        t.textContent = String(msg || '');
        document.body.appendChild(t);
        setTimeout(function () { if (t.parentNode) t.remove(); }, 2400);
    }

    function copyText(txt, label) {
        var val = String(txt || '').trim();
        if (!val) return;
        if (typeof navigator !== 'undefined' && navigator.clipboard && navigator.clipboard.writeText) {
            navigator.clipboard.writeText(val).then(function () {
                showToast('📋 已复制 ' + (label || val));
            }).catch(function () { showToast('已复制 ' + (label || val)); });
        } else {
            showToast('内容：' + (label || val));
        }
    }

    function enrichHoldingCards(rootEl, cmdList) {
        if (!rootEl || !Array.isArray(cmdList) || !cmdList.length) return;
        var byCode = Object.create(null);
        cmdList.forEach(function (c) { if (c && c.stock_code) byCode[c.stock_code] = c; });
        rootEl.querySelectorAll('[data-sc-hold-cmd]').forEach(function (slot) {
            var code = slot.getAttribute('data-sc-hold-cmd');
            var cmd = byCode[code];
            if (!cmd) return;
            var relTxt = cmd.relative_to_sector_pct != null
                ? (' · 相对所属板块 <b style="color:' + toneClr(cmd.relative_to_sector_pct) + '">' + fmtSigned(cmd.relative_to_sector_pct) + '</b>')
                : '';
            slot.innerHTML =
                '<div class="fm-hold-cmd ' + esc(cmd.command_tone || 'warning') + '">' +
                '  <div style="display:flex;align-items:center;gap:6px;flex-wrap:wrap;margin-bottom:3px">' +
                '    <span class="fm-badge ' + esc(cmd.command_tone || 'warning') + '">④ ' + esc(cmd.command_badge) + '</span>' +
                '    <span style="font-size:11.5px;opacity:.9">板块阶段：<b>' + esc(cmd.sector_stage_label || '—') + '</b>' + relTxt + '</span>' +
                '  </div>' +
                '  <div><b>判定依据：</b>' + esc(cmd.rule || '') + '</div>' +
                '  <div style="margin-top:2px"><b>👉 拿/跑指令：</b>' + esc(cmd.action || '') + '</div>' +
                '</div>';
        });
    }

    function renderPanel() {
        var el = state.mountEl;
        var d = state.data;
        if (!el || !d) return;
        ensureStyles();

        var w = d.weather || {};
        var radar = d.sector_radar || {};
        var activeSecs = radar.active_mainlines || [];
        var ebbSecs = radar.ebb_and_traps || [];
        var tb = state.bucketsData || d.three_buckets || {};
        var brief = d.one_screen_brief || [];
        var bt = d.backtest_evidence || {};
        var ctx = state.ctx || {};
        var cs = (ctx.compoundSizing && ctx.compoundSizing.current_equity != null) ? ctx.compoundSizing : (d.compound_sizing || {});
        var brakeLevel = Number(cs.brake_level || 0);
        var brakeScale = cs.brake_scale != null ? Number(cs.brake_scale) : 1.0;
        var followBudget = cs.follow_budget_yuan != null ? Number(cs.follow_budget_yuan) : 25000 * brakeScale;
        var isFullSlots = !!ctx.isFullSlots;
        var remainingCash = cs.available_cash != null ? Number(cs.available_cash) : Number(ctx.remainingCash || 0);
        var usedSlots = Number(ctx.usedSlots || 0);
        var isRed = w.light === 'RED';

        var selSec = activeSecs.find(function (s) { return s.name === state.selectedSector; }) || activeSecs[0] || null;

        // 1. 4-Gear Causal Chain Bar
        var chainHtml = '<div class="fm-chain">' +
            '<div class="fm-chain-step ' + (isRed ? 'is-red' : 'is-on') + '"><div style="font-size:11px;color:#64748b;font-weight:700">① 天气定仓</div><div style="font-size:12.5px;font-weight:800;margin-top:2px">' + esc(w.tag || '—') + '</div></div>' +
            '<div class="fm-chain-step ' + (selSec ? 'is-on' : '') + '"><div style="font-size:11px;color:#64748b;font-weight:700">② 板块 5 阶段</div><div style="font-size:12.5px;font-weight:800;margin-top:2px">' + (selSec ? esc(selSec.name + ' · ' + selSec.stage_label) : '❄️ 全线退潮无主线') + '</div></div>' +
            '<div class="fm-chain-step ' + (!isRed && !isFullSlots ? 'is-on' : '') + '"><div style="font-size:11px;color:#64748b;font-weight:700">③ 3 桶挑核心</div><div style="font-size:12.5px;font-weight:800;margin-top:2px">' + (isRed ? '🔒 红灯锁死开仓' : (isFullSlots ? '⏸️ 满 2/2 只仅观察' : '✅ 可从主线选核心')) + '</div></div>' +
            '<div class="fm-chain-step is-on"><div style="font-size:11px;color:#64748b;font-weight:700">④ 持仓拿/跑</div><div style="font-size:12.5px;font-weight:800;margin-top:2px">' + (usedSlots > 0 ? (usedSlots + '/2 只实时盯盘') : '0/2 只 · 空仓等买点') + '</div></div>' +
            '</div>';

        // 2. Gear ② 5-Stage Sector Radar
        var secHtml = '<section class="fm-card" style="margin-bottom:0">' +
            '<div style="display:flex;justify-content:space-between;align-items:flex-start;gap:8px;flex-wrap:wrap;margin-bottom:8px">' +
            '  <div><h3 style="margin:0;font-size:15.5px">② 钱往哪流 · 板块 5 阶段雷达</h3>' +
            '  <div style="font-size:11.5px;color:#64748b;margin-top:2px">3~5日排名轨迹 + 成交占比 + 红盘率定性，拦掉缩量一日游；点板块联动右侧 3 桶选股</div></div>' +
            '  <button type="button" class="sc-v2-btn" onclick="switchTab(\'workbench\')">🌊 看大盘全景分时 →</button>' +
            '</div>';

        if (!activeSecs.length) {
            secHtml += '<div style="padding:12px;border-radius:8px;border:1px dashed #dc2626;background:#fef2f2;color:#991b1b;font-size:12px;font-weight:600">当前无任何主线处于可做阶段，管住手不硬找机会。</div>';
        } else {
            secHtml += activeSecs.map(function (s) {
                var isSel = selSec && selSec.name === s.name;
                var hTag = (s.holding_hits && s.holding_hits.length)
                    ? (' <span class="fm-badge danger">📌 持仓：' + esc(s.holding_hits.join('、')) + '</span>')
                    : '';
                return '<button type="button" class="fm-sec-btn' + (isSel ? ' is-sel' : '') + '" data-fm-sec="' + esc(s.name) + '">' +
                    '<div style="display:flex;justify-content:space-between;align-items:center;gap:6px;flex-wrap:wrap">' +
                    '  <div style="display:flex;align-items:center;gap:5px;flex-wrap:wrap">' +
                    '    <strong style="font-size:14px;color:#0f172a">' + esc(s.name) + '</strong>' +
                    '    <span class="fm-badge ' + esc(s.stage_tone || '') + '">' + esc(s.stage_label || '') + '</span>' + hTag +
                    '  </div>' +
                    '  <span style="font-size:14px;font-weight:800;color:' + toneClr(s.pct) + '">' + fmtSigned(s.pct) + '</span>' +
                    '</div>' +
                    '<div style="font-size:11.5px;color:#475569;margin-top:4px">红盘 <b>' + fmtNum(s.breadth_pct, 0) + '%</b> · 成交 <b>' + fmtNum(s.amount_yi, 0) + '亿</b>（占比 ' + fmtNum(s.amount_share_pct, 1) + '%） · 轨迹：<b>' + esc(s.trajectory || '') + '</b></div>' +
                    '<div style="font-size:11.5px;color:#334155;margin-top:3px">👉 ' + esc(s.advice || '') + '</div>' +
                    '</button>';
            }).join('');
        }

        if (ebbSecs.length) {
            secHtml += '<div style="border-top:1px dashed #cbd5e1;margin-top:8px;padding-top:8px">' +
                '<div style="font-size:11.5px;font-weight:700;color:#64748b;margin-bottom:6px">❄️ 退潮 / 缩量一日游拦截区（远离垃圾板块）</div>' +
                ebbSecs.map(function (eb) {
                    return '<div style="border:1px solid #e2e8f0;border-radius:8px;background:#f8fafc;padding:7px 10px;margin-bottom:6px;opacity:.85;font-size:11.5px">' +
                        '<div style="display:flex;justify-content:space-between;align-items:center;gap:6px;flex-wrap:wrap">' +
                        '  <div style="display:flex;align-items:center;gap:5px;flex-wrap:wrap"><b>' + esc(eb.name) + '</b><span class="fm-badge danger">' + esc(eb.stage_label || '❄️ 退潮') + '</span></div>' +
                        '  <span style="font-weight:800;color:' + toneClr(eb.pct) + '">' + fmtSigned(eb.pct) + ' (红' + fmtNum(eb.breadth_pct, 0) + '%)</span>' +
                        '</div>' +
                        '<div style="color:#64748b;margin-top:2px">轨迹：' + esc(eb.trajectory || '') + ' · 成交 ' + fmtNum(eb.amount_yi, 0) + '亿（占比 ' + fmtNum(eb.amount_share_pct, 1) + '%）</div>' +
                        '</div>';
                }).join('') + '</div>';
        }
        secHtml += '</section>';

        // 3. Gear ③ 3-Bucket Mainline Stock Picker
        var bCounts = tb.bucket_counts || {};
        var allStocks = tb.stocks || [];
        var pickHtml = '<section class="fm-card" style="margin-bottom:0">' +
            '<div style="display:flex;justify-content:space-between;align-items:flex-start;gap:8px;flex-wrap:wrap;margin-bottom:8px">' +
            '  <div style="min-width:0">' +
            '    <h3 style="margin:0;font-size:15.5px">③ ' + (selSec ? ('「' + esc(selSec.name) + '」里买谁 · 3 桶硬核心') : '真主线里买谁 · 红灯锁仓') + '</h3>' +
            '    <div style="font-size:11.5px;color:#64748b;margin-top:2px">' + (selSec ? ('阶段：' + esc(selSec.stage_label) + ' · 共 ' + esc(tb.total || 0) + ' 只成分股中精选前排') : '大盘退潮或无主线时自动锁死，绝不硬推股票') + '</div>' +
            '  </div>' +
            '  <label style="display:inline-flex;align-items:center;gap:5px;font-size:11.5px;font-weight:600;cursor:pointer;padding:4px 9px;border:1px solid #cbd5e1;border-radius:7px;background:#f8fafc">' +
            '    <input type="checkbox" id="fmHideTrapsChk"' + (state.hideTraps ? ' checked' : '') + '> 只看可买无雷（藏688/回落≥4%）' +
            '  </label>' +
            '</div>';

        if (isRed || tb.locked_by_red_weather || !selSec) {
            pickHtml += '<div style="padding:14px;border-radius:9px;background:#fef2f2;border:1px solid #fca5a5;color:#991b1b;font-size:12.5px;font-weight:700">🔒 当前大盘红灯退潮：新开仓上限 0%，选股区已自动锁死，专注管好上方持仓或空仓等下一波主线。</div>';
        } else if (tb.loading) {
            pickHtml += '<div style="padding:20px;text-align:center;color:#64748b;font-size:12.5px">正在按 3 桶模型扫描「' + esc(selSec.name) + '」核心股（含紫光抗跌基因、主动/跟风、公告排雷）…</div>';
        } else {
            var bDefs = [
                ['all', '全部 (' + (bCounts.all || allStocks.length) + ')'],
                ['core_anti', '🛡️ 紫光基因抗跌 (' + (bCounts.core_anti || 0) + ')'],
                ['breakout', '🚀 刚放量未加速 (' + (bCounts.breakout || 0) + ')'],
                ['pioneer', '⚡ 领涨先锋 (' + (bCounts.pioneer || 0) + ')']
            ];
            pickHtml += '<div style="display:flex;flex-wrap:wrap;gap:6px;margin-bottom:9px">' +
                bDefs.map(function (b) {
                    var act = state.activeBucket === b[0];
                    return '<button type="button" data-fm-bk="' + b[0] + '" class="sc-v2-btn' + (act ? ' sc-v2-btn-primary' : '') + '">' + b[1] + '</button>';
                }).join('') + '</div>';

            if (brakeLevel >= 1) {
                pickHtml += '<div style="padding:7px 10px;border-radius:8px;background:' + (brakeLevel >= 2 ? '#fef2f2' : '#fffbeb') + ';border:1px solid ' + (brakeLevel >= 2 ? '#fca5a5' : '#fcd34d') + ';color:' + (brakeLevel >= 2 ? '#991b1b' : '#92400e') + ';font-size:12px;font-weight:700;margin-bottom:9px">' + esc(cs.brake_label || '连亏刹车生效') + '：' + esc(cs.brake_reason || '') + '（当前单笔上限 ¥' + fmtNum(followBudget, 0) + '）</div>';
            }
            if (isFullSlots) {
                pickHtml += '<div style="padding:7px 10px;border-radius:8px;background:#fffbeb;border:1px solid #fcd34d;color:#92400e;font-size:12px;font-weight:600;margin-bottom:9px">⏸️ 已满 2/2 只实盘槽位（当前仅观察）：在上方持仓点「记卖出」腾出槽位后自动解锁「记买入」。</div>';
            }

            var visible = allStocks.filter(function (st) {
                if (state.activeBucket !== 'all' && st.bucket !== state.activeBucket) return false;
                if (state.hideTraps && (st.is_688 || st.is_st || Number(st.pullback_pct || 0) >= 4.0 || (st.landmines && st.landmines.length))) return false;
                return true;
            });

            if (!visible.length) {
                pickHtml += '<div style="padding:18px;text-align:center;color:#64748b;font-size:12.5px;background:#f8fafc;border-radius:8px">该桶下暂无满足“可买+无雷+未大回落”的个股，可切「全部」或取消过滤查看。</div>';
            } else {
                pickHtml += visible.slice(0, 10).map(function (st) {
                    var trapped = st.is_688 || st.is_st || Number(st.pullback_pct || 0) >= 4.0 || (st.landmines && st.landmines.length);
                    var dn = st.drive_nature || null;
                    var ra = (st.regulatory_anomaly && st.regulatory_anomaly.has_risk) ? st.regulatory_anomaly : null;
                    var cf = st.capital_flow_breakdown || null;
                    var cfTxt = (cf && cf.available) ? esc(cf.main_label || '—') : '—';
                    var budget = Math.min(Math.max(0, remainingCash), Math.max(0, followBudget));
                    var sugShares = st.price > 0 ? Math.floor((budget / st.price) / 100) * 100 : 0;
                    var canLogBuy = !isFullSlots && brakeLevel < 3 && brakeScale > 0 && !trapped && !st.is_held && sugShares >= 100;
                    var aiQ = '请按「跟随市场四环逻辑」分析 ' + st.stock_code + ' ' + st.stock_name + '（所属 ' + selSec.name + ' · ' + st.bucket_label + '），明日 09:26-09:45 什么开盘承接才值得买，买错止损位在哪？';

                    return '<div class="fm-stk' + (trapped ? ' is-muted' : '') + '">' +
                        '<div style="display:flex;justify-content:space-between;align-items:flex-start;gap:8px;flex-wrap:wrap">' +
                        '  <div style="display:flex;align-items:center;gap:5px;flex-wrap:wrap;min-width:0">' +
                        '    <strong style="font-size:14px;color:#0f172a">' + esc(st.stock_name) + '</strong>' +
                        '    <code style="font-size:12px;color:#64748b">' + esc(st.stock_code) + '</code>' +
                        '    <button type="button" class="sc-v2-btn sc-v2-btn-copy" data-sc-copy="' + esc(st.stock_code) + '" data-sc-copy-lbl="' + esc(st.stock_code + ' ' + st.stock_name) + '">📋 复制</button>' +
                        '    <span class="fm-badge info">' + esc(st.bucket_label) + '</span>' +
                        ((dn && dn.label) ? '<span class="fm-badge ' + esc(dn.tone || '') + '" title="' + esc(dn.reason || '') + '">' + esc(dn.label) + '</span>' : '') +
                        (ra ? '<span class="fm-badge ' + esc(ra.tone || 'warning') + '" title="' + esc(ra.reason || '') + '">' + esc(ra.short_label || ra.label) + '</span>' : '') +
                        (st.is_held ? '<span class="fm-badge danger">💼 你已持有</span>' : '') +
                        '  </div>' +
                        '  <div style="display:flex;align-items:center;gap:5px;flex-wrap:wrap">' +
                        '    <span style="font-size:13.5px;font-weight:800">' + fmtNum(st.price, 2) + ' <span style="color:' + toneClr(st.change_pct) + '">' + fmtSigned(st.change_pct) + '</span></span>' +
                        '    <button type="button" class="sc-v2-btn" data-sc-kline="' + esc(st.stock_code) + '" data-sc-name="' + esc(st.stock_name) + '">📈 K线</button>' +
                        '    <button type="button" class="sc-v2-btn sc-v2-btn-ai" data-sc-ask-ai="' + esc(st.stock_code) + '" data-sc-ask-q="' + esc(aiQ) + '">🧠 问AI</button>' +
                        (canLogBuy
                            ? '<button type="button" class="sc-v2-btn sc-v2-btn-buy" data-sc-qt-side="buy" data-sc-qt-code="' + esc(st.stock_code) + '" data-sc-qt-name="' + esc(st.stock_name) + '" data-sc-qt-px="' + fmtNum(st.price, 2) + '" data-sc-qt-shares="' + sugShares + '" data-sc-qt-suggested="' + sugShares + '">📝 记买入</button>'
                            : '') +
                        '  </div>' +
                        '</div>' +
                        '<div style="display:flex;flex-wrap:wrap;gap:10px;font-size:11.5px;color:#475569;margin-top:6px">' +
                        '  <span>额 <b>' + fmtNum(st.amount_yi, 1) + '亿</b>（量比 ' + fmtNum(st.vol_ratio_5d, 1) + 'x）</span>' +
                        '  <span>MA5/MA20 <b>' + fmtNum(st.ma5, 2) + '/' + fmtNum(st.ma20, 2) + '</b></span>' +
                        '  <span>高点回落 <b style="color:' + (Number(st.pullback_pct || 0) >= 4 ? '#dc2626' : '#0f172a') + '">-' + fmtNum(st.pullback_pct, 1) + '%</b></span>' +
                        '  <span>主力 <b>' + cfTxt + '</b></span>' +
                        '</div>' +
                        '<div style="font-size:11.5px;color:#1e293b;margin-top:4px;line-height:1.5">👉 ' + esc(st.reason) + '</div>' +
                        '<div style="margin-top:4px"><span class="fm-badge ' + esc(st.gate_tone || '') + '">' + esc(st.gate_label) + '</span></div>' +
                        '</div>';
                }).join('');
            }
        }
        pickHtml += '</section>';

        // 4. Gear ⑤ One-Screen 6-Line Brief + Honest Backtest Evidence Disclosure
        var briefHtml = '<section class="fm-card">' +
            '<div style="display:flex;justify-content:space-between;align-items:center;gap:8px;flex-wrap:wrap;margin-bottom:8px">' +
            '  <h3 style="margin:0;font-size:15.5px">⑤ 今日一屏极简结论（每天只看这 6 行）</h3>' +
            '  <button type="button" id="fmCopyBriefBtn" class="sc-v2-btn">📋 复制 6 行结论</button>' +
            '</div>' +
            '<div class="fm-brief-grid">' +
            brief.map(function (r) {
                return '<div class="fm-brief-item"><div style="color:#64748b;font-weight:600">' + esc(r.k) + '</div><div style="font-weight:700;color:#0f172a;margin-top:3px;line-height:1.45">' + esc(r.v) + '</div></div>';
            }).join('') +
            '</div>' +
            '<details style="margin-top:10px;font-size:12px;color:#475569"><summary style="cursor:pointer;font-weight:700;color:#334155">📊 查看退出与阶段规则的 2025/2026 样本外历史回测证据（含诚实风险提示）</summary>' +
            '<div style="margin-top:6px;padding:9px 11px;border-radius:8px;background:#f8fafc;border:1px solid #e2e8f0;line-height:1.6">' +
            '<div style="font-weight:600;color:#0f172a;margin-bottom:4px">测试范围：' + esc(bt.sample || '') + '</div>' +
            '<ul style="margin:0 0 6px;padding-left:18px">' +
            (bt.verified_findings || []).map(function (ln) { return '<li>' + esc(ln) + '</li>'; }).join('') +
            '</ul>' +
            '<div style="padding:6px 8px;border-radius:6px;background:#fef2f2;border:1px solid #fecaca;color:#991b1b;font-weight:600">⚠️ ' + esc(bt.honest_risk_warning || '') + '</div>' +
            '</div></details>' +
            '</section>';

        el.innerHTML = chainHtml + '<div class="fm-grid">' + secHtml + pickHtml + '</div>' + briefHtml;

        // Bind events
        el.querySelectorAll('[data-fm-sec]').forEach(function (b) {
            b.addEventListener('click', function () {
                var secName = b.getAttribute('data-fm-sec');
                if (!secName || secName === state.selectedSector) return;
                state.selectedSector = secName;
                state.activeBucket = 'all';
                var sObj = activeSecs.find(function (s) { return s.name === secName; }) || {};
                state.bucketsData = { loading: true, total: 0, stocks: [], bucket_counts: {} };
                renderPanel();
                var mySeq = ++state.secSeq;
                var url = '/api/market/follow-sector-buckets?name=' + encodeURIComponent(secName) +
                    '&code=' + encodeURIComponent(sObj.code || '') +
                    '&stage=' + encodeURIComponent(sObj.stage_code || '') +
                    (d.trade_date ? '&date=' + encodeURIComponent(d.trade_date) : '') + '&limit=24';
                fetch(url, { cache: 'no-store' })
                    .then(function (r) { return r.json(); })
                    .then(function (res) {
                        if (mySeq !== state.secSeq) return;
                        state.bucketsData = res;
                        renderPanel();
                    }).catch(function () {
                        if (mySeq !== state.secSeq) return;
                        state.bucketsData = { total: 0, stocks: [], bucket_counts: {} };
                        renderPanel();
                    });
            });
        });

        el.querySelectorAll('[data-fm-bk]').forEach(function (b) {
            b.addEventListener('click', function () {
                state.activeBucket = b.getAttribute('data-fm-bk');
                renderPanel();
            });
        });

        var chk = el.querySelector('#fmHideTrapsChk');
        if (chk) {
            chk.addEventListener('change', function () {
                state.hideTraps = !!chk.checked;
                renderPanel();
            });
        }

        var cpBtn = el.querySelector('#fmCopyBriefBtn');
        if (cpBtn) {
            cpBtn.addEventListener('click', function () {
                var txt = brief.map(function (r) { return r.k + '：' + r.v; }).join('\n');
                copyText(txt, '今日 6 行结论');
            });
        }

        // Upgrade holding cards with Rule 3 Hold-vs-Exit command
        enrichHoldingCards(state.rootEl, d.holdings_command || []);
    }

    function mount(mountEl, rootEl, ctx) {
        if (!mountEl) return;
        state.mountEl = mountEl;
        state.rootEl = rootEl || mountEl.parentNode;
        state.ctx = ctx || {};
        var td = String(ctx && ctx.tradeDate || '').slice(0, 10);

        // If we already have matching data (e.g. during 15s SoloCockpit repaint), render synchronously immediately!
        if (state.data && (!td || state.data.trade_date === td)) {
            renderPanel();
        } else {
            mountEl.innerHTML = '<div class="fm-card" style="color:#64748b;font-size:12.5px">正在同步「跟随市场四环实战台」（板块 5 阶段雷达 / 3 桶核心股 / 持仓拿跑指挥棒）…</div>';
        }

        var seq = ++state.reqSeq;
        var url = '/api/market/follow-desk' + (td ? '?date=' + encodeURIComponent(td) : '') +
            (state.selectedSector ? ((td ? '&' : '?') + 'sector=' + encodeURIComponent(state.selectedSector)) : '');
        return fetch(url, { cache: 'no-store' })
            .then(function (r) { return r.json(); })
            .then(function (d) {
                if (seq !== state.reqSeq || !d || d.status !== 'ok') return;
                state.data = d;
                if (!state.selectedSector || !(d.sector_radar.active_mainlines || []).some(function (s) { return s.name === state.selectedSector; })) {
                    state.selectedSector = (d.sector_radar && d.sector_radar.selected_sector) || '';
                }
                state.bucketsData = d.three_buckets || null;
                renderPanel();
            }).catch(function () {});
    }

    var api = { mount: mount, enrichHoldingCards: enrichHoldingCards };
    if (typeof module !== 'undefined' && module.exports) module.exports = api;
    if (global) global.FollowMarketPanel = api;
})(typeof window !== 'undefined' ? window : globalThis);
