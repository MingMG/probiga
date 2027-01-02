/* ProBigA V3 'Follow the Market' 4-Gear Interactive Desk
 * Mounted cleanly inside 🎯 今日交易 (SoloCockpit):
 * Read-only sector and stock observations, K-line, AI research and a copyable metrics summary.
 * Existing holdings still get their sector and risk overlay in SoloCockpit.
 */
(function (global) {
    'use strict';

    var state = {
        mountEl: null,
        rootEl: null,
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

    function stageName(code) {
        return ({
            CONSENSUS_BURST: '强一致', STRENGTHEN: '持续加强', START: '放量启动',
            LOW_VOL_TRAP: '缩量', DIVERGE_HOLD: '分歧抗跌', EBB: '退潮', NEUTRAL: '震荡跟随'
        })[code] || '阶段未知';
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
                '    <span style="font-size:11.5px;opacity:.9">板块阶段：<b>' + esc(stageName(cmd.sector_stage_code)) + '</b>' + relTxt + '</span>' +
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
        var bt = d.backtest_evidence || {};
        var isRed = w.light === 'RED';
        var weather = ({RED: '市场偏弱', YELLOW: '市场分化', GREEN: '市场偏强'})[w.light] || '状态未知';

        var selSec = activeSecs.find(function (s) { return s.name === state.selectedSector; }) || activeSecs[0] || null;

        // 1. 4-Gear Causal Chain Bar
        var chainHtml = '<div class="fm-chain">' +
            '<div class="fm-chain-step ' + (isRed ? 'is-red' : '') + '"><div>① 市场环境</div><b>' + esc(weather) + '</b></div>' +
            '<div class="fm-chain-step"><div>② 板块阶段</div><b>' + (selSec ? esc(selSec.name + ' · ' + stageName(selSec.stage_code)) : '暂无主线') + '</b></div>' +
            '<div class="fm-chain-step"><div>③ 个股分组</div><b>仅供研究</b></div>' +
            '<div class="fm-chain-step"><div>④ 持仓跟踪</div><b>见上方持仓卡</b></div>' +
            '</div>';

        // 2. Gear ② 5-Stage Sector Radar
        var secHtml = '<section class="fm-card" style="margin-bottom:0">' +
            '<div style="display:flex;justify-content:space-between;align-items:flex-start;gap:8px;flex-wrap:wrap;margin-bottom:8px">' +
            '  <div><h3 style="margin:0;font-size:15.5px">② 钱往哪流 · 板块 5 阶段雷达</h3>' +
            '  <div style="font-size:11.5px;color:#64748b;margin-top:2px">按排名轨迹、成交占比和红盘率观察板块变化，点击板块可查看成分股分组。</div></div>' +
            '  <button type="button" class="sc-v2-btn" onclick="switchTab(\'workbench\')">🌊 看大盘全景分时 →</button>' +
            '</div>';

        if (!activeSecs.length) {
            secHtml += '<div style="padding:12px;border-radius:8px;border:1px dashed #dc2626;background:#fef2f2;color:#991b1b;font-size:12px;font-weight:600">暂无活跃主线。</div>';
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
                    '    <span class="fm-badge ' + esc(s.stage_tone || '') + '">' + esc(stageName(s.stage_code)) + '</span>' + hTag +
                    '  </div>' +
                    '  <span style="font-size:14px;font-weight:800;color:' + toneClr(s.pct) + '">' + fmtSigned(s.pct) + '</span>' +
                    '</div>' +
                    '<div style="font-size:11.5px;color:#475569;margin-top:4px">红盘 <b>' + fmtNum(s.breadth_pct, 0) + '%</b> · 成交 <b>' + fmtNum(s.amount_yi, 0) + '亿</b>（占比 ' + fmtNum(s.amount_share_pct, 1) + '%） · 轨迹：<b>' + esc(s.trajectory || '') + '</b></div>' +
                    '</button>';
            }).join('');
        }

        if (ebbSecs.length) {
            secHtml += '<div style="border-top:1px dashed #cbd5e1;margin-top:8px;padding-top:8px">' +
                '<div style="font-size:11.5px;font-weight:700;color:#64748b;margin-bottom:6px">❄️ 退潮与缩量板块</div>' +
                ebbSecs.map(function (eb) {
                    return '<div style="border:1px solid #e2e8f0;border-radius:8px;background:#f8fafc;padding:7px 10px;margin-bottom:6px;opacity:.85;font-size:11.5px">' +
                        '<div style="display:flex;justify-content:space-between;align-items:center;gap:6px;flex-wrap:wrap">' +
                        '  <div style="display:flex;align-items:center;gap:5px;flex-wrap:wrap"><b>' + esc(eb.name) + '</b><span class="fm-badge danger">' + esc(stageName(eb.stage_code)) + '</span></div>' +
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
            '    <h3 style="margin:0;font-size:15.5px">③ ' + (selSec ? '「' + esc(selSec.name) + '」' : '') + '成分股观察</h3>' +
            '    <div style="font-size:11.5px;color:#64748b;margin-top:2px">只读研究，执行条件请查看上方决策卡。</div>' +
            '  </div>' +
            '  <label style="display:inline-flex;align-items:center;gap:5px;font-size:11.5px;font-weight:600;cursor:pointer;padding:4px 9px;border:1px solid #cbd5e1;border-radius:7px;background:#f8fafc">' +
            '    <input type="checkbox" id="fmHideTrapsChk"' + (state.hideTraps ? ' checked' : '') + '> 隐藏 688、ST、回落≥4% 和公告风险股' +
            '  </label>' +
            '</div>';

        if (isRed || tb.locked_by_red_weather || !selSec) {
            pickHtml += '<div style="padding:14px;border-radius:9px;background:#fef2f2;border:1px solid #fca5a5;color:#991b1b;font-size:12.5px;font-weight:700">当前市场偏弱或暂无主线，未展示成分股分组。</div>';
        } else if (tb.loading) {
            pickHtml += '<div style="padding:20px;text-align:center;color:#64748b;font-size:12.5px">正在分析「' + esc(selSec.name) + '」成分股的量价表现…</div>';
        } else {
            var bDefs = [
                ['all', '全部 (' + (bCounts.all || allStocks.length) + ')'],
                ['core_anti', '🛡️ 分歧抗跌 (' + (bCounts.core_anti || 0) + ')'],
                ['breakout', '🚀 刚放量未加速 (' + (bCounts.breakout || 0) + ')'],
                ['pioneer', '⚡ 领涨先锋 (' + (bCounts.pioneer || 0) + ')']
            ];
            pickHtml += '<div style="display:flex;flex-wrap:wrap;gap:6px;margin-bottom:9px">' +
                bDefs.map(function (b) {
                    var act = state.activeBucket === b[0];
                    return '<button type="button" data-fm-bk="' + b[0] + '" class="sc-v2-btn' + (act ? ' sc-v2-btn-primary' : '') + '">' + b[1] + '</button>';
                }).join('') + '</div>';

            var visible = allStocks.filter(function (st) {
                if (state.activeBucket !== 'all' && st.bucket !== state.activeBucket) return false;
                if (state.hideTraps && (st.is_688 || st.is_st || Number(st.pullback_pct || 0) >= 4.0 || (st.landmines && st.landmines.length))) return false;
                return true;
            });

            if (!visible.length) {
                pickHtml += '<div style="padding:18px;text-align:center;color:#64748b;font-size:12.5px;background:#f8fafc;border-radius:8px">当前分组没有符合筛选条件的个股，可切换到「全部」或取消过滤。</div>';
            } else {
                pickHtml += visible.slice(0, 10).map(function (st) {
                    var trapped = st.is_688 || st.is_st || Number(st.pullback_pct || 0) >= 4.0 || (st.landmines && st.landmines.length);
                    var dn = st.drive_nature || null;
                    var ra = (st.regulatory_anomaly && st.regulatory_anomaly.has_risk) ? st.regulatory_anomaly : null;
                    var cf = st.capital_flow_breakdown || null;
                    var cfTxt = (cf && cf.available) ? esc(cf.main_label || '—') : '—';
                    var aiQ = '请分析 ' + st.stock_code + ' ' + st.stock_name + ' 相对「' + selSec.name +
                        '」的量价表现、板块联动和主要风险，仅作研究。';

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
                        '  </div>' +
                        '</div>' +
                        '<div style="display:flex;flex-wrap:wrap;gap:10px;font-size:11.5px;color:#475569;margin-top:6px">' +
                        '  <span>额 <b>' + fmtNum(st.amount_yi, 1) + '亿</b>（量比 ' + fmtNum(st.vol_ratio_5d, 1) + 'x）</span>' +
                        '  <span>MA5/MA20 <b>' + fmtNum(st.ma5, 2) + '/' + fmtNum(st.ma20, 2) + '</b></span>' +
                        '  <span>高点回落 <b style="color:' + (Number(st.pullback_pct || 0) >= 4 ? '#dc2626' : '#0f172a') + '">-' + fmtNum(st.pullback_pct, 1) + '%</b></span>' +
                        '  <span>主力 <b>' + cfTxt + '</b></span>' +
                        '</div>' +
                        '<div style="font-size:11.5px;color:#1e293b;margin-top:4px;line-height:1.5">👉 ' + esc(st.reason) + '</div>' +
                        (trapped ? '<div class="fm-badge danger">' + esc([
                            st.is_688 && '科创板', st.is_st && 'ST 风险', Number(st.pullback_pct) >= 4 && '高点回落≥4%',
                            (st.landmines || []).join('、')
                        ].filter(Boolean).join(' · ')) + '</div>' : '') +
                        '</div>';
                }).join('');
            }
        }
        pickHtml += '</section>';

        // The execution-oriented server brief is not part of this research panel.
        var brief = [
            { k: '数据日期', v: d.trade_date || '未知' },
            { k: '观察板块', v: selSec ? selSec.name + ' · ' + stageName(selSec.stage_code) : '暂无主线' }
        ].concat(w.metrics || []);
        var briefHtml = '<section class="fm-card">' +
            '<div style="display:flex;justify-content:space-between;align-items:center;gap:8px;flex-wrap:wrap;margin-bottom:8px">' +
            '  <h3 style="margin:0;font-size:15.5px">⑤ 市场观察摘要</h3>' +
            '  <button type="button" id="fmCopyBriefBtn" class="sc-v2-btn">📋 复制观察摘要</button>' +
            '</div>' +
            '<div class="fm-brief-grid">' +
            brief.map(function (r) {
                return '<div class="fm-brief-item"><div style="color:#64748b;font-weight:600">' + esc(r.k) + '</div><div style="font-weight:700;color:#0f172a;margin-top:3px;line-height:1.45">' + esc(r.v) + '</div></div>';
            }).join('') +
            '</div>' +
            '<details style="margin-top:10px;font-size:12px;color:#475569"><summary style="cursor:pointer;font-weight:700;color:#334155">📊 2025/2026 历史回测与局限（仅供研究）</summary>' +
            '<div style="margin-top:6px;padding:9px 11px;border-radius:8px;background:#f8fafc;border:1px solid #e2e8f0;line-height:1.6">' +
            '<div style="font-weight:600;color:#0f172a;margin-bottom:4px">测试范围：' + esc((bt.sample || '未知').replace('只可买非688', '只非688')) + '</div>' +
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
                copyText(txt, '市场观察摘要');
            });
        }

        // Upgrade holding cards with Rule 3 Hold-vs-Exit command
        enrichHoldingCards(state.rootEl, d.holdings_command || []);
    }

    function mount(mountEl, rootEl, ctx) {
        if (!mountEl) return;
        state.mountEl = mountEl;
        state.rootEl = rootEl || mountEl.parentNode;
        var td = String(ctx && ctx.tradeDate || '').slice(0, 10);

        // If we already have matching data (e.g. during 15s SoloCockpit repaint), render synchronously immediately!
        if (state.data && (!td || state.data.trade_date === td)) {
            renderPanel();
        } else {
            mountEl.innerHTML = '<div class="fm-card" style="color:#64748b;font-size:12.5px">正在同步市场观察数据…</div>';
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
