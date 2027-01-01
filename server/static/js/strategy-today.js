/* 票池 · 活水池（管买又管卖） + 系统进化日志视图
 * 统一消费 /api/strategy-center/living-pool 与 /api/strategy-center/evolution-log。
 * 买卖登记调用 /api/portfolio/transact/{code} 双向同步自选/实盘持仓，绝不触发真实券商自动下单。
 */
(function (root) {
    'use strict';

    var STYLE_META = {
        short_term: { label: '⚡ 短线', group: '弹性试错' },
        mainline:   { label: '⚡ 主线', group: '弹性试错' },
        swing:      { label: '🛡️ 波段', group: '稳健趋势' },
        main_wave:  { label: '🛡️ 主升浪', group: '稳健趋势' }
    };
    var ORDER_STORAGE_KEY = 'probiga_living_pool_order_v1';

    var state = {
        seq: 0,
        container: null,
        opts: null,
        data: null,
        activeView: 'all', // all | hold | track | new | exit
        groupMode: 'batch', // batch | flat
        selectedStyles: Object.create(null),
        styleMenuOpen: false,
        customOrder: loadSavedOrder(),
        dragSrcCode: null,
        modal: null // { type: 'detail'|'buy'|'sell', code }
    };

    function loadSavedOrder() {
        try {
            var raw = root.localStorage && root.localStorage.getItem(ORDER_STORAGE_KEY);
            if (!raw) return null;
            var arr = JSON.parse(raw);
            return Array.isArray(arr) && arr.length ? arr : null;
        } catch (e) { return null; }
    }
    function saveOrder(arr) {
        state.customOrder = arr;
        try {
            if (!root.localStorage) return;
            if (arr && arr.length) root.localStorage.setItem(ORDER_STORAGE_KEY, JSON.stringify(arr));
            else root.localStorage.removeItem(ORDER_STORAGE_KEY);
        } catch (e) {}
    }

    function esc(v) {
        return String(v == null ? '' : v)
            .replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;')
            .replace(/"/g, '&quot;').replace(/'/g, '&#39;');
    }
    function num(v) {
        if (v == null || v === '') return null;
        var n = Number(v);
        return isFinite(n) ? n : null;
    }
    function fmtPct(v) {
        var n = num(v);
        if (n == null) return '—';
        return (n >= 0 ? '+' : '') + n.toFixed(2) + '%';
    }
    function pctCls(v) {
        var n = num(v);
        return n == null ? '' : (n > 0 ? 'lp-up' : (n < 0 ? 'lp-down' : ''));
    }
    function fmtYiOrWan(v) {
        var n = num(v);
        if (n == null) return '—';
        var sign = n > 0 ? '+' : (n < 0 ? '-' : '');
        var abs = Math.abs(n);
        if (abs >= 1e8) return sign + (abs / 1e8).toFixed(2) + '亿';
        if (abs >= 1e4) return sign + Math.round(abs / 1e4) + '万';
        return sign + Math.round(abs);
    }

    function ensureStyles() {
        if (typeof document === 'undefined' || document.getElementById('lp-style-tag')) return;
        var s = document.createElement('style');
        s.id = 'lp-style-tag';
        s.textContent = [
            'body.lp-modal-open{overflow:hidden!important}',
            '.lp-wrap{width:100%;max-width:none;margin:0;display:flex;flex-direction:column;gap:14px}',
            '.lp-card{background:#fff;border:1px solid #e5e7eb;border-radius:12px;overflow:hidden;box-shadow:0 1px 2px rgba(15,23,42,.04)}',
            '.lp-market-bar{display:flex;flex-wrap:wrap;align-items:center;justify-content:space-between;gap:10px;padding:12px 18px;background:linear-gradient(90deg,#f8fafc 0%,#eff6ff 100%);border-bottom:1px solid #e5e7eb}',
            '.lp-market-main{display:flex;align-items:center;gap:8px;flex-wrap:wrap;font-size:14px;font-weight:700;color:#111827}',
            '.lp-pill{font-size:12px;font-weight:600;padding:2px 9px;border-radius:999px;background:#dbeafe;color:#1d4ed8}',
            '.lp-pill-soft{font-size:12px;font-weight:600;padding:2px 9px;border-radius:999px;background:#fff;border:1px solid #d1d5db;color:#374151}',
            '.lp-prob-strip{display:flex;flex-wrap:wrap;align-items:center;gap:8px;padding:8px 18px;background:#f8fafc;border-bottom:1px solid #e5e7eb;font-size:12px;color:#334155}',
            '.lp-prob-chip{padding:2px 8px;border-radius:6px;background:#fff;border:1px solid #cbd5e1;font-weight:600}',
            '.lp-prob-chip.top{background:#eff6ff;border-color:#93c5fd;color:#1d4ed8}',
            '.lp-stage-bar{display:grid;grid-template-columns:repeat(4,1fr);gap:10px;padding:12px 18px;background:#fafbfc;border-bottom:1px solid #e5e7eb}',
            '.lp-stage{border:1.5px solid #e5e7eb;border-radius:10px;padding:10px 13px;background:#fff;cursor:pointer;transition:all .14s;display:flex;flex-direction:column;gap:3px;text-align:left}',
            '.lp-stage:hover{border-color:#93c5fd;transform:translateY(-1px)}',
            '.lp-stage.active{box-shadow:0 2px 10px rgba(17,24,39,.08);border-color:#111827}',
            '.lp-stage.s-hold.active{background:#fffdf5;border-color:#d97706}',
            '.lp-stage.s-track.active{background:#faf8ff;border-color:#7c3aed}',
            '.lp-stage.s-new.active{background:#f5f9ff;border-color:#2563eb}',
            '.lp-stage.s-exit.active{background:#f9fafb;border-color:#4b5563}',
            '.lp-stage-top{display:flex;align-items:baseline;justify-content:space-between}',
            '.lp-stage-name{font-size:13px;font-weight:700;color:#111827}',
            '.lp-stage-num{font-size:20px;font-weight:800;font-family:ui-monospace,monospace;color:#111827}',
            '.lp-stage-sub{font-size:11.5px;color:#6b7280;white-space:nowrap;overflow:hidden;text-overflow:ellipsis}',
            '.lp-toolbar{display:flex;flex-wrap:wrap;align-items:center;justify-content:space-between;gap:10px;padding:9px 18px;border-bottom:1px solid #e5e7eb;background:#fff}',
            '.lp-view-status{display:flex;align-items:center;gap:8px;font-size:12.5px;color:#374151;font-weight:600;flex-wrap:wrap}',
            '.lp-chip-btn{border:1px solid #d1d5db;background:#f9fafb;color:#374151;padding:2px 9px;border-radius:999px;font-size:11.5px;cursor:pointer}',
            '.lp-chip-btn:hover{background:#111827;color:#fff;border-color:#111827}',
            '.lp-ms{position:relative}',
            '.lp-ms-btn{border:1px solid #d1d5db;background:#fff;color:#374151;padding:5px 12px;border-radius:8px;font-size:12.5px;font-weight:600;cursor:pointer;display:inline-flex;align-items:center;gap:6px}',
            '.lp-ms-btn.has-filter{background:#eff6ff;color:#2563eb;border-color:#93c5fd}',
            '.lp-ms-menu{position:absolute;right:0;top:calc(100% + 6px);width:225px;background:#fff;border:1px solid #e5e7eb;border-radius:10px;box-shadow:0 10px 25px rgba(0,0,0,.12);padding:8px;z-index:60}',
            '.lp-ms-grp{font-size:11px;color:#6b7280;padding:4px 8px 2px;font-weight:600}',
            '.lp-ms-opt{display:flex;align-items:center;gap:8px;padding:6px 8px;border-radius:6px;font-size:12.5px;cursor:pointer}',
            '.lp-ms-opt:hover{background:#f3f4f6}',
            '.lp-ms-foot{display:flex;justify-content:space-between;margin-top:6px;padding-top:6px;border-top:1px solid #f1f5f9}',
            '.lp-table-wrap{overflow-x:auto}',
            '.lp-table{width:100%;border-collapse:collapse}',
            '.lp-table th{text-align:left;font-size:12px;font-weight:600;color:#6b7280;padding:9px 14px;background:#f9fafb;border-bottom:1px solid #e5e7eb;white-space:nowrap}',
            '.lp-table td{padding:12px 14px;border-bottom:1px solid #f1f5f9;vertical-align:middle;font-size:13px}',
            '.lp-table tr.row-real{background:#fffdf5}',
            '.lp-table tr.row-paper{background:#fafbff}',
            '.lp-table tr:hover{background:#f8fafc}',
            '.lp-table tr.lp-dragging{opacity:.45;background:#eff6ff!important}',
            '.lp-table tr.lp-drag-over td{border-top:2.5px solid #2563eb}',
            '.lp-drag{display:inline-flex;align-items:center;justify-content:center;width:22px;height:28px;color:#9ca3af;cursor:grab;font-size:15px;user-select:none;margin-right:4px;border-radius:4px;flex-shrink:0}',
            '.lp-drag:hover{color:#111827;background:#f3f4f6}',
            '.lp-stock-btn{border:none;background:none;padding:0;cursor:pointer;display:inline-flex;align-items:baseline;gap:5px;color:#111827;font-weight:700;font-size:14px}',
            '.lp-stock-btn:hover{color:#2563eb;text-decoration:underline}',
            '.lp-code{font-size:12px;color:#6b7280;font-family:ui-monospace,monospace;font-weight:500}',
            '.lp-given{font-size:11.5px;color:#4b5563;display:flex;align-items:center;gap:5px;flex-wrap:wrap;margin-top:3px}',
            '.lp-given-time{background:#f3f4f6;color:#374151;padding:1px 6px;border-radius:4px;font-weight:600}',
            '.lp-tags{display:flex;flex-wrap:wrap;gap:5px;margin-top:4px}',
            '.lp-tag{font-size:11px;font-weight:600;padding:1px 7px;border-radius:5px;display:inline-flex;align-items:center}',
            '.lp-tag-real{background:#fef3c7;color:#b45309;border:1px solid #fde68a}',
            '.lp-tag-paper{background:#e0e7ff;color:#3730a3;border:1px solid #c7d2fe}',
            '.lp-tag-track{background:#f5f3ff;color:#7c3aed;border:1px solid #ddd6fe}',
            '.lp-tag-new{background:#eff6ff;color:#2563eb;border:1px solid #bfdbfe}',
            '.lp-tag-style{background:#f3f4f6;color:#4b5563}',
            '.lp-up{color:#dc2626}.lp-down{color:#16a34a}',
            '.lp-pnl{display:inline-block;font-size:11px;font-weight:700;padding:1px 6px;border-radius:4px;margin-top:3px}',
            '.lp-pnl.up{background:#fef2f2;color:#dc2626}.lp-pnl.down{background:#f0fdf4;color:#16a34a}',
            '.lp-act-box{display:flex;flex-direction:column;gap:5px;width:100%;padding:6px 8px;margin:-6px -8px;border-radius:8px;cursor:pointer;transition:background .14s,box-shadow .14s}',
            '.lp-act-box:hover{background:#f1f5f9;box-shadow:inset 0 0 0 1px #cbd5e1}',
            '.lp-reason{font-size:12px;color:#1f2937;background:#f8fafc;border-left:3px solid #94a3b8;padding:3px 8px;border-radius:0 5px 5px 0}',
            '.lp-act-badge{display:inline-flex;align-items:center;font-size:12px;font-weight:700;padding:2px 8px;border-radius:6px}',
            '.lp-act-hold{background:#ecfdf5;color:#047857}.lp-act-trim{background:#fffbeb;color:#b45309}.lp-act-buy{background:#eff6ff;color:#1d4ed8}.lp-act-warn{background:#fef2f2;color:#b91c1c}',
            '.lp-btn{border:1px solid #d1d5db;background:#fff;color:#374151;padding:5px 10px;border-radius:7px;font-size:12px;font-weight:600;cursor:pointer;white-space:nowrap}',
            '.lp-btn-buy{border-color:#93c5fd;color:#2563eb;background:#eff6ff}.lp-btn-buy:hover{background:#dbeafe}',
            '.lp-btn-sell{border-color:#fca5a5;color:#dc2626;background:#fef2f2}.lp-btn-sell:hover{background:#fee2e2}',
            '.lp-btn-primary{background:#111827;color:#fff;border-color:#111827}',
            '.lp-mask{position:fixed;inset:0;background:rgba(17,24,39,.48);display:flex;align-items:center;justify-content:center;z-index:1200;overscroll-behavior:contain}',
            '.lp-modal{background:#fff;border-radius:12px;width:520px;max-width:92vw;max-height:86vh;overflow-y:auto;overscroll-behavior:contain;padding:20px;box-shadow:0 20px 40px rgba(0,0,0,.22)}',
            '.lp-modal.sm{width:380px}',
            '.lp-sec{background:#f8fafc;border:1px solid #e5e7eb;border-radius:8px;padding:10px 12px;margin-bottom:10px;font-size:12.5px}',
            '.lp-sec h4{font-size:12px;color:#475569;margin:0 0 6px;font-weight:700}',
            '.lp-tier-grid{display:grid;grid-template-columns:repeat(4,1fr);gap:6px;margin-top:4px}',
            '.lp-tier{background:#fff;border:1px solid #e5e7eb;border-radius:6px;padding:6px;text-align:center}',
            '.lp-field{margin-bottom:12px}.lp-field label{display:block;font-size:12px;color:#374151;margin-bottom:4px;font-weight:600}',
            '.lp-field input{width:100%;padding:8px 10px;border:1px solid #d1d5db;border-radius:8px;font-size:14px}',
            '.lp-toast{position:fixed;bottom:24px;left:50%;transform:translateX(-50%);background:#111827;color:#fff;padding:9px 16px;border-radius:8px;font-size:13px;z-index:1300}',
            '.lp-seg{display:inline-flex;background:#f1f5f9;border-radius:8px;padding:2px;border:1px solid #e2e8f0}',
            '.lp-seg-btn{border:none;background:transparent;color:#475569;padding:4px 10px;border-radius:6px;font-size:12px;font-weight:600;cursor:pointer}',
            '.lp-seg-btn.active{background:#fff;color:#1d4ed8;box-shadow:0 1px 2px rgba(0,0,0,.08)}',
            '.lp-table tr.lp-batch-row td{padding:8px 16px;background:#f1f5f9;border-top:1px solid #cbd5e1;border-bottom:1px solid #cbd5e1;font-size:12.5px;font-weight:700;color:#0f172a}',
            '.lp-table tr.lp-batch-row.today td{background:#eff6ff;border-color:#bfdbfe;color:#1e3a8a}',
            '.lp-table tr.lp-batch-row.self td{background:#fefce8;border-color:#fde68a;color:#854d0e}',
            '.lp-batch-inner{display:flex;align-items:center;justify-content:space-between;flex-wrap:wrap;gap:8px}',
            '.lp-batch-stat{font-size:12px;font-weight:600;padding:2px 9px;border-radius:999px;background:#fff;border:1px solid rgba(0,0,0,.08);color:#334155}',
            '.lp-entry-col{display:flex;flex-direction:column;gap:3px}',
            '.lp-entry-date{font-weight:700;font-size:12.5px;color:#111827;font-family:ui-monospace,monospace}',
            '.lp-entry-day{display:inline-block;width:fit-content;font-size:11px;font-weight:600;padding:1px 6px;border-radius:4px;background:#f3f4f6;color:#374151}',
            '.lp-tl{display:flex;align-items:flex-start;gap:0;margin:10px 0 12px;padding:11px 12px;background:#f8fafc;border:1px solid #e2e8f0;border-radius:10px;overflow-x:auto}',
            '.lp-tl-step{flex:1;min-width:130px;padding-right:10px}',
            '.lp-tl-head{display:flex;align-items:center;gap:6px;margin-bottom:4px}',
            '.lp-tl-dot{width:9px;height:9px;border-radius:50%;background:#2563eb;flex-shrink:0}',
            '.lp-tl-dot.gold{background:#d97706}.lp-tl-dot.green{background:#16a34a}.lp-tl-dot.red{background:#dc2626}',
            '.lp-tl-line{flex:1;height:2px;background:#cbd5e1}',
            '.lp-tl-step:last-child .lp-tl-line{display:none}',
            '@media (max-width:860px){.lp-stage-bar{grid-template-columns:repeat(2,1fr)}}'
        ].join('\n');
        document.head.appendChild(s);
    }

    function showToast(msg) {
        if (typeof document === 'undefined') return;
        var el = document.getElementById('lpToastBar');
        if (!el) {
            el = document.createElement('div');
            el.id = 'lpToastBar';
            el.className = 'lp-toast';
            document.body.appendChild(el);
        }
        el.textContent = msg;
        el.style.display = 'block';
        clearTimeout(el._t);
        el._t = setTimeout(function () { el.style.display = 'none'; }, 2800);
    }

    function syncBodyLock() {
        if (typeof document === 'undefined') return;
        var hasModal = !!state.modal || !!(document.getElementById('stockDetailModal') && document.getElementById('stockDetailModal').classList.contains('show'));
        document.body.classList.toggle('lp-modal-open', hasModal);
    }

    function apiJson(url, opts) {
        opts = opts || {};
        if (opts.method && opts.method !== 'GET') {
            return fetch(url, {
                method: opts.method,
                headers: { 'Content-Type': 'application/json' },
                body: opts.body ? JSON.stringify(opts.body) : undefined
            }).then(function (r) { return r.json(); });
        }
        if (state.opts && typeof state.opts.request === 'function') {
            return state.opts.request(url, 20000);
        }
        return fetch(url, { cache: 'no-store' }).then(function (r) { return r.json(); });
    }

    function load(container, opts) {
        ensureStyles();
        var seq = ++state.seq;
        state.container = container;
        state.opts = opts || {};
        bindGlobalEvents();
        bindContainerEvents(container);
        if (!state.data) container.innerHTML = '<div class="loading">正在加载活水票池…</div>';
        if (state.opts.status) state.opts.status('正在加载活水票池…');
        var td = state.opts.tradeDate || '';
        var url = '/api/strategy-center/living-pool' + (td ? ('?trade_date=' + encodeURIComponent(td)) : '');
        return apiJson(url).then(function (res) {
            if (seq !== state.seq) return;
            if (!res || res.status === 'error' || res.status === 'degraded') {
                container.innerHTML = '<div class="loading">票池读取失败：' + esc((res && (res.error || res.message)) || '服务暂不可用') + '</div>';
                return;
            }
            state.data = res;
            render();
            if (state.opts.status) state.opts.status('活水票池已更新');
        }).catch(function (err) {
            if (seq !== state.seq) return;
            container.innerHTML = '<div class="loading">票池读取失败：' + esc((err && err.message) || err) + '</div>';
        });
    }

    function selectedStyleKeys() {
        return Object.keys(state.selectedStyles).filter(function (k) { return state.selectedStyles[k]; });
    }

    function render() {
        var d = state.data, c = state.container;
        if (!d || !c) return;
        var mk = d.market_summary || {};
        var cnt = d.counts || {};
        var light = String(mk.light || 'YELLOW').toUpperCase();
        var dotColor = light === 'RED' ? '#dc2626' : (light === 'GREEN' ? '#16a34a' : '#d97706');
        var effCap = mk.effective_position_cap_pct != null ? mk.effective_position_cap_pct + '%' : '—';
        var singleCap = mk.effective_single_cap_pct != null ? '（单票 ≤' + mk.effective_single_cap_pct + '%）' : '';
        var scList = Array.isArray(mk.scenarios) ? mk.scenarios : [];
        var scProb = mk.scenario_probabilities || {};

        var probHtml = '';

        var stages = [
            { id: 'hold', cls: 's-hold', name: '⭐/🤖 在车上', num: cnt.hold || 0, sub: '实盘 ' + (cnt.real || 0) + ' · 模拟 ' + (cnt.paper || 0) + ' · 持续管卖' },
            { id: 'track', cls: 's-track', name: '🔁 连续跟踪', num: cnt.track || 0, sub: '昨日进池未破位 · 看回踩/延续' },
            { id: 'new', cls: 's-new', name: '🆕 今日新进', num: cnt.new || 0, sub: '盘后/竞价新机会 · 待09:26确认' },
            { id: 'exit', cls: 's-exit', name: '📦 已移出池子', num: cnt.exit || 0, sub: '平仓结案 / 破位淘汰 / 手动踢出' }
        ];
        var stageHtml = '<div class="lp-stage-bar">' + stages.map(function (st) {
            return '<button type="button" class="lp-stage ' + st.cls + (state.activeView === st.id ? ' active' : '') + '" data-lp-view="' + st.id + '">'
                + '<div class="lp-stage-top"><span class="lp-stage-name">' + st.name + '</span><span class="lp-stage-num">' + st.num + '</span></div>'
                + '<div class="lp-stage-sub">' + esc(st.sub) + '</div></button>';
        }).join('') + '</div>';

        var viewLabels = {
            all: '当前展示：全部在池（' + (cnt.all || 0) + ' 只 · 实盘/模拟置顶 + 连续跟踪 + 今日新进）',
            hold: '当前展示：⭐/🤖 在车上（' + (cnt.hold || 0) + ' 只）',
            track: '当前展示：🔁 连续跟踪（' + (cnt.track || 0) + ' 只）',
            new: '当前展示：🆕 今日新进（' + (cnt.new || 0) + ' 只）',
            exit: '当前展示：📦 已移出池子（' + (cnt.exit || 0) + ' 只 · 原地查看，随时可放回）'
        };
        var selKeys = selectedStyleKeys();
        var styleBtnTxt = (!selKeys.length || selKeys.length === 4)
            ? '风格筛选：全部'
            : '风格：' + selKeys.map(function (k) { return (STYLE_META[k] ? STYLE_META[k].label.replace(/^[^ ]+ /, '') : k); }).join(' + ');

        var segHtml = state.activeView === 'exit' ? '' : (
            '<div class="lp-seg">'
            + '<button type="button" class="lp-seg-btn' + (state.groupMode === 'batch' ? ' active' : '') + '" data-lp-gmode="batch">📅 按入池日期分组</button>'
            + '<button type="button" class="lp-seg-btn' + (state.groupMode === 'flat' ? ' active' : '') + '" data-lp-gmode="flat">📌 按状态平铺</button>'
            + '</div>'
        );
        var toolbarHtml = '<div class="lp-toolbar">'
            + '<div class="lp-view-status">' + segHtml + '<span>' + esc(viewLabels[state.activeView] || viewLabels.all) + '</span>'
            + (state.activeView !== 'all' ? '<button type="button" class="lp-chip-btn" data-lp-view="all">返回全部在池</button>' : '')
            + (state.customOrder && state.groupMode === 'flat' && state.activeView !== 'exit' ? '<button type="button" class="lp-chip-btn" data-lp-reset-sort="1">恢复默认排序</button>' : '')
            + '</div>'
            + '<div style="display:flex;align-items:center;gap:8px">'
            + '<button type="button" class="lp-chip-btn" data-lp-import-em="1" style="border-color:#0f766e;color:#0f766e;background:#f0fdfa">📥 导入东财成交</button>'
            + (state.activeView === 'exit' ? '' : (
                '<div class="lp-ms">'
                + '<button type="button" class="lp-ms-btn' + (selKeys.length && selKeys.length < 4 ? ' has-filter' : '') + '" data-lp-ms-toggle="1">' + esc(styleBtnTxt) + ' ▾</button>'
                + (state.styleMenuOpen ? (
                    '<div class="lp-ms-menu" data-lp-ms-menu="1">'
                    + '<div class="lp-ms-grp">⚡ 弹性试错类</div>'
                    + styleOptHtml('short_term', '⚡ 短线（首启/情绪）')
                    + styleOptHtml('mainline', '⚡ 主线（核心领涨）')
                    + '<div class="lp-ms-grp">🛡️ 稳健趋势类</div>'
                    + styleOptHtml('swing', '🛡️ 波段（回踩低吸）')
                    + styleOptHtml('main_wave', '🛡️ 主升浪（趋势加速）')
                    + '<div class="lp-ms-foot">'
                    + '<button type="button" class="lp-chip-btn" data-lp-ms-all="1">全选</button>'
                    + '<button type="button" class="lp-chip-btn" data-lp-ms-clear="1">清空</button>'
                    + '</div></div>'
                ) : '')
                + '</div>'
            ))
            + '</div>'
            + '</div>';

        var tableHtml = state.activeView === 'exit' ? renderExitTable(d.exited_items || []) : renderActiveTable(d.items || []);

        var mt20 = mk.market_trend_20d || {};
        var trendBadgeHtml = (mt20 && mt20.status === 'READY' && mt20.label)
            ? '<span class="lp-pill-soft" style="' + (mt20.bear_gate_active ? 'background:#fef2f2;color:#b91c1c;border:1px solid #fecaca' : 'background:#f0fdf4;color:#15803d;border:1px solid #bbf7d0') + '">'
                + (mt20.bear_gate_active ? '📉 ' : '📈 ') + esc(mt20.label) + '</span>'
            : '';

        var verStr = mk.verified_strategy_version || '';
        var verBadgeHtml = verStr
            ? '<span class="lp-pill-soft" style="background:#eff6ff;color:#1d4ed8;border:1px solid #bfdbfe">⚡ 自适应引擎 · ' + esc(verStr) + '</span>'
            : '';

        var decObj = mk.decision || {};
        var dataBarParts = [];
        if (mk.flow_coverage != null) dataBarParts.push('资金流覆盖 ' + mk.flow_coverage + ' 只');
        if (mk.overseas_status === 'MISSING') {
            dataBarParts.push('<b style="color:#b45309">⚠️ 今日外盘缺失</b>');
        } else if (mk.overseas_status === 'READY') {
            dataBarParts.push('外盘到位(' + esc((mk.overseas_captured_at || '').slice(11, 16)) + ')');
        }
        if (mk.tri_wallet_summary && mk.tri_wallet_summary.label) dataBarParts.push('<b>' + esc(mk.tri_wallet_summary.label) + '</b>');
        var pulseObj = mk.live_intraday_pulse || {};
        var walletStripHtml = (pulseObj && pulseObj.active) ? '' : (
            '<div class="lp-prob-strip" style="background:' + (mk.pool_status === 'WAITING_DATA' ? '#fffbeb' : '#f8fafc') + '">'
            + '<span style="font-weight:700;color:#0f172a">' + esc(decObj.headline || mk.headline || '自适应双核策略待更新') + '</span>'
            + '<span style="font-size:11.5px;color:#475569">5万纯股双轨（最多2只·零ETF）：🔥 S级重拳≤3万(60%·5日净流≥8%+1分钟主动领涨·09:26红开50%~85%) ＋ ⚡ A级首阴低吸≤1万(20%·严禁补仓·-4%止损/+7%止盈/T+1 10:30弱切/T+2 14:50清)</span>'
            + (dataBarParts.length ? '<span style="font-size:11.5px;color:#475569;margin-left:auto">' + dataBarParts.join(' · ') + '</span>' : '')
            + '</div>'
        );
        var cpObj = mk.ai_copilot || {};
        var cpSrcLow = String(cpObj.source || '').toLowerCase();
        var cpSrcLbl = cpSrcLow === 'antigravity' ? 'Antigravity AI 实时研判' : (cpSrcLow === 'gemini' ? 'Gemini 4 实时研判' : (cpSrcLow === 'deepseek' ? 'DeepSeek 实时研判' : '数据速判'));
        var aiStripHtml = cpObj && cpObj.text
            ? '<div class="lp-prob-strip" style="background:#f8fbff;border-bottom:1px solid #dbeafe;flex-direction:column;align-items:stretch;gap:2px">'
              + '<div style="font-size:11.5px;font-weight:700;color:#1d4ed8">🧠 AI 交易参谋（' + esc(cpSrcLbl) + ' · ' + esc(String(cpObj.generated_at || '').slice(11, 16)) + '）</div>'
              + '<div style="font-size:12px;color:#1e293b;line-height:1.55">' + String(cpObj.text).split(/\n+/).filter(function (l) { return l.trim(); }).map(function (ln) { return '<div>' + esc(ln) + '</div>'; }).join('') + '</div>'
              + '</div>'
            : '';

        var etfWalletObj = mk.etf_trend_wallet || {};
        var etfWalletHtml = '';
        if (etfWalletObj && etfWalletObj.status === 'READY' && Array.isArray(etfWalletObj.items) && etfWalletObj.items.length) {
            etfWalletHtml = '<div class="lp-prob-strip" style="background:#f0fdf4;border-bottom:1px solid #bbf7d0;flex-wrap:wrap;gap:8px">'
                + '<span style="font-weight:700;color:#166534">🛡️ 稳健趋势ETF底仓（30%·1.5万）：</span>'
                + (etfWalletObj.rebalance_status_label ? '<span style="font-size:11.5px;font-weight:600;color:' + (etfWalletObj.rebalance_action_due ? '#0369a1' : '#166534') + '">' + esc(etfWalletObj.rebalance_status_label) + '</span>' : '')
                + etfWalletObj.items.map(function (it) {
                    var pctStr = (it.ret20_pct >= 0 ? '+' : '') + Number(it.ret20_pct || 0).toFixed(1) + '%';
                    var diffTxt = it.delta_action ? (' · 实持' + esc(it.held_shares || 0) + ' / <b>' + esc(it.delta_action) + '</b>') : '';
                    return '<span class="lp-pill-soft" style="background:#fff;border:1px solid #86efac;color:#14532d">'
                        + '<button type="button" class="lp-stock-btn" data-lp-stock="' + esc(it.etf_code) + '" style="font-size:12px">' + esc(it.name) + ' <span class="lp-code">' + esc(it.etf_code) + '</span></button>'
                        + ' · 目标<b>' + esc(it.shares) + '股</b>（约¥' + Math.round(Number(it.est_amount_yuan || 0)) + ' · ' + esc(it.weight_pct) + '% · 20日' + esc(pctStr) + diffTxt + '）</span>';
                }).join('')
                + '<span style="color:#166534;font-size:11px;margin-left:auto">' + esc(etfWalletObj.audit_proof || etfWalletObj.rebalance_rule || '') + '</span>'
                + '</div>';
        }

        var livePulseHtml = '';
        if (pulseObj && pulseObj.active) {
            var pm = pulseObj.metrics || {};
            var pBg = pulseObj.diverged_from_plan ? '#fff7ed' : (pulseObj.tone === 'danger' ? '#fef2f2' : (pulseObj.tone === 'bull' || pulseObj.tone === 'safe' ? '#f0fdf4' : '#f8fafc'));
            var pBd = pulseObj.diverged_from_plan ? '#fb923c' : (pulseObj.tone === 'danger' ? '#fca5a5' : '#cbd5e1');
            var pColor = pulseObj.diverged_from_plan ? '#9a3412' : (pulseObj.tone === 'danger' ? '#991b1b' : '#0f172a');
            var pBenchHtml = (pulseObj.benchmarks || []).slice(0, 4).map(function (b) {
                var c = Number(b.change_pct || 0) >= 0 ? '#dc2626' : '#16a34a';
                return '<span class="lp-pill-soft" style="background:#fff;border:1px solid #e2e8f0;color:' + c + '">' + esc(b.name) + ' ' + (Number(b.change_pct) >= 0 ? '+' : '') + Number(b.change_pct).toFixed(2) + '%</span>';
            }).join('');
            var pSecHtml = (pulseObj.top_sectors || []).slice(0, 3).map(function (s) {
                var isRad = ((pulseObj.radar_live || {}).ignited_industries || []).indexOf(s.name) >= 0;
                return '<span class="lp-pill-soft" style="background:' + (isRad ? '#ffedd5' : '#fff') + ';border:1px solid ' + (isRad ? '#fb923c' : '#e2e8f0') + ';color:' + (isRad ? '#9a3412' : '#334155') + '">' + (isRad ? '📡 ' : '') + esc(s.name) + ' ' + (Number(s.return_pct) >= 0 ? '+' : '') + Number(s.return_pct).toFixed(2) + '% (' + Math.round(Number(s.breadth_pct || 0)) + '%红)</span>';
            }).join('');
            var pWatchList = (pulseObj.watch_candidates || []).slice(0, 5);
            var pWatchRow = pWatchList.length
                ? '<div style="display:flex;flex-wrap:wrap;align-items:center;gap:6px;margin-top:2px">'
                  + '<span style="font-size:11.5px;font-weight:700;color:#9a3412">🔭 雷达主线观察（5日主力净流入主板·非模拟买点）：</span>'
                  + pWatchList.map(function (w) {
                      var lc = Number(w.live_change_pct || 0);
                      var lcol = lc >= 0 ? '#dc2626' : '#16a34a';
                      return '<span class="lp-pill-soft" style="background:#fff;border:1px solid #fed7aa;color:#0f172a">'
                          + '<button type="button" class="lp-stock-btn" data-lp-stock="' + esc(w.stock_code) + '" style="font-size:11.5px">' + esc(w.stock_name) + '</button>'
                          + ' <b style="color:' + lcol + '">' + (lc >= 0 ? '+' : '') + lc.toFixed(1) + '%</b> '
                          + '<span style="font-size:10.5px;color:#64748b">' + esc(w.watch_tag || '') + '</span></span>';
                  }).join('') + '</div>'
                : '';
            var pVolTxt = pm.est_full_day_amount_yi
                ? ('成交 ' + Math.round(Number(pm.live_amount_yi || 0)) + '亿 · 预估 ' + (Number(pm.est_full_day_amount_yi) / 10000).toFixed(2) + '万亿' + (pm.amount_vs_prev_pct != null ? ' (' + (pm.amount_vs_prev_pct >= 0 ? '+' : '') + Math.round(pm.amount_vs_prev_pct) + '%)' : ''))
                : ('成交 ' + Math.round(Number(pm.live_amount_yi || 0)) + '亿');
            livePulseHtml = '<div class="lp-prob-strip" style="background:' + pBg + ';border-bottom:2px solid ' + pBd + ';flex-direction:column;align-items:stretch;gap:6px">'
                + '<div style="display:flex;flex-wrap:wrap;align-items:center;gap:8px">'
                + '<span style="font-weight:800;color:' + pColor + '">⚡ ' + esc(pulseObj.regime_label || '盘中实时脉搏') + '</span>'
                + '<span style="font-size:12px;color:#334155">实盘 <b>' + esc(String(pulseObj.observed_at || '').slice(11, 16)) + '</b> · 红盘 <b>' + Number(pm.up_pct || 0).toFixed(1) + '%</b>（低点' + Number(pm.min_up_pct || 0).toFixed(1) + '%） · ' + esc(pVolTxt) + '</span>'
                + pBenchHtml + pSecHtml
                + '</div>'
                + pWatchRow
                + (pulseObj.action_hint ? '<div style="font-size:11.5px;color:' + pColor + '">💡 ' + esc(pulseObj.action_hint) + '</div>' : '')
                + '</div>';
        }

        var radarObj = mk.mainline_radar || {};
        var radarHtml = '';
        if (radarObj && radarObj.label) {
            var rSecs = Array.isArray(radarObj.sectors) ? radarObj.sectors : [];
            var rHots = Array.isArray(radarObj.hot_clusters) ? radarObj.hot_clusters : [];
            var rNews = Array.isArray(radarObj.domestic_news_highlights) ? radarObj.domestic_news_highlights : [];
            radarHtml = '<div class="lp-prob-strip" style="background:' + (radarObj.active ? '#fff7ed' : '#f8fafc') + ';border-bottom:1px solid #e5e7eb;flex-direction:column;align-items:stretch;gap:6px">'
                + '<div style="display:flex;flex-wrap:wrap;align-items:center;gap:8px">'
                + '<span style="font-weight:700;color:' + (radarObj.active ? '#9a3412' : '#475569') + '">📡 热点抱团与国内快讯雷达：</span>'
                + '<span style="font-size:12px;color:#334155">' + esc(radarObj.label) + '</span>'
                + (rSecs.length ? rSecs.map(function (sec) {
                    var liveS = sec.live_return_pct != null ? (' · 今' + (Number(sec.live_return_pct) >= 0 ? '+' : '') + Number(sec.live_return_pct).toFixed(2) + '%' + (sec.ignited ? '🔥已点火' : '')) : '';
                    return '<span class="lp-pill-soft" style="background:' + (sec.ignited ? '#ffedd5' : '#fff') + ';border:1px solid ' + (sec.ignited ? '#ea580c' : '#fed7aa') + ';color:#9a3412">'
                        + esc(sec.industry) + '（' + esc(sec.core_count) + '只20亿+：' + esc((sec.sample_names || []).join('/')) + esc(liveS) + '）</span>';
                }).join('') : '')
                + '<span style="color:#b91c1c;font-size:11px;margin-left:auto">⚠️ 仅观察不入自动买点（涨停+利好次日追高大面率35.7%）</span>'
                + '</div>'
                + (rHots.length ? ('<div style="display:flex;flex-wrap:wrap;gap:8px">' + rHots.map(function (hc) {
                    var medTxt = (hc.median_change_pct >= 0 ? '+' : '') + Number(hc.median_change_pct || 0).toFixed(1) + '%';
                    var ldsHtml = (hc.leaders || []).slice(0, 4).map(function (ld) {
                        var liveTag = ld.live_change_pct != null ? (' <b style="font-size:11px;color:' + (Number(ld.live_change_pct) >= 0 ? '#dc2626' : '#16a34a') + '">今' + (Number(ld.live_change_pct) >= 0 ? '+' : '') + Number(ld.live_change_pct).toFixed(1) + '%</b>') : '';
                        return '<button type="button" class="lp-stock-btn" data-lp-stock="' + esc(ld.stock_code) + '" style="font-size:11.5px">' + esc(ld.stock_name) + '</button>'
                            + '<span style="font-size:11px;color:#64748b">(' + (ld.is_zt ? '昨涨停' : ((ld.change_pct >= 0 ? '+' : '') + Number(ld.change_pct || 0).toFixed(1) + '%')) + '/' + Number(ld.net_inflow_yi || 0).toFixed(1) + '亿)</span>' + liveTag;
                    }).join(' · ');
                    var newsHtml = (hc.news && hc.news.length) ? '<div style="font-size:11px;color:#b45309;margin-top:2px">📰 ' + esc(hc.news[0].title) + '</div>' : '';
                    return '<div style="flex:1 1 280px;background:#fff;border:1px solid #fed7aa;border-radius:8px;padding:6px 10px;font-size:11.5px">'
                        + '<div><b style="color:#9a3412">🔥 ' + esc(hc.concept_name) + '</b>'
                        + (hc.related_tags && hc.related_tags.length ? ' <span style="color:#64748b">(' + esc(hc.related_tags.join('/')) + ')</span>' : '')
                        + ' · 板块中位 <b>' + esc(medTxt) + '</b> · 涨停 <b>' + esc(hc.zt_count) + '</b> 只 · 正流入 <b>' + esc(hc.inflow_yi) + '亿</b></div>'
                        + '<div style="margin-top:3px">前排：' + ldsHtml + '</div>' + newsHtml + '</div>';
                }).join('') + '</div>') : '')
                + (rNews.length ? '<div style="font-size:11px;color:#475569">📰 盘后/周末国内快讯：' + rNews.slice(0, 3).map(function (n) { return esc(n.title); }).join(' ｜ ') + '</div>' : '')
                + '</div>';
        }

        c.innerHTML = '<div class="lp-wrap"><div class="lp-card">'
            + '<div class="lp-market-bar">'
            + '<div class="lp-market-main">'
            + '<span style="width:9px;height:9px;border-radius:50%;display:inline-block;background:' + dotColor + '"></span>'
            + '<span>' + esc(mk.cycle || '市场研判') + '</span>'
            + '<span class="lp-pill">总仓上限 ≤' + esc(effCap) + esc(singleCap) + '</span>'
            + verBadgeHtml
            + trendBadgeHtml
            + '</div>'
            + '<div style="font-size:12px;color:#6b7280">依据收盘 <b>' + esc(d.close_trade_date || '—') + '</b>' + (d.applicable_trade_date ? ' → 适用 <b>' + esc(d.applicable_trade_date) + '</b>' : '') + '</div>'
            + '</div>'
            + livePulseHtml + walletStripHtml + aiStripHtml + etfWalletHtml + radarHtml + stageHtml + toolbarHtml
            + '<div class="lp-table-wrap">' + tableHtml + '</div>'
            + '</div></div>'
            + renderModalHtml();
        syncBodyLock();
    }

    function styleOptHtml(key, label) {
        return '<label class="lp-ms-opt"><input type="checkbox" data-lp-style="' + key + '"' + (state.selectedStyles[key] ? ' checked' : '') + ' /> ' + esc(label) + '</label>';
    }

    function renderExitTable(exits) {
        var rows = exits.length ? exits.map(function (e) {
            return '<tr>'
                + '<td><button type="button" class="lp-stock-btn" data-lp-stock="' + esc(e.stock_code) + '">' + esc(e.stock_name) + ' <span class="lp-code">' + esc(e.stock_code) + '</span> 📈</button><span style="font-size:11.5px;color:#6b7280"> · ' + esc(e.sector || '—') + '</span></td>'
                + '<td style="font-size:12px;color:#6b7280">' + esc(e.given_at || '—') + '</td>'
                + '<td>' + esc(e.reason || '—') + '</td>'
                + '<td style="font-size:12px;color:#6b7280">' + esc(e.time || '—') + '</td>'
                + '<td style="text-align:right">' + (e.can_restore ? '<button type="button" class="lp-btn" data-lp-restore="' + esc(e.stock_code) + '">放回池子</button>' : '<span style="font-size:11.5px;color:#9ca3af">已归档</span>') + '</td>'
                + '</tr>';
        }).join('') : '<tr><td colspan="5" style="text-align:center;padding:34px;color:#6b7280">暂无移出记录</td></tr>';
        return '<table class="lp-table"><thead><tr><th style="width:24%">股票</th><th style="width:16%">原入池时间</th><th style="width:38%">移出原因</th><th style="width:12%">时间</th><th style="width:10%;text-align:right">操作</th></tr></thead><tbody>' + rows + '</tbody></table>';
    }

    function renderActiveTable(items) {
        var selKeys = selectedStyleKeys();
        var stageOrder = { real: 1, paper: 2, track: 3, new: 4 };
        var list = items.filter(function (x) {
            if (state.activeView === 'hold' && x.stage !== 'real' && x.stage !== 'paper') return false;
            if (state.activeView !== 'all' && state.activeView !== 'hold' && x.stage !== state.activeView) return false;
            if (selKeys.length && selKeys.indexOf(x.lane) < 0) return false;
            return true;
        }).slice().sort(function (a, b) {
            if (state.customOrder) {
                var ia = state.customOrder.indexOf(a.stock_code), ib = state.customOrder.indexOf(b.stock_code);
                if (ia !== -1 && ib !== -1) return ia - ib;
                if (ia !== -1) return -1;
                if (ib !== -1) return 1;
            }
            return (stageOrder[a.stage] || 9) - (stageOrder[b.stage] || 9);
        });

        function buildRowHtml(s) {
            var rowCls = s.stage === 'real' ? 'row-real' : (s.stage === 'paper' ? 'row-paper' : '');
            var stageTag = s.stage === 'real'
                ? '<span class="lp-tag lp-tag-real">⭐ 实盘 · 成本 ' + (s.cost_price != null ? Number(s.cost_price).toFixed(2) : '—') + '</span>'
                : (s.stage === 'paper'
                    ? '<span class="lp-tag lp-tag-paper">🤖 模拟 · 第' + s.days_in_pool + '天</span>'
                    : (s.stage === 'track'
                        ? '<span class="lp-tag lp-tag-track">🔁 连续跟踪 · 第' + s.days_in_pool + '天</span>'
                        : '<span class="lp-tag lp-tag-new">🆕 今日新进</span>'));

            var entrySub = '';
            if (s.given_price != null) {
                var sc = num(s.since_given_pct);
                entrySub = '入池成本 ' + Number(s.given_price).toFixed(2)
                    + (sc != null ? '（<span class="' + pctCls(sc) + '" style="font-weight:700">' + (sc >= 0 ? '+' : '') + sc.toFixed(1) + '%</span>）' : '');
            } else {
                entrySub = '非系统推荐 · 仅盯盘管卖';
            }

            var pnlHtml = '';
            if (s.pnl_pct != null && (s.stage === 'real' || s.stage === 'paper')) {
                var pn = Number(s.pnl_pct);
                pnlHtml = '<div class="lp-pnl ' + (pn >= 0 ? 'up' : 'down') + '">持仓 ' + (pn >= 0 ? '+' : '') + pn.toFixed(2) + '%</div>';
            }

            var cf = s.capital_flow_breakdown || {};
            var cfHtml = cf.available
                ? '<div style="font-weight:700;font-family:ui-monospace,monospace" class="' + pctCls(cf.main_net) + '">' + esc(cf.main_label || fmtYiOrWan(cf.main_net)) + '</div>'
                  + '<div style="font-size:11px;color:#6b7280;margin-top:3px;line-height:1.45;white-space:nowrap">'
                  + '<div>超大 <span class="' + pctCls(cf.super_large_net) + '">' + fmtYiOrWan(cf.super_large_net) + '</span> / 大 <span class="' + pctCls(cf.large_net) + '">' + fmtYiOrWan(cf.large_net) + '</span></div>'
                  + '<div>中 <span class="' + pctCls(cf.medium_net) + '">' + fmtYiOrWan(cf.medium_net) + '</span> / 小 <span class="' + pctCls(cf.small_net) + '">' + fmtYiOrWan(cf.small_net) + '</span></div>'
                  + '</div>'
                : '<span style="color:#9ca3af">—</span>';

            var actCls = { hold: 'lp-act-hold', trim: 'lp-act-trim', buy: 'lp-act-buy', warn: 'lp-act-warn' }[s.action_type] || 'lp-act-buy';
            var opsHtml = s.stage === 'real'
                ? (s.holding_source === 'GUOJIN_REAL'
                    ? '<span style="font-size:11px;color:#64748b;padding:2px 6px;border-radius:6px;background:#f1f5f9;white-space:nowrap" title="由国金QMT实盘自动同步，无需手工记卖">国金自动同步</span>'
                    : '<button type="button" class="lp-btn lp-btn-sell" data-lp-trade="sell" data-lp-code="' + esc(s.stock_code) + '">已卖</button>')
                : '<button type="button" class="lp-btn lp-btn-buy" data-lp-trade="buy" data-lp-code="' + esc(s.stock_code) + '">已买</button>'
                  + '<button type="button" class="lp-btn" data-lp-kick="' + esc(s.stock_code) + '">踢出</button>';

            var dragHtml = state.groupMode === 'flat' ? '<span class="lp-drag" title="按住上下拖动排序">⋮⋮</span>' : '';
            return '<tr class="' + rowCls + '" draggable="false" data-lp-row="' + esc(s.stock_code) + '">'
                + '<td><div style="display:flex;align-items:flex-start;gap:4px">' + dragHtml
                + '<div class="lp-entry-col">'
                + '<div class="lp-entry-date">🕒 ' + esc(s.given_at || '—') + '</div>'
                + '<div style="font-size:11.5px;color:#4b5563">' + entrySub + '</div>'
                + '<span class="lp-entry-day">在池第 ' + (s.days_in_pool || 1) + ' 天</span>'
                + '</div></div></td>'
                + '<td><div><button type="button" class="lp-stock-btn" data-lp-stock="' + esc(s.stock_code) + '">' + esc(s.stock_name) + ' <span class="lp-code">' + esc(s.stock_code) + '</span> 📈</button><span style="font-size:11.5px;color:#6b7280"> · ' + esc(s.sector || '—') + '</span></div>'
                + '<div class="lp-tags">' + stageTag + '<span class="lp-tag lp-tag-style">' + esc(s.lane_label || '') + '</span>'
                + (s.drive_nature && s.drive_nature.label ? '<span class="lp-tag ' + (s.drive_nature.tone === 'danger' ? 'lp-act-warn' : (s.drive_nature.tone === 'warning' ? 'lp-act-trim' : 'lp-act-hold')) + '" title="' + esc(s.drive_nature.reason || '') + '">' + esc(s.drive_nature.label) + '</span>' : '')
                + (s.news_alert_badge ? '<span class="lp-tag lp-act-warn">' + esc(s.news_alert_badge) + '</span>' : '')
                + (s.pitfall_warning ? '<span class="lp-tag lp-act-trim">' + esc(s.pitfall_warning) + '</span>' : '')
                + '</div></td>'
                + '<td><div style="font-weight:700;font-size:14px;font-family:ui-monospace,monospace" class="' + pctCls(s.change_pct) + '">'
                + (s.price != null ? Number(s.price).toFixed(2) : '—') + ' <span style="font-size:12px">(' + fmtPct(s.change_pct) + ')</span></div>' + pnlHtml + '</td>'
                + '<td>' + cfHtml + '</td>'
                + '<td><div class="lp-act-box" data-lp-detail="' + esc(s.stock_code) + '" title="点击查看生命时间轴、完整理由与五档资金">'
                + '<div class="lp-reason"><b>理由</b> ' + esc(s.reason || '—') + '</div>'
                + '<div style="display:flex;align-items:center;gap:8px"><span class="lp-act-badge ' + actCls + '">' + esc(s.action_label || '') + '</span><span style="font-size:11px;color:#2563eb;font-weight:600;margin-left:auto">看时间轴/详情 ›</span></div>'
                + '<div style="font-size:12px;color:#374151">' + esc(s.action_text || '') + '</div>'
                + '<div style="font-size:11.5px;color:#6b7280">防守/止损位：<b style="color:#111827">' + esc(s.stop_price_label || '—') + '</b></div>'
                + '</div></td>'
                + '<td style="text-align:right"><div style="display:flex;gap:6px;justify-content:flex-end">' + opsHtml + '</div></td>'
                + '</tr>';
        }

        var bodyHtml = '';
        if (!list.length) {
            bodyHtml = '<tr><td colspan="6" style="text-align:center;padding:34px;color:#6b7280">当前筛选条件下没有标的</td></tr>';
        } else if (state.groupMode === 'flat') {
            bodyHtml = list.map(buildRowHtml).join('');
        } else {
            var groups = Object.create(null);
            var closeTd = (state.data && state.data.close_trade_date) || '';
            list.forEach(function (s) {
                var k = s.batch_date || 'SELF';
                if (!groups[k]) groups[k] = [];
                groups[k].push(s);
            });
            var gKeys = Object.keys(groups).sort(function (a, b) {
                if (a === 'SELF') return 1;
                if (b === 'SELF') return -1;
                return b.localeCompare(a);
            });
            bodyHtml = gKeys.map(function (k) {
                var arr = groups[k];
                var bCls = '', bTitle = '', bStat = '';
                if (k === 'SELF') {
                    bCls = ' self';
                    bTitle = '⭐ 实盘自买持仓（非系统推荐 · ' + arr.length + ' 只）';
                    bStat = '仅纳入防套牢盯盘与动态止损';
                } else if (closeTd && k === closeTd) {
                    bCls = ' today';
                    bTitle = '📅 ' + k + ' 批次（最新推荐 · ' + arr.length + ' 只）';
                    bStat = '盘后新出 · 待次日 09:26 竞价确认';
                } else {
                    var rets = arr.map(function (x) { return num(x.since_given_pct); }).filter(function (v) { return v != null; });
                    var wins = rets.filter(function (v) { return v > 0; }).length;
                    var avg = rets.length ? (rets.reduce(function (a, b) { return a + b; }, 0) / rets.length) : null;
                    var bought = arr.filter(function (x) { return x.stage === 'real'; }).length;
                    bTitle = '📅 ' + k + ' 批次（共 ' + arr.length + ' 只' + (bought ? (' · 其中你实盘买了 ' + bought + ' 只') : '') + '）';
                    bStat = rets.length ? ('本批至今：' + wins + '涨/' + (rets.length - wins) + '跌 · 均 ' + (avg >= 0 ? '+' : '') + avg.toFixed(1) + '%') : ('共 ' + arr.length + ' 只');
                }
                return '<tr class="lp-batch-row' + bCls + '"><td colspan="6"><div class="lp-batch-inner"><span>' + esc(bTitle) + '</span><span class="lp-batch-stat">' + esc(bStat) + '</span></div></td></tr>'
                    + arr.map(buildRowHtml).join('');
            }).join('');
        }

        return '<table class="lp-table"><thead><tr><th style="width:16%">首次入池 / 天数</th><th style="width:20%">股票 / 当前状态</th><th style="width:11%">现价 / 今日</th><th style="width:15%">主力资金</th><th style="width:29%">为什么选它 &amp; 今天怎么干</th><th style="width:9%;text-align:right">操作</th></tr></thead><tbody>' + bodyHtml + '</tbody></table>';
    }

    function renderModalHtml() {
        if (!state.modal || !state.data) return '';
        var m = state.modal;
        var s = (state.data.items || []).filter(function (x) { return x.stock_code === m.code; })[0];
        if (!s) return '';

        if (m.type === 'detail') {
            var cf = s.capital_flow_breakdown || {};
            var tiersHtml = cf.available
                ? '<div class="lp-tier-grid">'
                  + '<div class="lp-tier"><div style="font-size:11px;color:#6b7280">超大单</div><div style="font-weight:700" class="' + pctCls(cf.super_large_net) + '">' + fmtYiOrWan(cf.super_large_net) + '</div></div>'
                  + '<div class="lp-tier"><div style="font-size:11px;color:#6b7280">大单</div><div style="font-weight:700" class="' + pctCls(cf.large_net) + '">' + fmtYiOrWan(cf.large_net) + '</div></div>'
                  + '<div class="lp-tier"><div style="font-size:11px;color:#6b7280">中单</div><div style="font-weight:700" class="' + pctCls(cf.medium_net) + '">' + fmtYiOrWan(cf.medium_net) + '</div></div>'
                  + '<div class="lp-tier"><div style="font-size:11px;color:#6b7280">小单</div><div style="font-weight:700" class="' + pctCls(cf.small_net) + '">' + fmtYiOrWan(cf.small_net) + '</div></div>'
                  + '</div><div style="font-size:11px;color:#94a3b8;margin-top:6px">' + esc(cf.disclaimer || '按成交单档位统计，谨防主力拆小单，须结合量价承接看。') + '</div>'
                : '<div style="color:#6b7280">暂无最新五档资金明细</div>';

            var subTxt = s.given_price != null
                ? '入池时间：' + s.given_at + ' · 入池成本 ' + Number(s.given_price).toFixed(2) + (s.since_given_pct != null ? '（' + (s.since_given_pct >= 0 ? '+' : '') + Number(s.since_given_pct).toFixed(1) + '%）' : '')
                : '来源：' + (s.given_at || '—') + (s.cost_price != null ? ' · 持仓成本 ' + Number(s.cost_price).toFixed(2) : '');

            var actBtn = s.stage === 'real'
                ? (s.holding_source === 'GUOJIN_REAL'
                    ? '<span class="lp-pill-soft" style="background:#f0fdfa;border:1px solid #99f6e4;color:#0f766e">国金实盘持仓（请在国金端或驾驶舱操作）</span>'
                    : '<button type="button" class="lp-btn lp-btn-sell" data-lp-trade="sell" data-lp-code="' + esc(s.stock_code) + '">记卖出 / 减仓</button>')
                : '<button type="button" class="lp-btn lp-btn-buy" data-lp-trade="buy" data-lp-code="' + esc(s.stock_code) + '">标记已买（同步自选持仓）</button>';

            var tlHtml = '';
            if (Array.isArray(s.timeline) && s.timeline.length) {
                tlHtml = '<div class="lp-tl">' + s.timeline.map(function (st) {
                    return '<div class="lp-tl-step">'
                        + '<div class="lp-tl-head"><span class="lp-tl-dot ' + esc(st.dot || '') + '"></span><span class="lp-tl-line"></span></div>'
                        + '<div style="font-size:11px;color:#64748b;font-family:ui-monospace,monospace">' + esc(st.time || '') + '</div>'
                        + '<div style="font-size:12.5px;font-weight:700;color:#0f172a">' + esc(st.title || '') + '</div>'
                        + '<div style="font-size:11.5px;color:#475569">' + esc(st.note || '') + '</div>'
                        + '</div>';
                }).join('') + '</div>';
            }

            var vpCardHtml = '';
            if (s.verified_plan) {
                var vp = s.verified_plan;
                vpCardHtml = '<div class="lp-sec" style="background:#eff6ff;border-color:#bfdbfe"><h4>📋 5万账户操作卡片（' + esc(vp.wallet_label || '') + ' · ' + esc(vp.strategy_label || '') + ' · ' + esc(vp.rank_label || '') + '）</h4>'
                    + '<div><b>买入挂单：</b>' + esc(vp.buy_instruction || '—') + '</div>'
                    + '<div style="margin-top:4px"><b>卖出时间：</b>' + esc(vp.sell_instruction || '—') + '</div>'
                    + '<div style="margin-top:4px"><b>止损参考：</b>' + esc(vp.stop_instruction || '—') + '（最多亏约 <b>' + esc(Math.round(Number(vp.max_loss_yuan || 0))) + ' 元</b>）</div>'
                    + '<div style="margin-top:4px;font-size:11.5px;color:#475569">规则版本 ' + esc(vp.version || '') + ' · ' + esc(vp.gap_rule || '') + '</div></div>';
            }

            return '<div class="lp-mask" data-lp-close-modal="1"><div class="lp-modal" style="width:580px">'
                + '<div style="display:flex;justify-content:space-between;align-items:flex-start;margin-bottom:6px">'
                + '<div><button type="button" class="lp-stock-btn" data-lp-stock="' + esc(s.stock_code) + '" style="font-size:16px">' + esc(s.stock_name) + '（' + esc(s.stock_code) + '）📈</button>'
                + '<div style="font-size:12px;color:#6b7280;margin-top:2px">' + esc(subTxt) + '</div></div>'
                + '<button type="button" class="lp-btn" data-lp-close-modal="1">✕</button></div>'
                + tlHtml
                + vpCardHtml
                + '<div class="lp-sec"><h4>📌 选股与入池逻辑（' + esc(s.lane_label || '') + ' · ' + esc(s.style_group || '') + '）</h4>'
                + '<div><b>核心理由：</b>' + esc(s.reason || '—') + '</div>'
                + '<div style="margin-top:4px"><b>风险排雷：</b>' + esc(s.risk_clearance || '—') + '</div></div>'
                + '<div class="lp-sec"><h4>💰 五档资金拆解（' + esc(cf.main_label || '主力 —') + '）</h4>' + tiersHtml + '</div>'
                + '<div class="lp-sec"><h4>🎯 操作计划与防守依据（现价 ' + (s.price != null ? Number(s.price).toFixed(2) : '—') + ' / ' + fmtPct(s.change_pct) + '）</h4>'
                + '<div><b>当前动作：</b>' + esc(s.action_label || '—') + '</div>'
                + '<div style="margin-top:4px"><b>执行细节：</b>' + esc(s.action_text || '—') + '</div>'
                + '<div style="margin-top:4px"><b>防守/止损位：</b>' + esc(s.stop_price_label || '—') + '</div></div>'
                + '<div style="display:flex;justify-content:flex-end;gap:8px;margin-top:14px">' + actBtn + '<button type="button" class="lp-btn lp-btn-primary" data-lp-close-modal="1">知道了</button></div>'
                + '</div></div>';
        }

        var isBuy = m.type === 'buy';
        var defaultPrice = s.price != null ? Number(s.price).toFixed(2) : '';
        var defaultQty = isBuy ? 1000 : (s.qty || 1000);
        return '<div class="lp-mask" data-lp-close-modal="1"><div class="lp-modal sm">'
            + '<h3 style="font-size:15px;margin:0 0 6px">' + (isBuy ? '标记已买：' : '记卖出 / 减仓：') + esc(s.stock_name) + '（' + esc(s.stock_code) + '）</h3>'
            + '<p style="font-size:12.5px;color:#6b7280;margin:0 0 14px">'
            + (isBuy ? '确认后同步写入「我的实盘持仓 / 自选股」，并置顶在车上每天盯止损与卖点（不会给券商下真实委托）。'
                     : '当前持仓 ' + (s.qty || 0) + ' 股。默认全卖清仓；改小股数即为减仓，同步更新「我的实盘持仓 / 自选股」。') + '</p>'
            + '<div class="lp-field"><label>' + (isBuy ? '买入成交价（元）' : '卖出成交价（元）') + '</label><input type="number" step="0.01" id="lpTradePrice" value="' + esc(defaultPrice) + '" /></div>'
            + '<div class="lp-field"><label>' + (isBuy ? '买入股数' : '卖出股数（最多 ' + (s.qty || 0) + ' 股）') + '</label><input type="number" step="100" id="lpTradeQty" value="' + esc(defaultQty) + '" /></div>'
            + '<div style="display:flex;justify-content:flex-end;gap:8px;margin-top:14px">'
            + '<button type="button" class="lp-btn" data-lp-close-modal="1">取消</button>'
            + '<button type="button" class="lp-btn lp-btn-primary" data-lp-submit-trade="' + m.type + '" data-lp-code="' + esc(s.stock_code) + '">' + (isBuy ? '确认买入并同步自选' : '确认卖出并同步自选') + '</button>'
            + '</div></div></div>';
    }

    function bindGlobalEvents() {
        if (typeof document === 'undefined' || document._lpGlobalBound) return;
        document._lpGlobalBound = true;
        document.addEventListener('click', function () {
            if (state.styleMenuOpen) { state.styleMenuOpen = false; render(); }
        });
        document.addEventListener('keydown', function (e) {
            if (e.key === 'Escape' && state.modal) {
                state.modal = null;
                render();
            }
        });
    }

    function bindContainerEvents(container) {
        if (container._lpBound) return;
        container._lpBound = true;

        container.addEventListener('click', function (e) {
            var target = e.target;
            if (target.closest && target.closest('[data-lp-ms-menu]')) { e.stopPropagation(); }
            var btn = target.closest ? target.closest('[data-lp-view],[data-lp-gmode],[data-lp-ms-toggle],[data-lp-ms-all],[data-lp-ms-clear],[data-lp-reset-sort],[data-lp-stock],[data-lp-detail],[data-lp-trade],[data-lp-kick],[data-lp-restore],[data-lp-close-modal],[data-lp-submit-trade],[data-lp-nav],[data-lp-import-em]') : null;
            if (!btn || !container.contains(btn)) return;

            if (btn.hasAttribute('data-lp-import-em')) {
                if (typeof root.openEastmoneyImportModal === 'function') {
                    root.openEastmoneyImportModal(function () { load(state.container, state.opts); });
                }
                return;
            }

            if (btn.hasAttribute('data-lp-gmode')) {
                state.groupMode = btn.getAttribute('data-lp-gmode') === 'flat' ? 'flat' : 'batch';
                render(); return;
            }

            if (btn.hasAttribute('data-lp-close-modal')) {
                if (btn.classList.contains('lp-mask') && e.target !== btn) return;
                state.modal = null; render(); return;
            }
            if (btn.hasAttribute('data-lp-nav')) {
                if (state.opts && state.opts.navigate) state.opts.navigate(btn.getAttribute('data-lp-nav'));
                return;
            }
            if (btn.hasAttribute('data-lp-view')) {
                var v = btn.getAttribute('data-lp-view');
                state.activeView = (v === 'all' || state.activeView === v) ? 'all' : v;
                render(); return;
            }
            if (btn.hasAttribute('data-lp-ms-toggle')) {
                e.stopPropagation();
                state.styleMenuOpen = !state.styleMenuOpen;
                render(); return;
            }
            if (btn.hasAttribute('data-lp-ms-all')) {
                Object.keys(STYLE_META).forEach(function (k) { state.selectedStyles[k] = true; });
                render(); return;
            }
            if (btn.hasAttribute('data-lp-ms-clear')) {
                state.selectedStyles = Object.create(null);
                render(); return;
            }
            if (btn.hasAttribute('data-lp-reset-sort')) {
                saveOrder(null); render(); showToast('已恢复默认排序'); return;
            }
            if (btn.hasAttribute('data-lp-stock')) {
                var sc = btn.getAttribute('data-lp-stock');
                if (state.opts && state.opts.openStock) state.opts.openStock(sc);
                else if (typeof root.openStockDetail === 'function') root.openStockDetail(sc);
                return;
            }
            if (btn.hasAttribute('data-lp-detail')) {
                state.modal = { type: 'detail', code: btn.getAttribute('data-lp-detail') };
                render(); return;
            }
            if (btn.hasAttribute('data-lp-trade')) {
                state.modal = { type: btn.getAttribute('data-lp-trade'), code: btn.getAttribute('data-lp-code') };
                render(); return;
            }
            if (btn.hasAttribute('data-lp-kick')) {
                var kc = btn.getAttribute('data-lp-kick');
                var item = (state.data && state.data.items || []).filter(function (x) { return x.stock_code === kc; })[0];
                apiJson('/api/strategy-center/living-pool/kick', {
                    method: 'POST',
                    body: { stock_code: kc, stock_name: item ? item.stock_name : kc }
                }).then(function () {
                    showToast('已移入「已移出池子」');
                    load(state.container, state.opts);
                });
                return;
            }
            if (btn.hasAttribute('data-lp-restore')) {
                var rc = btn.getAttribute('data-lp-restore');
                apiJson('/api/strategy-center/living-pool/restore', {
                    method: 'POST',
                    body: { stock_code: rc }
                }).then(function () {
                    showToast('已放回活水票池');
                    load(state.container, state.opts);
                });
                return;
            }
            if (btn.hasAttribute('data-lp-submit-trade')) {
                var mode = btn.getAttribute('data-lp-submit-trade');
                var tc = btn.getAttribute('data-lp-code');
                var priceVal = parseFloat((document.getElementById('lpTradePrice') || {}).value);
                var qtyVal = Number((document.getElementById('lpTradeQty') || {}).value);
                if (!isFinite(priceVal) || priceVal <= 0 || !Number.isInteger(qtyVal) || qtyVal <= 0) {
                    showToast('请填写正确的价格和股数'); return;
                }
                var registration = window.portfolioRegistration(tc, mode, priceVal, qtyVal);
                btn.disabled = true;
                apiJson('/api/portfolio/transact/' + encodeURIComponent(tc), {
                    method: 'POST',
                    body: registration.body
                }).then(function (res) {
                    if (res && res.status === 'ok') {
                        registration.acknowledged();
                        state.modal = null;
                        showToast(mode === 'buy' ? '⭐ 已买入并同步至自选/实盘持仓' : '已卖出并同步更新自选/实盘持仓');
                        load(state.container, state.opts);
                    } else {
                        btn.disabled = false;
                        showToast('同步失败：' + ((res && res.error) || '请重试'));
                    }
                }).catch(function () { btn.disabled = false; showToast('网络请求失败'); });
            }
        });

        container.addEventListener('change', function (e) {
            var cb = e.target;
            if (cb && cb.hasAttribute && cb.hasAttribute('data-lp-style')) {
                var k = cb.getAttribute('data-lp-style');
                state.selectedStyles[k] = !!cb.checked;
                render();
            }
        });

        // Drag-and-drop row sorting: ONLY enabled when grabbing the left ⋮⋮ handle
        container.addEventListener('mousedown', function (e) {
            var handle = e.target.closest ? e.target.closest('.lp-drag') : null;
            var tr = handle && handle.closest ? handle.closest('tr[data-lp-row]') : null;
            if (tr) {
                state._allowDragCode = tr.getAttribute('data-lp-row');
                tr.setAttribute('draggable', 'true');
            } else {
                state._allowDragCode = null;
            }
        });
        container.addEventListener('mouseup', function () {
            state._allowDragCode = null;
            container.querySelectorAll('tr[data-lp-row][draggable="true"]').forEach(function (r) {
                r.setAttribute('draggable', 'false');
            });
        });
        container.addEventListener('dragstart', function (e) {
            var tr = e.target.closest ? e.target.closest('tr[data-lp-row]') : null;
            if (!tr || state._allowDragCode !== tr.getAttribute('data-lp-row')) {
                e.preventDefault();
                return;
            }
            state.dragSrcCode = tr.getAttribute('data-lp-row');
            tr.classList.add('lp-dragging');
            if (e.dataTransfer) { e.dataTransfer.effectAllowed = 'move'; e.dataTransfer.setData('text/plain', state.dragSrcCode); }
        });
        container.addEventListener('dragover', function (e) {
            var tr = e.target.closest ? e.target.closest('tr[data-lp-row]') : null;
            if (!tr) return;
            e.preventDefault();
            tr.classList.add('lp-drag-over');
        });
        container.addEventListener('dragleave', function (e) {
            var tr = e.target.closest ? e.target.closest('tr[data-lp-row]') : null;
            if (tr) tr.classList.remove('lp-drag-over');
        });
        container.addEventListener('drop', function (e) {
            var tr = e.target.closest ? e.target.closest('tr[data-lp-row]') : null;
            if (!tr) return;
            e.preventDefault();
            tr.classList.remove('lp-drag-over');
            var targetCode = tr.getAttribute('data-lp-row');
            if (!state.dragSrcCode || state.dragSrcCode === targetCode || !state.data) return;
            var order = state.customOrder ? state.customOrder.slice() : (state.data.items || []).map(function (x) { return x.stock_code; });
            (state.data.items || []).forEach(function (x) { if (order.indexOf(x.stock_code) < 0) order.push(x.stock_code); });
            var fi = order.indexOf(state.dragSrcCode), ti = order.indexOf(targetCode);
            if (fi < 0 || ti < 0) return;
            order.splice(fi, 1);
            order.splice(ti, 0, state.dragSrcCode);
            saveOrder(order);
            render();
            showToast('已记住你的自定义排序');
        });
        container.addEventListener('dragend', function () {
            container.querySelectorAll('tr[data-lp-row]').forEach(function (r) {
                r.classList.remove('lp-dragging'); r.classList.remove('lp-drag-over');
                r.setAttribute('draggable', 'false');
            });
            state.dragSrcCode = null;
            state._allowDragCode = null;
        });
    }

    /* ---------- 系统进化日志视图 (EvolutionLogView) ---------- */
    function loadEvolutionLog(container, opts) {
        ensureStyles();
        container.innerHTML = '<div class="loading">正在读取系统进化日志与每日自检成绩单…</div>';
        var url = '/api/strategy-center/evolution-log';
        var req = (opts && typeof opts.request === 'function') ? opts.request(url, 20000) : fetch(url, { cache: 'no-store' }).then(function (r) { return r.json(); });
        return req.then(function (d) {
            if (!d || d.status === 'error' || d.status === 'degraded') {
                container.innerHTML = '<div class="loading">进化日志读取失败：' + esc((d && d.error) || '暂不可用') + '</div>';
                return;
            }
            var sb = d.shadow_baseline || {};
            var ld = d.latest_day || {};
            var sa = d.scenario_accuracy || {};
            var hv = d.human_vs_pool || {};
            var lanes = d.lane_summary || {};
            var pitfalls = d.pitfall_tags || {};
            var versions = (d.versions || []).slice().reverse();

            var html = '<div class="lp-wrap">'
                + '<div class="lp-card" style="padding:16px 18px">'
                + '<div style="display:flex;justify-content:space-between;align-items:center;flex-wrap:wrap;gap:10px;margin-bottom:14px">'
                + '<div><h3 style="margin:0;font-size:16px">🧬 每日自检成绩单（规则版本 ' + esc(d.verified_strategy_version || 'asymmetric-s4') + '）</h3>'
                + '<div style="font-size:12px;color:#6b7280;margin-top:2px">'
                + (d.auto_weight_evolution_frozen ? '🔒 规则权重已固定（1.00x，禁止自动漂移；仅做每日复盘与模拟盘对照）' : '快慢双层自适应权重（严格锁在 0.70x~1.30x）')
                + ' · 数据日 ' + esc(d.trade_date || '—') + '</div></div>'
                + '<button type="button" class="lp-btn" id="evoRollbackBtn">↩️ 一键回滚至 1.00x 基准权重</button>'
                + '</div>'
                + '<div class="lp-stage-bar" style="padding:0;background:none;border:none;margin-bottom:14px">'
                + '<div class="lp-stage"><div class="lp-stage-top"><span class="lp-stage-name">📊 昨日票池胜率</span><span class="lp-stage-num">' + (ld.win_rate_pct != null ? ld.win_rate_pct + '%' : '—') + '</span></div><div class="lp-stage-sub">可成交 ' + (ld.tradable_count || 0) + ' 只 · 均T+1 ' + fmtPct(ld.avg_t1_ret_pct) + '</div></div>'
                + '<div class="lp-stage"><div class="lp-stage-top"><span class="lp-stage-name">🎯 剧本预判准度</span><span class="lp-stage-num">' + (sa.hit_rate_20d_pct != null ? sa.hit_rate_20d_pct + '%' : '积累中') + '</span></div><div class="lp-stage-sub">近20日样本 ' + (sa.samples_20d || 0) + ' 天' + (sa.avg_brier_20d != null ? ' · Brier ' + sa.avg_brier_20d : '') + '</div></div>'
                + '<div class="lp-stage"><div class="lp-stage-top"><span class="lp-stage-name">⚖️ 进化 vs 原始基准</span><span class="lp-stage-num ' + pctCls(sb.alpha_pct) + '">' + (sb.alpha_pct != null ? (sb.alpha_pct >= 0 ? '+' : '') + sb.alpha_pct + '%' : '0.00%') + '</span></div><div class="lp-stage-sub">进化 ' + Number(sb.evolved_nav || 1).toFixed(4) + ' vs 基准 ' + Number(sb.baseline_nav || 1).toFixed(4) + '</div></div>'
                + '<div class="lp-stage"><div class="lp-stage-top"><span class="lp-stage-name">🛡️ 回退护栏</span><span class="lp-stage-num">' + (sb.underperform_streak || 0) + '/' + (sb.auto_rollback_threshold || 10) + '</span></div><div class="lp-stage-sub">连续跑输天数 · 历史自动回退 ' + (sb.auto_rollbacks || 0) + ' 次</div></div>'
                + '</div>';

            if ((d.fast_alerts || []).length) {
                html += '<div style="padding:9px 12px;border-radius:8px;background:#fef2f2;border:1px solid #fecaca;color:#991b1b;font-size:12.5px;margin-bottom:12px"><b>⚡ 快层风格衰减预警：</b>' + esc(d.fast_alerts.join('；')) + '</div>';
            }

            html += '<h4 style="font-size:13.5px;margin:0 0 8px">1. 四赛道自适应权重与滚动成绩单</h4>'
                + '<div class="lp-table-wrap"><table class="lp-table"><thead><tr><th>赛道</th><th>当前权重</th><th>近5日胜率 / 均收益</th><th>近20日胜率 / 均收益</th><th>近20日样本</th></tr></thead><tbody>'
                + Object.keys(lanes).map(function (k) {
                    var ln = lanes[k];
                    return '<tr><td><b>' + esc(ln.label) + '</b> <span style="color:#6b7280;font-size:11.5px">(' + esc(ln.group) + ')</span></td>'
                        + '<td><span class="lp-pill">' + Number(ln.weight || 1).toFixed(2) + 'x</span></td>'
                        + '<td>' + (ln.win_rate_5d_pct != null ? ln.win_rate_5d_pct + '% / ' + fmtPct(ln.avg_ret_5d_pct) : '样本积累中') + '</td>'
                        + '<td>' + (ln.win_rate_20d_pct != null ? ln.win_rate_20d_pct + '% / ' + fmtPct(ln.avg_ret_20d_pct) : '样本积累中') + '</td>'
                        + '<td>' + (ln.samples_20d || 0) + ' 笔</td></tr>';
                }).join('')
                + '</tbody></table></div></div>';

            // Human vs Pool + Pitfalls
            html += '<div class="lp-card" style="padding:16px 18px">'
                + '<h4 style="font-size:13.5px;margin:0 0 8px">2. 人机共进化（你的实盘买入 vs 票池赛道）</h4>'
                + '<div style="font-size:13px;color:#334155;margin-bottom:10px">' + esc(hv.summary || '暂无实盘对照记录') + '</div>';
            var pitKeys = Object.keys(pitfalls);
            html += '<h4 style="font-size:13.5px;margin:10px 0 6px">3. 吃面陷阱记仇库（近期自动扣分项）</h4>'
                + (pitKeys.length ? pitKeys.map(function (pk) {
                    var p = pitfalls[pk];
                    return '<div style="font-size:12.5px;padding:6px 10px;background:#fffbeb;border:1px solid #fde68a;border-radius:6px;margin-bottom:6px"><b>' + esc(pk) + '</b> · ' + esc(p.label) + '（入池自动扣 ' + p.score_penalty + ' 分）</div>';
                }).join('') : '<div style="font-size:12.5px;color:#6b7280">当前暂无触发高危吃面扣分的形态标签。</div>')
                + '</div>';

            // Version history
            html += '<div class="lp-card" style="padding:16px 18px"><h4 style="font-size:13.5px;margin:0 0 8px">4. 版本进化记录（透明可追溯）</h4>'
                + '<div class="lp-table-wrap"><table class="lp-table"><thead><tr><th>版本</th><th>日期</th><th>变动明细</th><th>当日票池表现</th></tr></thead><tbody>'
                + (versions.length ? versions.slice(0, 15).map(function (v) {
                    return '<tr><td><b>' + esc(v.version) + '</b></td><td style="font-size:12px;color:#6b7280">' + esc(v.trade_date) + '</td>'
                        + '<td>' + esc((v.changes || []).join('；')) + '</td>'
                        + '<td>' + (v.day_win_rate_pct != null ? v.day_win_rate_pct + '% / ' + fmtPct(v.day_avg_ret_pct) : '—') + '</td></tr>';
                }).join('') : '<tr><td colspan="4" style="text-align:center;color:#6b7280">暂无进化版本记录</td></tr>')
                + '</tbody></table></div></div></div>';

            container.innerHTML = html;
            var rb = document.getElementById('evoRollbackBtn');
            if (rb) {
                rb.onclick = function () {
                    rb.disabled = true;
                    fetch('/api/strategy-center/evolution/rollback', { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: '{}' })
                        .then(function (r) { return r.json(); })
                        .then(function () { showToast('已一键回滚所有赛道权重至 1.00x 基准'); loadEvolutionLog(container, opts); })
                        .catch(function () { rb.disabled = false; showToast('回滚失败'); });
                };
            }
        }).catch(function (err) {
            container.innerHTML = '<div class="loading">进化日志读取失败：' + esc((err && err.message) || err) + '</div>';
        });
    }

    var api = { load: load };
    var evoApi = { load: loadEvolutionLog };
    if (typeof module !== 'undefined' && module.exports) module.exports = api;
    if (root) {
        root.StrategyToday = api;
        root.EvolutionLogView = evoApi;
    }
})(typeof window !== 'undefined' ? window : globalThis);
