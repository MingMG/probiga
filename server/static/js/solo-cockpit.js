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
            info: 'background:#eff6ff;color:#1d4ed8;border:1px solid #bfdbfe',
            neutral: 'background:#f1f5f9;color:#475569;border:1px solid #cbd5e1'
        };
        return '<span style="display:inline-block;padding:2px 8px;border-radius:999px;font-size:12px;font-weight:600;white-space:nowrap;flex-shrink:0;' + (styles[tone] || styles.neutral) + '">' + esc(text) + '</span>';
    }

    function styleBucketTag(item) {
        if (!item) return '';
        var lbl = item.style_bucket_label || (item.style_bucket === 'ELASTIC' ? '⚡ 弹性试错' : (item.style_bucket === 'STEADY' ? '🛡️ 稳健趋势' : ''));
        if (!lbl) return '';
        var isEl = item.style_bucket === 'ELASTIC';
        var st = isEl
            ? 'background:#fef3c7;color:#92400e;border:1px solid #fcd34d'
            : 'background:#eff6ff;color:#1d4ed8;border:1px solid #bfdbfe';
        return ' <span style="display:inline-block;padding:1px 6px;border-radius:999px;font-size:10.5px;font-weight:700;white-space:nowrap;' + st + '">' + esc(lbl) + '</span>';
    }

    function fmtCapitalFlowBlock(cf) {
        if (!cf || !cf.available) {
            return '<span style="font-size:11px;color:#94a3b8">—</span>';
        }
        var m = Number(cf.main_net);
        var color = !isFinite(m) ? '#64748b' : (m > 0 ? '#dc2626' : (m < 0 ? '#16a34a' : '#475569'));
        var tip = (cf.detail_label || '') + (cf.flow_time ? ' · ' + cf.flow_time : '') + ' · ' + (cf.disclaimer || '仅供参考，结合量价防拆单');
        return '<div title="' + esc(tip) + '" style="line-height:1.35">' +
            '<div style="font-weight:700;font-size:12px;color:' + color + '">' + esc(cf.main_label || '主力 —') + '</div>' +
            '<div style="font-size:10.5px;color:#64748b">' + esc(cf.detail_label || '') + '</div>' +
            '<div style="font-size:9.5px;color:#94a3b8">' + esc(cf.flow_time || '') + ' · 仅供参考，结合量价防拆单</div>' +
            '</div>';
    }

    var currentTradeDate = '';
    var liveBrokerState = null;

    function loadLiveBrokerCard(rootEl) {
        var box = rootEl && rootEl.querySelector('#scGuojinBrokerCard');
        if (!box) return;
        fetch('/api/live-broker/status', { cache: 'no-store' })
            .then(function (r) { return r.json(); })
            .then(function (st) {
                liveBrokerState = st;
                renderLiveBrokerCard(st, box, rootEl);
            })
            .catch(function () {
                box.innerHTML = '<div style="font-size:12px;color:#b91c1c">国金实盘控制面暂不可达，请稍后刷新。</div>';
            });
    }

    function renderLiveBrokerCard(st, box, rootEl) {
        if (!st || !box) return;
        var on = !!st.live_switch_enabled;
        var execMode = st.execution_mode === 'FULL_AUTO' ? 'FULL_AUTO' : 'SEMI_AUTO';
        var rl = st.risk_limits || {}, acc = st.account || {}, orders = st.orders_today || [];
        var switchBtnStyle = on
            ? 'padding:7px 14px;border:none;border-radius:8px;background:#dc2626;color:#fff;font-weight:700;cursor:pointer;font-size:12.5px'
            : 'padding:7px 14px;border:1px solid #475569;border-radius:8px;background:#0f172a;color:#f8fafc;font-weight:700;cursor:pointer;font-size:12.5px';
        var h = '<div style="display:flex;justify-content:space-between;align-items:center;flex-wrap:wrap;gap:10px;margin-bottom:10px">' +
            '<div><div style="font-size:11px;color:#64748b;font-weight:600">🏦 国金证券 QMT 实盘总控台（网页一键开关 + 硬风控熔断）</div>' +
            '<div style="display:flex;align-items:center;gap:8px;flex-wrap:wrap;margin-top:4px">' +
            badge(on ? '🔥 国金实盘总开关：已开启' : '🔒 国金实盘总开关：已关闭（模拟/只读）', on ? 'danger' : 'safe') +
            badge(execMode === 'FULL_AUTO' ? '⚡ 执行模式：全自动执行' : '🖐️ 执行模式：半自动确认', execMode === 'FULL_AUTO' ? 'warning' : 'neutral') +
            badge(st.bridge_online ? '🟢 本机国金QMT已连接' : '⚪ 本机国金QMT未运行', st.bridge_online ? 'safe' : 'neutral') +
            (st.account_mask ? '<span style="font-size:12px;color:#475569">账号 ' + esc(st.account_mask) + '</span>' : '') +
            '</div></div>' +
            '<div style="display:flex;align-items:center;gap:8px;flex-wrap:wrap">' +
            '<label style="font-size:12px;color:#334155;font-weight:600">执行模式：</label>' +
            '<select id="scExecModeSel" style="padding:6px 10px;border:1px solid #cbd5e1;border-radius:8px;font-size:12.5px;font-weight:600;background:#fff;cursor:pointer">' +
            '<option value="SEMI_AUTO" selected>🖐️ 半自动确认（点确认才报单）</option>' +
            '</select>' +
            '<button type="button" id="scScanTriggersBtn" style="padding:7px 10px;border:1px solid #2563eb;border-radius:8px;background:#eff6ff;color:#1d4ed8;font-weight:600;cursor:pointer;font-size:12px">⚡ 扫描盘中触发</button>' +
            '<button type="button" id="scLiveSwitchBtn" style="' + switchBtnStyle + '">' +
            (on ? '⏹ 立即关闭实盘（切回模拟）' : '🔓 开启国金实盘开关') + '</button></div></div>';

        h += '<div style="display:grid;grid-template-columns:repeat(auto-fit,minmax(220px,1fr));gap:8px;font-size:12px;background:#f8fafc;border:1px solid #e2e8f0;border-radius:8px;padding:8px 10px;margin-bottom:8px">' +
            '<div><span style="color:#64748b">国金真实总资产 / 可用现金</span><br><b>' + (acc.synced ? ('¥' + fmtNum(acc.total_asset, 0) + ' / ¥' + fmtNum(acc.cash, 0)) : '待本机桥接同步') + '</b></div>' +
            '<div><span style="color:#64748b">实盘持仓市值 / 回撤</span><br><b>' + (acc.synced ? ('¥' + fmtNum(acc.market_value, 0) + ' (' + esc(acc.position_count) + '只) · 回撤 ' + fmtNum(acc.drawdown_pct, 2) + '%') : '—') + '</b></div>' +
            '<div><span style="color:#64748b">今日已用买额 / 单日上限</span><br><b>¥' + fmtNum(rl.today_buy_yuan, 0) + ' / ¥' + fmtNum(rl.max_daily_buy_yuan, 0) + '</b></div>' +
            '<div style="display:flex;align-items:center;gap:4px;flex-wrap:wrap">' +
            '<span>单笔¥</span><input id="scLimSingle" type="number" value="' + esc(rl.max_single_order_yuan || 20000) + '" style="width:74px;padding:2px 4px;border:1px solid #cbd5e1;border-radius:4px;font-size:11.5px">' +
            '<span>单日¥</span><input id="scLimDaily" type="number" value="' + esc(rl.max_daily_buy_yuan || 50000) + '" style="width:74px;padding:2px 4px;border:1px solid #cbd5e1;border-radius:4px;font-size:11.5px">' +
            '<span>熔断%</span><input id="scLimLoss" type="number" step="0.5" value="' + esc(rl.max_daily_loss_pct || 2.0) + '" style="width:46px;padding:2px 4px;border:1px solid #cbd5e1;border-radius:4px;font-size:11.5px">' +
            '<button type="button" id="scSaveLimitsBtn" style="padding:3px 8px;border:1px solid #cbd5e1;border-radius:4px;background:#fff;cursor:pointer;font-size:11.5px">保存</button>' +
            '</div></div>';

        h += '<div id="scLiveOrderBox" style="display:none;background:#fffbeb;border:1px solid #fcd34d;border-radius:8px;padding:10px;margin-bottom:8px;font-size:12.5px"></div>';

        var triggers = st.pending_triggers || [];
        if (triggers.length) {
            h += '<div style="background:#fff7ed;border:1px solid #fdba74;border-radius:8px;padding:8px 10px;margin-bottom:8px">' +
                '<div style="font-size:12px;font-weight:700;color:#9a3412;margin-bottom:6px">⚡ 待确认盘中触发信号（' + triggers.length + ' 条 · 点确认立即按风控报送国金）</div>' +
                triggers.slice(0, 6).map(function (t) {
                    var isSell = t.side === 'SELL';
                    return '<div style="display:flex;justify-content:space-between;align-items:center;flex-wrap:wrap;gap:6px;padding:5px 0;border-top:1px dashed #fed7aa;font-size:12px">' +
                        '<div>' + badge(isSell ? '🟢 止损卖出' : '🔴 绿灯买入', isSell ? 'safe' : 'danger') +
                        ' <b>' + esc(t.stock_code + ' ' + t.stock_name) + '</b> · 建议 ¥' + fmtNum(t.suggested_price, 2) + ' × ' + esc(t.suggested_qty) + '股' +
                        ' <span style="color:#7c2d12">｜' + esc(t.reason || '') + '</span></div>' +
                        '<div style="display:flex;gap:6px">' +
                        '<button type="button" data-sc-trig-confirm="' + esc(t.trigger_uid) + '" data-sc-trig-summary="' + esc((isSell ? '卖出 ' : '买入 ') + t.stock_code + ' ' + t.stock_name + ' | 限价 ¥' + fmtNum(t.suggested_price, 2) + ' × ' + t.suggested_qty + ' 股 | 触发时间 ' + (t.created_at || '未知') + ' | 理由：' + (t.reason || '')) + '" style="padding:3px 9px;border:none;border-radius:6px;background:#dc2626;color:#fff;font-weight:700;cursor:pointer;font-size:11.5px">✅ 一键确认报送</button>' +
                        '<button type="button" data-sc-trig-dismiss="' + esc(t.trigger_uid) + '" style="padding:3px 8px;border:1px solid #cbd5e1;border-radius:6px;background:#fff;color:#475569;cursor:pointer;font-size:11.5px">忽略</button>' +
                        '</div></div>';
                }).join('') + '</div>';
        }

        if (orders.length) {
            h += '<div style="overflow-x:auto"><table style="width:100%;border-collapse:collapse;font-size:12px"><thead><tr style="border-bottom:1px solid #e2e8f0;color:#64748b">' +
                '<th style="text-align:left;padding:4px">时间</th><th style="text-align:left;padding:4px">方向/标的</th><th style="text-align:left;padding:4px">价格×股数</th><th style="text-align:left;padding:4px">状态/回执</th><th style="text-align:left;padding:4px">操作</th></tr></thead><tbody>' +
                orders.slice(0, 8).map(function (o) {
                    var tone = o.status === 'SUBMITTED' || o.status === 'FILLED' ? 'safe' : (o.status === 'QUEUED' ? 'warning' : 'danger');
                    return '<tr style="border-bottom:1px solid #f1f5f9"><td style="padding:4px">' + esc(String(o.created_at || '').slice(11, 19)) + '</td>' +
                        '<td style="padding:4px"><b>' + esc(o.side === 'BUY' ? '买' : '卖') + ' ' + esc(o.stock_code + ' ' + o.stock_name) + '</b></td>' +
                        '<td style="padding:4px">¥' + fmtNum(o.limit_price) + ' × ' + esc(o.quantity) + ' (¥' + fmtNum(o.est_amount, 0) + ')</td>' +
                        '<td style="padding:4px">' + badge(o.status, tone) + ' <span style="color:#475569">' + esc(o.broker_msg || '') + '</span></td>' +
                        '<td style="padding:4px">' + (o.status === 'QUEUED' ? '<button type="button" data-sc-cancel-uid="' + esc(o.order_uid) + '" style="padding:2px 8px;border:1px solid #ef4444;border-radius:4px;background:#fff;color:#dc2626;cursor:pointer;font-size:11px">撤单</button>' : '—') + '</td></tr>';
                }).join('') + '</tbody></table></div>';
        }
        box.innerHTML = h;

        var modeSel = box.querySelector('#scExecModeSel');
        if (modeSel) {
            modeSel.addEventListener('change', function () {
                var nextMode = modeSel.value === 'FULL_AUTO' ? 'FULL_AUTO' : 'SEMI_AUTO';
                if (nextMode === 'FULL_AUTO' && !window.confirm('确认切换为【⚡ 全自动执行】模式？\n当实盘总开关 + 本机安全锁同时开启时，系统将在交易时段自动执行 09:26 绿灯买入与破位硬止损卖出（仍受单笔/单日/回撤硬风控保护）。')) {
                    modeSel.value = execMode;
                    return;
                }
                modeSel.disabled = true;
                fetch('/api/live-broker/switch', {
                    method: 'POST',
                    headers: { 'Content-Type': 'application/json' },
                    body: JSON.stringify({ enabled: on, execution_mode: nextMode })
                }).then(function (r) { return r.json(); }).then(function (ns) {
                    liveBrokerState = ns;
                    renderLiveBrokerCard(ns, box, rootEl);
                }).catch(function () { modeSel.disabled = false; modeSel.value = execMode; });
            });
        }
        var swBtn = box.querySelector('#scLiveSwitchBtn');
        if (swBtn) {
            swBtn.addEventListener('click', function () {
                var target = !on;
                if (target && !window.confirm('确认开启【国金证券实盘总开关】？\n开启后仅在你二次确认下单、且本机 MiniQMT 桥接以 -ArmLive 启动时才会报送真实委托。')) {
                    return;
                }
                swBtn.disabled = true;
                fetch('/api/live-broker/switch', {
                    method: 'POST',
                    headers: { 'Content-Type': 'application/json' },
                    body: JSON.stringify({ enabled: target })
                }).then(function (r) { return r.json(); }).then(function (ns) {
                    liveBrokerState = ns;
                    renderLiveBrokerCard(ns, box, rootEl);
                }).catch(function () { swBtn.disabled = false; });
            });
        }
        var svBtn = box.querySelector('#scSaveLimitsBtn');
        if (svBtn) {
            svBtn.addEventListener('click', function () {
                var ms = Number((box.querySelector('#scLimSingle') || {}).value || 20000);
                var md = Number((box.querySelector('#scLimDaily') || {}).value || 50000);
                var ml = Number((box.querySelector('#scLimLoss') || {}).value || 2.0);
                svBtn.disabled = true;
                fetch('/api/live-broker/switch', {
                    method: 'POST',
                    headers: { 'Content-Type': 'application/json' },
                    body: JSON.stringify({ enabled: on, max_single_order_yuan: ms, max_daily_buy_yuan: md, max_daily_loss_pct: ml })
                }).then(function (r) { return r.json(); }).then(function (ns) {
                    liveBrokerState = ns;
                    renderLiveBrokerCard(ns, box, rootEl);
                }).catch(function () { svBtn.disabled = false; });
            });
        }
        box.querySelectorAll('[data-sc-cancel-uid]').forEach(function (btn) {
            btn.addEventListener('click', function () {
                var uid = btn.getAttribute('data-sc-cancel-uid');
                btn.disabled = true;
                fetch('/api/live-broker/order/' + encodeURIComponent(uid) + '/cancel', { method: 'POST' })
                    .then(function () { loadLiveBrokerCard(rootEl); });
            });
        });
        var scanBtn = box.querySelector('#scScanTriggersBtn');
        if (scanBtn) {
            scanBtn.addEventListener('click', function () {
                scanBtn.disabled = true;
                scanBtn.textContent = '扫描中…';
                fetch('/api/live-broker/triggers/scan?notify_wecom=false', { method: 'POST' })
                    .then(function (r) { return r.json(); })
                    .then(function (res) {
                        scanBtn.disabled = false;
                        scanBtn.textContent = '✅ 发现 ' + ((res && res.pending_count) || 0) + ' 条';
                        loadLiveBrokerCard(rootEl);
                    })
                    .catch(function () { scanBtn.disabled = false; scanBtn.textContent = '⚡ 扫描盘中触发'; });
            });
        }
        box.querySelectorAll('[data-sc-trig-confirm]').forEach(function (btn) {
            btn.addEventListener('click', function () {
                var uid = btn.getAttribute('data-sc-trig-confirm');
                var summary = btn.getAttribute('data-sc-trig-summary') || uid;
                if (!window.confirm('确认向国金证券实盘报送以下委托？\n\n' + summary + '\n\n请核对标的、方向、数量与限价后再确认！')) return;
                btn.disabled = true;
                fetch('/api/live-broker/triggers/' + encodeURIComponent(uid) + '/confirm', { method: 'POST' })
                    .then(function (r) { return r.json(); })
                    .then(function (res) {
                        if (!res || !res.accepted) {
                            window.alert('风控拦截：' + ((res && res.message) || '提交失败'));
                        }
                        loadLiveBrokerCard(rootEl);
                    })
                    .catch(function () { btn.disabled = false; });
            });
        });
        box.querySelectorAll('[data-sc-trig-dismiss]').forEach(function (btn) {
            btn.addEventListener('click', function () {
                var uid = btn.getAttribute('data-sc-trig-dismiss');
                btn.disabled = true;
                fetch('/api/live-broker/triggers/' + encodeURIComponent(uid) + '/dismiss', { method: 'POST' })
                    .then(function () { loadLiveBrokerCard(rootEl); });
            });
        });
    }

    function openSemiAutoOrderBox(rootEl, code, name, side, price, track, suggestedShares) {
        var box = rootEl && rootEl.querySelector('#scLiveOrderBox');
        if (!box) return;
        var on = liveBrokerState && liveBrokerState.live_switch_enabled;
        if (!on) {
            box.style.display = 'block';
            box.innerHTML = '<div style="color:#92400e">🔒 <b>国金实盘总开关当前处于关闭状态</b>：请先在上方点击「🔓 开启国金实盘开关」后再发起半自动实盘委托。 <button type="button" id="scOrdClose" style="margin-left:8px;padding:2px 8px;border:1px solid #cbd5e1;border-radius:4px;background:#fff;cursor:pointer">关闭</button></div>';
            var cb = box.querySelector('#scOrdClose');
            if (cb) cb.addEventListener('click', function () { box.style.display = 'none'; });
            box.scrollIntoView({ behavior: 'smooth', block: 'center' });
            return;
        }
        var px = Number(price || 0);
        var planQty = parseInt(suggestedShares || '0', 10);
        var defaultQty = (planQty >= 100 && planQty % 100 === 0)
            ? planQty
            : (side === 'BUY' ? Math.max(100, Math.floor((10000 / Math.max(px, 1)) / 100) * 100) : 100);
        box.style.display = 'block';
        box.innerHTML = '<div style="display:flex;justify-content:space-between;align-items:center;flex-wrap:wrap;gap:8px">' +
            '<div><b>' + (side === 'BUY' ? '🔴 国金实盘买入确认' : '🟢 国金实盘卖出确认') + '：' + esc(code + ' ' + name) + '</b></div>' +
            '<div style="display:flex;align-items:center;gap:6px;flex-wrap:wrap">' +
            '限价¥<input id="scOrdPx" type="number" step="0.01" value="' + fmtNum(px, 2) + '" style="width:74px;padding:3px 6px;border:1px solid #cbd5e1;border-radius:4px">' +
            '股数<input id="scOrdQty" type="number" step="100" value="' + defaultQty + '" style="width:74px;padding:3px 6px;border:1px solid #cbd5e1;border-radius:4px">' +
            '<button type="button" id="scOrdSubmit" style="padding:5px 12px;border:none;border-radius:6px;background:#dc2626;color:#fff;font-weight:700;cursor:pointer">✅ 二次确认报送国金</button>' +
            '<button type="button" id="scOrdCancel" style="padding:5px 10px;border:1px solid #cbd5e1;border-radius:6px;background:#fff;cursor:pointer">取消</button>' +
            '</div></div><div id="scOrdMsg" style="margin-top:6px;font-size:12px;color:#475569"></div>';
        box.scrollIntoView({ behavior: 'smooth', block: 'center' });
        box.querySelector('#scOrdCancel').addEventListener('click', function () { box.style.display = 'none'; });
        box.querySelector('#scOrdSubmit').addEventListener('click', function () {
            var subBtn = box.querySelector('#scOrdSubmit');
            var msgEl = box.querySelector('#scOrdMsg');
            var lp = Number((box.querySelector('#scOrdPx') || {}).value || 0);
            var qt = parseInt((box.querySelector('#scOrdQty') || {}).value || '0', 10);
            subBtn.disabled = true;
            fetch('/api/live-broker/order', {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify({ stock_code: code, stock_name: name, side: side, quantity: qt, limit_price: lp, price_type: 'LIMIT', source_track: track || 'COCKPIT' })
            }).then(function (r) { return r.json(); }).then(function (d) {
                subBtn.disabled = false;
                if (d && d.accepted) {
                    msgEl.innerHTML = '<span style="color:#15803d;font-weight:600">✅ ' + esc(d.message) + '</span>';
                    loadLiveBrokerCard(rootEl);
                } else {
                    msgEl.innerHTML = '<span style="color:#b91c1c;font-weight:600">⛔ 风控拦截：' + esc((d && d.message) || '提交失败') + '</span>';
                }
            }).catch(function () {
                subBtn.disabled = false;
                msgEl.innerHTML = '<span style="color:#b91c1c">网络请求失败</span>';
            });
        });
    }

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
            var m = d.metrics || {}, diag = d.diagnosis || {}, scs = d.scenarios || [], lms = d.landmine_alerts || [];
            out.innerHTML =
                '<div style="background:#f8fafc;border:1px solid #e2e8f0;border-radius:10px;padding:12px;margin-top:8px">' +
                '<div style="display:flex;justify-content:space-between;align-items:center;flex-wrap:wrap;gap:6px;margin-bottom:8px">' +
                '<strong style="font-size:15px">' + esc(d.stock_code + ' ' + d.stock_name) + ' <span style="font-weight:400;color:#64748b;font-size:12px">(' + esc(d.industry) + ' · ' + esc(d.trade_date) + ')</span></strong>' +
                badge(diag.label || '已诊断', diag.severity || 'neutral') +
                '</div>' +
                (lms.length ? '<div style="background:#fef2f2;border:1px solid #fca5a5;color:#991b1b;border-radius:6px;padding:6px 8px;font-size:12px;margin-bottom:8px">💣 <b>一票排雷告警：</b>' + esc(lms.join('；')) + '</div>' : '') +
                '<div style="display:grid;grid-template-columns:repeat(auto-fit,minmax(120px,1fr));gap:6px;font-size:12px;margin-bottom:8px">' +
                '<div>收盘：<b>' + fmtNum(m.close) + '</b> (' + fmtPct(m.change_pct) + ')</div>' +
                '<div>成交额：<b>' + fmtNum(m.amount_yi, 1) + '亿</b></div>' +
                '<div>5日量比：<b>' + (m.vol_ratio_5d == null ? '—' : fmtNum(m.vol_ratio_5d) + 'x') + '</b></div>' +
                '<div>MA5 / MA20：<b>' + fmtNum(m.ma5) + ' / ' + fmtNum(m.ma20) + '</b></div>' +
                '<div>支撑 / 压力：<b>' + fmtNum(m.support_ref) + ' / ' + fmtNum(m.resistance_20d) + '</b></div>' +
                '<div>硬止损位：<b style="color:#b91c1c">' + fmtNum(m.hard_stop) + '</b></div>' +
                '<div>20日ATR / 建议仓：<b style="color:#1d4ed8">' + (m.atr_pct == null ? '—' : fmtNum(m.atr_pct, 1) + '%') + ' / ≤' + (m.rec_pos_pct == null ? '—' : fmtNum(m.rec_pos_pct, 1) + '%') + '</b></div>' +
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
        var hlth = data.premarket_health || {}, ext = data.external_gate || {}, gov = data.drawdown_governor || {};
        var lmBlocked = data.landmines_blocked || [], shd = data.shadow_ledger || {};

        var cardStyle = 'background:#fff;border:1px solid #e2e8f0;border-radius:12px;padding:16px;margin-bottom:14px;box-shadow:0 1px 2px rgba(15,23,42,.04)';
        var thStyle = 'text-align:left;padding:8px 6px;border-bottom:1px solid #e2e8f0;font-size:12px;color:#475569;white-space:nowrap';
        var tdStyle = 'padding:8px 6px;border-bottom:1px solid #f1f5f9;font-size:12.5px;vertical-align:top';

        var html = '<div style="max-width:1360px;margin:0 auto;padding:4px 0 24px">';

        // Row -1: Unified Single Source of Truth Banner (唯一真值表红绿灯 + 唯一主线 + P0/P1 事件 + 四类策略池)
        var ut = data.unified_truth || {};
        var mt = ut.market_truth || {};
        var mtGate = mt.no_trade_gate || {};
        var mtSent = mt.sentiment || {};
        var mtMls = mt.mainlines || [];
        var mtEvs = ((ut.event_stream || {}).events || []).slice(0, 5);
        var mtPool = ut.action_pool || {};
        var mtLanes = mtPool.lanes || {};
        var mtNotes = mtPool.lane_notes || {};
        var mtSc = (ut.scorecard || {}).lanes || {};
        var handoffs = data.holding_handoffs || [];
        var closeTd = String(data.close_trade_date || mt.close_trade_date || currentTradeDate || '');
        var appTd = String(data.applicable_trade_date || mt.applicable_trade_date || '');
        var dateSpanText = '依据收盘数据：' + (closeTd || '—') + (appTd ? (' → 适用交易日：' + appTd) : '');
        var effCapPct = data.effective_position_cap_pct != null ? data.effective_position_cap_pct : mtGate.position_cap_pct;
        var styleMixLabel = (data.action_policy && data.action_policy.style_mix_label) || (mtGate && mtGate.style_mix_label) || '';
        var pulse = data.live_intraday_pulse || {};
        if (pulse && pulse.active) {
            var pm = pulse.metrics || {};
            var pTone = pulse.tone || 'neutral';
            var pStyle = pulse.diverged_from_plan
                ? 'background:linear-gradient(90deg,#fff7ed,#fefce8);border:2px solid #ea580c;color:#9a3412'
                : (pTone === 'danger'
                    ? 'background:#fef2f2;border:2px solid #dc2626;color:#991b1b'
                    : (pTone === 'bull' || pTone === 'safe'
                        ? 'background:#f0fdf4;border:2px solid #16a34a;color:#166534'
                        : 'background:#f8fafc;border:1.5px solid #94a3b8;color:#334155'));
            var pBench = (pulse.benchmarks || []).slice(0, 5).map(function (b) {
                return '<span style="padding:2px 7px;border-radius:6px;background:rgba(255,255,255,.85);border:1px solid rgba(15,23,42,.12);font-size:11.5px">' + esc(b.name) + ' ' + fmtPct(b.change_pct) + '</span>';
            }).join(' ');
            var pSecs = (pulse.top_sectors || []).slice(0, 4).map(function (s) {
                var isRad = ((pulse.radar_live || {}).ignited_industries || []).indexOf(s.name) >= 0;
                return '<span style="padding:2px 7px;border-radius:6px;font-size:11.5px;' + (isRad ? 'background:#ffedd5;border:1px solid #fb923c;font-weight:700;color:#9a3412' : 'background:rgba(255,255,255,.85);border:1px solid rgba(15,23,42,.12);color:#334155') + '">' + (isRad ? '📡 ' : '') + esc(s.name) + ' ' + fmtPct(s.return_pct) + ' (' + fmtNum(s.breadth_pct, 0) + '%红)</span>';
            }).join(' ');
            var pWatches = (pulse.watch_candidates || []).slice(0, 5);
            var pWatchHtml = pWatches.length
                ? '<div style="margin-top:8px;padding:7px 10px;border-radius:8px;background:rgba(255,255,255,.85);border:1px solid rgba(234,88,12,.25);font-size:12px;color:#0f172a">' +
                  '<div style="font-weight:700;color:#9a3412;margin-bottom:4px">🔭 已点火雷达主线 · 5日主力净流入主板观察（仅盘中参考 · 不入自动模拟盘）</div>' +
                  '<div style="display:flex;flex-wrap:wrap;gap:6px">' +
                  pWatches.map(function (w) {
                      return '<span style="padding:3px 8px;border-radius:6px;background:#fff;border:1px solid #e2e8f0;font-size:11.5px">' +
                          stockLink(w.stock_code, w.stock_name) + ' <b>' + fmtNum(w.live_price, 2) + '</b> ' + fmtPct(w.live_change_pct) +
                          ' <span style="color:#64748b">(' + esc(w.industry) + '·5日流+' + fmtNum(w.cf5_yi, 2) + '亿)</span> ' +
                          '<span style="font-size:10.5px">' + esc(w.watch_tag || '') + '</span></span>';
                  }).join('') +
                  '</div></div>'
                : '';
            var volTxt = pm.est_full_day_amount_yi
                ? ('实时成交 <b>' + fmtNum(pm.live_amount_yi, 0) + '亿</b> · 预估全天 <b>' + fmtNum(pm.est_full_day_amount_yi / 10000, 2) + '万亿</b>' + (pm.amount_vs_prev_pct != null ? '（较昨 <b>' + (pm.amount_vs_prev_pct >= 0 ? '+' : '') + fmtNum(pm.amount_vs_prev_pct, 0) + '%</b>）' : ''))
                : ('实时成交 <b>' + fmtNum(pm.live_amount_yi, 0) + '亿</b>');
            html += '<section style="border-radius:12px;padding:13px 16px;margin-bottom:12px;' + pStyle + '">' +
                '<div style="display:flex;justify-content:space-between;align-items:center;flex-wrap:wrap;gap:8px">' +
                '<div style="font-size:16px;font-weight:800">⚡ ' + esc(pulse.regime_label || '盘中实时脉搏') + '</div>' +
                '<div style="font-size:11.5px;opacity:.92">实盘 ' + esc(pulse.trade_date || '') + ' <b>' + esc(String(pulse.observed_at || '').slice(11, 16)) + '</b> · 红盘 <b>' + fmtNum(pm.up_pct, 1) + '%</b>（低点 ' + fmtNum(pm.min_up_pct, 1) + '%） · 中位数 <b>' + fmtPct(pm.median_pct) + '</b> · ' + volTxt + '</div>' +
                '</div>' +
                '<div style="font-size:12.5px;margin-top:5px;line-height:1.5">' + esc(pulse.headline || '') + '</div>' +
                (pBench ? '<div style="display:flex;flex-wrap:wrap;gap:6px;margin-top:6px"><span style="font-size:11.5px;font-weight:700;align-self:center">指数：</span>' + pBench + '</div>' : '') +
                (pSecs ? '<div style="display:flex;flex-wrap:wrap;gap:6px;margin-top:6px"><span style="font-size:11.5px;font-weight:700;align-self:center">领涨：</span>' + pSecs + '</div>' : '') +
                pWatchHtml +
                (pulse.action_hint ? '<div style="font-size:11.5px;margin-top:6px;opacity:.92">💡 ' + esc(pulse.action_hint) + '</div>' : '') +
                '</section>';
        }
        if (mt.status === 'READY') {
            var verDec = (data.verified_strategy_version && data.decision && data.decision.headline) ? data.decision : null;
            var bLight = verDec ? verDec.light : mtGate.light;
            var bNoTrade = verDec ? (verDec.status !== 'TRADE') : !!mtGate.no_trade;
            var isRed = bLight === 'RED' || (!verDec && bNoTrade);
            var isYellow = !isRed && (bLight === 'YELLOW' || bNoTrade);
            var bannerBg = isRed ? 'background:#fef2f2;border:2px solid #dc2626;color:#991b1b' : (isYellow ? 'background:#fffbeb;border:2px solid #f59e0b;color:#92400e' : 'background:#f0fdf4;border:2px solid #16a34a;color:#166534');
            var lightIcon = isRed ? '🔴' : (isYellow ? '🟡' : '🟢');
            var bHead = verDec ? verDec.headline : (mtGate.headline || '市场真相已同步');
            var bRegime = verDec ? (verDec.regime_label || mk.cycle || '空仓等待') : ((mtSent.cycle || '') + ' ' + (mtSent.label || ''));
            var bReasons = verDec ? (verDec.reasons || []) : (mtGate.reasons || []);
            html += '<section style="border-radius:12px;padding:14px 18px;margin-bottom:14px;' + bannerBg + '">' +
                '<div style="display:flex;justify-content:space-between;align-items:center;flex-wrap:wrap;gap:8px">' +
                '<div style="font-size:17px;font-weight:800">' + lightIcon + ' ' + esc(bHead) + '</div>' +
                '<div style="font-size:11.5px;opacity:.9">' + esc(dateSpanText) + ' · 状态 <b>' + esc(bRegime) + '</b>' + (!verDec && styleMixLabel ? ' · 配比 <b>' + esc(styleMixLabel) + '</b>' : '') + ' · 生效总仓上限 <b>≤' + esc(effCapPct) + '%</b> · 哈希 <code>' + esc(ut.truth_hash || '') + '</code></div>' +
                '</div>' +
                (bReasons.length ? '<div style="font-size:12.5px;margin-top:6px">依据：' + esc(bReasons.join('；')) + '</div>' : '') +
                '</section>';

            var dpb = data.daily_playbook || {};
            var dpbScs = Array.isArray(dpb.scenarios) ? dpb.scenarios : [];
            var dpbProb = dpb.scenario_probabilities || {};
            var dpbPm = dpb.postmortem || {};
            if (dpbScs.length) {
                html += '<section style="' + cardStyle + '">' +
                    '<div style="display:flex;justify-content:space-between;align-items:center;flex-wrap:wrap;gap:8px;margin-bottom:10px">' +
                    '<div style="font-size:15px;font-weight:800;color:#0f172a">🎯 明日 A/B/C 推演剧本与概率分布</div>' +
                    '<div style="font-size:12px;color:#64748b">' + esc(dpbProb.calibration_label || '按历史同周期与当前因子推演') + '</div>' +
                    '</div>' +
                    (dpbPm.summary ? '<div style="font-size:12px;color:#334155;background:#f8fafc;border:1px solid #e2e8f0;border-radius:8px;padding:7px 10px;margin-bottom:10px"><b>昨日剧本验尸：</b>' + esc(dpbPm.summary) + ((dpbPm.slaps || []).length ? ' ｜ <b>打脸：</b>' + esc(dpbPm.slaps.join('；')) : '') + '</div>' : '') +
                    '<div style="display:grid;grid-template-columns:repeat(auto-fit,minmax(260px,1fr));gap:10px">' +
                    dpbScs.map(function (sc) {
                        var isTop = sc.role_tag === '主推';
                        var bd = isTop ? 'border:1.5px solid #2563eb;background:#f8fbff' : 'border:1px solid #e2e8f0;background:#fff';
                        var badge = sc.probability_pct != null
                            ? '<span style="padding:2px 8px;border-radius:999px;font-size:11.5px;font-weight:700;' + (isTop ? 'background:#2563eb;color:#fff' : 'background:#f1f5f9;color:#334155') + '">' + esc((sc.role_tag ? sc.role_tag + ' · ' : '') + sc.probability_pct + '%') + '</span>'
                            : '';
                        return '<div style="border-radius:10px;padding:10px 12px;' + bd + '">' +
                            '<div style="display:flex;justify-content:space-between;align-items:center;gap:6px;margin-bottom:6px"><b style="font-size:13px;color:#0f172a">' + esc(sc.title || ('剧本 ' + sc.id)) + '</b>' + badge + '</div>' +
                            '<div style="font-size:12px;color:#475569;margin-bottom:4px"><b>09:26条件：</b>' + esc(sc.match_0926 || '—') + '</div>' +
                            '<div style="font-size:12px;color:#1e293b"><b>应对：</b>' + esc(sc.action || '—') + '</div>' +
                            '</div>';
                    }).join('') +
                    '</div></section>';
            }

            // Unified Mainlines + P0/P1 Event Stream
            html += '<section style="' + cardStyle + ';border-left:4px solid #2563eb">' +
                '<div style="display:grid;grid-template-columns:repeat(auto-fit,minmax(340px,1fr));gap:14px">' +
                '<div><div style="font-size:11px;color:#64748b;font-weight:600;margin-bottom:6px">🧭 唯一主线榜单 Top 3（东财概念口径 · 启动/发酵/高潮/退潮 · 企微同源）</div>' +
                (mtMls.length ? mtMls.map(function (m) {
                    var stTone = m.stage === 'EBB' ? 'danger' : (m.stage === 'CLIMAX' ? 'warning' : 'safe');
                    var lds = (m.leaders || []).map(function (s) { return esc(s.stock_name) + '(' + fmtPct(s.change_pct) + ')'; }).join('、') || '—';
                    var mids = (m.mid_caps || []).map(function (s) { return esc(s.stock_name); }).join('、') || '—';
                    return '<div style="background:#f8fafc;border:1px solid #e2e8f0;border-radius:8px;padding:8px 10px;margin-bottom:6px;font-size:12px">' +
                        '<div style="display:flex;justify-content:space-between;align-items:center;gap:6px"><b>' + esc(m.name) + '</b> ' + badge(m.stage_label || m.stage, stTone) + '</div>' +
                        '<div style="color:#475569;margin-top:4px">今日 ' + fmtPct(m.change_pct) + ' · 涨停 ' + esc(m.limit_up_count) + '家 · 5日持续 ' + esc(m.persistence_5d) + '天 · 龙头：' + lds + '｜中军：' + mids + '</div></div>';
                }).join('') : '<div style="font-size:12.5px;color:#64748b;background:#f8fafc;padding:10px;border-radius:8px">' + esc(mt.mainline_summary || '今日无明确主线（电风扇轮动）') + '</div>') +
                '</div>' +
                '<div><div style="font-size:11px;color:#64748b;font-weight:600;margin-bottom:6px">⚡ 结构化消息事件流（P0/P1 · 方向 / 消化度 / 板块联动）</div>' +
                (mtEvs.length ? mtEvs.map(function (ev) {
                    var dTone = ev.direction === 'BULLISH' ? 'danger' : (ev.direction === 'BEARISH' ? 'safe' : 'neutral');
                    return '<div style="border-bottom:1px dashed #e2e8f0;padding:5px 0;font-size:12px">' +
                        badge((ev.priority || '').slice(0, 2) + ' ' + (ev.direction_label || ''), dTone) + ' ' +
                        '<b>' + esc(ev.title) + '</b>' +
                        '<div style="color:#64748b;font-size:11.5px;margin-top:2px">' + esc(ev.digestion_label || '') + ' ｜ ' + esc(ev.market_reaction || '') + '</div></div>';
                }).join('') : '<div style="font-size:12.5px;color:#64748b;background:#f8fafc;padding:10px;border-radius:8px">近 24 小时无 P0/P1 级重大事件。</div>') +
                '</div></div>' +
                '<div style="margin-top:12px;border-top:1px solid #e2e8f0;padding-top:10px">' +
                '<div style="font-size:11px;color:#64748b;font-weight:600;margin-bottom:8px">🎯 四类统一策略池（短线 / 波段 / 主升浪 / 主线 · 弱市红灯自动冻结追高 · 含 09:26 竞价确认与可成交成绩单）</div>' +
                '<div style="display:grid;grid-template-columns:repeat(auto-fit,minmax(290px,1fr));gap:10px">' +
                [['short_term', '⚡ 短线'], ['swing', '🌊 波段（正期望低吸）'], ['main_wave', '🚀 主升浪'], ['mainline', '🔥 主线']].map(function (pair) {
                    var lk = pair[0], lTitle = pair[1], lItems = mtLanes[lk] || [], lNote = mtNotes[lk] || '';
                    var scRow = mtSc[lk] || {}, sc5 = ((scRow.horizons || {})['5d'] || {}).fillable || {};
                    var scTag = sc5.status === 'READY' ? ('5日可成交 ' + (sc5.avg_pct >= 0 ? '+' : '') + sc5.avg_pct + '% / 胜率' + sc5.win_rate_pct + '%') : ('样本 ' + (scRow.evaluated || 0) + ' (累积中)');
                    return '<div style="background:#f8fafc;border:1px solid #e2e8f0;border-radius:8px;padding:10px;font-size:12px">' +
                        '<div style="display:flex;justify-content:space-between;align-items:center;margin-bottom:4px"><b>' + lTitle + '</b><span style="font-size:11px;color:#475569">' + esc(scTag) + '</span></div>' +
                        '<div style="font-size:11px;color:#64748b;margin-bottom:6px">' + esc(lNote) + '</div>' +
                        (lItems.length ? lItems.map(function (it) {
                            var aTone = (it.auction_status === 'UNFILLABLE_SKIP' || it.auction_status === 'REJECT_WEAK' || it.auction_status === 'INVALIDATED' || it.auction_status === 'PREMARKET_EXCLUDED') ? 'danger' : (it.auction_status === 'EXECUTABLE' ? 'safe' : 'neutral');
                            var qSub = it.quote_is_live ? (' <span style="font-size:10px;color:#2563eb">[实时 ' + esc(String(it.live_snapshot_at || '').slice(11, 16)) + ']</span>') : ' <span style="font-size:10px;color:#94a3b8">[选股日收]</span>';
                            var cfInline = it.capital_flow_breakdown && it.capital_flow_breakdown.available
                                ? ('<div style="font-size:10.5px;margin-top:2px;color:' + (Number(it.capital_flow_breakdown.main_net) > 0 ? '#dc2626' : '#16a34a') + '"><b>' + esc(it.capital_flow_breakdown.main_label) + '</b> <span style="color:#64748b">(' + esc(it.capital_flow_breakdown.detail_label) + ')</span></div>')
                                : '';
                            return '<div style="border-top:1px dashed #e2e8f0;padding:5px 0">' +
                                stockLink(it.stock_code, it.stock_name) + styleBucketTag(it) + ' <b>' + fmtNum(it.live_price != null ? it.live_price : it.close) + '</b> ' + fmtPct(it.live_change_pct != null ? it.live_change_pct : it.change_pct) + qSub + ' ' + badge(it.auction_status || '待竞价', aTone) +
                                '<div style="color:#475569;font-size:11px">' + esc(it.role) + ' · 禁追 ' + fmtNum(it.no_chase_price) + ' · 止损 ' + fmtNum(it.hard_stop_price) + '</div>' + cfInline + '</div>';
                        }).join('') : '<div style="color:#94a3b8;font-size:11.5px">当前空池</div>') +
                        '</div>';
                }).join('') +
                '</div>' +
                (handoffs.length ? '<div style="margin-top:8px;background:#fff7ed;border:1px solid #fdba74;border-radius:8px;padding:8px 10px;font-size:12px;color:#9a3412"><b>🔄 持仓策略交接与反死扛提醒：</b>' +
                    handoffs.map(function (hf) { return esc(hf.stock_code + ' ' + hf.stock_name + '[' + hf.rule + ']: ' + hf.action); }).join(' ｜ ') + '</div>' : '') +
                '</div></section>';
        }

        // Row 0: Pre-market Health + External Market Gate + Account Drawdown Governor + System Ops Health
        var opsH = data.system_ops_health || {};
        var cog = data.cool_off_guard || {};
        html += '<section style="' + cardStyle + ';padding:12px 16px;background:linear-gradient(90deg,#f8fafc,#ffffff)">' +
            '<div style="display:grid;grid-template-columns:repeat(auto-fit,minmax(250px,1fr));gap:10px;font-size:12px">' +
            '<div><div style="color:#64748b;font-weight:600;margin-bottom:4px">🩺 09:10 战前体检（P0核心链路）</div>' +
            badge(hlth.label || '待检测', hlth.tone || 'neutral') +
            '<div style="color:#475569;margin-top:4px">' + (hlth.checks || []).map(function (c) { return (c.ok ? '✅' : '⚠️') + esc(c.name); }).join(' · ') + '</div></div>' +
            '<div><div style="color:#64748b;font-weight:600;margin-bottom:4px">🌍 09:15 外盘门禁（A50 / 纳指 / 汇率）</div>' +
            badge(ext.label || '待同步', ext.tone || 'neutral') +
            '<div style="color:#475569;margin-top:4px">' + (ext.items || []).slice(0, 4).map(function (x) { return esc(x.name.replace('美股', '').replace('富时中国', '').replace('港股', '')) + ' ' + fmtPct(x.change_pct); }).join(' · ') + '</div></div>' +
            '<div><div style="color:#64748b;font-weight:600;margin-bottom:4px">🛡️ 合并持仓回撤与冷静期刹车</div>' +
            badge(cog.triggered ? '❄️ 冷静期触发(≤10%)' : '🟢 冷静期未触发', cog.triggered ? 'danger' : 'safe') +
            '<div style="color:#475569;margin-top:4px">' + esc(cog.reason || gov.label || '正常') + '</div></div>' +
            '<div><div style="color:#64748b;font-weight:600;margin-bottom:4px">📋 每日系统运维日志（' + esc(opsH.date || currentTradeDate) + '）</div>' +
            badge('关键链路 ' + esc(opsH.key_pipeline_passed || 0) + '/' + esc(opsH.key_pipeline_total || 9) + ' · 异常任务 ' + esc(opsH.failed_task_count || 0), opsH.tone || 'neutral') +
            '<div style="color:#475569;margin-top:4px">' + ((opsH.top_anomalies || []).length ? 'Top异常: ' + esc(opsH.top_anomalies.slice(0, 2).map(function (a) { return a.task_name + '(' + a.count + '次)'; }).join(' / ')) : '今日零失败任务') +
            ' · <a href="/api/system/daily-ops-log" target="_blank" style="color:#2563eb;text-decoration:none">完整JSON</a></div></div>' +
            '</div></section>';

        // Row 0.5: Guojin Securities QMT Live Broker Switch & Control Plane
        html += '<section id="scGuojinBrokerCard" style="' + cardStyle + ';border-left:4px solid #0f172a">正在加载国金 QMT 实盘开关与资金同步状态…</section>';

        // Row 1: Market Regime + Instant Stock Diagnosis
        html += '<div style="display:grid;grid-template-columns:repeat(auto-fit,minmax(360px,1fr));gap:14px;margin-bottom:14px">';
        // Left: Market & Style Router
        var posTone = mk.position_cap_pct <= 20 ? 'danger' : (mk.position_cap_pct <= 40 ? 'warning' : 'safe');
        var laneNamesMap = { short_term: '短线', swing: '波段', main_wave: '主升浪', mainline: '主线' };
        var activeStyleNames = (data.active_styles || []).map(function (k) { return laneNamesMap[k] || k; });
        var mt20 = mk.market_trend_20d || {};
        var verVer = data.verified_strategy_version || '';
        var radar = data.mainline_radar || {};
        var etfWallet = data.etf_trend_wallet || {};
        var fcVal = data.flow_coverage;
        var fcText = (typeof fcVal === 'number')
            ? (' · 资金流覆盖 ' + esc(fcVal) + ' 只')
            : (fcVal && fcVal.flow_rows ? (' · 资金流覆盖 ' + esc(fcVal.flow_rows) + (fcVal.kline_rows ? '/' + esc(fcVal.kline_rows) : '') + ' 只') : '');
        var etfBoxHtml = '';
        var uplSummary = ((data.shadow_ledger || {}).unified_paper_ledger) || data.unified_paper_ledger || {};
        var triNav = uplSummary.tri_wallet_summary || {};
        if (etfWallet && etfWallet.status === 'READY' && Array.isArray(etfWallet.items) && etfWallet.items.length) {
            var rebLine = etfWallet.rebalance_status_label
                ? '<div style="font-size:11.5px;font-weight:600;color:' + (etfWallet.rebalance_action_due ? '#0369a1' : '#065f46') + ';margin-bottom:4px">' + esc(etfWallet.rebalance_status_label) +
                  (etfWallet.held_total_yuan != null ? ' · 当前实持 ¥' + fmtNum(etfWallet.held_total_yuan, 0) + ' / 目标 ¥' + fmtNum(etfWallet.est_total_yuan, 0) : '') + '</div>'
                : '';
            etfBoxHtml = '<div style="margin-top:6px;padding:6px 8px;border-radius:6px;background:#ffffff;border:1px solid #a7f3d0;color:#0f172a">' +
                '<div style="font-weight:700;color:#065f46;margin-bottom:3px">🛡️ 稳健趋势ETF底仓（30% · 3万 · 月初调仓 · 免印花税）</div>' +
                rebLine +
                '<div style="display:flex;flex-wrap:wrap;gap:6px;margin-bottom:4px">' +
                etfWallet.items.map(function (it) {
                    var upCls = it.above_ma20 ? '#15803d' : '#64748b';
                    var dSh = Number(it.delta_shares || 0);
                    var dBg = dSh >= 100 ? '#eff6ff;color:#1d4ed8;border-color:#93c5fd'
                        : (dSh <= -100 ? '#fffbeb;color:#b45309;border-color:#fcd34d' : '#f0fdf4;color:#15803d;border-color:#86efac');
                    var diffTag = it.delta_action
                        ? ' <span style="padding:1px 5px;border-radius:4px;border:1px solid;font-size:10.5px;background:' + dBg + '">实持' + esc(it.held_shares || 0) + ' · ' + esc(it.delta_action) + '</span>'
                        : '';
                    return '<span style="padding:3px 7px;border-radius:6px;background:#f8fafc;border:1px solid #cbd5e1;font-size:11.5px">' +
                        stockLink(it.etf_code, it.name) + ' 目标<b>' + esc(it.shares) + '股</b>' +
                        ' (¥' + fmtNum(it.est_amount_yuan, 0) + ' · ' + esc(it.weight_pct) + '%)' +
                        ' <span style="color:' + upCls + '">20日' + fmtPct(it.ret20_pct) + '</span>' + diffTag + '</span>';
                }).join('') +
                '</div><div style="font-size:11px;color:#475569">' + esc(etfWallet.audit_proof || '') +
                (triNav.label ? ' ｜ <b>' + esc(triNav.label) + '</b>' : '') + '</div></div>';
        }
        var hotClusters = Array.isArray(radar.hot_clusters) ? radar.hot_clusters : [];
        var domNews = Array.isArray(radar.domestic_news_highlights) ? radar.domestic_news_highlights : [];
        var radarBoxHtml = '';
        if (radar.label) {
            radarBoxHtml = '<div style="margin-top:6px;padding:6px 8px;border-radius:6px;background:' + (radar.active ? '#fff7ed' : '#f8fafc') + ';border:1px solid ' + (radar.active ? '#fed7aa' : '#e2e8f0') + ';color:#334155">' +
                '<div style="font-weight:700;color:' + (radar.active ? '#9a3412' : '#475569') + '">📡 热点抱团与国内快讯雷达（仅观察 · 不入自动买点）</div>' +
                '<div style="margin-top:2px">' + esc(radar.label) + '</div>' +
                (hotClusters.length ? ('<div style="margin-top:4px;display:flex;flex-direction:column;gap:4px">' + hotClusters.map(function (hc) {
                    var lds = (hc.leaders || []).slice(0, 4).map(function (ld) {
                        var liveTag = ld.live_change_pct != null ? (' <b style="color:' + (Number(ld.live_change_pct) >= 0 ? '#dc2626' : '#16a34a') + '">今' + (Number(ld.live_change_pct) >= 0 ? '+' : '') + Number(ld.live_change_pct).toFixed(1) + '%</b>') : '';
                        return stockLink(ld.stock_code, ld.stock_name) + '<span style="color:#64748b">(' + (ld.is_zt ? '昨涨停' : fmtPct(ld.change_pct)) + '/' + fmtNum(ld.net_inflow_yi, 1) + '亿)</span>' + liveTag;
                    }).join(' · ');
                    var newsLine = (hc.news && hc.news.length) ? '<div style="font-size:11px;color:#b45309;margin-top:2px">📰 ' + esc(hc.news[0].title) + '</div>' : '';
                    return '<div style="background:#fff;border:1px solid #ffedd5;border-radius:6px;padding:4px 7px;font-size:11.5px">' +
                        '<b>🔥 ' + esc(hc.concept_name) + '</b>' + (hc.related_tags && hc.related_tags.length ? ' <span style="color:#64748b">(' + esc(hc.related_tags.join('/')) + ')</span>' : '') +
                        ' · 板块中位 ' + fmtPct(hc.median_change_pct) + ' · 涨停 <b>' + esc(hc.zt_count) + '</b> 只 · 正流入 <b>' + esc(hc.inflow_yi) + '亿</b>' +
                        '<div style="margin-top:2px">前排：' + lds + '</div>' + newsLine + '</div>';
                }).join('') + '</div>') : '') +
                (domNews.length ? '<div style="margin-top:4px;font-size:11px;color:#475569">📰 国内盘后/周末快讯：' + domNews.slice(0, 3).map(function (n) { return esc(n.title); }).join(' ｜ ') + '</div>' : '') +
                '<div style="margin-top:3px;font-size:11px;color:#b91c1c">⚠️ ' + esc(radar.risk_warning || radar.disclaimer || '严禁当作买点追高') + '</div></div>';
        }
        var verBox = verVer
            ? '<div style="margin:0 0 10px;padding:8px 10px;border-radius:8px;font-size:12px;background:#f0fdfa;border:1px solid #99f6e4;color:#115e59">' +
              '<div style="font-weight:700;margin-bottom:3px">🔒 规则已固定 · ' + esc(verVer) + '（70%股票 + 30%趋势ETF · 自动调权已冻结）</div>' +
              '<div>股票主战 5万(冰点/里应外合·最多4只) ＋ 股票手感 2万(站上20日线·最多2只) ＋ 稳健趋势ETF底仓 3万' +
              fcText + '</div>' +
              etfBoxHtml + radarBoxHtml +
              '</div>'
            : '';
        html += '<section style="' + cardStyle + ';margin-bottom:0">' +
            '<div style="display:flex;justify-content:space-between;align-items:center;gap:8px;margin-bottom:10px">' +
            '<div><div style="font-size:11px;color:#64748b;font-weight:600">STEP 1 · 今日能不能干（' + esc(dateSpanText) + '）</div>' +
            '<h3 style="margin:2px 0 0;font-size:17px">' + esc(mk.cycle || '—') + ' · ' + esc(mk.style_route || '') + '</h3></div>' +
            '<div style="display:flex;flex-direction:column;align-items:flex-end;gap:4px">' +
            badge('总仓位上限 ≤ ' + esc(mk.position_cap_pct) + '%', posTone) +
            (mt20.status === 'READY' && mt20.label ? badge((mt20.bear_gate_active ? '📉 ' : '📈 ') + mt20.label, mt20.bear_gate_active ? 'danger' : 'safe') : '') +
            '</div>' +
            '</div>' +
            '<p style="margin:0 0 10px;font-size:13px;color:#0f172a;line-height:1.55;background:#f8fafc;padding:8px 10px;border-radius:8px;border-left:3px solid #2563eb">' + esc(mk.headline || '') + '</p>' +
            verBox +
            '<div style="display:grid;grid-template-columns:repeat(4,1fr);gap:8px;font-size:12px;margin-bottom:10px">' +
            '<div><span style="color:#64748b">成交额</span><br><b>' + fmtNum(mk.total_amount_yi, 0) + '亿</b></div>' +
            '<div><span style="color:#64748b">红盘率</span><br><b>' + fmtNum(mk.breadth_pct, 1) + '%</b> (' + esc(mk.up_count) + '/' + esc(mk.down_count) + ')</div>' +
            '<div><span style="color:#64748b">涨停 / 跌停</span><br><b style="color:#ef4444">' + esc(mk.limit_up) + '</b> / <b style="color:#16a34a">' + esc(mk.limit_down) + '</b></div>' +
            '<div><span style="color:#64748b">开放赛道</span><br><b>' + esc(activeStyleNames.length ? activeStyleNames.join('/') : '全部冻结') + '</b></div>' +
            '</div>' +
            '<div style="font-size:12px;color:#475569;margin-bottom:10px">统一四赛道行动策略：' + badge(aw.action_label || '—', (aw.action === 'WATCH_ONLY' || mk.no_trade) ? 'danger' : (aw.action === 'EXECUTABLE' ? 'safe' : 'warning')) + '</div>' +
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

        // Row 2: Sector Rotation (Leading vs Lagging + Crowding Brake)
        html += '<section style="' + cardStyle + '">' +
            '<div style="font-size:11px;color:#64748b;font-weight:600;margin-bottom:6px">STEP 3 · 板块强弱轮动与拥挤度刹车（领涨主线 &gt;95% 拥挤度自动刹车防见顶）</div>' +
            '<div style="display:grid;grid-template-columns:repeat(auto-fit,minmax(320px,1fr));gap:12px">' +
            '<div><div style="font-size:12.5px;font-weight:700;color:#b91c1c;margin-bottom:6px">🔥 领涨主线 Top 5（含拥挤度监测）</div><div style="display:flex;flex-wrap:wrap;gap:6px">' +
            (sec.leading || []).map(function (s) {
                var cr = s.crowding || {};
                var crTag = cr.brake_label ? ' · <span style="font-size:11px">' + esc(cr.brake_label) + (cr.crowding_pct_rank != null ? '(' + cr.crowding_pct_rank + '%)' : '') + '</span>' : '';
                return '<div style="background:#fef2f2;border:1px solid #fecaca;border-radius:8px;padding:6px 10px;font-size:12px"><b>' + esc(s.industry) + '</b> ' + fmtPct(s.avg_pct) + ' · 涨停' + esc(s.limit_up_cnt) + ' · 净流' + fmtNum(s.net_inflow_yi, 1) + '亿' + crTag + '</div>';
            }).join('') + '</div></div>' +
            '<div><div style="font-size:12.5px;font-weight:700;color:#15803d;margin-bottom:6px">🧊 砸盘领跌 Top 3</div><div style="display:flex;flex-wrap:wrap;gap:6px">' +
            (sec.lagging || []).map(function (s) {
                return '<div style="background:#f0fdf4;border:1px solid #bbf7d0;border-radius:8px;padding:6px 10px;font-size:12px"><b>' + esc(s.industry) + '</b> ' + fmtPct(s.avg_pct) + ' · 净流' + fmtNum(s.net_inflow_yi, 1) + '亿</div>';
            }).join('') + '</div></div>' +
            '</div></section>';

        // Row 3: Holdings Guard (Real holdings only; legacy PAPER_V2 moved to secondary collapsed panel)
        var legacyV2Holdings = hg.legacy_paper_v2_items || [];
        html += '<section style="' + cardStyle + '">' +
            '<div style="display:flex;justify-content:space-between;align-items:center;flex-wrap:wrap;gap:8px;margin-bottom:8px">' +
            '<div><div style="font-size:11px;color:#64748b;font-weight:600">STEP 4 · 我的实盘持仓防套牢体检（主账户 + 国金实盘 · 拿得住 vs 破位死扛 · 含 5 档主力资金流）</div>' +
            '<h3 style="margin:2px 0 0;font-size:16px">当前实盘监测 ' + esc(holdings.length) + ' 只持仓 · 危险预警 ' + esc(hg.alert_count || 0) + ' 只</h3></div>' +
            '<div style="display:flex;gap:8px;flex-wrap:wrap">' +
            '<button type="button" id="scImportEmBtn" style="padding:6px 12px;border:1px solid #0f766e;border-radius:8px;background:#f0fdfa;color:#0f766e;font-weight:600;cursor:pointer;font-size:12px">📥 导入东财成交/持仓</button>' +
            '<button type="button" id="scPushWecomBtn" style="padding:6px 12px;border:1px solid #2563eb;border-radius:8px;background:#eff6ff;color:#1d4ed8;font-weight:600;cursor:pointer;font-size:12px">📲 推送持仓预警到企微</button>' +
            '</div>' +
            '</div>';
        if (holdings.length) {
            html += '<div style="overflow-x:auto"><table style="width:100%;border-collapse:collapse"><thead><tr>' +
                '<th style="' + thStyle + '">股票 / 来源</th><th style="' + thStyle + '">现价 / 涨跌</th><th style="' + thStyle + '">成本 / 浮盈</th><th style="' + thStyle + '">主力资金（5档）</th><th style="' + thStyle + '">5日量比 / MA5 / MA20</th><th style="' + thStyle + '">防套牢诊断</th><th style="' + thStyle + '">明确应对计划</th>' +
                '</tr></thead><tbody>' +
                holdings.map(function (h) {
                    var srcLabel = h.source === 'USER_MAIN_PORTFOLIO' ? '💼 主账户持仓' : (h.source === 'GUOJIN_REAL' ? '🏦 国金实盘' : '真实持仓');
                    var mvTxt = h.market_value ? (' · ¥' + fmtNum(h.market_value, 0)) : '';
                    return '<tr><td style="' + tdStyle + '">' + stockLink(h.stock_code, h.stock_name) + '<br><span style="font-size:11px;color:#64748b">' + esc(srcLabel) + (h.qty ? ' · ' + h.qty + '股' : '') + mvTxt + '</span>' +
                        ' <button type="button" data-sc-order-side="SELL" data-sc-order-code="' + esc(h.stock_code) + '" data-sc-order-name="' + esc(h.stock_name) + '" data-sc-order-px="' + fmtNum(h.close, 2) + '" data-sc-order-track="HOLDING_SELL" style="margin-left:4px;padding:1px 6px;border:1px solid #16a34a;border-radius:4px;background:#f0fdf4;color:#15803d;cursor:pointer;font-size:10.5px">实盘卖</button></td>' +
                        '<td style="' + tdStyle + '"><b>' + fmtNum(h.close, h.close && h.close < 5 ? 3 : 2) + '</b><br>' + fmtPct(h.change_pct) + '</td>' +
                        '<td style="' + tdStyle + '">' + (h.cost_price ? fmtNum(h.cost_price, h.cost_price < 5 ? 3 : 2) + '<br>' + fmtPct(h.pnl_pct) : '—') + '</td>' +
                        '<td style="' + tdStyle + '">' + fmtCapitalFlowBlock(h.capital_flow_breakdown) + '</td>' +
                        '<td style="' + tdStyle + '">' + (h.vol_ratio_5d == null ? '—' : fmtNum(h.vol_ratio_5d) + 'x') + '<br><span style="color:#64748b">' + fmtNum(h.ma5, h.close && h.close < 5 ? 3 : 2) + ' / ' + fmtNum(h.ma10, h.close && h.close < 5 ? 3 : 2) + ' / ' + fmtNum(h.ma20, h.close && h.close < 5 ? 3 : 2) + '</span></td>' +
                        '<td style="' + tdStyle + '">' + badge(h.label, h.severity) + '</td>' +
                        '<td style="' + tdStyle + ';max-width:300px">' + esc(h.action) + '</td></tr>';
                }).join('') + '</tbody></table></div>';
        } else {
            html += '<div style="font-size:13px;color:#64748b">当前暂无实盘持仓记录；可在「自选股」中标记持仓股即可自动接入防套牢监测。</div>';
        }
        html += '</section>';

        // Row 4: Unified Four-Lane Individual Stock Pool + Landmine Veto + ATR Sizing + 09:26 Auction Light
        html += '<section style="' + cardStyle + '">' +
            '<div style="display:flex;justify-content:space-between;align-items:center;flex-wrap:wrap;gap:8px;margin-bottom:8px">' +
            '<div style="font-size:11px;color:#64748b;font-weight:600">STEP 5 · 统一四赛道 A 股精选池（已过 7 日公告/资金流硬排雷 · 单票 ATR 控风险 ≤1.2%本金）</div>' +
            '<div style="display:flex;align-items:center;gap:8px;flex-wrap:wrap">' +
            '<button type="button" onclick="switchTab(\'strategy-center\')" style="padding:3px 10px;border:1px solid #cbd5e1;border-radius:999px;background:#f8fafc;color:#1d4ed8;font-size:11.5px;font-weight:600;cursor:pointer">📊 查看2年实证回测对比 →</button>' +
            (lmBlocked.length
                ? badge('⚠️ 风险复核提醒 ' + lmBlocked.length + ' 只', 'warning')
                : badge('🟢 今日候选池 0 踩雷', 'safe')) +
            '</div></div>' +
            (lmBlocked.length ? '<div style="background:#fffbeb;border:1px solid #fde68a;border-radius:8px;padding:8px 10px;font-size:12px;color:#92400e;margin-bottom:12px"><b>⚠️ 公告/资金面提醒（供人工复核，未自动剔除）：</b>' +
                lmBlocked.map(function (b) { return esc(b.stock_code + ' ' + b.stock_name) + '（' + esc((b.reasons || []).join('；')) + '）'; }).join(' ｜ ') + '</div>' : '') +
            '<h3 style="margin:0 0 10px;font-size:16px">⚡ 主策略钱包（5万 · 最多4只 · 冰点主战 / 08:30 里应外合）</h3>' +
            '<div style="overflow-x:auto;margin-bottom:16px"><table style="width:100%;border-collapse:collapse"><thead><tr>' +
            '<th style="' + thStyle + '">股票 / 风格 / 行业</th><th style="' + thStyle + '">身位角色</th><th style="' + thStyle + '">现价 / 涨跌 / 成交</th><th style="' + thStyle + '">主力资金（5档）</th><th style="' + thStyle + '">ATR建议仓</th><th style="' + thStyle + '">09:26 竞价灯</th><th style="' + thStyle + '">触发与卖点铁律</th>' +
            '</tr></thead><tbody>' +
            (dragons.length ? dragons.map(function (x) {
                var lt = x.auction_light || {}, atr = x.atr_sizing || {};
                var aiTags = (x.ai_themes || []).map(function (th) {
                    return ' <span style="display:inline-block;padding:1px 5px;border-radius:4px;background:#fef2f2;border:1px solid #fecaca;color:#b91c1c;font-size:10.5px;font-weight:700" title="命中AI新闻催化主线">🔥 ' + esc((th.rank_tier || '') + (th.score ? ' ' + th.score : '') + ' ' + String(th.name || '').slice(0, 10)) + '</span>';
                }).join('');
                var tags = (x.in_mainline ? ' <span style="color:#b91c1c;font-weight:700">[主线]</span>' : '') + (x.crowding_overheated ? ' <span style="color:#b91c1c">[拥挤刹车]</span>' : '') + aiTags;
                var dPx = x.live_price != null ? x.live_price : x.close;
                var dChg = x.live_change_pct != null ? x.live_change_pct : x.change_pct;
                var dTag = x.quote_is_live ? ('实时 ' + String(x.live_snapshot_at || '').slice(11, 16)) : '选股日收';
                return '<tr><td style="' + tdStyle + '">' + stockLink(x.stock_code, x.stock_name) + styleBucketTag(x) + '<br><span style="font-size:11px;color:#64748b">' + esc(x.industry) + '</span>' + tags + '</td>' +
                    '<td style="' + tdStyle + '"><b>' + esc(x.role) + '</b></td>' +
                    '<td style="' + tdStyle + '"><b>' + fmtNum(dPx) + '</b> (' + fmtPct(dChg) + ') <span style="font-size:10px;color:' + (x.quote_is_live ? '#2563eb' : '#94a3b8') + '">' + esc(dTag) + '</span><br><span style="color:#64748b">' + fmtNum(x.amount_yi, 1) + '亿 · 换' + fmtNum(x.turnover_pct, 1) + '%</span></td>' +
                    '<td style="' + tdStyle + '">' + fmtCapitalFlowBlock(x.capital_flow_breakdown) + '</td>' +
                    '<td style="' + tdStyle + ';white-space:nowrap"><b style="color:#1d4ed8">≤' + fmtNum(atr.rec_pos_pct, 1) + '%</b><br><span style="font-size:11px;color:#64748b">ATR ' + fmtNum(atr.atr_pct, 1) + '%</span></td>' +
                    '<td style="' + tdStyle + '">' + badge(lt.label || '待竞价', lt.tone || 'neutral') + '</td>' +
                    '<td style="' + tdStyle + '">' + esc(x.trigger) + '<br><span style="color:#b91c1c;font-size:11.5px">' + esc(x.stop_rule) + '</span>' +
                    ' <button type="button" data-sc-order-side="BUY" data-sc-order-code="' + esc(x.stock_code) + '" data-sc-order-name="' + esc(x.stock_name) + '" data-sc-order-px="' + fmtNum((x.verified_plan && x.verified_plan.limit_price) || x.close, 2) + '" data-sc-order-shares="' + esc((x.verified_plan && x.verified_plan.shares) || '') + '" data-sc-order-track="TRACK_A" style="margin-top:3px;padding:1px 6px;border:1px solid #dc2626;border-radius:4px;background:#fef2f2;color:#b91c1c;cursor:pointer;font-size:10.5px">实盘买</button></td></tr>';
            }).join('') : '<tr><td colspan="7" style="' + tdStyle + ';color:#64748b">当前无通过质量地板的弹性试错/进攻赛道标的</td></tr>') +
            '</tbody></table></div>' +
            '<h3 style="margin:0 0 10px;font-size:16px">🛡️ 手感仓（2万 · 最多2只 · 大盘站上20日线低波动主板票）</h3>' +
            '<div style="overflow-x:auto"><table style="width:100%;border-collapse:collapse"><thead><tr>' +
            '<th style="' + thStyle + '">股票 / 风格 / 行业</th><th style="' + thStyle + '">现价 / 涨跌</th><th style="' + thStyle + '">主力资金（5档）</th><th style="' + thStyle + '">成交额 / 量比</th><th style="' + thStyle + '">ATR建议仓</th><th style="' + thStyle + '">09:26 竞价灯</th><th style="' + thStyle + '">入场与止盈止损</th>' +
            '</tr></thead><tbody>' +
            (pullbacks.length ? pullbacks.map(function (x) {
                var lt = x.auction_light || {}, atr = x.atr_sizing || {};
                var aiTags = (x.ai_themes || []).map(function (th) {
                    return ' <span style="display:inline-block;padding:1px 5px;border-radius:4px;background:#fef2f2;border:1px solid #fecaca;color:#b91c1c;font-size:10.5px;font-weight:700" title="命中AI新闻催化主线">🔥 ' + esc((th.rank_tier || '') + (th.score ? ' ' + th.score : '') + ' ' + String(th.name || '').slice(0, 10)) + '</span>';
                }).join('');
                var tags = (x.in_mainline ? ' <span style="color:#b91c1c;font-weight:700">[主线]</span>' : '') + (x.crowding_overheated ? ' <span style="color:#b91c1c">[拥挤刹车]</span>' : '') + aiTags;
                var pPx = x.live_price != null ? x.live_price : x.close;
                var pChg = x.live_change_pct != null ? x.live_change_pct : x.change_pct;
                var pTag = x.quote_is_live ? ('实时 ' + String(x.live_snapshot_at || '').slice(11, 16)) : '选股日收';
                return '<tr><td style="' + tdStyle + '">' + stockLink(x.stock_code, x.stock_name) + styleBucketTag(x) + '<br><span style="font-size:11px;color:#64748b">' + esc(x.industry) + (x.engine_label ? ' · ' + esc(x.engine_label) : '') + '</span>' + tags + '</td>' +
                    '<td style="' + tdStyle + '"><b>' + fmtNum(pPx) + '</b><br>' + fmtPct(pChg) + '<br><span style="font-size:10px;color:' + (x.quote_is_live ? '#2563eb' : '#94a3b8') + '">' + esc(pTag) + '</span></td>' +
                    '<td style="' + tdStyle + '">' + fmtCapitalFlowBlock(x.capital_flow_breakdown) + '</td>' +
                    '<td style="' + tdStyle + '">' + fmtNum(x.amount_yi, 1) + '亿 · <b>' + (x.vol_ratio_5d == null ? '—' : fmtNum(x.vol_ratio_5d) + 'x') + '</b></td>' +
                    '<td style="' + tdStyle + ';white-space:nowrap"><b style="color:#1d4ed8">≤' + fmtNum(atr.rec_pos_pct, 1) + '%</b><br><span style="font-size:11px;color:#64748b">ATR ' + fmtNum(atr.atr_pct, 1) + '%</span></td>' +
                    '<td style="' + tdStyle + '">' + badge(lt.label || '待竞价', lt.tone || 'neutral') + '</td>' +
                    '<td style="' + tdStyle + '">' + esc(x.trigger) + '<br><span style="color:#b91c1c;font-size:11.5px">' + esc(x.stop_rule) + '</span>' +
                    ' <button type="button" data-sc-order-side="BUY" data-sc-order-code="' + esc(x.stock_code) + '" data-sc-order-name="' + esc(x.stock_name) + '" data-sc-order-px="' + fmtNum((x.verified_plan && x.verified_plan.limit_price) || x.close, 2) + '" data-sc-order-shares="' + esc((x.verified_plan && x.verified_plan.shares) || '') + '" data-sc-order-track="TRACK_B" style="margin-top:3px;padding:1px 6px;border:1px solid #dc2626;border-radius:4px;background:#fef2f2;color:#b91c1c;cursor:pointer;font-size:10.5px">实盘买</button></td></tr>';
            }).join('') : '<tr><td colspan="7" style="' + tdStyle + ';background:#fffbeb;color:#92400e;font-weight:600">🛡️ 当前无通过硬及格线或处于冻结/休眠状态的波段/主升浪标的，严格执行控仓/空仓防守。</td></tr>') +
            '</tbody></table></div></section>';

        // Row 5: Main Unified Paper Ledger (100% synced to main pool, 09:26 auction entry) + Secondary Collapsed Archive Panel
        var dev = shd.execution_deviation || {};
        var shRec = shd.recent || [];
        var upl = data.unified_paper_ledger || shd.unified_paper_ledger || {};
        var uplOpen = upl.open_positions || [];
        var uplClosed = upl.recent_closed_trades || [];
        html += '<section style="' + cardStyle + ';border-left:4px solid #0f766e">' +
            '<div style="display:flex;justify-content:space-between;align-items:center;flex-wrap:wrap;gap:8px;margin-bottom:8px">' +
            '<div><div style="font-size:11px;color:#0f766e;font-weight:700">🧪 主模拟盘：已验证双钱包模拟账本（100% 对应主票池 · 09:26 竞价确认建仓 · 2天收盘止损/到期离场）</div>' +
            '<h3 style="margin:2px 0 0;font-size:16px">模拟净值 <b>' + fmtNum(upl.nav || 1, 4) + '</b>（累计 ' + fmtPct(upl.cum_return_pct || 0) + '）· 最大回撤 ' + fmtNum(upl.max_drawdown_pct || 0, 2) + '% · 空仓避险 ' + esc(upl.cash_defense_days || 0) + ' 天' +
            (upl.verified_validation_target_days ? ' · 模拟验证 ' + esc(upl.verified_validation_days || 0) + '/' + esc(upl.verified_validation_target_days) + '天' : '') + '</h3></div>' +
            '<div>' + badge('SIMULATION_ONLY · ' + (upl.active ? ('盯市至 ' + esc(upl.last_trade_date)) : '待09:26建仓'), upl.active ? 'safe' : 'neutral') + '</div></div>' +
            '<div style="display:grid;grid-template-columns:repeat(auto-fit,minmax(140px,1fr));gap:8px;background:#f0fdfa;border:1px solid #ccfbf1;border-radius:8px;padding:8px 12px;font-size:12px;margin-bottom:10px">' +
            '<div><span style="color:#475569">模拟总资产</span><br><b>¥' + fmtNum(upl.total_equity || 100000, 0) + '</b></div>' +
            '<div><span style="color:#475569">现金比例</span><br><b>' + fmtNum(upl.cash_pct != null ? upl.cash_pct : 100, 1) + '%</b></div>' +
            '<div><span style="color:#475569">模拟持仓 / 已平仓</span><br><b>' + esc(upl.open_positions_count || 0) + ' / ' + esc(upl.closed_trades_count || 0) + '</b></div>' +
            '<div><span style="color:#475569">已平仓胜率 / 均益</span><br><b>' + (upl.win_rate_pct != null ? esc(upl.win_rate_pct) + '% / ' + fmtPct(upl.avg_trade_ret_pct) : '样本累积中') + '</b></div>' +
            '</div>' +
            (uplOpen.length ? '<div style="overflow-x:auto;margin-bottom:10px"><table style="width:100%;border-collapse:collapse"><thead><tr>' +
                '<th style="' + thStyle + '">建仓日</th><th style="' + thStyle + '">风格 / 赛道</th><th style="' + thStyle + '">模拟标的</th><th style="' + thStyle + '">买入 / 现价</th><th style="' + thStyle + '">浮盈</th><th style="' + thStyle + '">止损 / 止盈</th><th style="' + thStyle + '">仓位</th>' +
                '</tr></thead><tbody>' +
                uplOpen.map(function (p) {
                    var tpDisp = p.sell_date ? ('计划卖 ' + esc(String(p.sell_date).slice(5))) : fmtNum(p.take_profit_1);
                    return '<tr><td style="' + tdStyle + '">' + esc(p.entry_date) + '</td><td style="' + tdStyle + '">' + styleBucketTag(p) + ' <span style="font-size:11px;color:#475569">' + esc(p.lane_name || p.lane) + '</span></td><td style="' + tdStyle + '">' + stockLink(p.stock_code, p.stock_name) + '</td><td style="' + tdStyle + '">' + fmtNum(p.entry_price) + ' / ' + fmtNum(p.latest_price) + '</td><td style="' + tdStyle + '">' + fmtPct(p.unrealized_pnl_pct) + '</td><td style="' + tdStyle + '">' + fmtNum(p.hard_stop) + ' / ' + tpDisp + '</td><td style="' + tdStyle + '">' + fmtNum(p.weight_pct, 1) + '%</td></tr>';
                }).join('') + '</tbody></table></div>' : '<div style="font-size:12px;color:#475569;margin-bottom:10px">当前模拟空仓等待（18:15 盘后仅盯市/平仓，次日 09:26 竞价确认后按实时价统一建仓）。</div>') +
            (uplClosed.length ? '<div style="font-size:11.5px;color:#475569;margin-bottom:8px">最近模拟平仓：' + uplClosed.slice(0, 4).map(function (c) { return esc(c.stock_code + ' ' + c.stock_name) + '(' + esc(c.exit_reason) + ' ' + fmtPct(c.net_ret_pct) + ')'; }).join(' · ') + '</div>' : '') +
            '<div style="border-top:1px solid #e2e8f0;padding-top:10px;display:flex;justify-content:space-between;align-items:center;flex-wrap:wrap;gap:8px">' +
            '<span style="font-size:12px;color:#64748b">📲 企微作战令手动补推（常规时段由调度自动推送）</span>' +
            '<div style="display:flex;gap:8px;flex-wrap:wrap;align-items:center">' +
            '<button type="button" id="scShadowSnapBtn" style="padding:5px 10px;border:1px solid #0f766e;border-radius:8px;background:#f0fdfa;color:#0f766e;font-weight:600;cursor:pointer;font-size:12px">📌 锁定今日影子快照</button>' +
            '<select id="scWecomWinSel" style="padding:5px 8px;border:1px solid #cbd5e1;border-radius:6px;font-size:12px">' +
            '<option value="premarket">08:45 盘前作战令</option><option value="auction">09:26 竞价确认</option><option value="intraday">盘中重要事件</option><option value="review" selected>18:15 盘后复盘与明日计划</option><option value="weekly">周五 19:00 每周成绩单</option>' +
            '</select>' +
            '<button type="button" id="scWecomWinBtn" style="padding:5px 10px;border:1px solid #2563eb;border-radius:8px;background:#eff6ff;color:#1d4ed8;font-weight:600;cursor:pointer;font-size:12px">📲 推送选定时间窗</button>' +
            '</div></div></section>';

        // Secondary Collapsed Panel: Legacy V2 20万 Paper Account (paper-main-v2) + Zhukuang 30d Tracker + Shadow Ledger
        html += '<details style="' + cardStyle + ';background:#f8fafc;border:1px dashed #cbd5e1">' +
            '<summary style="cursor:pointer;font-size:13px;font-weight:700;color:#475569;list-style:none;display:flex;justify-content:space-between;align-items:center;gap:8px">' +
            '<span>📦 次级归档面板：旧 V2 20万模拟盘（paper-main-v2 · ' + esc(legacyV2Holdings.length) + '只）· 竹筐30天盲选跟踪 · 影子账本（点击展开）</span>' +
            '<span style="font-size:11px;font-weight:500;color:#64748b">仅后台保留数据对照，不参与主票池与实盘</span>' +
            '</summary>' +
            '<div style="margin-top:12px;border-top:1px solid #e2e8f0;padding-top:10px">' +
            '<div style="display:flex;gap:8px;flex-wrap:wrap;margin-bottom:12px">' +
            '<button type="button" onclick="switchTab(\'trading\')" style="padding:5px 10px;border:1px solid #cbd5e1;border-radius:6px;background:#fff;color:#334155;cursor:pointer;font-size:12px">📁 查看旧 V2 20万模拟盘（paper-main-v2）→</button>' +
            '<button type="button" onclick="switchTab(\'zhukuang-funnel\')" style="padding:5px 10px;border:1px solid #cbd5e1;border-radius:6px;background:#fff;color:#334155;cursor:pointer;font-size:12px">🧺 查看竹筐 30 天盲选跟踪账本 →</button>' +
            '</div>' +
            (legacyV2Holdings.length ? '<div style="margin-bottom:12px"><div style="font-size:12px;font-weight:700;color:#475569;margin-bottom:6px">旧 V2 20万模拟盘持仓快照（paper-main-v2 · ' + legacyV2Holdings.length + ' 只）</div>' +
                '<div style="overflow-x:auto"><table style="width:100%;border-collapse:collapse;background:#fff"><thead><tr>' +
                '<th style="' + thStyle + '">股票</th><th style="' + thStyle + '">现价 / 涨跌</th><th style="' + thStyle + '">成本 / 浮盈</th><th style="' + thStyle + '">主力资金（5档）</th><th style="' + thStyle + '">诊断</th>' +
                '</tr></thead><tbody>' +
                legacyV2Holdings.map(function (h) {
                    return '<tr><td style="' + tdStyle + '">' + stockLink(h.stock_code, h.stock_name) + '<br><span style="font-size:10.5px;color:#94a3b8">paper-main-v2 · ' + esc(h.qty || 0) + '股</span></td>' +
                        '<td style="' + tdStyle + '"><b>' + fmtNum(h.close) + '</b> ' + fmtPct(h.change_pct) + '</td>' +
                        '<td style="' + tdStyle + '">' + fmtNum(h.cost_price) + ' / ' + fmtPct(h.pnl_pct) + '</td>' +
                        '<td style="' + tdStyle + '">' + fmtCapitalFlowBlock(h.capital_flow_breakdown) + '</td>' +
                        '<td style="' + tdStyle + '">' + badge(h.label, h.severity) + '</td></tr>';
                }).join('') + '</tbody></table></div></div>' : '') +
            '<div style="font-size:12px;font-weight:700;color:#475569;margin-bottom:4px">09:26 影子账本 &amp; 执行偏差对照（累计 ' + esc(shd.total_records || 0) + ' 条 · 已结算 ' + esc(shd.settled_count || 0) + ' 条' +
            (shd.win_rate_pct != null ? ' · 胜率 ' + esc(shd.win_rate_pct) + '% / 均益 ' + fmtPct(shd.avg_ret_pct) : '') + '）</div>' +
            '<div style="background:#fff;border:1px solid #e2e8f0;border-radius:8px;padding:8px 10px;font-size:12px;color:#334155;margin-bottom:8px"><b>执行偏差对照：</b>' + esc(dev.summary || '—') + '</div>' +
            (shRec.length ? '<div style="overflow-x:auto"><table style="width:100%;border-collapse:collapse;background:#fff"><thead><tr>' +
                '<th style="' + thStyle + '">信号日</th><th style="' + thStyle + '">赛道</th><th style="' + thStyle + '">股票</th><th style="' + thStyle + '">入场基准 / 现价</th><th style="' + thStyle + '">前瞻净收益</th><th style="' + thStyle + '">ATR建议仓</th><th style="' + thStyle + '">是否跟单</th>' +
                '</tr></thead><tbody>' +
                shRec.map(function (r) {
                    return '<tr><td style="' + tdStyle + '">' + esc(r.trade_date) + '</td>' +
                        '<td style="' + tdStyle + '">' + esc(r.track === 'TRACK_A_DRAGON' ? '短线/主线' : '波段/主升浪') + '</td>' +
                        '<td style="' + tdStyle + '">' + stockLink(r.stock_code, r.stock_name) + '</td>' +
                        '<td style="' + tdStyle + '">' + fmtNum(r.entry_px) + ' / ' + (r.latest_px ? fmtNum(r.latest_px) : '待收盘') + '</td>' +
                        '<td style="' + tdStyle + '">' + (r.ret_pct == null ? '<span style="color:#64748b">待结算</span>' : fmtPct(r.ret_pct)) + '</td>' +
                        '<td style="' + tdStyle + '">≤' + fmtNum(r.rec_pos_pct, 1) + '%</td>' +
                        '<td style="' + tdStyle + '">' + (r.in_actual_holdings ? badge('已跟单', 'safe') : badge('未跟单', 'neutral')) + '</td></tr>';
                }).join('') + '</tbody></table></div>' : '') +
            '</div></details>';

        html += '</div>';
        container.innerHTML = html;
        loadLiveBrokerCard(container);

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
        var impBtn = container.querySelector('#scImportEmBtn');
        if (impBtn) {
            impBtn.addEventListener('click', function () {
                if (typeof global.openEastmoneyImportModal === 'function') {
                    global.openEastmoneyImportModal(function () {
                        global.SoloCockpit.load(currentTradeDate, container, opts);
                    });
                }
            });
        }
        var snapBtn = container.querySelector('#scShadowSnapBtn');
        if (snapBtn) {
            snapBtn.addEventListener('click', function () {
                snapBtn.disabled = true;
                snapBtn.textContent = '锁定中…';
                var u = '/api/strategy-center/solo-cockpit/shadow-snapshot' + (currentTradeDate ? '?trade_date=' + encodeURIComponent(currentTradeDate) : '');
                fetch(u, { method: 'POST' }).then(function (r) { return r.json(); }).then(function (d) {
                    snapBtn.disabled = false;
                    snapBtn.textContent = '✅ 已锁定 ' + ((d && d.recorded) || 0) + ' 条新记录';
                    setTimeout(function () { global.SoloCockpit.load(currentTradeDate, container, opts); }, 600);
                }).catch(function () {
                    snapBtn.disabled = false;
                    snapBtn.textContent = '❌ 锁定失败';
                });
            });
        }
        var winBtn = container.querySelector('#scWecomWinBtn');
        if (winBtn) {
            winBtn.addEventListener('click', function () {
                var sel = container.querySelector('#scWecomWinSel');
                var w = (sel && sel.value) || 'review';
                winBtn.disabled = true;
                winBtn.textContent = '推送中…';
                var u = '/api/strategy-center/solo-cockpit/wecom-dispatch?window=' + encodeURIComponent(w) + (currentTradeDate ? '&trade_date=' + encodeURIComponent(currentTradeDate) : '');
                fetch(u, { method: 'POST' }).then(function (r) { return r.json(); }).then(function (d) {
                    winBtn.disabled = false;
                    winBtn.textContent = (d && d.sent) ? '✅ 已推送' : ('⚠️ ' + ((d && d.reason) || '未配置Webhook'));
                    setTimeout(function () { winBtn.textContent = '📲 推送选定时间窗'; }, 3500);
                }).catch(function () {
                    winBtn.disabled = false;
                    winBtn.textContent = '❌ 推送失败';
                    setTimeout(function () { winBtn.textContent = '📲 推送选定时间窗'; }, 3000);
                });
            });
        }
        if (!container.__scClickBound) {
            container.__scClickBound = true;
            container.addEventListener('click', function (ev) {
                var diagEl = ev.target && ev.target.closest ? ev.target.closest('[data-sc-diag]') : null;
            if (diagEl) {
                runDiagnosis(diagEl.getAttribute('data-sc-diag'), container);
                var box = container.querySelector('#scDiagForm');
                if (box && box.scrollIntoView) box.scrollIntoView({ behavior: 'smooth', block: 'center' });
                return;
            }
            var ordEl = ev.target && ev.target.closest ? ev.target.closest('[data-sc-order-side]') : null;
            if (ordEl) {
                openSemiAutoOrderBox(
                    container,
                    ordEl.getAttribute('data-sc-order-code'),
                    ordEl.getAttribute('data-sc-order-name'),
                    ordEl.getAttribute('data-sc-order-side'),
                    ordEl.getAttribute('data-sc-order-px'),
                    ordEl.getAttribute('data-sc-order-track'),
                    ordEl.getAttribute('data-sc-order-shares')
                );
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
    }

    function renderBacktestCardHtml(bt) {
        var btRows = (bt && bt.rows) || [];
        if (!btRows.length) return '';
        var cardStyle = 'background:#fff;border:1px solid #e2e8f0;border-radius:12px;padding:16px;margin-bottom:14px;box-shadow:0 1px 2px rgba(15,23,42,.04)';
        var thStyle = 'text-align:left;padding:8px 6px;border-bottom:1px solid #e2e8f0;font-size:12px;color:#475569;white-space:nowrap';
        var tdStyle = 'padding:8px 6px;border-bottom:1px solid #f1f5f9;font-size:12.5px;vertical-align:top';
        return '<section id="sc2yBacktestCard" style="' + cardStyle + '">' +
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

    function openEastmoneyImportModal(onSuccess) {
        var old = document.getElementById('emImportOverlay');
        if (old) old.remove();
        var wrap = document.createElement('div');
        wrap.id = 'emImportOverlay';
        wrap.style.cssText = 'position:fixed;inset:0;z-index:1200;background:rgba(15,23,42,.5);display:flex;align-items:center;justify-content:center;padding:16px';
        wrap.innerHTML =
            '<div style="background:#fff;border-radius:12px;width:680px;max-width:96vw;max-height:88vh;overflow:auto;padding:18px 20px;box-shadow:0 20px 50px rgba(15,23,42,.25);font-size:13px;color:#0f172a">' +
            '<div style="display:flex;justify-content:space-between;align-items:center;margin-bottom:8px">' +
            '<h3 style="margin:0;font-size:16px">📥 一键导入东财成交 / 持仓表（自动去重防重复记账）</h3>' +
            '<button type="button" id="emImpClose" style="border:1px solid #cbd5e1;background:#fff;border-radius:6px;padding:3px 9px;cursor:pointer">✕</button>' +
            '</div>' +
            '<p style="margin:0 0 10px;font-size:12px;color:#475569">支持直接上传东财「当日成交 / 历史成交 / 资金持仓」导出的 CSV/TXT/XLS/XLSX，或直接复制表格粘贴到下方。先预览核对无重复后再写入「我的实盘持仓」，绝不触发真实下单。</p>' +
            '<div style="display:flex;gap:8px;align-items:center;flex-wrap:wrap;margin-bottom:8px">' +
            '<input type="file" id="emImpFile" accept=".csv,.txt,.xls,.xlsx,.tsv" style="font-size:12px">' +
            '<span id="emImpFileHint" style="font-size:11.5px;color:#64748b">或直接粘贴在下方文本框</span>' +
            '</div>' +
            '<textarea id="emImpText" rows="5" placeholder="可直接粘贴东财当日成交表（含表头：成交时间 证券代码 证券名称 委托方向 成交数量 成交价格 成交金额 成交编号）" style="width:100%;box-sizing:border-box;padding:8px;border:1px solid #cbd5e1;border-radius:8px;font-family:ui-monospace,monospace;font-size:12px"></textarea>' +
            '<div style="display:flex;gap:8px;justify-content:flex-end;margin-top:10px">' +
            '<button type="button" id="emImpPreviewBtn" style="padding:7px 14px;border:1px solid #2563eb;border-radius:8px;background:#eff6ff;color:#1d4ed8;font-weight:600;cursor:pointer">🔍 解析并预览</button>' +
            '<button type="button" id="emImpApplyBtn" disabled style="padding:7px 14px;border:none;border-radius:8px;background:#0f766e;color:#fff;font-weight:600;cursor:pointer;opacity:.5">✅ 确认导入并同步持仓</button>' +
            '</div>' +
            '<div id="emImpOut" style="margin-top:10px;font-size:12px"></div>' +
            '</div>';
        document.body.appendChild(wrap);
        var closeModal = function () { wrap.remove(); };
        wrap.addEventListener('click', function (e) { if (e.target === wrap) closeModal(); });
        wrap.querySelector('#emImpClose').addEventListener('click', closeModal);

        var fileEl = wrap.querySelector('#emImpFile');
        var textEl = wrap.querySelector('#emImpText');
        var outEl = wrap.querySelector('#emImpOut');
        var prevBtn = wrap.querySelector('#emImpPreviewBtn');
        var applyBtn = wrap.querySelector('#emImpApplyBtn');
        var pendingBody = null;
        var pendingName = '';

        function resolvePayload() {
            if (fileEl && fileEl.files && fileEl.files[0]) {
                return { body: fileEl.files[0], filename: fileEl.files[0].name || 'statement.csv' };
            }
            var txt = (textEl && textEl.value || '').trim();
            if (!txt) return null;
            return { body: new Blob([txt], { type: 'text/plain;charset=utf-8' }), filename: 'paste.txt' };
        }

        prevBtn.addEventListener('click', function () {
            var pl = resolvePayload();
            if (!pl) { outEl.innerHTML = '<div style="color:#b91c1c">请先选择导出文件或粘贴成交内容。</div>'; return; }
            pendingBody = pl.body; pendingName = pl.filename;
            prevBtn.disabled = true; prevBtn.textContent = '解析中…';
            outEl.innerHTML = '<div style="color:#2563eb">正在解析并比对已导入记录…</div>';
            fetch('/api/portfolio/import-statement?preview=true&filename=' + encodeURIComponent(pendingName), {
                method: 'POST', headers: { 'Content-Type': 'application/octet-stream' }, body: pendingBody
            }).then(function (r) { return r.json(); }).then(function (d) {
                prevBtn.disabled = false; prevBtn.textContent = '🔍 解析并预览';
                if (!d || d.status !== 'ok') {
                    applyBtn.disabled = true; applyBtn.style.opacity = '.5';
                    outEl.innerHTML = '<div style="color:#b91c1c;background:#fef2f2;padding:8px 10px;border-radius:8px">解析失败：' + esc((d && d.error) || '格式不识别') + '</div>';
                    return;
                }
                var rows = Array.isArray(d.rows) ? d.rows : [];
                var isTrades = d.mode === 'trades';
                var tbl = '<div style="margin-bottom:6px;font-weight:600;color:#0f766e">' + esc(d.message || '') + '</div>' +
                    '<div style="max-height:220px;overflow:auto;border:1px solid #e2e8f0;border-radius:8px"><table style="width:100%;border-collapse:collapse;font-size:11.5px"><thead><tr style="background:#f8fafc">' +
                    (isTrades
                        ? '<th style="padding:5px 6px;text-align:left">日期时间</th><th style="padding:5px 6px;text-align:left">股票</th><th style="padding:5px 6px;text-align:left">方向</th><th style="padding:5px 6px;text-align:right">价格</th><th style="padding:5px 6px;text-align:right">股数</th><th style="padding:5px 6px;text-align:left">成交编号</th><th style="padding:5px 6px;text-align:left">状态</th>'
                        : '<th style="padding:5px 6px;text-align:left">股票</th><th style="padding:5px 6px;text-align:right">持仓股数</th><th style="padding:5px 6px;text-align:right">成本价</th>') +
                    '</tr></thead><tbody>' +
                    rows.map(function (r) {
                        var muted = r.duplicate ? 'opacity:.5;background:#f8fafc' : '';
                        if (isTrades) {
                            var sideTxt = r.trans_type === 'buy' ? '<b style="color:#dc2626">买入</b>' : '<b style="color:#16a34a">卖出</b>';
                            var stTxt = r.duplicate ? '<span style="color:#64748b">已导入跳过</span>' : '<span style="color:#15803d;font-weight:600">待写入</span>';
                            return '<tr style="border-top:1px solid #f1f5f9;' + muted + '"><td style="padding:4px 6px">' + esc(r.trans_date + ' ' + (r.trans_time || '')) + '</td><td style="padding:4px 6px">' + esc(r.stock_code + ' ' + (r.short_name || '')) + '</td><td style="padding:4px 6px">' + sideTxt + '</td><td style="padding:4px 6px;text-align:right">' + fmtNum(r.price, 3) + '</td><td style="padding:4px 6px;text-align:right">' + esc(r.shares) + '</td><td style="padding:4px 6px;font-family:monospace">' + esc(r.deal_id || '—') + '</td><td style="padding:4px 6px">' + stTxt + '</td></tr>';
                        }
                        return '<tr style="border-top:1px solid #f1f5f9"><td style="padding:4px 6px">' + esc(r.stock_code + ' ' + (r.short_name || '')) + '</td><td style="padding:4px 6px;text-align:right">' + esc(r.shares) + '</td><td style="padding:4px 6px;text-align:right">' + fmtNum(r.cost_price, 4) + '</td></tr>';
                    }).join('') + '</tbody></table></div>';
                outEl.innerHTML = tbl;
                var canApply = Number(d.new_count || 0) > 0;
                applyBtn.disabled = !canApply;
                applyBtn.style.opacity = canApply ? '1' : '.5';
            }).catch(function (err) {
                prevBtn.disabled = false; prevBtn.textContent = '🔍 解析并预览';
                outEl.innerHTML = '<div style="color:#b91c1c">请求失败：' + esc(err && err.message || err) + '</div>';
            });
        });

        applyBtn.addEventListener('click', function () {
            if (!pendingBody) return;
            applyBtn.disabled = true; applyBtn.textContent = '导入中…';
            fetch('/api/portfolio/import-statement?filename=' + encodeURIComponent(pendingName), {
                method: 'POST', headers: { 'Content-Type': 'application/octet-stream' }, body: pendingBody
            }).then(function (r) { return r.json(); }).then(function (d) {
                if (d && d.status === 'ok') {
                    outEl.innerHTML = '<div style="color:#15803d;background:#f0fdf4;border:1px solid #86efac;padding:8px 10px;border-radius:8px;font-weight:600">✅ ' + esc(d.message || '导入成功') + '</div>';
                    applyBtn.textContent = '已完成';
                    setTimeout(function () { closeModal(); if (typeof onSuccess === 'function') onSuccess(d); }, 700);
                } else {
                    applyBtn.disabled = false; applyBtn.textContent = '✅ 确认导入并同步持仓';
                    outEl.innerHTML = '<div style="color:#b91c1c;background:#fef2f2;padding:8px 10px;border-radius:8px">导入失败：' + esc((d && d.error) || '未知错误') + '</div>';
                }
            }).catch(function (err) {
                applyBtn.disabled = false; applyBtn.textContent = '✅ 确认导入并同步持仓';
                outEl.innerHTML = '<div style="color:#b91c1c">请求失败：' + esc(err && err.message || err) + '</div>';
            });
        });
    }

    global.openEastmoneyImportModal = openEastmoneyImportModal;
    global.SoloCockpit = {
        mountBacktestScorecard: function (container) {
            if (!container) return;
            var old = container.querySelector('#sc2yBacktestCard');
            if (old) old.remove();
            fetch('/api/strategy-center/solo-cockpit', { cache: 'no-store' })
                .then(function (r) { return r.json(); })
                .then(function (d) {
                    if (!d || !d.backtest_scorecard) return;
                    if (container.querySelector('#sc2yBacktestCard')) return;
                    var wrap = document.createElement('div');
                    wrap.innerHTML = renderBacktestCardHtml(d.backtest_scorecard);
                    if (wrap.firstChild) container.insertBefore(wrap.firstChild, container.firstChild);
                }).catch(function () {});
        },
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
