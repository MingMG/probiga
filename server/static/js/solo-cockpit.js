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
        var rl = st.risk_limits || {}, acc = st.account || {}, unresolved = st.unresolved_orders || [];
        var orders = unresolved.concat((st.orders_today || []).filter(function (o) {
            return !unresolved.some(function (pending) { return pending.order_uid === o.order_uid; });
        }));
        var switchBtnStyle = on
            ? 'padding:7px 14px;border:none;border-radius:8px;background:#dc2626;color:#fff;font-weight:700;cursor:pointer;font-size:12.5px'
            : 'padding:7px 14px;border:1px solid #475569;border-radius:8px;background:#0f172a;color:#f8fafc;font-weight:700;cursor:pointer;font-size:12.5px';
        var h = '<div style="display:flex;justify-content:space-between;align-items:center;flex-wrap:wrap;gap:10px;margin-bottom:10px">' +
            '<div><div style="font-size:11px;color:#64748b;font-weight:600">🏦 国金证券 QMT 实盘总控台（网页一键开关 + 硬风控熔断）</div>' +
            '<div style="display:flex;align-items:center;gap:8px;flex-wrap:wrap;margin-top:4px">' +
            badge(on ? '🔥 国金实盘总开关：已开启' : '🔒 国金实盘总开关：已关闭（模拟/只读）', on ? 'danger' : 'safe') +
            badge('🖐️ 执行模式：半自动确认', 'neutral') +
            badge(st.bridge_online ? '🟢 本机国金QMT已连接' : '⚪ 本机国金QMT未运行', st.bridge_online ? 'safe' : 'neutral') +
            (st.account_mask ? '<span style="font-size:12px;color:#475569">账号 ' + esc(st.account_mask) + '</span>' : '') +
            '</div></div>' +
            '<div style="display:flex;align-items:center;gap:8px;flex-wrap:wrap">' +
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
                        ' <b>' + esc(t.stock_code + ' ' + t.stock_name) + '</b> · 建议 ¥' + fmtNum(t.suggested_price, 3) + ' × ' + esc(t.suggested_qty) + '股' +
                        ' <span style="color:#7c2d12">｜' + esc(t.reason || '') + '</span></div>' +
                        '<div style="display:flex;gap:6px">' +
                        '<button type="button" data-sc-trig-confirm="' + esc(t.trigger_uid) + '" data-sc-trig-summary="' + esc((isSell ? '卖出 ' : '买入 ') + t.stock_code + ' ' + t.stock_name + ' | 限价 ¥' + fmtNum(t.suggested_price, 3) + ' × ' + t.suggested_qty + ' 股 | 触发时间 ' + (t.created_at || '未知') + ' | 理由：' + (t.reason || '')) + '" style="padding:3px 9px;border:none;border-radius:6px;background:#dc2626;color:#fff;font-weight:700;cursor:pointer;font-size:11.5px">✅ 一键确认报送</button>' +
                        '<button type="button" data-sc-trig-dismiss="' + esc(t.trigger_uid) + '" style="padding:3px 8px;border:1px solid #cbd5e1;border-radius:6px;background:#fff;color:#475569;cursor:pointer;font-size:11.5px">忽略</button>' +
                        '</div></div>';
                }).join('') + '</div>';
        }

        if (orders.length) {
            h += '<div style="overflow-x:auto"><table style="width:100%;border-collapse:collapse;font-size:12px"><thead><tr style="border-bottom:1px solid #e2e8f0;color:#64748b">' +
                '<th style="text-align:left;padding:4px">时间</th><th style="text-align:left;padding:4px">方向/标的</th><th style="text-align:left;padding:4px">价格×股数</th><th style="text-align:left;padding:4px">状态/回执</th><th style="text-align:left;padding:4px">操作</th></tr></thead><tbody>' +
                orders.slice(0, 8).map(function (o) {
                    var tone = o.status === 'SUBMITTED' || o.status === 'FILLED' ? 'safe' : (o.status === 'AWAITING_RECHECK' ? 'warning' : 'danger');
                    return '<tr style="border-bottom:1px solid #f1f5f9"><td style="padding:4px">' + esc(String(o.created_at || '').slice(5, 19)) + '</td>' +
                        '<td style="padding:4px"><b>' + esc(o.side === 'BUY' ? '买' : '卖') + ' ' + esc(o.stock_code + ' ' + o.stock_name) + '</b></td>' +
                        '<td style="padding:4px">¥' + fmtNum(o.limit_price, 3) + ' × ' + esc(o.quantity) + ' (¥' + fmtNum(o.est_amount, 0) + ')</td>' +
                        '<td style="padding:4px">' + badge(o.status, tone) + ' <span style="color:#475569">' + esc(o.broker_msg || '') + '</span></td>' +
                        '<td style="padding:4px">' + (o.status === 'AWAITING_RECHECK' ? '<button type="button" data-sc-cancel-uid="' + esc(o.order_uid) + '" style="padding:2px 8px;border:1px solid #ef4444;border-radius:4px;background:#fff;color:#dc2626;cursor:pointer;font-size:11px">撤单</button>' : '—') + '</td></tr>';
                }).join('') + '</tbody></table></div>';
        }
        box.innerHTML = h;

        var swBtn = box.querySelector('#scLiveSwitchBtn');
        if (swBtn) {
            swBtn.addEventListener('click', function () {
                var target = !on;
                if (target && !window.confirm('确认开启【国金证券实盘总开关】？\n开启后仍须你逐笔确认，由已解锁的同账户 QMT 桥接复核后才会报送真实委托。')) {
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
                var summary = '账户 ' + (st.account_mask || '未知') + ' | ' + (btn.getAttribute('data-sc-trig-summary') || uid);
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
        var det = box.closest && box.closest('details');
        if (det) det.open = true;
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
        var accountRef = liveBrokerState.account_ref;
        var accountMask = liveBrokerState.account_mask;
        if (!accountRef || !accountMask) {
            window.alert('缺少实盘账户绑定，请刷新账户后再核对');
            return;
        }
        var confirmationId = Array.from(crypto.getRandomValues(new Uint8Array(16)), function (v) {
            return v.toString(16).padStart(2, '0');
        }).join('');
        var planQty = parseInt(suggestedShares || '0', 10);
        var defaultQty = (planQty >= 100 && planQty % 100 === 0)
            ? planQty
            : (side === 'BUY' ? Math.max(100, Math.floor((10000 / Math.max(px, 1)) / 100) * 100) : 100);
        box.style.display = 'block';
        box.innerHTML = '<div style="display:flex;justify-content:space-between;align-items:center;flex-wrap:wrap;gap:8px">' +
            '<div><b>' + (side === 'BUY' ? '🔴 国金实盘买入确认' : '🟢 国金实盘卖出确认') + '：' + esc(code + ' ' + name + ' · 账户 ' + accountMask) + '</b></div>' +
            '<div style="display:flex;align-items:center;gap:6px;flex-wrap:wrap">' +
            '限价¥<input id="scOrdPx" type="number" step="0.001" value="' + px.toFixed(3) + '" style="width:74px;padding:3px 6px;border:1px solid #cbd5e1;border-radius:4px">' +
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
            var qt = Number((box.querySelector('#scOrdQty') || {}).value || 0);
            subBtn.disabled = true;
            fetch('/api/live-broker/order', {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify({ account_ref: accountRef, confirmation_id: confirmationId, stock_code: code, stock_name: name, side: side, quantity: qt, limit_price: lp, price_type: 'LIMIT', source_track: track || 'COCKPIT' })
            }).then(function (r) { return r.json(); }).then(function (d) {
                subBtn.disabled = !!(d && d.accepted);
                if (d && d.accepted) {
                    msgEl.innerHTML = '<span style="color:#15803d;font-weight:600">✅ ' + esc(d.message) + '</span>';
                    loadLiveBrokerCard(rootEl);
                } else {
                    msgEl.innerHTML = '<span style="color:#b91c1c;font-weight:600">⛔ 风控拦截：' + esc((d && d.message) || '提交失败') + '</span>';
                }
            }).catch(function () {
                msgEl.innerHTML = '<span style="color:#b91c1c">未收到确认结果，请先核对委托记录，勿重复报送</span>';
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
                '</ul>' +
                '<div style="margin-top:8px;padding-top:8px;border-top:1px dashed #cbd5e1">' +
                '<button type="button" id="scDiagAiBtn" style="padding:4px 10px;border:1px solid #c4b5fd;border-radius:6px;background:#faf5ff;color:#6d28d9;font-weight:700;cursor:pointer;font-size:12px">🧠 AI 深度诊股（Gemini Hydrogen）</button>' +
                '<div id="scDiagAiOut" style="margin-top:6px;font-size:12px;line-height:1.6;color:#1e293b"></div>' +
                '</div></div>';
            var aiBtn = out.querySelector('#scDiagAiBtn');
            if (aiBtn) {
                aiBtn.addEventListener('click', function () {
                    aiBtn.disabled = true;
                    aiBtn.textContent = '⏳ AI 深度研判中…';
                    var aiOut = out.querySelector('#scDiagAiOut');
                    var aiUrl = '/api/strategy-center/stock-diagnosis/' + encodeURIComponent(clean) + '?with_ai=true' +
                        (currentTradeDate ? '&trade_date=' + encodeURIComponent(currentTradeDate) : '');
                    fetch(aiUrl, { cache: 'no-store' }).then(function (r) { return r.json(); }).then(function (ad) {
                        aiBtn.disabled = false;
                        aiBtn.textContent = '🧠 刷新 AI 深度诊股';
                        var av = ad && ad.ai_verdict;
                        if (aiOut) {
                            aiOut.innerHTML = (av && av.text)
                                ? ('<div style="background:#faf5ff;border:1px solid #e9d5ff;border-radius:8px;padding:8px 10px">' +
                                    '<div style="font-size:11px;color:#6d28d9;font-weight:700;margin-bottom:3px">🧠 ' + esc(av.model || 'AI') + ' 实战点评</div>' +
                                    String(av.text).split(/\n+/).filter(function (l) { return l.trim(); }).map(function (ln) { return '<div>' + esc(ln) + '</div>'; }).join('') +
                                    '</div>')
                                : ('<div style="color:#b91c1c">AI 诊股暂不可用：' + esc((av && av.note) || '请稍后重试') + '</div>');
                        }
                    }).catch(function () {
                        aiBtn.disabled = false;
                        aiBtn.textContent = '❌ 重试 AI 深度诊股';
                    });
                });
            }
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

        var ut = data.unified_truth || {};
        var mt = ut.market_truth || {};
        var mtGate = mt.no_trade_gate || {};
        var handoffs = data.holding_handoffs || [];
        var closeTd = String(data.close_trade_date || mt.close_trade_date || currentTradeDate || '');
        var appTd = String(data.applicable_trade_date || mt.applicable_trade_date || '');
        var dateSpanText = '收盘 ' + (closeTd || '—') + (appTd ? (' → 适用 ' + appTd) : '');
        var effCapPct = data.effective_position_cap_pct != null ? data.effective_position_cap_pct : mtGate.position_cap_pct;
        var pulse = data.live_intraday_pulse || {};
        var verDec = (data.verified_strategy_version && data.decision && data.decision.headline) ? data.decision : null;
        var mt20 = mk.market_trend_20d || {};
        var verVer = data.verified_strategy_version || '';
        var radar = data.mainline_radar || {};
        var etfWallet = data.etf_trend_wallet || {};
        var upl = data.unified_paper_ledger || shd.unified_paper_ledger || {};
        var triNav = upl.tri_wallet_summary || {};
        var copilot = data.ai_copilot || {};

        // =========================================================================
        // BLOCK 1: ONE UNIFIED MASTER SWITCH BANNER + LIVE AI TRADING COPILOT
        // (Zero conflicting double banners! Intraday live pulse takes precedence seamlessly.)
        // =========================================================================
        if (pulse && pulse.active) {
            var pm = pulse.metrics || {};
            var pTone = pulse.tone || 'neutral';
            var pStyle = pulse.diverged_from_plan
                ? 'background:linear-gradient(90deg,#fff7ed,#fefce8);border:2px solid #ea580c;color:#9a3412'
                : (pTone === 'danger'
                    ? 'background:#fef2f2;border:2px solid #dc2626;color:#991b1b'
                    : (pTone === 'bull' || pTone === 'safe'
                        ? 'background:#f0fdf4;border:2px solid #16a34a;color:#166534'
                        : 'background:#f8fafc;border:1.5px solid #64748b;color:#1e293b'));
            var pBench = (pulse.benchmarks || []).slice(0, 5).map(function (b) {
                return '<span style="padding:2px 7px;border-radius:6px;background:rgba(255,255,255,.88);border:1px solid rgba(15,23,42,.12);font-size:11.5px">' + esc(b.name) + ' ' + fmtPct(b.change_pct) + '</span>';
            }).join(' ');
            var pSecs = (pulse.top_sectors || []).slice(0, 4).map(function (s) {
                var isRad = ((pulse.radar_live || {}).ignited_industries || []).indexOf(s.name) >= 0;
                return '<span style="padding:2px 7px;border-radius:6px;font-size:11.5px;' + (isRad ? 'background:#ffedd5;border:1px solid #fb923c;font-weight:700;color:#9a3412' : 'background:rgba(255,255,255,.88);border:1px solid rgba(15,23,42,.12);color:#334155') + '">' + (isRad ? '📡 ' : '') + esc(s.name) + ' ' + fmtPct(s.return_pct) + ' (' + fmtNum(s.breadth_pct, 0) + '%红)</span>';
            }).join(' ');
            var volTxt = pm.est_full_day_amount_yi
                ? ('实时成交 <b>' + fmtNum(pm.live_amount_yi, 0) + '亿</b> · 预估全天 <b>' + fmtNum(pm.est_full_day_amount_yi / 10000, 2) + '万亿</b>' + (pm.amount_vs_prev_pct != null ? '（较昨 <b>' + (pm.amount_vs_prev_pct >= 0 ? '+' : '') + fmtNum(pm.amount_vs_prev_pct, 0) + '%</b>）' : ''))
                : ('实时成交 <b>' + fmtNum(pm.live_amount_yi, 0) + '亿</b>');
            html += '<section style="border-radius:12px;padding:14px 18px;margin-bottom:12px;' + pStyle + '">' +
                '<div style="display:flex;justify-content:space-between;align-items:center;flex-wrap:wrap;gap:8px">' +
                '<div style="font-size:17px;font-weight:800">⚡ ' + esc(pulse.regime_label || '盘中实时总开关') + '</div>' +
                '<div style="font-size:11.5px;opacity:.92">实盘 ' + esc(pulse.trade_date || '') + ' <b>' + esc(String(pulse.observed_at || '').slice(11, 16)) + '</b> · 红盘 <b>' + fmtNum(pm.up_pct, 1) + '%</b>（低点 ' + fmtNum(pm.min_up_pct, 1) + '%） · 中位数 <b>' + fmtPct(pm.median_pct) + '</b> · ' + volTxt + '</div>' +
                '</div>' +
                '<div style="font-size:13px;margin-top:6px;line-height:1.5">' + esc(pulse.headline || '') + '</div>' +
                (pBench ? '<div style="display:flex;flex-wrap:wrap;gap:6px;margin-top:6px"><span style="font-size:11.5px;font-weight:700;align-self:center">指数：</span>' + pBench + '</div>' : '') +
                (pSecs ? '<div style="display:flex;flex-wrap:wrap;gap:6px;margin-top:6px"><span style="font-size:11.5px;font-weight:700;align-self:center">领涨：</span>' + pSecs + '</div>' : '') +
                '<div style="font-size:11.5px;margin-top:7px;opacity:.85">盘后基线（' + esc(dateSpanText) + '）：' + esc((verDec && verDec.headline) || mk.headline || '—') + ' · 策略引擎 <code>' + esc(verVer || 'asymmetric-s4') + '</code></div>' +
                '</section>';
        } else {
            var bLight = verDec ? verDec.light : mtGate.light;
            var bNoTrade = verDec ? (verDec.status !== 'TRADE') : !!mtGate.no_trade;
            var isRed = bLight === 'RED' || (!verDec && bNoTrade);
            var isYellow = !isRed && (bLight === 'YELLOW' || bNoTrade);
            var bannerBg = isRed ? 'background:#fef2f2;border:2px solid #dc2626;color:#991b1b' : (isYellow ? 'background:#fffbeb;border:2px solid #f59e0b;color:#92400e' : 'background:#f0fdf4;border:2px solid #16a34a;color:#166534');
            var bHead = verDec ? verDec.headline : (mtGate.headline || mk.headline || '市场研判已同步');
            var bRegime = verDec ? (verDec.regime_label || mk.cycle || '待机') : (mk.cycle || '—');
            var bReasons = verDec ? (verDec.reasons || []) : (mtGate.reasons || []);
            var etfHdrTag = (etfWallet && etfWallet.status === 'READY') ? ' + ETF底仓 <b>' + esc(etfWallet.cap_pct || 30) + '%</b>' : ' · <b>5万纯股最多2只</b>';
            html += '<section style="border-radius:12px;padding:14px 18px;margin-bottom:12px;' + bannerBg + '">' +
                '<div style="display:flex;justify-content:space-between;align-items:center;flex-wrap:wrap;gap:8px">' +
                '<div style="font-size:17px;font-weight:800">' + esc(bHead) + '</div>' +
                '<div style="font-size:11.5px;opacity:.92">' + esc(dateSpanText) + ' · 状态 <b>' + esc(bRegime) + '</b> · 股票上限 <b>≤' + esc(effCapPct) + '%</b>' + etfHdrTag + ' · <code>' + esc(verVer || 'planb-max2-5w') + '</code></div>' +
                '</div>' +
                '<div style="display:flex;flex-wrap:wrap;gap:14px;font-size:12px;margin-top:7px;opacity:.95">' +
                '<span>成交额 <b>' + fmtNum(mk.total_amount_yi, 0) + '亿</b></span>' +
                '<span>红盘率 <b>' + fmtNum(mk.breadth_pct, 1) + '%</b>（' + esc(mk.up_count) + '/' + esc(mk.down_count) + '）</span>' +
                '<span>涨停 <b style="color:#dc2626">' + esc(mk.limit_up) + '</b> / 跌停 <b style="color:#16a34a">' + esc(mk.limit_down) + '</b></span>' +
                (mt20.status === 'READY' && mt20.label ? '<span>' + (mt20.bear_gate_active ? '📉 ' : '📈 ') + esc(mt20.label) + '</span>' : '') +
                '</div>' +
                (bReasons.length ? '<div style="font-size:12px;margin-top:6px;opacity:.9">依据：' + esc(bReasons.join('；')) + '</div>' : '') +
                '</section>';
        }

        // Live AI Trading Copilot Card (Antigravity / Gemini / DeepSeek grounded synthesis)
        var _cpBadgeHtml = function (cp) {
            var src = String((cp && cp.source) || '').toLowerCase();
            var tm = String((cp && cp.generated_at) || '').slice(11, 16);
            if (src === 'antigravity' || src === 'gemini' || src === 'deepseek') {
                var lbl = src === 'antigravity' ? 'Antigravity AI 实时研判' : (src === 'deepseek' ? 'DeepSeek 实时研判' : 'Gemini 4 实时研判');
                return badge('🧠 ' + lbl + (tm ? ' · ' + tm : ''), 'safe');
            }
            return badge((cp && cp.refreshing_llm) ? '⚡ 数据速判（AI 后台生成中…）' : ('⚡ 数据速判' + (tm ? ' · ' + tm : '')), 'neutral');
        };
        var cpSrcTag = '<span id="scAiCopilotBadge">' + _cpBadgeHtml(copilot) + '</span>';
        var cpLines = String(copilot.text || '').split(/\n+/).filter(function (l) { return l.trim(); });
        html += '<section id="scAiCopilotCard" style="' + cardStyle + ';border-left:4px solid #2563eb;background:linear-gradient(90deg,#f8fbff,#ffffff);padding:13px 16px">' +
            '<div style="display:flex;justify-content:space-between;align-items:center;flex-wrap:wrap;gap:8px;margin-bottom:7px">' +
            '<div style="display:flex;align-items:center;gap:8px;flex-wrap:wrap"><b style="font-size:14.5px;color:#0f172a">🧠 活的 AI 交易参谋（结合盘面 / 主线 / 快讯 / 你的持仓）</b>' + cpSrcTag + '</div>' +
            '<button type="button" id="scRefreshCopilotBtn" style="padding:4px 10px;border:1px solid #2563eb;border-radius:6px;background:#eff6ff;color:#1d4ed8;font-weight:600;cursor:pointer;font-size:11.5px">🔄 刷新 AI 研判</button>' +
            '</div>' +
            '<div id="scAiCopilotBody" style="font-size:12.8px;color:#1e293b;line-height:1.65">' +
            (cpLines.length ? cpLines.map(function (ln) { return '<div style="margin-bottom:2px">' + esc(ln) + '</div>'; }).join('') : '<span style="color:#64748b">点击右上角按钮即时生成 AI 交易参谋研判。</span>') +
            '</div>' +
            '</section>';

        // =========================================================================
        // BLOCK 2: REAL HOLDINGS IRON DISCIPLINE (PROMOTED TO TOP OPERATION AREA)
        // =========================================================================
        html += '<section style="' + cardStyle + ';border-left:4px solid ' + ((hg.alert_count || 0) > 0 ? '#dc2626' : '#0f766e') + '">' +
            '<div style="display:flex;justify-content:space-between;align-items:center;flex-wrap:wrap;gap:8px;margin-bottom:8px">' +
            '<div><div style="font-size:11px;color:#64748b;font-weight:600">① 我的实盘持仓铁纪律（铁底线 -5% 止损 · 赚 +7.5% 先卖一半提保本 · 余仓沿 MA5/MA10 拿主升 · 严禁浮亏补仓死扛）</div>' +
            '<h3 style="margin:2px 0 0;font-size:16px">当前实盘 ' + esc(holdings.length) + ' 只 · 危险预警 <span style="color:' + ((hg.alert_count || 0) > 0 ? '#dc2626' : '#16a34a') + '">' + esc(hg.alert_count || 0) + '</span> 只</h3></div>' +
            '<div style="display:flex;gap:8px;flex-wrap:wrap">' +
            '<button type="button" id="scImportEmBtn" style="padding:6px 12px;border:1px solid #0f766e;border-radius:8px;background:#f0fdfa;color:#0f766e;font-weight:600;cursor:pointer;font-size:12px">📥 导入东财成交/持仓</button>' +
            '<button type="button" id="scPushWecomBtn" style="padding:6px 12px;border:1px solid #2563eb;border-radius:8px;background:#eff6ff;color:#1d4ed8;font-weight:600;cursor:pointer;font-size:12px">📲 推送持仓预警到企微</button>' +
            '</div></div>';
        if (holdings.length) {
            html += '<div style="overflow-x:auto"><table style="width:100%;border-collapse:collapse"><thead><tr>' +
                '<th style="' + thStyle + '">股票 / 来源</th><th style="' + thStyle + '">现价 / 今日</th><th style="' + thStyle + '">成本 / 浮盈</th><th style="' + thStyle + '">主力资金（5档）</th><th style="' + thStyle + '">MA5 / MA10 / MA20</th><th style="' + thStyle + '">风控状态</th><th style="' + thStyle + '">明确处理动作</th>' +
                '</tr></thead><tbody>' +
                holdings.map(function (h) {
                    var srcLabel = h.source === 'USER_MAIN_PORTFOLIO' ? '💼 主账户' : (h.source === 'GUOJIN_REAL' ? '🏦 国金实盘' : '真实持仓');
                    var mvTxt = h.market_value ? (' · ¥' + fmtNum(h.market_value, 0)) : '';
                    var dnH = h.drive_nature || null;
                    var dnBadgeH = (dnH && dnH.label) ? (' <span title="' + esc(dnH.reason || '') + '">' + badge(dnH.label, dnH.tone || 'neutral') + '</span>') : '';
                    return '<tr><td style="' + tdStyle + '">' + stockLink(h.stock_code, h.stock_name) + dnBadgeH + '<br><span style="font-size:11px;color:#64748b">' + esc(srcLabel) + (h.qty ? ' · ' + h.qty + '股' : '') + mvTxt + '</span>' +
                        ' <button type="button" data-sc-order-side="SELL" data-sc-order-code="' + esc(h.stock_code) + '" data-sc-order-name="' + esc(h.stock_name) + '" data-sc-order-px="' + fmtNum(h.close, 2) + '" data-sc-order-track="HOLDING_SELL" style="margin-left:4px;padding:1px 6px;border:1px solid #16a34a;border-radius:4px;background:#f0fdf4;color:#15803d;cursor:pointer;font-size:10.5px">实盘卖</button></td>' +
                        '<td style="' + tdStyle + '"><b>' + fmtNum(h.close, h.close && h.close < 5 ? 3 : 2) + '</b><br>' + fmtPct(h.change_pct) + '</td>' +
                        '<td style="' + tdStyle + '">' + (h.cost_price ? fmtNum(h.cost_price, h.cost_price < 5 ? 3 : 2) + '<br>' + fmtPct(h.pnl_pct) : '—') + '</td>' +
                        '<td style="' + tdStyle + '">' + fmtCapitalFlowBlock(h.capital_flow_breakdown) + '</td>' +
                        '<td style="' + tdStyle + '"><span style="color:#334155">' + fmtNum(h.ma5, h.close && h.close < 5 ? 3 : 2) + ' / ' + fmtNum(h.ma10, h.close && h.close < 5 ? 3 : 2) + ' / ' + fmtNum(h.ma20, h.close && h.close < 5 ? 3 : 2) + '</span></td>' +
                        '<td style="' + tdStyle + '">' + badge(h.label, h.severity) + '</td>' +
                        '<td style="' + tdStyle + ';max-width:300px">' + esc(h.action) + '</td></tr>';
                }).join('') + '</tbody></table></div>';
        } else {
            html += '<div style="font-size:13px;color:#64748b">当前暂无实盘持仓记录；可点击右上角「导入东财成交/持仓」一键同步。</div>';
        }
        if (handoffs.length) {
            html += '<div style="margin-top:8px;background:#fff7ed;border:1px solid #fdba74;border-radius:8px;padding:7px 10px;font-size:12px;color:#9a3412"><b>🔄 持仓交接提醒：</b>' +
                handoffs.map(function (hf) { return esc(hf.stock_code + ' ' + hf.stock_name + '[' + hf.rule + ']: ' + hf.action); }).join(' ｜ ') + '</div>';
        }
        html += '</section>';

        // =========================================================================
        // BLOCK 3: ONE UNIFIED ACTIONABLE STOCK POOL (ADAPTIVE-V2) + 30% ETF + RADAR + DIAGNOSIS
        // =========================================================================
        var unifiedPicks = [];
        var seenPoolCodes = {};
        dragons.concat(pullbacks).forEach(function (x) {
            if (!x || !x.stock_code || seenPoolCodes[x.stock_code]) return;
            seenPoolCodes[x.stock_code] = true;
            unifiedPicks.push(x);
        });
        var liveRadarWatches = (pulse && pulse.active && Array.isArray(pulse.watch_candidates)) ? pulse.watch_candidates : [];
        var sTierPicks = unifiedPicks.filter(function (x) {
            var vp0 = x.verified_plan || {};
            var sk0 = vp0.strategy_key || x.strategy_key || '';
            return (vp0.action_tier || x.action_tier) === 'S' || sk0 === 'domestic_mainline' || sk0 === 'icepoint' || sk0 === 'resonance';
        });
        var aTierPicks = unifiedPicks.filter(function (x) {
            var vp0 = x.verified_plan || {};
            var sk0 = vp0.strategy_key || x.strategy_key || '';
            return (vp0.action_tier || x.action_tier) === 'A' || sk0 === 'first_dip';
        });
        var tierBannerHtml = '';
        if (sTierPicks.length) {
            var sNames = sTierPicks.map(function (x) { return esc(x.stock_name || x.stock_code) + '(' + esc(x.stock_code) + ')'; }).join('、');
            tierBannerHtml += '<div style="background:linear-gradient(90deg,#fef2f2,#fff1f2);border:2px solid #dc2626;border-radius:10px;padding:10px 14px;margin-bottom:10px;color:#991b1b">' +
                '<div style="font-size:14.5px;font-weight:800">🔥 S级重拳出击触发（单笔 ≤3.0万 · 60% 仓位）：' + sNames + '</div>' +
                '<div style="font-size:12px;margin-top:3px;color:#7f1d1d">已通过「5日主力净流入≥8% + 1分钟主动领涨」紫光级严筛；次日 09:26 全市场红开 50%~85% 确认后重拳介入，-5%硬止损 / +7.5%卖一半提保本 / 余仓沿MA5→MA10拿主升。</div>' +
                '</div>';
        }
        if (aTierPicks.length) {
            var aNames = aTierPicks.map(function (x) { return esc(x.stock_name || x.stock_code) + '(' + esc(x.stock_code) + ')'; }).join('、');
            tierBannerHtml += '<div style="background:#fffbeb;border:1.5px solid #f59e0b;border-radius:10px;padding:9px 13px;margin-bottom:10px;color:#92400e">' +
                '<div style="font-size:13.5px;font-weight:800">⚡ A级小仓解痒 · 首阴低吸（单笔 ≤1.0万 · 20% 仓位 · 严禁亏损补仓）：' + aNames + '</div>' +
                '<div style="font-size:12px;margin-top:3px;color:#78350f">昨涨停缩量收阴站稳5日线（情绪门：跌停≤15且昨涨停均涨≥+1.5%）；次日 09:26 平/低开 -3%~+1% 轻仓试错，-4%硬止损 / +7%止盈 / T+1 10:30水下破均价弱切 / T+2 14:50未封板清仓。</div>' +
                '</div>';
        }
        html += '<section style="' + cardStyle + '">' +
            '<div style="display:flex;justify-content:space-between;align-items:center;flex-wrap:wrap;gap:8px;margin-bottom:8px">' +
            '<div><div style="font-size:11px;color:#64748b;font-weight:600">② 唯一可执行选股池 · 5万纯股双轨（最多 2 只 · 🔥 S级重拳≤60%=3万 ＋ ⚡ A级首阴低吸≤20%=1万 · 严禁亏损补仓）</div>' +
            '<h3 style="margin:2px 0 0;font-size:16px">当前主池 ' + esc(unifiedPicks.length) + ' 只' + (sTierPicks.length ? '（🔥 S级 ' + esc(sTierPicks.length) + ' 只）' : '') + (aTierPicks.length ? '（⚡ A级 ' + esc(aTierPicks.length) + ' 只）' : '') + (liveRadarWatches.length ? ' · 盘中雷达点火观察 ' + esc(liveRadarWatches.length) + ' 只' : '') + '</h3></div>' +
            '<div style="display:flex;align-items:center;gap:8px;flex-wrap:wrap">' +
            (lmBlocked.length ? badge('⚠️ 公告提醒 ' + lmBlocked.length + ' 只', 'warning') : badge('🟢 公告 0 踩雷', 'safe')) +
            '<button type="button" onclick="switchTab(\'early-briefing\')" style="padding:4px 9px;border:1px solid #cbd5e1;border-radius:6px;background:#fff;cursor:pointer;font-size:11.5px">🌅 早报</button>' +
            '<button type="button" onclick="switchTab(\'review\')" style="padding:4px 9px;border:1px solid #cbd5e1;border-radius:6px;background:#fff;cursor:pointer;font-size:11.5px">📚 复盘</button>' +
            '<button type="button" onclick="switchTab(\'intraday-flow\')" style="padding:4px 9px;border:1px solid #cbd5e1;border-radius:6px;background:#fff;cursor:pointer;font-size:11.5px">🌊 分时轮动</button>' +
            '</div></div>' +
            tierBannerHtml +
            (lmBlocked.length ? '<div style="background:#fffbeb;border:1px solid #fde68a;border-radius:8px;padding:7px 10px;font-size:12px;color:#92400e;margin-bottom:10px"><b>⚠️ 公告/资金面提醒：</b>' +
                lmBlocked.map(function (b) { return esc(b.stock_code + ' ' + b.stock_name) + '（' + esc((b.reasons || []).join('；')) + '）'; }).join(' ｜ ') + '</div>' : '') +
            '<div style="overflow-x:auto"><table style="width:100%;border-collapse:collapse"><thead><tr>' +
            '<th style="' + thStyle + '">股票 / 档位 / 行业</th><th style="' + thStyle + '">现价 / 涨跌 / 成交</th><th style="' + thStyle + '">主力资金（5档）</th><th style="' + thStyle + '">5万建议仓位</th><th style="' + thStyle + '">09:26 确认灯</th><th style="' + thStyle + '">买点触发与止盈止损（🔥 S级重拳 / ⚡ A级首阴低吸）</th>' +
            '</tr></thead><tbody>' +
            (unifiedPicks.length ? unifiedPicks.map(function (x) {
                var lt = x.auction_light || {}, vp = x.verified_plan || {};
                var dPx = x.live_price != null ? x.live_price : x.close;
                var dChg = x.live_change_pct != null ? x.live_change_pct : x.change_pct;
                var dTag = x.quote_is_live ? ('实时 ' + String(x.live_snapshot_at || '').slice(11, 16)) : '选股日收';
                var isA = (vp.action_tier || x.action_tier) === 'A' || vp.strategy_key === 'first_dip' || x.strategy_key === 'first_dip';
                var tierBadgeLbl = vp.tier_badge || x.tier_badge || (isA ? '⚡ A级小仓解痒' : '🔥 S级重拳出击');
                var tierTone = isA ? 'warning' : 'danger';
                var trkLbl = vp.strategy_label || x.role || '主仓';
                var trkTone = isA ? 'warning' : (vp.strategy_key === 'domestic_mainline' ? 'danger' : 'safe');
                var dnC = x.drive_nature || null;
                var dnBadgeC = (dnC && dnC.label) ? (' <span title="' + esc(dnC.reason || '') + '">' + badge(dnC.label, dnC.tone || 'neutral') + '</span>') : '';
                var dnSubC = (dnC && dnC.reason) ? ('<br><span style="font-size:10.5px;color:#475569">' + esc(dnC.reason) + '</span>') : '';
                var rowBg = isA ? 'background:#fffdf5;' : 'background:#fff8f8;';
                var posCapNote = isA ? '20%=1万·严禁补仓' : (esc(vp.weight_pct || 60) + '%=' + fmtNum((vp.budget_yuan || 30000) / 10000, 1) + '万');
                var posTxt = vp.shares ? ('<b>' + esc(vp.shares) + '股</b><br><span style="font-size:11px;color:' + (isA ? '#b45309' : '#b91c1c') + ';font-weight:700">' + posCapNote + '</span><br><span style="font-size:10.5px;color:#64748b">限价 ≤' + fmtNum(vp.limit_price, 2) + '</span>') : ('≤' + fmtNum((x.atr_sizing || {}).rec_pos_pct || 20, 1) + '%');
                return '<tr style="' + rowBg + '"><td style="' + tdStyle + '">' + stockLink(x.stock_code, x.stock_name) + ' ' + badge(tierBadgeLbl, tierTone) + ' ' + badge(trkLbl, trkTone) + dnBadgeC + '<br><span style="font-size:11px;color:#64748b">' + esc(x.industry) + (vp.rank_label ? ' · ' + esc(vp.rank_label) : '') + '</span>' + dnSubC + '</td>' +
                    '<td style="' + tdStyle + '"><b>' + fmtNum(dPx) + '</b> (' + fmtPct(dChg) + ') <span style="font-size:10px;color:' + (x.quote_is_live ? '#2563eb' : '#94a3b8') + '">' + esc(dTag) + '</span><br><span style="color:#64748b">' + fmtNum(x.amount_yi, 1) + '亿</span></td>' +
                    '<td style="' + tdStyle + '">' + fmtCapitalFlowBlock(x.capital_flow_breakdown) + '</td>' +
                    '<td style="' + tdStyle + ';white-space:nowrap">' + posTxt + '</td>' +
                    '<td style="' + tdStyle + '">' + badge(lt.label || '待09:26确认', lt.tone || 'neutral') + '</td>' +
                    '<td style="' + tdStyle + '">' + esc(vp.buy_instruction || x.trigger || '') + '<br><span style="color:#0f766e;font-size:11.5px">' + esc(vp.sell_instruction || '') + '</span><br><span style="color:#b91c1c;font-size:11.5px">' + esc(vp.stop_instruction || x.stop_rule || '') + '</span>' +
                    ' <button type="button" data-sc-order-side="BUY" data-sc-order-code="' + esc(x.stock_code) + '" data-sc-order-name="' + esc(x.stock_name) + '" data-sc-order-px="' + fmtNum(vp.limit_price || x.close, 2) + '" data-sc-order-shares="' + esc(vp.shares || '') + '" data-sc-order-track="TRACK_A" style="margin-top:3px;padding:1px 6px;border:1px solid #dc2626;border-radius:4px;background:#fef2f2;color:#b91c1c;cursor:pointer;font-size:10.5px">实盘买</button></td></tr>';
            }).join('') : '<tr><td colspan="6" style="' + tdStyle + ';color:#64748b;background:#f8fafc">当前股票主池暂空（等待🔥 S级紫光主线/冰点信号，或⚡ A级首阴低吸情绪门开启；5万纯股先守现金不乱送钱）。</td></tr>') +
            '</tbody></table></div>';
        if (liveRadarWatches.length) {
            html += '<div style="margin-top:10px;padding:8px 10px;border-radius:8px;background:#fff7ed;border:1px solid #fed7aa;font-size:12px">' +
                '<div style="font-weight:700;color:#9a3412;margin-bottom:5px">🔭 盘中雷达已点火主线 · 5日主力净流入主板实时观察（禁追涨幅 ≥7%）</div>' +
                '<div style="display:flex;flex-wrap:wrap;gap:6px">' +
                liveRadarWatches.map(function (w) {
                    return '<span style="padding:3px 8px;border-radius:6px;background:#fff;border:1px solid #fed7aa;font-size:11.5px">' +
                        stockLink(w.stock_code, w.stock_name) + ' <b>' + fmtNum(w.live_price, 2) + '</b> ' + fmtPct(w.live_change_pct) +
                        ' <span style="color:#64748b">(' + esc(w.industry) + '·5日流+' + fmtNum(w.cf5_yi, 2) + '亿)</span> ' +
                        '<span style="font-size:10.5px">' + esc(w.watch_tag || '') + '</span></span>';
                }).join('') + '</div></div>';
        }
        html += '</section>';

        // Row 3.5: 30% ETF Base Wallet + Mainline Hotspot Radar + Instant Stock Diagnosis (Clean 2-Col Grid)
        html += '<div style="display:grid;grid-template-columns:repeat(auto-fit,minmax(360px,1fr));gap:14px;margin-bottom:14px">';
        // Left: 30% ETF + Hotspot Radar
        var etfCardInner = '';
        if (etfWallet && etfWallet.status === 'READY' && Array.isArray(etfWallet.items) && etfWallet.items.length) {
            etfCardInner = '<div style="margin-bottom:10px;padding:9px 11px;border-radius:8px;background:#f0fdf4;border:1px solid #bbf7d0">' +
                '<div style="font-weight:700;color:#166534;font-size:12.5px;margin-bottom:4px">🛡️ 稳健趋势 ETF 底仓（30% · 1.5万 · 月初调仓 · 免印花税）</div>' +
                (etfWallet.rebalance_status_label ? '<div style="font-size:11.5px;font-weight:600;color:' + (etfWallet.rebalance_action_due ? '#0369a1' : '#166534') + ';margin-bottom:5px">' + esc(etfWallet.rebalance_status_label) + '</div>' : '') +
                '<div style="display:flex;flex-wrap:wrap;gap:6px">' +
                etfWallet.items.map(function (it) {
                    var dSh = Number(it.delta_shares || 0);
                    var dCol = dSh >= 100 ? '#1d4ed8' : (dSh <= -100 ? '#b45309' : '#15803d');
                    return '<span style="padding:3px 7px;border-radius:6px;background:#fff;border:1px solid #a7f3d0;font-size:11.5px">' +
                        stockLink(it.etf_code, it.name) + ' 目标<b>' + esc(it.shares) + '股</b>(' + esc(it.weight_pct) + '%)' +
                        (it.delta_action ? ' · <b style="color:' + dCol + '">' + esc(it.delta_action) + '</b>' : '') + '</span>';
                }).join('') +
                '</div><div style="font-size:11px;color:#475569;margin-top:4px">' + esc(etfWallet.audit_proof || '') + (triNav.label ? ' ｜ <b>' + esc(triNav.label) + '</b>' : '') + '</div></div>';
        }
        var hotClusters = Array.isArray(radar.hot_clusters) ? radar.hot_clusters : [];
        var domNews = Array.isArray(radar.domestic_news_highlights) ? radar.domestic_news_highlights : [];
        var radarInner = radar.label ? (
            '<div style="padding:9px 11px;border-radius:8px;background:' + (radar.active ? '#fff7ed' : '#f8fafc') + ';border:1px solid ' + (radar.active ? '#fed7aa' : '#e2e8f0') + ';font-size:12px">' +
            '<div style="font-weight:700;color:' + (radar.active ? '#9a3412' : '#475569') + ';margin-bottom:3px">📡 热点抱团与国内快讯雷达（叠加上今日实时涨跌）</div>' +
            '<div style="color:#334155">' + esc(radar.label) + '</div>' +
            (hotClusters.length ? ('<div style="margin-top:5px;display:flex;flex-direction:column;gap:4px">' + hotClusters.map(function (hc) {
                var lds = (hc.leaders || []).slice(0, 4).map(function (ld) {
                    var liveTag = ld.live_change_pct != null ? (' <b style="color:' + (Number(ld.live_change_pct) >= 0 ? '#dc2626' : '#16a34a') + '">今' + (Number(ld.live_change_pct) >= 0 ? '+' : '') + Number(ld.live_change_pct).toFixed(1) + '%</b>') : '';
                    return stockLink(ld.stock_code, ld.stock_name) + '<span style="color:#64748b">(' + (ld.is_zt ? '昨涨停' : fmtPct(ld.change_pct)) + '/' + fmtNum(ld.net_inflow_yi, 1) + '亿)</span>' + liveTag;
                }).join(' · ');
                var newsLine = (hc.news && hc.news.length) ? '<div style="font-size:11px;color:#b45309;margin-top:2px">📰 ' + esc(hc.news[0].title) + '</div>' : '';
                return '<div style="background:#fff;border:1px solid #ffedd5;border-radius:6px;padding:4px 7px;font-size:11.5px">' +
                    '<b>🔥 ' + esc(hc.concept_name) + '</b> · 涨停 <b>' + esc(hc.zt_count) + '</b>只 · 正流入 <b>' + esc(hc.inflow_yi) + '亿</b>' +
                    '<div style="margin-top:2px">前排：' + lds + '</div>' + newsLine + '</div>';
            }).join('') + '</div>') : '') +
            (domNews.length ? '<div style="margin-top:4px;font-size:11px;color:#475569">📰 快讯：' + domNews.slice(0, 3).map(function (n) { return esc(n.title); }).join(' ｜ ') + '</div>' : '') +
            '</div>'
        ) : '';
        html += '<section style="' + cardStyle + ';margin-bottom:0">' + etfCardInner + radarInner + '</section>';

        // Right: Instant Stock Diagnosis (<300ms)
        html += '<section style="' + cardStyle + ';margin-bottom:0">' +
            '<div style="font-size:11px;color:#64748b;font-weight:600">③ 极速个股秒诊（&lt;0.3秒 · 支撑 / 压力 / 止损 / 明日三剧本）</div>' +
            '<h3 style="margin:2px 0 8px;font-size:16px">输入 6 位代码，直接看结构与防守位</h3>' +
            '<form id="scDiagForm" style="display:flex;gap:8px">' +
            '<input id="scDiagInput" maxlength="6" placeholder="输入6位代码如 603232 / 601360" style="flex:1;padding:8px 10px;border:1px solid #cbd5e1;border-radius:8px;font-size:13px">' +
            '<button type="submit" style="padding:8px 16px;border:none;border-radius:8px;background:#2563eb;color:#fff;font-weight:600;cursor:pointer;font-size:13px">秒诊</button>' +
            '</form>' +
            '<div id="scDiagOut" style="margin-top:8px;font-size:12.5px;color:#64748b">点击任意股票代码也可秒诊；右下角 AI 浮窗支持多轮自由问答。</div>' +
            (nuc.length ? '<div style="margin-top:10px;padding:6px 9px;border-radius:6px;background:#fef2f2;border:1px solid #fecaca;font-size:11.5px;color:#991b1b">⚠️ 核按钮警示：' + nuc.slice(0, 4).map(function (x) { return esc(x.short_name) + '(' + fmtNum(x.pct, 1) + '%)'; }).join(' · ') + '</div>' : '') +
            '</section>';
        html += '</div>';

        // Unified Main Paper Ledger (Adaptive-v2 with Dynamic MA5 Exit)
        var uplOpen = upl.open_positions || [];
        var uplClosed = upl.recent_closed_trades || [];
        var pending = upl.pending_orders || [];
        var blocked = upl.review_status === 'BLOCKED';
        var paperStatus = blocked ? '待补齐 ' + upl.blocked_date + ' 行情' :
            (pending.length ? pending.length + ' 笔待核成交' : (upl.review_status === 'COMPLETE' ? '已核至 ' + upl.last_trade_date : '等待复核'));
        html += '<section style="' + cardStyle + ';border-left:4px solid #0f766e">' +
            '<div style="display:flex;justify-content:space-between;align-items:center;flex-wrap:wrap;gap:8px;margin-bottom:8px">' +
            '<div><div style="font-size:11px;color:#0f766e;font-weight:700">主模拟盘 · Plan B 5万纯股最多2只 · ' + esc(upl.entry_timing_rule || '竞价登记模拟委托，成交按后续分钟行情复核。') + '</div>' +
            '<h3 style="margin:2px 0 0;font-size:16px">' + (blocked || pending.length ? '上次核算净值' : '模拟净值') + ' <b>' + fmtNum(upl.nav, 4) + '</b>（累计 ' + fmtPct(upl.cum_return_pct) + '）· 收盘最大回撤 ' + fmtNum(upl.max_drawdown_pct, 2) + '% · 胜率 ' + (upl.win_rate_pct != null ? esc(upl.win_rate_pct) + '%' : '累积中') +
            (upl.intraday_max_drawdown_pct != null ? ' · 分钟最大回撤 ' + fmtNum(upl.intraday_max_drawdown_pct, 2) + '%' : '') +
            (upl.verified_validation_target_days ? ' · 验证 ' + esc(upl.verified_validation_days || 0) + '/' + esc(upl.verified_validation_target_days) + '天' : '') + '</h3></div>' +
            '<div>' + badge('SIMULATION_ONLY · ' + paperStatus, blocked ? 'warning' : 'neutral') + '</div></div>' +
            (pending.length ? '<div>待核委托 · ' + pending.map(function (o) { return esc(o.signal_at + ' ' + o.stock_code + ' × ' + o.shares); }).join(' · ') + '</div>' : '') +
            (blocked ? '<div>该日账目未结算，待核行情 · ' + esc((upl.missing_quotes || []).join('、')) + '</div>' : '') +
            (uplOpen.length ? '<div style="overflow-x:auto;margin-bottom:8px"><table style="width:100%;border-collapse:collapse"><thead><tr>' +
                '<th style="' + thStyle + '">建仓日</th><th style="' + thStyle + '">轨道</th><th style="' + thStyle + '">标的</th><th style="' + thStyle + '">买入 / 现价</th><th style="' + thStyle + '">浮盈</th><th style="' + thStyle + '">硬止损 / 动态诊断</th><th style="' + thStyle + '">仓位</th>' +
                '</tr></thead><tbody>' +
                uplOpen.map(function (p) {
                    return '<tr><td style="' + tdStyle + '">' + esc(p.entry_date) + '</td><td style="' + tdStyle + '">' + esc(p.strategy_label || p.lane_name || '主仓') + '</td><td style="' + tdStyle + '">' + stockLink(p.stock_code, p.stock_name) + '</td><td style="' + tdStyle + '">' + fmtNum(p.entry_price) + ' / ' + fmtNum(p.latest_price) + '</td><td style="' + tdStyle + '">' + fmtPct(p.unrealized_pnl_pct) + '</td><td style="' + tdStyle + '">' + fmtNum(p.hard_stop) + ' · <span style="color:#475569;font-size:11.5px">' + esc(p.last_diagnosis || '动态跟踪') + '</span></td><td style="' + tdStyle + '">' + fmtNum(p.weight_pct, 1) + '%</td></tr>';
                }).join('') + '</tbody></table></div>' : '<div style="font-size:12px;color:#475569;margin-bottom:6px">暂无已确认的模拟持仓。收盘触发的退出指令等待下一可交易时点。</div>') +
            ((upl.unfilled_orders || []).length ? '<div>近期未成交 · ' + upl.unfilled_orders.slice(0, 4).map(function (o) { return esc(o.attempt_at + ' ' + o.stock_code + ' ' + o.reason); }).join(' · ') + '</div>' : '') +
            (uplClosed.length ? '<div style="font-size:11.5px;color:#475569">最近平仓：' + uplClosed.slice(0, 4).map(function (c) { return esc(c.stock_code + ' ' + c.stock_name) + '(' + esc(c.exit_reason) + ' ' + fmtPct(c.net_ret_pct) + ')'; }).join(' · ') + '</div>' : '') +
            '</section>';

        // Champion vs 3 Shadow Challengers Arena + Daily AI Self-Review
        var arena = data.arena_leaderboard || {};
        var arenaRows = arena.rows || [];
        var sr = data.self_review || {};
        var defects = sr.health_defects || [];
        var missed = sr.missed_opportunities || [];
        var earlySold = sr.sold_too_early || [];
        if (arenaRows.length || sr.ai_diagnosis) {
            html += '<section style="' + cardStyle + ';border-left:4px solid #7c3aed;background:linear-gradient(180deg,#faf5ff 0%,#fff 40%)">' +
                '<div style="display:flex;justify-content:space-between;align-items:center;flex-wrap:wrap;gap:8px;margin-bottom:8px">' +
                '<div><div style="font-size:11px;color:#6d28d9;font-weight:700">🏆 自我进化闭环 · 擂主 vs 3 挑战者并行模拟打擂台 &amp; 每日 AI 打脸复盘</div>' +
                '<h3 style="margin:2px 0 0;font-size:15.5px;color:#0f172a">' + esc(arena.verdict || '并行模拟观察') + '</h3>' +
                '<div style="font-size:12px;color:#475569">' + esc(arena.cost_label || '') + '。挑战者 A 最多 4 只，B、C 各最多 2 只。仅模拟，不发实盘委托。</div></div>' +
                '<button type="button" id="scRefreshSelfReviewBtn" style="padding:5px 11px;border:1px solid #c4b5fd;border-radius:8px;background:#fff;color:#6d28d9;font-weight:700;cursor:pointer;font-size:12px">🧠 立即 AI 自我复盘</button></div>' +
                (arenaRows.length ? '<div style="overflow-x:auto;margin-bottom:10px"><table style="width:100%;border-collapse:collapse"><thead><tr>' +
                    '<th style="' + thStyle + '">参赛策略</th><th style="' + thStyle + '">模拟净值 / 收益</th><th style="' + thStyle + '">收盘最大回撤</th><th style="' + thStyle + '">持仓 / 已平</th><th style="' + thStyle + '">对比擂主</th><th style="' + thStyle + '">擂台状态</th>' +
                    '</tr></thead><tbody>' +
                    arenaRows.map(function (r) {
                        var bg = r.is_champion ? 'background:#f5f3ff;' : '';
                        return '<tr style="' + bg + '"><td style="' + tdStyle + '"><b>' + esc(r.name) + '</b><div style="font-size:11px;color:#64748b">' + esc(r.role || '') + '</div></td>' +
                            '<td style="' + tdStyle + '"><b>' + fmtNum(r.nav, 4) + '</b> (' + fmtPct(r.cum_return_pct) + ')<br>本期基数 ' + fmtNum(r.initial_capital) + ' 元</td>' +
                            '<td style="' + tdStyle + ';color:#b91c1c">' + fmtNum(r.max_drawdown_pct, 2) + '%</td>' +
                            '<td style="' + tdStyle + '">' + esc(r.open_count || 0) + ' / ' + esc(r.closed_count || 0) + ' 笔' + ((r.pending_orders || []).length ? '<br>待核买单 ' + r.pending_orders.length : '') + (r.pending_exits ? '<br>待卖 ' + esc(r.pending_exits) : '') + '</td>' +
                            '<td style="' + tdStyle + '">' + (r.is_champion ? '<span style="color:#64748b">基准</span>' : fmtPct(r.vs_champion_pct)) + '</td>' +
                            '<td style="' + tdStyle + '">' + badge(r.arena_badge || '打擂中', r.arena_status === 'PROMOTION_CANDIDATE' ? 'safe' : (r.arena_status === 'RETIRE_CANDIDATE' ? 'danger' : 'neutral')) + '</td></tr>';
                    }).join('') + '</tbody></table></div>' : '') +
                '<div style="background:#fff;border:1px solid #e9d5ff;border-radius:10px;padding:10px 12px">' +
                '<div style="display:flex;justify-content:space-between;align-items:center;flex-wrap:wrap;gap:6px;margin-bottom:5px">' +
                '<span id="scSelfReviewMeta" style="font-size:12px;font-weight:700;color:#5b21b6">🪞 每日 AI 自动打脸复盘（' + esc(sr.trade_date || currentTradeDate || '') + ' · ' + esc(sr.ai_model || 'rule-synthesis') + '）</span>' +
                '<span id="scSelfReviewSummary" style="font-size:11px;color:#64748b">' + (defects.length ? ('🚨 发现 ' + defects.length + ' 项暗病') : '✅ 今日数据链路体检正常') + (missed.length ? ' · ⚠️ 踏空样本' : '') + (earlySold.length ? (' · 卖飞 ' + earlySold.length + ' 笔') : '') + '</span></div>' +
                '<div id="scSelfReviewBody" style="font-size:12.5px;line-height:1.68;color:#1e293b">' +
                String(sr.ai_diagnosis || '点击右上角立即触发今日 AI 深度自我复盘').split(/\n+/).filter(function (l) { return l.trim(); }).map(function (ln) {
                    return '<div style="margin-bottom:2px">' + esc(ln) + '</div>';
                }).join('') + '</div>' +
                '<div id="scSelfReviewDefects">' +
                (defects.length ? '<div style="margin-top:6px;padding:6px 8px;border-radius:6px;background:#fef2f2;border:1px solid #fecaca;font-size:11.5px;color:#991b1b">🚨 系统暗病清单：' + defects.map(function (df) { return esc(df.area + '：' + df.detail); }).join(' ｜ ') + '</div>' : '') +
                '</div></div></section>';
        }

        // Clean Collapsible Ops & Broker Drawer (keeps main screen 100% clutter-free!)
        var opsH = data.system_ops_health || {};
        var cog = data.cool_off_guard || {};
        html += '<details style="' + cardStyle + ';background:#f8fafc;border:1px solid #cbd5e1">' +
            '<summary style="cursor:pointer;font-size:13px;font-weight:700;color:#334155;list-style:none;display:flex;justify-content:space-between;align-items:center;gap:8px;flex-wrap:wrap">' +
            '<span>⚙️ 运维体检 · 外盘门禁 · 板块轮动 · 国金 QMT 实盘开关 · 企微手动补推（点击展开）</span>' +
            '<span style="font-size:11.5px;font-weight:500;color:#64748b">链路 ' + esc(opsH.key_pipeline_passed || 0) + '/' + esc(opsH.key_pipeline_total || 9) + ' · 外盘 ' + esc(ext.label || '—') + ' · 冷静期 ' + (cog.triggered ? '触发' : '正常') + '</span>' +
            '</summary>' +
            '<div style="margin-top:12px;border-top:1px solid #e2e8f0;padding-top:12px">' +
            '<div style="display:grid;grid-template-columns:repeat(auto-fit,minmax(240px,1fr));gap:10px;font-size:12px;margin-bottom:12px">' +
            '<div style="background:#fff;border:1px solid #e2e8f0;border-radius:8px;padding:8px 10px"><div style="color:#64748b;font-weight:600;margin-bottom:4px">🩺 09:10 战前体检</div>' + badge(hlth.label || '待检测', hlth.tone || 'neutral') + '<div style="color:#475569;margin-top:4px">' + (hlth.checks || []).map(function (c) { return (c.ok ? '✅' : '⚠️') + esc(c.name); }).join(' · ') + '</div></div>' +
            '<div style="background:#fff;border:1px solid #e2e8f0;border-radius:8px;padding:8px 10px"><div style="color:#64748b;font-weight:600;margin-bottom:4px">🌍 09:15 外盘门禁</div>' + badge(ext.label || '待同步', ext.tone || 'neutral') + '<div style="color:#475569;margin-top:4px">' + (ext.items || []).slice(0, 4).map(function (x) { return esc(x.name.replace('美股', '').replace('富时中国', '').replace('港股', '')) + ' ' + fmtPct(x.change_pct); }).join(' · ') + '</div></div>' +
            '<div style="background:#fff;border:1px solid #e2e8f0;border-radius:8px;padding:8px 10px"><div style="color:#64748b;font-weight:600;margin-bottom:4px">🛡️ 冷静期刹车 &amp; 运维</div>' + badge(cog.triggered ? '❄️ 冷静期触发' : '🟢 正常', cog.triggered ? 'danger' : 'safe') + '<div style="color:#475569;margin-top:4px">' + esc(cog.reason || gov.label || '正常') + ' · <a href="/api/system/daily-ops-log" target="_blank" style="color:#2563eb;text-decoration:none">运维JSON</a></div></div>' +
            '</div>' +
            '<div style="display:flex;flex-wrap:wrap;gap:6px;margin-bottom:12px;font-size:12px"><b style="color:#b91c1c;align-self:center">领涨：</b>' +
            (sec.leading || []).map(function (s) { return '<span style="background:#fef2f2;border:1px solid #fecaca;border-radius:6px;padding:3px 8px"><b>' + esc(s.industry) + '</b> ' + fmtPct(s.avg_pct) + '</span>'; }).join('') +
            ' <b style="color:#15803d;align-self:center;margin-left:8px">领跌：</b>' +
            (sec.lagging || []).map(function (s) { return '<span style="background:#f0fdf4;border:1px solid #bbf7d0;border-radius:6px;padding:3px 8px"><b>' + esc(s.industry) + '</b> ' + fmtPct(s.avg_pct) + '</span>'; }).join('') +
            '</div>' +
            '<section id="scGuojinBrokerCard" style="background:#fff;border:1px solid #e2e8f0;border-left:4px solid #0f172a;border-radius:8px;padding:12px;margin-bottom:12px">正在加载国金 QMT 实盘开关与资金同步状态…</section>' +
            '<div style="display:flex;justify-content:space-between;align-items:center;flex-wrap:wrap;gap:8px">' +
            '<span style="font-size:12px;color:#64748b">📲 企微作战令手动补推（常规时段由调度自动推送）</span>' +
            '<div style="display:flex;gap:8px;flex-wrap:wrap;align-items:center">' +
            '<button type="button" id="scShadowSnapBtn" style="padding:5px 10px;border:1px solid #0f766e;border-radius:8px;background:#f0fdfa;color:#0f766e;font-weight:600;cursor:pointer;font-size:12px">📌 锁定影子快照</button>' +
            '<select id="scWecomWinSel" style="padding:5px 8px;border:1px solid #cbd5e1;border-radius:6px;font-size:12px">' +
            '<option value="premarket">08:45 盘前作战令</option><option value="auction">09:26 竞价确认</option><option value="intraday">盘中重要事件</option><option value="review" selected>18:15 盘后复盘</option><option value="weekly">周五 19:00 周报</option>' +
            '</select>' +
            '<button type="button" id="scWecomWinBtn" style="padding:5px 10px;border:1px solid #2563eb;border-radius:8px;background:#eff6ff;color:#1d4ed8;font-weight:600;cursor:pointer;font-size:12px">📲 推送选定时间窗</button>' +
            '</div></div></div></details>';

        html += renderBacktestCardHtml(data.backtest_scorecard) + '</div>';
        container.innerHTML = html;
        loadLiveBrokerCard(container);

        // Bind AI Copilot manual refresh button
        var cpBtn = container.querySelector('#scRefreshCopilotBtn');
        if (cpBtn) {
            cpBtn.addEventListener('click', function () {
                cpBtn.disabled = true;
                cpBtn.textContent = '⏳ AI 研判中…';
                var u = '/api/strategy-center/ai-copilot/refresh' + (currentTradeDate ? '?trade_date=' + encodeURIComponent(currentTradeDate) : '');
                fetch(u, { method: 'POST' }).then(function (r) { return r.json(); }).then(function (d) {
                    cpBtn.disabled = false;
                    cpBtn.textContent = '🔄 刷新 AI 研判';
                    var doc = d && d.ai_copilot;
                    var badgeEl = container.querySelector('#scAiCopilotBadge');
                    if (badgeEl && doc) {
                        badgeEl.innerHTML = _cpBadgeHtml(doc);
                    }
                    var body = container.querySelector('#scAiCopilotBody');
                    if (body && doc && doc.text) {
                        body.innerHTML = String(doc.text).split(/\n+/).filter(function (l) { return l.trim(); }).map(function (ln) {
                            return '<div style="margin-bottom:2px">' + esc(ln) + '</div>';
                        }).join('');
                    }
                }).catch(function () {
                    cpBtn.disabled = false;
                    cpBtn.textContent = '❌ 重试 AI 研判';
                });
            });
        }

        // Bind AI Daily Self-Review button
        var srBtn = container.querySelector('#scRefreshSelfReviewBtn');
        if (srBtn) {
            srBtn.addEventListener('click', function () {
                srBtn.disabled = true;
                srBtn.textContent = '⏳ AI 自我复盘中…';
                var u = '/api/strategy-center/self-review/refresh' + (currentTradeDate ? '?trade_date=' + encodeURIComponent(currentTradeDate) : '');
                fetch(u, { method: 'POST' }).then(function (r) { return r.json(); }).then(function (d) {
                    srBtn.disabled = false;
                    srBtn.textContent = '🧠 立即 AI 自我复盘';
                    var srDoc = d && d.self_review;
                    var metaEl = container.querySelector('#scSelfReviewMeta');
                    if (metaEl && srDoc) {
                        metaEl.textContent = '🪞 每日 AI 自动打脸复盘（' + (srDoc.trade_date || currentTradeDate || '') + ' · ' + (srDoc.ai_model || 'rule-synthesis') + '）';
                    }
                    var sumEl = container.querySelector('#scSelfReviewSummary');
                    var dfList = (srDoc && (srDoc.health_defects || srDoc.defects)) || [];
                    if (sumEl && srDoc) {
                        var dfN = dfList.length;
                        var msN = (srDoc.missed_opportunities || []).length;
                        var esN = (srDoc.sold_too_early || []).length;
                        sumEl.textContent = (dfN ? ('🚨 发现 ' + dfN + ' 项暗病') : '✅ 今日数据链路体检正常') + (msN ? ' · ⚠️ 踏空样本' : '') + (esN ? (' · 卖飞 ' + esN + ' 笔') : '');
                    }
                    var defEl = container.querySelector('#scSelfReviewDefects');
                    if (defEl && srDoc) {
                        defEl.innerHTML = dfList.length
                            ? ('<div style="margin-top:6px;padding:6px 8px;border-radius:6px;background:#fef2f2;border:1px solid #fecaca;font-size:11.5px;color:#991b1b">🚨 系统暗病清单：' +
                                dfList.map(function (df) { return esc((df.area || '') + '：' + (df.detail || '')); }).join(' ｜ ') + '</div>')
                            : '';
                    }
                    var body = container.querySelector('#scSelfReviewBody');
                    if (body && srDoc && srDoc.ai_diagnosis) {
                        body.innerHTML = String(srDoc.ai_diagnosis).split(/\n+/).filter(function (l) { return l.trim(); }).map(function (ln) {
                            return '<div style="margin-bottom:2px">' + esc(ln) + '</div>';
                        }).join('');
                    }
                }).catch(function () {
                    srBtn.disabled = false;
                    srBtn.textContent = '❌ 重试自我复盘';
                });
            });
        }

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
        var heading = '<section id="sc2yBacktestCard" style="background:white;border:1px solid #e2e8f0;border-radius:12px;padding:16px;margin-bottom:14px;font-size:13px;line-height:1.8">' +
            '<h3 style="margin:0;font-size:16px">5 万元历史回放 · 选股与组合研究</h3>' +
            '<div>研究策略与线上 Plan B 分开核算。以下数据仅用于诊断，不代表实盘收益或资金授权。</div>';
        if (!bt || bt.status !== 'COMPLETE' || !bt.summary) {
            return heading + (bt && bt.status === 'NOT_STARTED' ? '截至所选日期暂无已完成报告。' : '报告不可用或校验失败，收益与风险未知。') + '</section>';
        }
        var labels = {cash: '现金', positions: '持仓', causality: '时序', coverage: '数据覆盖', out_of_sample: '样本外验证'};
        var failed = Object.keys(labels).filter(function (key) { return bt.checks[key] !== true; });
        var review = {NOT_STARTED: '暂无回执', RUNNING: '进行中', FAILED: '失败', BLOCKED: '受阻或回执不匹配', COMPLETE: '已完成'};
        function stressTable() {
            if (!bt.stress_100) return '<div>本报告未提供完整的三笔盈利压力测试，结果未知。</div>';
            var rows = bt.summary.filter(function (row) { return row.cost_bps === 100; });
            var tests = new Map(bt.without_top3_summary.map(function (row) { return [row.strategy, row]; }));
            var status = {PASS: '数值达标', FAIL: '未达标', UNKNOWN: '未知'};
            var totals = {PASS: 0, FAIL: 0, UNKNOWN: 0};
            rows.forEach(function (row) { totals[bt.stress_100[row.strategy]]++; });
            function trades(n) {
                return n == null ? '未知' : esc(n) + ' 笔' + (n > 0 && n < 20 ? ' · 小样本' : '');
            }
            function half(row, key) {
                var n = row[key + '_trades'], value = row[key + '_return_pct'];
                return (Number.isFinite(value) ? fmtPct(value) : '未知') + (n == null ? '' : ' / ' + esc(n) + ' 笔');
            }
            function result(row) {
                if (!row) return '未重算';
                if (row.missing || !row.trades || row.open_positions || row.return_pct == null || row.max_drawdown_pct == null)
                    return '未知 · ' + (row.missing ? '缺证' : row.open_positions ? '余仓' : row.trades ? '待核验' : '无成交');
                return fmtPct(row.return_pct) + ' / ' + fmtNum(row.max_drawdown_pct) + '%';
            }
            function byHalf() {
                if (!bt.half_stress_100) return '<div>本报告未逐半年扣除前三笔盈利，半年检验未知。</div>';
                var six = new Map(bt.without_half_top3_summary.map(function (r) { return [r.strategy,r]; }));
                var counts = {PASS:0, FAIL:0, UNKNOWN:0};
                var priority = ['CT_GREEN','C_TIME','CT_TAKE'];
                rows.forEach(function (r) { counts[bt.half_stress_100[r.strategy]]++; });
                function order(r) {
                    var i = priority.indexOf(r.strategy);
                    return i >= 0 ? i : bt.half_stress_100[r.strategy] === 'PASS' ? 3 : 4;
                }
                function performance(r) {
                    if (!r) return '未重算';
                    if (r.missing || r.open_positions || !r.trades) return result(r);
                    return half(r,'h1') + '<br>' + half(r,'h2') +
                        (r.cross_half_position ? '<br>跨半年持仓' : '') +
                        ([r.h1_trades, r.h2_trades].some(function (n) { return n > 0 && n < 20; }) ? '<br>半年小样本' : '');
                }
                function cut(r,key) {
                    var pct = r[key + '_ex_top3_pct'], n = r[key + '_top3_count'];
                    if (pct == null) return n == null ? '未知' : '仅 ' + esc(n) + ' 笔盈利';
                    return fmtNum(r[key + '_top3_pnl_cny']) + ' 元 / ' + fmtPct(pct);
                }
                return '<div style="margin-top:10px"><strong>各半年扣除三笔 · 单边滑点 0.50%</strong>　历史数值达标 ' +
                    counts.PASS + ' 组，未达标 ' + counts.FAIL + ' 组，未知 ' + counts.UNKNOWN + ' 组。</div>' +
                    '<div>按平仓日分组，从每半年的净收益中扣除当期盈利最多的三笔，再除以该半年期初权益。另从年初开始跳过这六笔买单，沿用同一账户重算。原账、静扣和跳过六笔后，上下半年都须盈利，原账与六笔重算的全期最大分钟回撤均须不超过 10%。</div>' +
                    '<div>跨半年持仓会混入上期浮盈亏，无法通过半年检验。任一半年成交少于 20 笔标为小样本。跳过全年前三笔的半年收益仅供对照。多组反复比较可能挑中偶然赢家，仍需新数据验证。</div>' +
                    '<details><summary style="cursor:pointer;font-weight:600">查看 ' + rows.length + ' 组半年对照 · 每列先上半年、后下半年</summary>' +
                    '<div style="overflow:auto;max-height:430px"><table class="sc-table" style="text-align:right;white-space:nowrap">' +
                    '<thead style="position:sticky;top:0;background:white"><tr><th>策略</th><th>半年初筛</th><th>原账收益 / 笔数</th><th>三笔合计 / 静扣后</th>' +
                    '<th>跳过六笔后收益 / 笔数</th><th>原账全期收益 / 回撤</th><th>跳过六笔全期收益 / 回撤</th><th>主动跳过 / 已受阻 / 未触及</th><th>跳过全年前三笔后收益 / 笔数</th></tr></thead><tbody>' +
                    rows.slice().sort(function (a,b) { return order(a)-order(b); }).map(function (r) {
                        var rerun = six.get(r.strategy);
                        return '<tr><td>' + esc(r.strategy) + '</td><td>' + esc(status[bt.half_stress_100[r.strategy]]) +
                            '</td><td>' + performance(r) + '</td><td>' + cut(r,'h1') + '<br>' + cut(r,'h2') +
                            '</td><td>' + performance(rerun) + '</td><td>' + result(r) + '</td><td>' + result(rerun) +
                            '</td><td>' + (rerun ? esc(rerun.omitted_count) + ' / ' + esc(rerun.blocked_count) + ' / ' + esc(rerun.unreached_count) : '—') +
                            '</td><td>' + performance(tests.get(r.strategy)) + '</td></tr>';
                    }).join('') + '</tbody></table></div></details>';
            }
            return byHalf() + '<div style="margin-top:10px"><strong>全期扣除三笔 · 单边滑点 0.50% · 往返 100 基点</strong>　' + rows.length +
                ' 组独立账户，历史数值达标 ' + totals.PASS + ' 组，未达标 ' + totals.FAIL + ' 组，未知 ' + totals.UNKNOWN + ' 组。</div>' +
                '<div>上、下半年收益均为正，原账户及重算最大回撤均不超过 10%，静态扣除和动态重算后收益均为正才算达标。少于 20 笔标为小样本，覆盖不足时仅代表合格日。</div>' +
                '<div>静态计算从原账扣除净盈利最多的三笔。动态计算跳过对应买单，重算余额、持仓和后续成交。仅对有三笔盈利且静态扣除后为正的组和有三笔盈利的 C_TIME 对照组重算。事后选出的三笔不能用作买入信号，多组择优存在过拟合风险。</div>' +
                '<div>任一账户缺证、余仓或因缺口未触及目标买单，初筛均为未知。其余组如已有亏损、回撤超限或半年、静态扣除后收益非正，即使盈利不足三笔也未达标。重算时因持仓或资金限制已受阻的买单单列。</div>' +
                '<details><summary style="cursor:pointer;font-weight:600">查看逐组压力测试 · ' + esc(bt.period) + '</summary>' +
                '<div style="overflow:auto;max-height:430px"><table class="sc-table" style="text-align:right;white-space:nowrap">' +
                '<thead style="position:sticky;top:0;background:white"><tr><th>策略</th><th>初筛</th><th>原账成交</th><th>收益 / 回撤</th><th>上半年</th><th>下半年</th>' +
                '<th>前三笔合计（元）</th><th>静态扣除后</th><th>主动跳过 / 已受阻 / 未触及</th><th>重算成交</th><th>重算收益 / 回撤</th><th>合格日</th></tr></thead><tbody>' +
                rows.sort(function (a,b) { return Number(b.strategy === 'C_TIME') - Number(a.strategy === 'C_TIME'); }).map(function (row) {
                    var rerun = tests.get(row.strategy);
                    var amount = row.top3_count === 3 ? fmtNum(row.top3_pnl_cny) : row.top3_count == null ? '未知' : '仅 ' + esc(row.top3_count) + ' 笔盈利';
                    return '<tr><td>' + esc(row.strategy) + '</td><td>' + esc(status[bt.stress_100[row.strategy]]) +
                        '</td><td>' + trades(row.trades) + '</td><td>' + result(row) + '</td><td>' + half(row, 'h1') +
                        '</td><td>' + half(row, 'h2') + '</td><td>' + amount + '</td><td>' + (row.ex_top3_pct == null ? '未知' : fmtPct(row.ex_top3_pct)) +
                        '</td><td>' + (rerun ? esc(rerun.omitted_count) + ' / ' + esc(rerun.blocked_count) + ' / ' + esc(rerun.unreached_count) : '—') +
                        '</td><td>' + (rerun ? trades(rerun.trades) : '—') + '</td><td>' + result(rerun) +
                        '</td><td>' + esc(row.eligible_days) + '/' + esc(row.decision_days) + '</td></tr>';
                }).join('') + '</tbody></table></div></details>';
        }
        function table(title, period, rows) {
            if (!rows || !rows.length) return '';
            return '<details style="margin-top:8px"><summary style="cursor:pointer;font-weight:600">' + esc(title) + ' · ' + esc(period) +
                '</summary><div style="overflow-x:auto"><table class="sc-table" style="width:100%;text-align:right;white-space:nowrap">' +
                '<thead><tr><th>研究策略</th><th>往返滑点</th><th>交易笔数</th><th>区间收益</th><th>最大单笔盈利（元）</th><th>扣除后收益</th><th>最大回撤</th><th>期末持仓</th><th>缺失记录</th><th>证据范围</th></tr></thead><tbody>' +
                rows.slice().sort(function (a, b) { return b.cost_bps - a.cost_bps; }).map(function (row) {
                    var unknown = row.missing || !row.trades || row.return_pct == null || row.max_drawdown_pct == null;
                    var hasProfitTest = !unknown && row.open_positions === 0 &&
                        Number.isFinite(row.best_pnl_cny) && Number.isFinite(row.ex_best_pct);
                    var note = row.missing ? '缺证 · 未知' : !row.trades ? '无成交 · 未知' : unknown ? '未知' :
                        row.open_positions ? '仍有持仓 · 反证未知' : !hasProfitTest ? '报告未提供反证' :
                        row.return_pct > 0 && row.ex_best_pct <= 0 ? '扣除后不再盈利' : '仅限该样本';
                    if (row.decision_days != null) note += ' · 合格日 ' + row.eligible_days + '/' + row.decision_days;
                    return '<tr><td>' + esc(row.strategy) + '</td><td>' + fmtNum(row.cost_bps / 100) + '%</td><td>' + esc(row.trades) +
                        '</td><td>' + (unknown ? '—' : fmtPct(row.return_pct)) +
                        '</td><td>' + (hasProfitTest ? fmtNum(row.best_pnl_cny) : '未知') +
                        '</td><td>' + (hasProfitTest ? fmtPct(row.ex_best_pct) : '未知') +
                        '</td><td>' + (unknown ? '—' : fmtNum(row.max_drawdown_pct) + '%') +
                        '</td><td>' + esc(row.open_positions) + '</td><td>' + esc(row.missing) + '</td><td>' + note + '</td></tr>';
                }).join('') + '</tbody></table></div></details>';
        }
        return heading +
            (bt.excluded_buy_prefixes && bt.excluded_buy_prefixes.includes('688') ?
                '<div>已在候选排序前排除 688 开头的股票。市场统计仍保留这些股票。</div>' :
                '<div>旧报告未核验 688 买入限制，不能用于本账户筛选。</div>') +
            (failed.length ? badge('全区间未通过 · ' + failed.map(function (key) { return labels[key]; }).join('、'), 'danger') : '') +
            '<div>稳定性与风险结论未知。Codex × Gemini CLI 交叉审查' + esc(review[bt.review_status] || '状态未知') + '，审查完成不代表策略通过。</div>' +
            '<div style="color:#475569">每组初始 5 万元，最多两只。滑点按买卖合计，另计税费。近 40 日重新起算，与全区间重叠，不可拼接或充当样本外验证。</div>' +
            (bt.summary.some(function (r) { return r.strategy === 'CT_CONFIRM'; }) ?
                '<div>分钟回放于 09:26 冻结股数，通常按 09:31 分钟末价模拟买入。单仓组 CT_CONFIRM 须在 09:31 有成交量且分钟末价高于开盘价和昨收，才按 09:32 分钟末价模拟。各组都受封板、成交量和预算约束。</div>' : '') +
            stressTable() +
            '<div><strong>单笔盈利反证</strong>　从区间盈亏中扣除盈利最多的一笔，再按初始 5 万元计算收益率，后续仓位保持不变。没有盈利交易时扣除 0 元。缺证、无成交、期末仍有持仓或报告缺少这两项时显示未知。</div>' +
            (bt.summary.some(function (r) {return r.strategy === 'G_TREND';}) ?
                '<div>G_TREND 为低波趋势，JOINT 沿用选股并按风险限仓，C_PULLBACK 为缩量回踩，C_REPAIR 为市场修复。名称以 _R 结尾的方案与 V3 组均为选股研究变体。合格日只说明有合格输入的股票。</div>' : '') +
            (bt.summary.some(function (r) {return r.strategy === 'G_REVERT';}) ?
                '<div>G_REVERT 为均值回归，C_RESILIENT 为弱市抗跌，C_TIGHT 为窄幅收敛，C_FLUSH 为放量长下影，C_TIME 为缩量回踩的短持有对照，MIX_RISK 为多信号分散组合。</div>' : '') +
            table('全区间 · ' + bt.trading_days + ' 个交易日', bt.period, bt.summary) +
            (bt.without_winner_summary && bt.without_winner_summary.length ?
                '<div>以下压力测试跳过原账户最大盈利的买单，重新计算后续余额和持仓。无正盈利的档位保留原路径。缺证、余仓或无成交时结果未知。</div>' +
                '<div style="overflow-x:auto"><table class="sc-table"><thead><tr><th>策略</th><th>往返滑点</th><th>重算笔数</th><th>重算收益</th><th>重算回撤</th></tr></thead><tbody>' +
                bt.without_winner_summary.map(function (row) {
                    var known = row.trades && !row.missing && !row.open_positions &&
                        Number.isFinite(row.return_pct) && Number.isFinite(row.max_drawdown_pct);
                    return '<tr><td>' + esc(row.strategy) + '</td><td>' + fmtNum(row.cost_bps / 100) +
                        '%</td><td>' + esc(row.trades) + '</td><td>' + (known ? fmtPct(row.return_pct) : '未知') +
                        '</td><td>' + (known ? fmtNum(row.max_drawdown_pct) + '%' : '未知') + '</td></tr>';
                }).join('') + '</tbody></table></div>' : '') +
            table('近 40 个交易日 · 独立账户', bt.recent_period, bt.recent_summary) + '</section>';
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
            '<label>无日期列时请指定成交日 <input type="date" id="emImpDate"></label>' +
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
        var pendingDate = '';
        ['#emImpFile', '#emImpDate', '#emImpText'].forEach(function(selector) {
            wrap.querySelector(selector).addEventListener('input', function() {
                pendingBody = null;
                applyBtn.disabled = true;
            });
        });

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
            applyBtn.disabled = true;
            pendingBody = pl.body; pendingName = pl.filename;
            pendingDate = wrap.querySelector('#emImpDate').value;
            prevBtn.disabled = true; prevBtn.textContent = '解析中…';
            outEl.innerHTML = '<div style="color:#2563eb">正在解析并比对已导入记录…</div>';
            fetch('/api/portfolio/import-statement?preview=true&filename=' + encodeURIComponent(pendingName) + '&statement_date=' + encodeURIComponent(pendingDate), {
                method: 'POST', headers: { 'Content-Type': 'application/octet-stream' }, body: pendingBody
            }).then(function (r) { return r.json(); }).then(function (d) {
                prevBtn.disabled = false; prevBtn.textContent = '🔍 解析并预览';
                if (!pendingBody) {
                    outEl.textContent = '内容已更改，请重新预览';
                    return;
                }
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
                            return '<tr style="border-top:1px solid #f1f5f9;' + muted + '"><td style="padding:4px 6px">' + esc(r.trans_date + ' ' + (r.trans_time_full || r.trans_time || '')) + '</td><td style="padding:4px 6px">' + esc(r.stock_code + ' ' + (r.short_name || '')) + '</td><td style="padding:4px 6px">' + sideTxt + '</td><td style="padding:4px 6px;text-align:right">' + fmtNum(r.price, 3) + '</td><td style="padding:4px 6px;text-align:right">' + esc(r.shares) + '</td><td style="padding:4px 6px;font-family:monospace">' + esc(r.deal_id || '—') + '</td><td style="padding:4px 6px">' + stTxt + '</td></tr>';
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
            fetch('/api/portfolio/import-statement?filename=' + encodeURIComponent(pendingName) + '&statement_date=' + encodeURIComponent(pendingDate), {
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
            var day = String(global._strategyCenterDate || '');
            var query = day ? '?trade_date=' + encodeURIComponent(day) : '';
            return fetch('/api/strategy-center/solo-cockpit' + query, { cache: 'no-store' })
                .then(function (r) { return r.json(); })
                .catch(function () { return {}; })
                .then(function (d) {
                    if (String(global._strategyCenterDate || '') !== day || container.querySelector('#sc2yBacktestCard')) return;
                    var wrap = document.createElement('div');
                    wrap.innerHTML = renderBacktestCardHtml(d && d.backtest_scorecard);
                    if (wrap.firstChild) container.insertBefore(wrap.firstChild, container.firstChild);
                });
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
