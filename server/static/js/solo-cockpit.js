/* Solo-Trader V2 Action Desk (fast 2-phase load + 15s intraday refresh + 3s trade logger) */
(function (global) {
    'use strict';

    var ACCOUNT_BASE_YUAN = 50000;
    var MAX_HOLDING_SLOTS = 2;
    var TINY_RESIDUE_YUAN = 2000;
    var REFRESH_INTERVAL_MS = 15000;

    var currentTradeDate = '';
    var currentRequestedDate = '';
    var liveBrokerState = null;
    var refreshTimer = null;
    var freshnessTimer = null;
    var loadSeq = 0;
    var lastPayload = null;
    var lastLoadedAtMs = 0;
    var nextQuoteExpiry = Infinity;
    var activeContainer = null;
    var activeOpts = {};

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
        var cls = n > 0 ? '#dc2626' : (n < 0 ? '#16a34a' : '#64748b');
        return '<span style="color:' + cls + ';font-weight:700">' + (n > 0 ? '+' : '') + n.toFixed(2) + '%</span>';
    }

    function badge(text, tone) {
        var styles = {
            safe: 'background:#dcfce7;color:#166534;border:1px solid #86efac',
            danger: 'background:#fee2e2;color:#991b1b;border:1px solid #fca5a5',
            warning: 'background:#fef3c7;color:#92400e;border:1px solid #fcd34d',
            info: 'background:#eff6ff;color:#1d4ed8;border:1px solid #bfdbfe',
            neutral: 'background:#f1f5f9;color:#475569;border:1px solid #cbd5e1'
        };
        return '<span style="display:inline-flex;align-items:center;padding:2px 8px;border-radius:999px;font-size:11.5px;font-weight:600;white-space:nowrap;flex-shrink:0;' + (styles[tone] || styles.neutral) + '">' + esc(text) + '</span>';
    }

    function fmtCapitalFlowBlock(cf, fastMode) {
        if (!cf || !cf.available) {
            return '<span style="font-size:11.5px;color:#64748b">' + (fastMode ? '资金加载中…' : '资金数据未知') + '</span>';
        }
        var m = numericValue(cf.main_net);
        var color = m == null ? '#64748b' : (m > 0 ? '#dc2626' : (m < 0 ? '#16a34a' : '#475569'));
        var tip = (cf.detail_label || '') + (cf.flow_time ? ' · ' + cf.flow_time : '') + ' · ' + (cf.disclaimer || '仅供参考，结合量价防拆单');
        return '<div title="' + esc(tip) + '" style="line-height:1.35">' +
            '<div style="font-weight:700;font-size:12px;color:' + color + '">' + esc(m == null ? '主力净流入未知' : cf.main_label || '主力净流入未知') + '</div>' +
            '<div style="font-size:10.5px;color:#64748b">' + esc(cf.detail_label || '') + '</div>' +
            '</div>';
    }

    function ensureV2Styles() {
        if (typeof document === 'undefined' || document.getElementById('scV2Styles')) return;
        var st = document.createElement('style');
        st.id = 'scV2Styles';
        st.textContent = [
            '.sc-v2,.sc-v2 *{box-sizing:border-box}',
            '.sc-v2{max-width:1280px;margin:0 auto;padding:2px 0 28px;color:#0f172a}',
            '.sc-v2-card{background:#fff;border:1px solid #e2e8f0;border-radius:12px;padding:15px 16px;margin-bottom:13px;box-shadow:0 1px 2px rgba(15,23,42,.04);min-width:0}',
            '.sc-v2-row{display:flex;justify-content:space-between;align-items:flex-start;flex-wrap:wrap;gap:8px;min-width:0}',
            '.sc-v2-actions{display:flex;flex-wrap:wrap;gap:6px;align-items:center;max-width:100%;min-width:0}',
            '.sc-v2-item{border:1px solid #e2e8f0;border-radius:11px;padding:12px 14px;margin-bottom:10px;background:#fff;min-width:0}',
            '.sc-v2-item:last-child{margin-bottom:0}',
            '.sc-v2-item.is-s{border-left:4px solid #dc2626;background:#fffafa}',
            '.sc-v2-item.is-a{border-left:4px solid #f59e0b;background:#fffdf6}',
            '.sc-v2-item.is-standby{border-left:4px solid #94a3b8;background:#f8fafc;opacity:.92}',
            '.sc-v2-item.is-danger{border-left:4px solid #dc2626;background:#fff7f7}',
            '.sc-v2-item.is-safe{border-left:4px solid #0f766e}',
            '.sc-v2-item.is-warn{border-left:4px solid #f59e0b}',
            '.sc-v2-kpis{display:grid;grid-template-columns:repeat(auto-fit,minmax(135px,1fr));gap:8px;margin-top:10px}',
            '.sc-v2-kpi{background:#f8fafc;border:1px solid #e2e8f0;border-radius:8px;padding:8px 10px;min-width:0}',
            '.sc-v2-kpi-lbl{font-size:11px;color:#64748b;margin-bottom:2px}',
            '.sc-v2-kpi-val{font-size:13.5px;font-weight:700;color:#0f172a;font-variant-numeric:tabular-nums;word-break:break-word}',
            '.sc-v2-kpi-sub{font-size:11px;color:#64748b;margin-top:2px}',
            '.sc-v2-advice{margin-top:9px;padding:8px 10px;border-radius:8px;background:#f8fafc;border:1px solid #e2e8f0;font-size:12.5px;line-height:1.55;color:#1e293b}',
            '.sc-v2-btn{display:inline-flex;align-items:center;gap:4px;padding:5px 10px;border-radius:7px;font-size:12px;font-weight:600;cursor:pointer;white-space:nowrap;border:1px solid #cbd5e1;background:#fff;color:#334155;transition:all .12s;line-height:1.25}',
            '.sc-v2-btn:hover:not(:disabled){background:#f1f5f9;border-color:#94a3b8;color:#0f172a}',
            '.sc-v2-btn:disabled{opacity:.55;cursor:not-allowed}',
            '.sc-v2-btn-primary{background:#2563eb;border-color:#2563eb;color:#fff}',
            '.sc-v2-btn-primary:hover:not(:disabled){background:#1d4ed8;border-color:#1d4ed8;color:#fff}',
            '.sc-v2-btn-buy{background:#dc2626;border-color:#dc2626;color:#fff}',
            '.sc-v2-btn-buy:hover:not(:disabled){background:#b91c1c;border-color:#b91c1c;color:#fff}',
            '.sc-v2-btn-sell{background:#0f766e;border-color:#0f766e;color:#fff}',
            '.sc-v2-btn-sell:hover:not(:disabled){background:#0d9488;border-color:#0d9488;color:#fff}',
            '.sc-v2-btn-half{background:#fffbeb;border-color:#f59e0b;color:#92400e}',
            '.sc-v2-btn-half:hover:not(:disabled){background:#fef3c7;border-color:#d97706;color:#78350f}',
            '.sc-v2-btn-ai{background:#f5f3ff;border-color:#c4b5fd;color:#6d28d9}',
            '.sc-v2-btn-ai:hover:not(:disabled){background:#ede9fe;border-color:#a78bfa;color:#5b21b6}',
            '.sc-v2-btn-copy{padding:3px 7px;font-size:11px;background:#f8fafc;border-color:#dbe2ee;color:#475569}',
            '.sc-v2-pill{display:inline-flex;align-items:center;gap:6px;padding:4px 10px;border-radius:999px;font-size:11.5px;font-weight:700;white-space:nowrap;border:1px solid #cbd5e1;background:#fff;color:#334155}',
            '.sc-v2-pill.is-live{background:#f0fdf4;border-color:#86efac;color:#166534}',
            '.sc-v2-pill.is-stale{background:#fef2f2;border-color:#fca5a5;color:#991b1b}',
            '.sc-v2-pill-dot{width:7px;height:7px;border-radius:50%;background:#94a3b8;display:inline-block}',
            '.sc-v2-pill.is-live .sc-v2-pill-dot{background:#16a34a}',
            '.sc-v2-pill.is-stale .sc-v2-pill-dot{background:#dc2626}',
            '.sc-v2-toast{position:fixed;left:50%;bottom:24px;transform:translateX(-50%);z-index:10050;padding:9px 16px;border-radius:10px;background:#0f172a;color:#f8fafc;font-size:12.5px;font-weight:600;box-shadow:0 12px 32px rgba(15,23,42,.35);pointer-events:none}',
            '.sc-v2-toast.ok{background:#166534}',
            '.sc-v2-toast.err{background:#991b1b}',
            '@media (max-width:640px){.sc-v2-card{padding:12px}.sc-v2-item{padding:11px}.sc-v2-kpis{grid-template-columns:repeat(2,minmax(0,1fr))}}'
        ].join('\n');
        document.head.appendChild(st);
    }

    function showToast(msg, kind) {
        if (typeof document === 'undefined') return;
        var old = document.getElementById('scV2Toast');
        if (old) old.remove();
        var t = document.createElement('div');
        t.id = 'scV2Toast';
        t.className = 'sc-v2-toast' + (kind ? ' ' + kind : '');
        t.textContent = String(msg || '');
        document.body.appendChild(t);
        setTimeout(function () { if (t.parentNode) t.remove(); }, 2600);
    }

    function copyText(text, label) {
        var val = String(text || '').trim();
        if (!val) return;
        if (typeof navigator !== 'undefined' && navigator.clipboard && typeof navigator.clipboard.writeText === 'function') {
            navigator.clipboard.writeText(val).then(function () {
                showToast('📋 已复制 ' + (label || val), 'ok');
            }).catch(function () { fallbackCopy(val, label); });
        } else {
            fallbackCopy(val, label);
        }
    }

    function fallbackCopy(val, label) {
        if (typeof document === 'undefined') return;
        var ta = document.createElement('textarea');
        ta.value = val;
        ta.style.cssText = 'position:fixed;left:-9999px;top:0';
        document.body.appendChild(ta);
        ta.select();
        try { document.execCommand('copy'); showToast('📋 已复制 ' + (label || val), 'ok'); } catch (e) {}
        ta.remove();
    }

    function genRequestId() {
        try {
            if (typeof crypto !== 'undefined' && crypto.getRandomValues) {
                return Array.from(crypto.getRandomValues(new Uint8Array(16)), function (v) {
                    return v.toString(16).padStart(2, '0');
                }).join('');
            }
        } catch (e) {}
        var out = '';
        while (out.length < 32) out += Math.floor(Math.random() * 16).toString(16);
        return out.slice(0, 32);
    }

    function isCnTradingWindow() {
        try {
            var now = new Date(new Date().toLocaleString('en-US', { timeZone: 'Asia/Shanghai' }));
            var day = now.getDay();
            if (day === 0 || day === 6) return false;
            var hm = now.getHours() * 60 + now.getMinutes();
            return (hm >= 9 * 60 + 15 && hm <= 11 * 60 + 35) || (hm >= 12 * 60 + 55 && hm <= 15 * 60 + 5);
        } catch (e) {
            return false;
        }
    }

    function openAiFloatWithContext(code, question) {
        if (typeof global.openAiStockFloat === 'function') {
            global.openAiStockFloat({ stockCode: code || '', question: question || '' });
            return;
        }
        if (typeof global.switchTab === 'function') {
            global.switchTab(code ? 'ai-stock' : 'ai-general');
        }
    }

    function openKline(code, name) {
        if (activeOpts && typeof activeOpts.openChart === 'function') {
            activeOpts.openChart(code, name || code);
            return;
        }
        if (typeof global.openKlineModal === 'function') {
            global.openKlineModal(code, name || code);
            return;
        }
        if (typeof global.openStockDetail === 'function') {
            global.openStockDetail(code);
        }
    }

    function splitHoldings(rawItems, compoundSizing) {
        var main = [], tiny = [];
        (rawItems || []).forEach(function (h) {
            if (!h || h.source === 'PAPER_V2') return;
            var mv = Number(h.market_value || 0);
            if (!mv && h.close && h.qty) mv = Number(h.close) * Number(h.qty);
            if (h.source === 'GUOJIN_REAL' && mv > 0 && mv < TINY_RESIDUE_YUAN) {
                tiny.push(h);
            } else {
                main.push(h);
            }
        });
        var cs = compoundSizing || {};
        return {
            main: main,
            tiny: tiny,
            usedSlots: main.length,
            isFull: main.length >= MAX_HOLDING_SLOTS,
            currentEquity: numericValue(cs.current_equity),
            remainingCash: numericValue(cs.available_cash)
        };
    }

    function openCompoundConfigModal(cs, onSaved) {
        if (typeof document === 'undefined') return;
        var old = document.getElementById('scCompoundCfgOverlay');
        if (old) old.remove();
        var curCap = (cs && cs.initial_capital) || ACCOUNT_BASE_YUAN;
        var curEq = (cs && cs.current_equity) || curCap;
        var wrap = document.createElement('div');
        wrap.id = 'scCompoundCfgOverlay';
        wrap.style.cssText = 'position:fixed;inset:0;z-index:1320;background:rgba(15,23,42,.52);display:flex;align-items:center;justify-content:center;padding:16px';
        wrap.innerHTML =
            '<div style="background:#fff;border-radius:14px;width:430px;max-width:96vw;padding:18px 20px;box-shadow:0 24px 60px rgba(15,23,42,.3);font-size:13px;color:#0f172a">' +
            '<div style="display:flex;justify-content:space-between;align-items:center;margin-bottom:10px">' +
            '<h3 style="margin:0;font-size:15.5px">⚙️ 校准真复利基准本金 &amp; 连亏刹车</h3>' +
            '<button type="button" id="scCcClose" class="sc-v2-btn" style="padding:3px 9px">✕</button>' +
            '</div>' +
            '<div style="font-size:12px;color:#475569;line-height:1.55;margin-bottom:11px">系统按 <b>基准本金 + 本期已平仓盈亏 + 持仓浮盈亏</b> 实时计算真复利净值（当前净值 <b>¥' + fmtNum(curEq, 0) + '</b>）；每次平仓亏损自动触发 SM_BRAKE（亏 1 笔减半仓、连亏 2 笔降 1/4，盈利 1 笔恢复 100% 复利）。</div>' +
            '<form id="scCcForm" style="display:grid;gap:10px">' +
            '<div><label style="display:block;font-size:12px;font-weight:600;margin-bottom:4px">复利起步/校准本金（元）</label>' +
            '<input id="scCcCap" type="number" step="100" min="1000" max="50000000" required value="' + esc(curCap) + '" style="width:100%;padding:8px 10px;border:1px solid #cbd5e1;border-radius:8px;font-size:14px;font-variant-numeric:tabular-nums"></div>' +
            '<label style="display:flex;align-items:center;gap:6px;font-size:12px;cursor:pointer">' +
            '<input id="scCcReset" type="checkbox"> 从此刻起重新起算盈亏与连亏刹车（增减资或重置账户时勾选）</label>' +
            '<div id="scCcErr" style="display:none;color:#b91c1c;background:#fef2f2;padding:7px 9px;border-radius:8px;font-size:12px"></div>' +
            '<div style="display:flex;justify-content:flex-end;gap:8px;margin-top:4px">' +
            '<button type="button" id="scCcCancel" class="sc-v2-btn">取消</button>' +
            '<button type="submit" id="scCcSubmit" class="sc-v2-btn sc-v2-btn-primary">✅ 保存并重算仓位</button>' +
            '</div></form></div>';
        document.body.appendChild(wrap);
        var close = function () { wrap.remove(); };
        wrap.addEventListener('click', function (ev) { if (ev.target === wrap) close(); });
        wrap.querySelector('#scCcClose').addEventListener('click', close);
        wrap.querySelector('#scCcCancel').addEventListener('click', close);
        wrap.querySelector('#scCcForm').addEventListener('submit', function (ev) {
            ev.preventDefault();
            var capVal = parseFloat(wrap.querySelector('#scCcCap').value || '0');
            var rst = !!wrap.querySelector('#scCcReset').checked;
            var errEl = wrap.querySelector('#scCcErr');
            var btn = wrap.querySelector('#scCcSubmit');
            if (!isFinite(capVal) || capVal < 1000) {
                errEl.style.display = 'block'; errEl.textContent = '本金至少 1,000 元'; return;
            }
            btn.disabled = true; btn.textContent = '保存中…';
            fetch('/api/market/compound-account?initial_capital=' + encodeURIComponent(capVal) + '&reset_epoch_now=' + (rst ? 'true' : 'false'), { method: 'POST' })
                .then(function (r) { return r.json(); })
                .then(function (d) {
                    if (d && d.status === 'ok') {
                        close();
                        showToast('✅ 真复利基准已更新为 ¥' + fmtNum(capVal, 0), 'ok');
                        if (typeof onSaved === 'function') onSaved(d);
                    } else {
                        btn.disabled = false; btn.textContent = '✅ 保存并重算仓位';
                        errEl.style.display = 'block'; errEl.textContent = (d && (d.detail || d.error)) || '保存失败';
                    }
                }).catch(function () {
                    btn.disabled = false; btn.textContent = '✅ 保存并重算仓位';
                    errEl.style.display = 'block'; errEl.textContent = '网络请求失败';
                });
        });
    }

    function numericValue(value) {
        return (typeof value === 'number' || (typeof value === 'string' && value.trim())) && Number.isFinite(Number(value))
            ? Number(value) : null;
    }

    // The pool age uses the newest quote. A different stock may already be stale.
    function quoteAge(data, item) {
        var age = numericValue(data.quote_age_seconds);
        if (!data.quote_is_live || age == null || age < 0) return null;
        if (item) {
            var now = Date.parse(String(data.server_now || '').replace(' ', 'T') + '+08:00');
            var snap = Date.parse(String(item.live_snapshot_at || '').replace(' ', 'T') + '+08:00');
            if (!item.quote_is_live || !Number.isFinite(now - snap) || now < snap) return null;
            age = Math.max(age, (now - snap) / 1000);
        }
        var elapsed = Math.max(0, Math.floor((Date.now() - lastLoadedAtMs) / 1000));
        if (age + elapsed <= 60) nextQuoteExpiry = Math.min(nextQuoteExpiry, lastLoadedAtMs + (61 - age) * 1000);
        return age + elapsed;
    }

    function buildFreshnessState(data) {
        if (data && data.quote_is_live) {
            var age = quoteAge(data);
            if (age == null) return { cls: 'is-stale', text: '行情时间未知 · 暂停开仓' };
            if (age > 60) return { cls: 'is-stale', text: '行情已超时(' + age + '秒前) · 暂停开仓' };
            return { cls: 'is-live', text: age + '秒前更新 · 15s自动刷' };
        }
        var closeTd = String((data && (data.close_trade_date || data.trade_date)) || '—');
        var fastNote = (data && data.fast_mode) ? ' · AI研判加载中' : '';
        return { cls: '', text: '盘后基线 · 收盘 ' + closeTd + fastNote };
    }

    function updateFreshnessPill(rootEl) {
        if (!rootEl || !lastPayload) return;
        var pill = rootEl.querySelector('#scFreshnessPill');
        if (!pill) return;
        var st = buildFreshnessState(lastPayload);
        pill.className = 'sc-v2-pill' + (st.cls ? ' ' + st.cls : '');
        pill.innerHTML = '<span class="sc-v2-pill-dot" aria-hidden="true"></span><span>' + esc(st.text) + '</span>';
    }

    /* ===== Built-in 3-Second Quick Trade Logger Modal ===== */
    function openQuickTradeModal(cfg) {
        if (typeof document === 'undefined') return;
        cfg = cfg || {};
        var old = document.getElementById('scQuickTradeOverlay');
        if (old) old.remove();
        var side = String(cfg.side || 'buy').toLowerCase() === 'sell' ? 'sell' : 'buy';
        var isSell = side === 'sell';
        var editableCode = !cfg.code;
        var initCode = String(cfg.code || '').trim().slice(0, 6);
        var initName = String(cfg.name || '').trim();
        var initPx = cfg.price != null && Number(cfg.price) > 0 ? Number(cfg.price) : '';
        var maxHeld = parseInt(cfg.heldShares || '0', 10) || 0;
        var initShares = parseInt(cfg.shares || '0', 10) || (isSell ? maxHeld : 100);
        if (initShares < 100 && (!isSell || maxHeld >= 100)) initShares = 100;

        var wrap = document.createElement('div');
        wrap.id = 'scQuickTradeOverlay';
        wrap.style.cssText = 'position:fixed;inset:0;z-index:1300;background:rgba(15,23,42,.52);display:flex;align-items:center;justify-content:center;padding:16px';
        var titleTxt = isSell
            ? ('📝 3秒记卖出：' + esc(initCode + (initName ? ' ' + initName : '')))
            : (editableCode ? '➕ 手动补录东财持仓（3秒同步）' : ('📝 3秒记买入：' + esc(initCode + (initName ? ' ' + initName : ''))));
        var halfShares = maxHeld >= 200 ? Math.floor((maxHeld / 2) / 100) * 100 : maxHeld;
        var quickChipsHtml = '';
        if (isSell && maxHeld > 0) {
            quickChipsHtml = '<div style="display:flex;gap:6px;flex-wrap:wrap;margin-top:6px">' +
                (maxHeld >= 200 ? '<button type="button" class="sc-v2-btn sc-v2-btn-half" data-qt-shares="' + halfShares + '">卖一半 (' + halfShares + '股)</button>' : '') +
                '<button type="button" class="sc-v2-btn sc-v2-btn-sell" data-qt-shares="' + maxHeld + '">全部清仓 (' + maxHeld + '股)</button>' +
                '</div>';
        } else if (!isSell) {
            var csNow = (lastPayload && lastPayload.compound_sizing) || {};
            var aYuan = Math.max(1000, Math.round(Number(csNow.a_budget_yuan || 10000)));
            var sYuan = Math.max(2000, Math.round(Number(csNow.s_budget_yuan || 30000)));
            quickChipsHtml = '<div style="display:flex;gap:6px;flex-wrap:wrap;margin-top:6px">' +
                (cfg.suggestedShares >= 100 ? '<button type="button" class="sc-v2-btn" data-qt-shares="' + cfg.suggestedShares + '">按复利建议 (' + cfg.suggestedShares + '股)</button>' : '') +
                '<button type="button" class="sc-v2-btn" data-qt-yuan="' + aYuan + '">A档 ¥' + fmtNum(aYuan, 0) + '</button>' +
                '<button type="button" class="sc-v2-btn" data-qt-yuan="' + sYuan + '">S档 ¥' + fmtNum(sYuan, 0) + '</button>' +
                '</div>';
        }

        wrap.innerHTML =
            '<div style="background:#fff;border-radius:14px;width:440px;max-width:96vw;padding:18px 20px;box-shadow:0 24px 60px rgba(15,23,42,.3);font-size:13px;color:#0f172a">' +
            '<div style="display:flex;justify-content:space-between;align-items:center;gap:8px;margin-bottom:10px">' +
            '<h3 style="margin:0;font-size:15.5px">' + titleTxt + '</h3>' +
            '<button type="button" id="scQtClose" class="sc-v2-btn" style="padding:3px 9px">✕</button>' +
            '</div>' +
            '<div style="font-size:12px;color:#64748b;margin-bottom:12px">仅记录你在东方财富的真实成交，用于同步槽位、剩余现金与止损提醒，<b>绝不触发券商自动下单</b>。</div>' +
            '<form id="scQtForm" style="display:grid;gap:10px">' +
            (editableCode
                ? '<div><label style="display:block;font-size:12px;font-weight:600;margin-bottom:4px">6位股票代码</label><input id="scQtCode" maxlength="6" placeholder="如 000938 或 600150" value="' + esc(initCode) + '" style="width:100%;padding:8px 10px;border:1px solid #cbd5e1;border-radius:8px;font-size:14px;font-family:ui-monospace,monospace"></div>'
                : '<input type="hidden" id="scQtCode" value="' + esc(initCode) + '">') +
            '<div style="display:grid;grid-template-columns:1fr 1fr;gap:10px">' +
            '<div><label style="display:block;font-size:12px;font-weight:600;margin-bottom:4px">实际成交价（元）</label><input id="scQtPrice" type="number" step="0.001" min="0.01" required value="' + esc(initPx) + '" style="width:100%;padding:8px 10px;border:1px solid #cbd5e1;border-radius:8px;font-size:14px;font-variant-numeric:tabular-nums"></div>' +
            '<div><label style="display:block;font-size:12px;font-weight:600;margin-bottom:4px">成交股数（支持分批）</label><input id="scQtShares" type="number" step="100" min="1" required value="' + esc(initShares) + '" style="width:100%;padding:8px 10px;border:1px solid #cbd5e1;border-radius:8px;font-size:14px;font-variant-numeric:tabular-nums"></div>' +
            '</div>' +
            quickChipsHtml +
            '<div id="scQtEst" style="background:#f8fafc;border:1px solid #e2e8f0;border-radius:8px;padding:8px 10px;font-size:12px;color:#334155"></div>' +
            '<div id="scQtErr" style="display:none;color:#b91c1c;background:#fef2f2;border:1px solid #fecaca;border-radius:8px;padding:7px 10px;font-size:12px"></div>' +
            '<div style="display:flex;justify-content:flex-end;gap:8px;margin-top:4px">' +
            '<button type="button" id="scQtCancel" class="sc-v2-btn">取消</button>' +
            '<button type="submit" id="scQtSubmit" class="sc-v2-btn ' + (isSell ? 'sc-v2-btn-sell' : 'sc-v2-btn-buy') + '" style="padding:7px 16px">' + (isSell ? '✅ 确认记卖出' : '✅ 确认记买入') + '</button>' +
            '</div></form></div>';
        document.body.appendChild(wrap);

        var close = function () { wrap.remove(); };
        wrap.addEventListener('click', function (ev) { if (ev.target === wrap) close(); });
        wrap.querySelector('#scQtClose').addEventListener('click', close);
        wrap.querySelector('#scQtCancel').addEventListener('click', close);

        var codeEl = wrap.querySelector('#scQtCode');
        var pxEl = wrap.querySelector('#scQtPrice');
        var shEl = wrap.querySelector('#scQtShares');
        var estEl = wrap.querySelector('#scQtEst');
        var errEl = wrap.querySelector('#scQtErr');
        var subBtn = wrap.querySelector('#scQtSubmit');
        var reqId = genRequestId();

        function updateEst() {
            var p = Number(pxEl.value || 0), s = parseInt(shEl.value || '0', 10) || 0;
            if (p > 0 && s > 0) {
                estEl.innerHTML = '预计成交金额 <b>¥' + fmtNum(p * s, 0) + '</b>' +
                    (isSell
                        ? (maxHeld > 0 ? (' · 卖后预计剩余 <b>' + Math.max(0, maxHeld - s) + ' 股</b>') : '')
                        : (cfg.stop > 0 ? ' · 原计划止损 <b style="color:#dc2626">' + fmtNum(cfg.stop, 2) + '</b>' : ' · 请核对实际成交记录'));
            } else {
                estEl.textContent = '请输入成交价格与股数';
            }
        }
        pxEl.addEventListener('input', updateEst);
        shEl.addEventListener('input', updateEst);
        updateEst();

        wrap.querySelectorAll('[data-qt-shares]').forEach(function (b) {
            b.addEventListener('click', function () {
                shEl.value = b.getAttribute('data-qt-shares');
                updateEst();
            });
        });
        wrap.querySelectorAll('[data-qt-yuan]').forEach(function (b) {
            b.addEventListener('click', function () {
                var y = Number(b.getAttribute('data-qt-yuan') || 0);
                var p = Number(pxEl.value || 0);
                if (y > 0 && p > 0) {
                    shEl.value = Math.max(100, Math.floor((y / p) / 100) * 100);
                    updateEst();
                }
            });
        });

        wrap.querySelector('#scQtForm').addEventListener('submit', function (ev) {
            ev.preventDefault();
            errEl.style.display = 'none';
            var code = String(codeEl.value || '').trim().slice(0, 6);
            var px = Number(pxEl.value || 0);
            var sh = parseInt(shEl.value || '0', 10);
            if (!/^\d{6}$/.test(code)) {
                errEl.textContent = '请输入正确的 6 位股票代码';
                errEl.style.display = 'block';
                return;
            }
            if (!(px > 0) || !(sh > 0)) {
                errEl.textContent = '成交价格和股数必须大于 0';
                errEl.style.display = 'block';
                return;
            }
            if (isSell && maxHeld > 0 && sh > maxHeld) {
                errEl.textContent = '卖出股数不能超过当前持仓 ' + maxHeld + ' 股';
                errEl.style.display = 'block';
                return;
            }
            subBtn.disabled = true;
            subBtn.textContent = '同步中…';
            fetch('/api/portfolio/transact/' + encodeURIComponent(code), {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify({
                    request_id: reqId,
                    stock_code: code,
                    trans_type: side,
                    price: px,
                    shares: sh,
                    note: isSell ? '今日交易台3秒记卖出' : '今日交易台3秒记买入'
                })
            }).then(function (r) { return r.json(); }).then(function (d) {
                if (d && (d.status === 'ok' || d.ok)) {
                    close();
                    showToast('✅ 已同步：' + (isSell ? '卖出 ' : '买入 ') + code + ' ' + sh + '股 @ ¥' + fmtNum(px, 2), 'ok');
                    if (activeContainer) {
                        global.SoloCockpit.load(currentRequestedDate, activeContainer, activeOpts);
                    }
                } else {
                    subBtn.disabled = false;
                    subBtn.textContent = isSell ? '✅ 确认记卖出' : '✅ 确认记买入';
                    errEl.textContent = (d && (d.detail || d.error || d.message)) || '同步失败，请稍后重试';
                    errEl.style.display = 'block';
                }
            }).catch(function () {
                subBtn.disabled = false;
                subBtn.textContent = isSell ? '✅ 确认记卖出' : '✅ 确认记买入';
                errEl.textContent = '网络请求失败，请检查服务是否在线';
                errEl.style.display = 'block';
            });
        });
    }

    /* ===== Guojin QMT Live Broker Control (Isolated inside Settings Drawer) ===== */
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
            ? 'padding:6px 12px;border:none;border-radius:8px;background:#dc2626;color:#fff;font-weight:700;cursor:pointer;font-size:12px'
            : 'padding:6px 12px;border:1px solid #475569;border-radius:8px;background:#0f172a;color:#f8fafc;font-weight:700;cursor:pointer;font-size:12px';
        var h = '<div class="sc-v2-row" style="margin-bottom:8px">' +
            '<div><div style="font-size:11px;color:#64748b;font-weight:600">🏦 国金证券 QMT 连接与半自动总开关（仅用于高级实盘连接）</div>' +
            '<div style="display:flex;align-items:center;gap:6px;flex-wrap:wrap;margin-top:4px">' +
            badge(on ? '🔥 国金实盘总开关：已开启' : '🔒 国金实盘总开关：已关闭（模拟/只读）', on ? 'danger' : 'safe') +
            badge(st.bridge_online ? '🟢 本机国金QMT已连接' : '⚪ 本机国金QMT未运行', st.bridge_online ? 'safe' : 'neutral') +
            (st.account_mask ? '<span style="font-size:12px;color:#475569">账号 ' + esc(st.account_mask) + '</span>' : '') +
            '</div></div>' +
            '<div class="sc-v2-actions">' +
            '<button type="button" id="scScanTriggersBtn" class="sc-v2-btn">⚡ 扫描盘中触发</button>' +
            '<button type="button" id="scLiveSwitchBtn" style="' + switchBtnStyle + '">' +
            (on ? '⏹ 立即关闭实盘' : '🔓 开启国金实盘开关') + '</button></div></div>';

        h += '<div style="display:grid;grid-template-columns:repeat(auto-fit,minmax(200px,1fr));gap:8px;font-size:12px;background:#f8fafc;border:1px solid #e2e8f0;border-radius:8px;padding:8px 10px;margin-bottom:8px">' +
            '<div><span style="color:#64748b">国金总资产 / 可用现金</span><br><b>' + (acc.synced ? ('¥' + fmtNum(acc.total_asset, 0) + ' / ¥' + fmtNum(acc.cash, 0)) : '待本机桥接同步') + '</b></div>' +
            '<div><span style="color:#64748b">持仓市值 / 回撤</span><br><b>' + (acc.synced ? ('¥' + fmtNum(acc.market_value, 0) + ' (' + esc(acc.position_count) + '只) · 回撤 ' + fmtNum(acc.drawdown_pct, 2) + '%') : '—') + '</b></div>' +
            '<div style="display:flex;align-items:center;gap:4px;flex-wrap:wrap">' +
            '<span>单笔¥</span><input id="scLimSingle" type="number" value="' + esc(rl.max_single_order_yuan || 20000) + '" style="width:68px;padding:2px 4px;border:1px solid #cbd5e1;border-radius:4px;font-size:11.5px">' +
            '<span>单日¥</span><input id="scLimDaily" type="number" value="' + esc(rl.max_daily_buy_yuan || 50000) + '" style="width:68px;padding:2px 4px;border:1px solid #cbd5e1;border-radius:4px;font-size:11.5px">' +
            '<span>熔断%</span><input id="scLimLoss" type="number" step="0.5" value="' + esc(rl.max_daily_loss_pct || 2.0) + '" style="width:44px;padding:2px 4px;border:1px solid #cbd5e1;border-radius:4px;font-size:11.5px">' +
            '<button type="button" id="scSaveLimitsBtn" class="sc-v2-btn" style="padding:2px 8px;font-size:11px">保存</button>' +
            '</div></div>';

        h += '<div id="scLiveOrderBox" style="display:none;background:#fffbeb;border:1px solid #fcd34d;border-radius:8px;padding:10px;margin-bottom:8px;font-size:12.5px"></div>';

        var triggers = st.pending_triggers || [];
        if (triggers.length) {
            h += '<div style="background:#fff7ed;border:1px solid #fdba74;border-radius:8px;padding:8px 10px;margin-bottom:8px">' +
                '<div style="font-size:12px;font-weight:700;color:#9a3412;margin-bottom:6px">⚡ 待确认国金盘中触发信号（' + triggers.length + ' 条）</div>' +
                triggers.slice(0, 6).map(function (t) {
                    var isSell = t.side === 'SELL';
                    return '<div class="sc-v2-row" style="padding:5px 0;border-top:1px dashed #fed7aa;font-size:12px">' +
                        '<div>' + badge(isSell ? '🟢 止损卖出' : '🔴 绿灯买入', isSell ? 'safe' : 'danger') +
                        ' <b>' + esc(t.stock_code + ' ' + t.stock_name) + '</b> · ¥' + fmtNum(t.suggested_price, 3) + ' × ' + esc(t.suggested_qty) + '股</div>' +
                        '<div class="sc-v2-actions">' +
                        '<button type="button" data-sc-trig-confirm="' + esc(t.trigger_uid) + '" data-sc-trig-summary="' + esc((isSell ? '卖出 ' : '买入 ') + t.stock_code + ' ' + t.stock_name + ' | 限价 ¥' + fmtNum(t.suggested_price, 3) + ' × ' + t.suggested_qty + ' 股 | 理由：' + (t.reason || '')) + '" class="sc-v2-btn sc-v2-btn-buy" style="padding:3px 8px;font-size:11px">✅ 确认报送</button>' +
                        '<button type="button" data-sc-trig-dismiss="' + esc(t.trigger_uid) + '" class="sc-v2-btn" style="padding:3px 8px;font-size:11px">忽略</button>' +
                        '</div></div>';
                }).join('') + '</div>';
        }
        if (orders.length) {
            h += '<div style="overflow-x:auto"><table style="width:100%;border-collapse:collapse;font-size:12px"><thead><tr style="border-bottom:1px solid #e2e8f0;color:#64748b">' +
                '<th style="text-align:left;padding:4px">时间</th><th style="text-align:left;padding:4px">方向/标的</th><th style="text-align:left;padding:4px">价格×股数</th><th style="text-align:left;padding:4px">状态</th><th style="text-align:left;padding:4px">操作</th></tr></thead><tbody>' +
                orders.slice(0, 8).map(function (o) {
                    var tone = o.status === 'SUBMITTED' || o.status === 'FILLED' ? 'safe' : (o.status === 'AWAITING_RECHECK' ? 'warning' : 'danger');
                    return '<tr style="border-bottom:1px solid #f1f5f9"><td style="padding:4px">' + esc(String(o.created_at || '').slice(5, 19)) + '</td>' +
                        '<td style="padding:4px"><b>' + esc(o.side === 'BUY' ? '买' : '卖') + ' ' + esc(o.stock_code + ' ' + o.stock_name) + '</b></td>' +
                        '<td style="padding:4px">¥' + fmtNum(o.limit_price, 3) + ' × ' + esc(o.quantity) + '</td>' +
                        '<td style="padding:4px">' + badge(o.status, tone) + ' <span style="color:#475569">' + esc(o.broker_msg || '') + '</span></td>' +
                        '<td style="padding:4px">' + (o.status === 'AWAITING_RECHECK' ? '<button type="button" data-sc-cancel-uid="' + esc(o.order_uid) + '" class="sc-v2-btn" style="padding:2px 7px;font-size:11px;color:#dc2626;border-color:#fca5a5">撤单</button>' : '—') + '</td></tr>';
                }).join('') + '</tbody></table></div>';
        }
        box.innerHTML = h;

        var swBtn = box.querySelector('#scLiveSwitchBtn');
        if (swBtn) {
            swBtn.addEventListener('click', function () {
                var target = !on;
                if (target && !window.confirm('确认开启【国金证券实盘总开关】？\n开启后仍须你逐笔确认，由已解锁的同账户 QMT 桥接复核后才会报送真实委托。')) return;
                swBtn.disabled = true;
                fetch('/api/live-broker/switch', {
                    method: 'POST', headers: { 'Content-Type': 'application/json' },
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
                    method: 'POST', headers: { 'Content-Type': 'application/json' },
                    body: JSON.stringify({ enabled: on, max_single_order_yuan: ms, max_daily_buy_yuan: md, max_daily_loss_pct: ml })
                }).then(function (r) { return r.json(); }).then(function (ns) {
                    liveBrokerState = ns;
                    renderLiveBrokerCard(ns, box, rootEl);
                }).catch(function () { svBtn.disabled = false; });
            });
        }
        box.querySelectorAll('[data-sc-cancel-uid]').forEach(function (btn) {
            btn.addEventListener('click', function () {
                btn.disabled = true;
                fetch('/api/live-broker/order/' + encodeURIComponent(btn.getAttribute('data-sc-cancel-uid')) + '/cancel', { method: 'POST' })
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
                    }).catch(function () { scanBtn.disabled = false; scanBtn.textContent = '⚡ 扫描盘中触发'; });
            });
        }
        box.querySelectorAll('[data-sc-trig-confirm]').forEach(function (btn) {
            btn.addEventListener('click', function () {
                var uid = btn.getAttribute('data-sc-trig-confirm');
                var summary = '账户 ' + (st.account_mask || '未知') + ' | ' + (btn.getAttribute('data-sc-trig-summary') || uid);
                if (!window.confirm('确认向国金证券实盘报送以下委托？\n\n' + summary)) return;
                btn.disabled = true;
                fetch('/api/live-broker/triggers/' + encodeURIComponent(uid) + '/confirm', { method: 'POST' })
                    .then(function (r) { return r.json(); })
                    .then(function (res) {
                        if (!res || !res.accepted) window.alert('风控拦截：' + ((res && res.message) || '提交失败'));
                        loadLiveBrokerCard(rootEl);
                    }).catch(function () { btn.disabled = false; });
            });
        });
        box.querySelectorAll('[data-sc-trig-dismiss]').forEach(function (btn) {
            btn.addEventListener('click', function () {
                btn.disabled = true;
                fetch('/api/live-broker/triggers/' + encodeURIComponent(btn.getAttribute('data-sc-trig-dismiss')) + '/dismiss', { method: 'POST' })
                    .then(function () { loadLiveBrokerCard(rootEl); });
            });
        });
    }

    function stockLink(code, name) {
        return '<a href="javascript:void(0)" data-sc-diag="' + esc(code) + '" style="color:#2563eb;font-weight:700;text-decoration:none" title="点击秒诊明日怎么走">' +
            esc(code) + ' ' + esc(name || '') + '</a>' +
            ' <a href="javascript:void(0)" data-sc-kline="' + esc(code) + '" data-sc-name="' + esc(name || '') + '" style="font-size:11px;color:#64748b;text-decoration:none;margin-left:2px" title="查看K线/分时">[K线]</a>';
    }

    function runDiagnosis(code, rootEl) {
        var clean = String(code || '').trim().slice(0, 6);
        var out = rootEl && rootEl.querySelector('#scDiagOut');
        if (!out) return;
        if (!/^\d{6}$/.test(clean)) {
            out.innerHTML = '<div style="color:#b91c1c;font-size:13px">请输入 6 位股票代码（例如 000938、600271）</div>';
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
                '<div class="sc-v2-row" style="margin-bottom:8px">' +
                '<strong style="font-size:14.5px">' + esc(d.stock_code + ' ' + d.stock_name) + ' <span style="font-weight:400;color:#64748b;font-size:12px">(' + esc(d.industry) + ' · ' + esc(d.trade_date) + ')</span></strong>' +
                '<div class="sc-v2-actions">' +
                badge(diag.label || '已诊断', diag.severity || 'neutral') +
                '<button type="button" class="sc-v2-btn" data-sc-kline="' + esc(d.stock_code) + '" data-sc-name="' + esc(d.stock_name) + '">📈 K线</button>' +
                '<button type="button" class="sc-v2-btn sc-v2-btn-ai" data-sc-ask-ai="' + esc(d.stock_code) + '" data-sc-ask-q="' + esc('请结合最新量价与资金，帮我深度诊断 ' + d.stock_code + ' ' + d.stock_name + ' 明天怎么走、买点与止损位在哪？') + '">🧠 问AI</button>' +
                '</div></div>' +
                (lms.length ? '<div style="background:#fef2f2;border:1px solid #fca5a5;color:#991b1b;border-radius:6px;padding:6px 8px;font-size:12px;margin-bottom:8px">💣 <b>排雷告警：</b>' + esc(lms.join('；')) + '</div>' : '') +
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
                '</ul>' +
                '<div style="margin-top:8px;padding-top:8px;border-top:1px dashed #cbd5e1">' +
                '<button type="button" id="scDiagAiBtn" class="sc-v2-btn sc-v2-btn-ai">🧠 AI 深度诊股（一键生成3句纪律）</button>' +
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

    function buildCopilotBadge(cp, fastMode) {
        var src = String((cp && cp.source) || '').toLowerCase();
        var tm = String((cp && cp.generated_at) || '').slice(11, 16);
        if (src === 'antigravity' || src === 'gemini' || src === 'deepseek') {
            var lbl = src === 'antigravity' ? 'Antigravity AI' : (src === 'deepseek' ? 'DeepSeek AI' : 'Gemini 4');
            return badge('🧠 ' + lbl + (tm ? ' · ' + tm : ''), 'safe');
        }
        if (fastMode && (!cp || !cp.text)) {
            return badge('⏳ AI 参谋同步中…', 'info');
        }
        return badge((cp && cp.refreshing_llm) ? '⚡ 数据速判（AI 后台生成中…）' : ('⚡ 数据速判' + (tm ? ' · ' + tm : '')), 'neutral');
    }

    function holdingQuoteLabel(h, data) {
        if (!h.quote_is_live) return '收盘记录';
        var age = quoteAge(data, h);
        return age == null ? '行情时间未知' : (age > 60 ? '行情已超时' : '实时行情');
    }

    function renderHoldingCardHtml(h, fastMode, data) {
        var px = h.live_price != null ? Number(h.live_price) : Number(h.close || 0);
        var chg = h.live_change_pct != null ? Number(h.live_change_pct) : h.change_pct;
        var cost = Number(h.cost_price || 0);
        var qty = parseInt(h.qty || '0', 10) || 0;
        var dec = px > 0 && px < 5 ? 3 : 2;
        var mv = Number(h.market_value || (px > 0 && qty > 0 ? px * qty : 0));
        var pnlPct = h.pnl_pct != null ? Number(h.pnl_pct) : (cost > 0 && px > 0 ? ((px / cost - 1) * 100) : null);
        var pnlYuan = (cost > 0 && px > 0 && qty > 0) ? ((px - cost) * qty) : null;
        var hardStop = cost > 0 ? (cost * 0.95) : null;
        var stopDist = (hardStop && px > 0) ? ((px / hardStop - 1) * 100) : null;
        var tpHalf = cost > 0 ? (cost * 1.075) : null;
        var halfQty = qty >= 200 ? Math.floor((qty / 2) / 100) * 100 : 0;
        var sevCls = h.severity === 'danger' ? 'is-danger' : (h.severity === 'safe' ? 'is-safe' : 'is-warn');
        var dnH = h.drive_nature || null;
        var raH = (h.regulatory_anomaly && h.regulatory_anomaly.has_risk) ? h.regulatory_anomaly : null;
        var srcLabel = h.source === 'USER_MAIN_PORTFOLIO' ? '东财主账户' : (h.source === 'GUOJIN_REAL' ? '国金实盘' : '实盘持仓');
        var aiPrompt = '帮我诊断实盘持仓 ' + h.stock_code + ' ' + (h.stock_name || '') +
            '（现价 ' + fmtNum(px, dec) + (cost ? '，成本 ' + fmtNum(cost, dec) : '') +
            (pnlPct != null ? '，浮盈 ' + (pnlPct >= 0 ? '+' : '') + pnlPct.toFixed(2) + '%' : '') +
            '），结合量价、5日线和板块走势给出今天明确的持仓/止盈/止损操作建议。';

        return '<div class="sc-v2-item ' + sevCls + '">' +
            '<div class="sc-v2-row">' +
            '<div style="min-width:0">' +
            '<div style="display:flex;align-items:center;gap:6px;flex-wrap:wrap">' +
            '<strong style="font-size:15.5px;color:#0f172a">' + esc(h.stock_name || h.stock_code) + '</strong>' +
            '<code style="font-size:12.5px;color:#475569">' + esc(h.stock_code) + '</code>' +
            '<button type="button" class="sc-v2-btn sc-v2-btn-copy" data-sc-copy="' + esc(h.stock_code) + '" data-sc-copy-lbl="' + esc(h.stock_code + ' ' + (h.stock_name || '')) + '">📋 复制</button>' +
            badge(h.label || '持仓状态未知', h.severity || 'neutral') +
            ((dnH && dnH.label) ? '<span title="' + esc(dnH.reason || '') + '">' + badge(dnH.label, dnH.tone || 'neutral') + '</span>' : '') +
            (raH ? '<span title="' + esc(raH.reason || '') + '">' + badge(raH.short_label || raH.label, raH.tone || 'warning') + '</span>' : '') +
            '<span style="font-size:11.5px;color:#64748b">' + esc((h.industry ? h.industry + ' · ' : '') + srcLabel) + '</span>' +
            '</div></div>' +
            '<div class="sc-v2-actions">' +
            '<button type="button" class="sc-v2-btn" data-sc-kline="' + esc(h.stock_code) + '" data-sc-name="' + esc(h.stock_name || '') + '">📈 K线</button>' +
            '<button type="button" class="sc-v2-btn sc-v2-btn-ai" data-sc-ask-ai="' + esc(h.stock_code) + '" data-sc-ask-q="' + esc(aiPrompt) + '">🧠 问AI</button>' +
            (halfQty >= 100
                ? '<button type="button" class="sc-v2-btn sc-v2-btn-half" data-sc-qt-side="sell" data-sc-qt-code="' + esc(h.stock_code) + '" data-sc-qt-name="' + esc(h.stock_name || '') + '" data-sc-qt-px="' + fmtNum(px, dec) + '" data-sc-qt-shares="' + halfQty + '" data-sc-qt-held="' + qty + '">📝 记卖一半</button>'
                : '') +
            '<button type="button" class="sc-v2-btn sc-v2-btn-sell" data-sc-qt-side="sell" data-sc-qt-code="' + esc(h.stock_code) + '" data-sc-qt-name="' + esc(h.stock_name || '') + '" data-sc-qt-px="' + fmtNum(px, dec) + '" data-sc-qt-shares="' + qty + '" data-sc-qt-held="' + qty + '">📝 记卖出</button>' +
            '</div></div>' +
            '<div class="sc-v2-kpis">' +
            '<div class="sc-v2-kpi"><div class="sc-v2-kpi-lbl">现价 / 今日</div><div class="sc-v2-kpi-val">' + fmtNum(px, dec) + ' ' + fmtPct(chg) + '</div><div class="sc-v2-kpi-sub">' + holdingQuoteLabel(h, data) + '</div></div>' +
            '<div class="sc-v2-kpi"><div class="sc-v2-kpi-lbl">持有 / 浮盈</div><div class="sc-v2-kpi-val">' + (qty ? (qty + '股 ') : '') + fmtPct(pnlPct) + '</div><div class="sc-v2-kpi-sub">市值 ¥' + fmtNum(mv, 0) + (pnlYuan != null ? (' · ' + (pnlYuan >= 0 ? '+' : '') + '¥' + fmtNum(pnlYuan, 0)) : '') + '</div></div>' +
            '<div class="sc-v2-kpi"><div class="sc-v2-kpi-lbl">硬止损位 (-5%)</div><div class="sc-v2-kpi-val" style="color:#dc2626">' + fmtNum(hardStop, dec) + '</div><div class="sc-v2-kpi-sub">' + (stopDist != null ? ('距止损 ' + (stopDist >= 0 ? '+' : '') + stopDist.toFixed(1) + '%') : '成本或行情未知') + '</div></div>' +
            '<div class="sc-v2-kpi"><div class="sc-v2-kpi-lbl">5日线 / +7.5%卖一半位</div><div class="sc-v2-kpi-val">' + fmtNum(h.ma5, dec) + ' / ' + fmtNum(tpHalf, dec) + '</div><div class="sc-v2-kpi-sub">成本 ' + fmtNum(cost || null, dec) + ' · MA10 ' + fmtNum(h.ma10, dec) + '</div></div>' +
            '</div>' +
            '<div data-sc-hold-cmd="' + esc(h.stock_code) + '"></div>' +
            '<div class="sc-v2-advice"><div class="sc-v2-row" style="align-items:center">' +
            '<div><b>👉 明确动作：</b>' + esc(h.action || '操作指令未知，请核对持仓和最新行情。') + '</div>' +
            '<div style="flex-shrink:0">' + fmtCapitalFlowBlock(h.capital_flow_breakdown, fastMode) + '</div>' +
            '</div></div></div>';
    }

    function candidateDecision(x, ctx) {
        var vp = x.verified_plan || {}, lt = x.auction_light || {};
        var isA = (vp.action_tier || x.action_tier) === 'A' || vp.strategy_key === 'first_dip' || x.strategy_key === 'first_dip';
        var limit = numericValue(vp.limit_price);
        var stop = numericValue(x.verified_plan ? vp.stop_price : x.stop_price);
        var budget = numericValue(isA ? ctx.cs.a_budget_yuan : ctx.cs.s_budget_yuan);
        var weight = numericValue(vp.weight_pct);
        var age = quoteAge(ctx.data, x);
        var reason = ctx.block;
        if (!reason) {
            if (lt.code === 'RED' || x.auction_status === 'INVALIDATED' || x.auction_status === 'PREMARKET_EXCLUDED') {
                reason = '竞价或盘前检查未通过，放弃本次计划。';
            } else if (x.watch_only || x.auction_status === 'WATCH_ONLY' || x.action_level === 'WATCH_ONLY') {
                reason = '仅观察，不开仓。';
            } else if (ctx.vetoed.has(x.stock_code)) {
                reason = '公告或资金风险检查未通过，请核对下方风险提醒。';
            } else if (x.auction_status !== 'EXECUTABLE' || lt.code !== 'GREEN') {
                reason = '竞价尚未确认通过，等待 09:26 确认结果。';
            } else if (age == null || !(numericValue(x.live_price) > 0)) {
                reason = '个股行情或时间未知，请刷新核对。';
            } else if (age > 60) {
                reason = '个股行情已超时，请等待行情更新。';
            } else if (!ctx.date || ctx.date !== String(x.live_snapshot_at).slice(0, 10) || vp.buy_date !== ctx.date) {
                reason = '计划日期与行情日期不符或未知，仅供复盘。';
            } else if (!(limit > 0 && stop > 0 && stop < limit)) {
                reason = '计划限价或止损未知或无效，先核对计划。';
            } else if (x.live_price > limit || x.live_price <= stop || x.live_price < numericValue(vp.gap_down_floor_price)) {
                reason = '现价超出计划范围，暂停开仓，等待行情更新。';
            } else if (budget == null || !(weight > 0)) {
                reason = '单票预算或计划仓位未知，请核对复利设置。';
            } else if (ctx.available <= 0) {
                reason = '当前剩余槽位已有优先候选，请先核对前序计划。';
            } else if (ctx.held.has(x.stock_code)) {
                reason = '已持有该股，先核对下方持仓指令。';
            }
        }
        var shares = 0;
        if (!reason) {
            var positionBudget = ctx.equity * Math.min(ctx.cap, ctx.single, weight) / 100;
            var usable = Math.min(positionBudget, budget, ctx.cash, ctx.freeBudget);
            shares = Math.floor(usable / (100 * limit)) * 100;
            if (shares < 100) reason = '可用现金或剩余仓位不足 1 手，请核对资金和持仓。';
        }
        if (!reason) ctx.available--;
        return { x: x, isA: isA, reason: reason, limit: limit, stop: stop, shares: shares, standby: ctx.standby };
    }

    function renderCandidateCardHtml(plan, fastMode, modeGuidance) {
        var x = plan.x, lt = x.auction_light || {}, vp = x.verified_plan || {};
        var isA = plan.isA, isStandby = plan.standby;
        var dPx = numericValue(x.live_price != null ? x.live_price : x.close);
        var dChg = x.live_change_pct != null ? x.live_change_pct : x.change_pct;
        var refPx = plan.limit, refStopPx = plan.stop, dynShares = plan.shares, blockReason = plan.reason;
        var tierBadgeLbl = blockReason ? (isA ? 'A 级候选' : '候选观察') : (isA ? 'A 级' : 'S 级');
        var dnC = x.drive_nature || null;
        var raC = (x.regulatory_anomaly && x.regulatory_anomaly.has_risk) ? x.regulatory_anomaly : null;
        var fdGuard = (isA && modeGuidance && modeGuidance.first_dip_guard && modeGuidance.first_dip_guard.status === 'WARNING')
            ? modeGuidance.first_dip_guard : null;

        var itemCls = isStandby ? 'is-standby' : (isA ? 'is-a' : 'is-s');
        var aiPrompt = '帮我评估候选股 ' + x.stock_code + ' ' + (x.stock_name || '') +
            '（' + tierBadgeLbl + '，现价 ' + fmtNum(dPx, 2) + '，行业 ' + (x.industry || '') +
            '），结合今日大盘、板块资金与明日 09:26 开盘条件，给出是否值得买、买点价和止损纪律。';

        var buyBtnHtml = '';
        if (isStandby) {
            buyBtnHtml = '<button type="button" class="sc-v2-btn" disabled title="' + esc(blockReason) + '">🔒 满仓静默备选</button>';
        } else if (blockReason) {
            buyBtnHtml = '<button type="button" class="sc-v2-btn" disabled title="' + esc(blockReason) + '">⛔ 暂不可买</button>';
        } else {
            buyBtnHtml = '<button type="button" class="sc-v2-btn sc-v2-btn-buy" data-sc-qt-side="buy" data-sc-qt-code="' + esc(x.stock_code) + '" data-sc-qt-name="' + esc(x.stock_name || '') + '" data-sc-qt-px="' + fmtNum(vp.entry_price, 2) + '" data-sc-qt-shares="' + dynShares + '" data-sc-qt-suggested="' + dynShares + '" data-sc-qt-stop="' + fmtNum(refStopPx, 2) + '">📝 记买入（东财已成交）</button>';
        }

        return '<div class="sc-v2-item ' + itemCls + '">' +
            '<div class="sc-v2-row">' +
            '<div style="min-width:0">' +
            '<div style="display:flex;align-items:center;gap:6px;flex-wrap:wrap">' +
            '<strong style="font-size:15.5px;color:#0f172a">' + esc(x.stock_name || x.stock_code) + '</strong>' +
            '<code style="font-size:12.5px;color:#475569">' + esc(x.stock_code) + '</code>' +
            '<button type="button" class="sc-v2-btn sc-v2-btn-copy" data-sc-copy="' + esc(x.stock_code) + '" data-sc-copy-lbl="' + esc(x.stock_code + ' ' + (x.stock_name || '')) + '">📋 复制</button>' +
            badge(isStandby ? ('🔇 静默备选 · ' + tierBadgeLbl) : tierBadgeLbl, isStandby ? 'neutral' : (isA ? 'warning' : 'danger')) +
            badge(blockReason && lt.code === 'GREEN' ? '竞价通过，仍须核对其他条件' : (lt.label || '竞价状态未知'), blockReason ? 'warning' : (lt.tone || 'neutral')) +
            ((dnC && dnC.label) ? '<span title="' + esc(dnC.reason || '') + '">' + badge(dnC.label, dnC.tone || 'neutral') + '</span>' : '') +
            (raC ? '<span title="' + esc(raC.reason || '') + '">' + badge(raC.short_label || raC.label, raC.tone || 'warning') + '</span>' : '') +
            '<span style="font-size:11.5px;color:#64748b">' + esc(x.industry || '') + (vp.rank_label ? ' · ' + esc(vp.rank_label) : '') + '</span>' +
            '</div>' +
            ((dnC && dnC.reason) ? '<div style="font-size:11.5px;color:#475569;margin-top:3px">' + esc(dnC.reason) + '</div>' : '') +
            '</div>' +
            '<div class="sc-v2-actions">' +
            '<button type="button" class="sc-v2-btn" data-sc-kline="' + esc(x.stock_code) + '" data-sc-name="' + esc(x.stock_name || '') + '">📈 K线</button>' +
            '<button type="button" class="sc-v2-btn sc-v2-btn-ai" data-sc-ask-ai="' + esc(x.stock_code) + '" data-sc-ask-q="' + esc(aiPrompt) + '">🧠 问AI</button>' +
            buyBtnHtml +
            '</div></div>' +
            (blockReason ? '<div style="margin-top:8px;padding:6px 10px;border-radius:7px;background:#fef2f2;border:1px solid #fecaca;font-size:12px;color:#991b1b"><b>拦截原因：</b>' + esc(blockReason) + '</div>' : '') +
            (fdGuard ? '<div class="sc-v2-fd-guard" style="margin-top:8px;padding:7px 10px;border-radius:7px;background:#fff1f2;border:1px solid #fda4af;font-size:12px;color:#9f1239;line-height:1.5"><b>' + esc(fdGuard.headline) + '</b> · ' + esc(fdGuard.action_hint || '建议跳过') +
                ((fdGuard.triggered_rules && fdGuard.triggered_rules.length)
                    ? '<div style="margin-top:3px;font-size:11.5px;color:#881337">' + fdGuard.triggered_rules.map(function (r) { return '• ' + esc(r.detail || r.label); }).join(' ｜ ') + '</div>'
                    : '') + '</div>' : '') +
            '<div class="sc-v2-kpis">' +
            '<div class="sc-v2-kpi"><div class="sc-v2-kpi-lbl">行情记录</div><div class="sc-v2-kpi-val">' + fmtNum(dPx, 2) + ' ' + fmtPct(dChg) + '</div><div class="sc-v2-kpi-sub">' + (x.quote_is_live ? esc(x.live_snapshot_at || '时间未知') : '选股日收盘') + ' · 额 ' + fmtNum(x.amount_yi, 1) + '亿</div></div>' +
            '<div class="sc-v2-kpi"><div class="sc-v2-kpi-lbl">本次可用仓位</div><div class="sc-v2-kpi-val">' + (blockReason ? '暂不可买' : (dynShares + ' 股')) + '</div><div class="sc-v2-kpi-sub">' + (blockReason ? '请先核对拦截原因' : '按限价约 ¥' + fmtNum(dynShares * refPx, 0)) + '</div></div>' +
            '<div class="sc-v2-kpi"><div class="sc-v2-kpi-lbl">计划限价 / 计划止损</div><div class="sc-v2-kpi-val">' + (refPx > 0 ? '≤ ' + fmtNum(refPx, 2) : '未知') + '</div><div class="sc-v2-kpi-sub">止损 <b style="color:#dc2626">' + (refStopPx > 0 ? fmtNum(refStopPx, 2) : '未知') + '</b></div></div>' +
            '<div class="sc-v2-kpi"><div class="sc-v2-kpi-lbl">主力资金（5档）</div><div class="sc-v2-kpi-val">' + fmtCapitalFlowBlock(x.capital_flow_breakdown, fastMode) + '</div></div>' +
            '</div>' +
            '<div class="sc-v2-advice">' +
            '<div><b>🎯 原计划条件（仅供核对）：</b>' + esc(vp.gap_rule || x.trigger || '未知') + '</div>' +
            (vp.buy_instruction ? '<details><summary>查看原始买入计划（未计当前风控）</summary>' + esc(vp.buy_instruction) + '</details>' : '') +
            (vp.sell_instruction ? '<div style="color:#0f766e;margin-top:2px"><b>💰 止盈节奏：</b>' + esc(vp.sell_instruction) + '</div>' : '') +
            '<div style="color:#b91c1c;margin-top:2px"><b>🛡️ 计划止损：</b>' + esc(vp.stop_instruction || x.stop_rule || '止损说明未知') + '</div>' +
            '</div></div>';
    }

    function render(data, container, opts) {
        ensureV2Styles();
        // Preserve interactive user state across Phase-2 hydration & 15s auto-refresh
        var prevDiagVal = (container.querySelector('#scDiagInput') || {}).value || '';
        var prevDiagOut = (container.querySelector('#scDiagOut') || {}).innerHTML || '';
        var prevOpsOpen = !!(container.querySelector('#scOpsDrawer') && container.querySelector('#scOpsDrawer').open);
        var prevFmOpen = !!(container.querySelector('#scFollowResearchDrawer') && container.querySelector('#scFollowResearchDrawer').open);

        currentTradeDate = String(data.trade_date || '');
        var mk = data.market || {}, sec = data.sector_rotation || {}, pb = data.playbooks || {}, hg = data.holdings_guard || {};
        var dragons = pb.dragons || [], pullbacks = pb.pullbacks || [];
        var nuc = mk.nuclear_feedback || [];
        var hlth = data.premarket_health || {}, ext = data.external_gate || {}, gov = data.drawdown_governor || {};
        var lmBlocked = data.landmines_blocked || [];
        var ut = data.unified_truth || {}, mt = ut.market_truth || {}, mtGate = mt.no_trade_gate || {};
        var handoffs = data.holding_handoffs || [];
        var closeTd = String(data.close_trade_date || mt.close_trade_date || currentTradeDate || '');
        var appTd = String(data.applicable_trade_date || mt.applicable_trade_date || '');
        var dateSpanText = '收盘 ' + (closeTd || '—') + (appTd ? (' → 适用 ' + appTd) : '');
        var effCapPct = data.effective_position_cap_pct != null ? data.effective_position_cap_pct : mtGate.position_cap_pct;
        var pulse = data.live_intraday_pulse || {};
        var verDec = data.verified_strategy_version ? (data.decision || {}) : null;
        var mt20 = mk.market_trend_20d || {};
        var modeGuidance = data.market_mode_guidance || mk.mode_guidance || null;
        var radar = data.mainline_radar || {};
        var etfWallet = data.etf_trend_wallet || {};
        var copilot = data.ai_copilot || {};
        var fastMode = !!data.fast_mode;
        nextQuoteExpiry = Infinity;
        var age = quoteAge(data);

        var cs = data.compound_sizing || {};
        var holdingsKnown = Array.isArray(hg.items);
        var hSplit = splitHoldings(holdingsKnown ? hg.items : [], cs);
        var mainHoldings = hSplit.main;
        var tinyResidues = hSplit.tiny;
        var isFullSlots = hSplit.isFull;
        var remainingCash = hSplit.remainingCash;

        // Deduplicated unified candidate pool
        var unifiedPicks = [], seenPool = {};
        dragons.concat(pullbacks).forEach(function (x) {
            if (!x || !x.stock_code || seenPool[x.stock_code]) return;
            seenPool[x.stock_code] = true;
            unifiedPicks.push(x);
        });
        var sTierPicks = unifiedPicks.filter(function (x) {
            var vp0 = x.verified_plan || {}, sk0 = vp0.strategy_key || x.strategy_key || '';
            return (vp0.action_tier || x.action_tier) === 'S' || sk0 === 'domestic_mainline' || sk0 === 'icepoint' || sk0 === 'resonance';
        });
        var aTierPicks = unifiedPicks.filter(function (x) {
            var vp0 = x.verified_plan || {}, sk0 = vp0.strategy_key || x.strategy_key || '';
            return (vp0.action_tier || x.action_tier) === 'A' || sk0 === 'first_dip';
        });
        var liveRadarWatches = (pulse && pulse.active && Array.isArray(pulse.watch_candidates)) ? pulse.watch_candidates : [];

        var bLight = verDec ? verDec.light : mtGate.light;
        var bNoTrade = verDec ? verDec.status !== 'TRADE' : mtGate.no_trade !== false;
        var fresh = buildFreshnessState(data);
        var freshPillHtml = '<span id="scFreshnessPill" class="sc-v2-pill' + (fresh.cls ? ' ' + fresh.cls : '') + '"><span class="sc-v2-pill-dot" aria-hidden="true"></span><span>' + esc(fresh.text) + '</span></span>';
        var equity = hSplit.currentEquity, cap = numericValue(effCapPct);
        var single = numericValue(data.effective_single_cap_pct);
        var brake = numericValue(cs.brake_level), scale = numericValue(cs.brake_scale);
        var heldValue = 0;
        mainHoldings.forEach(function (h) {
            var value = numericValue(h.market_value);
            if (!(value > 0)) value = numericValue(h.close) * numericValue(h.qty);
            heldValue += value > 0 ? value : NaN;
        });
        var block = '';
        if (isFullSlots) block = '已满 2/2 只，先核对现有持仓，不增加第 3 只。';
        else if (brake >= 3 || scale === 0) block = '账户刹车已熔断，暂停开仓，请核对复利设置。';
        else if (bLight === 'RED' || bNoTrade || mk.no_trade || (data.action_policy || {}).no_trade)
            block = (verDec && verDec.status === 'WAITING_DATA') ? '等待计划数据更新，暂停开仓。' : '市场开关未放行，暂停开仓。';
        else if (bLight !== 'GREEN' && bLight !== 'YELLOW') block = '市场状态未知，暂停开仓。';
        else if (!data.quote_is_live) block = '仅有收盘计划，待实时行情和竞价结果确认。';
        else if (data.verified_strategy_version && (!data.selection_rule_version || data.selection_rule_current !== true))
            block = '选股规则版本未知或不匹配，请核对当日计划。';
        else if (age == null || age > 60) block = fresh.text;
        else if (!holdingsKnown || !Number.isFinite(heldValue)) block = '持仓或持仓市值未知，请核对持仓。';
        else if (brake == null || !(scale > 0) || remainingCash == null || !(equity > 0))
            block = '账户资金或刹车状态未知，请核对复利设置。';
        else if (cap == null || single == null) block = '仓位上限未知，暂停开仓。';
        else if (cap <= 0 || single <= 0 || heldValue >= equity * cap / 100) block = '没有剩余可用仓位，暂停开仓。';

        var ctx = {
            data: data, date: appTd, cs: cs, block: block, standby: isFullSlots,
            cash: remainingCash, equity: equity, cap: cap, single: single, freeBudget: equity * cap / 100 - heldValue,
            available: MAX_HOLDING_SLOTS - mainHoldings.length,
            held: new Set(mainHoldings.concat(tinyResidues).map(function (h) { return h.stock_code; })),
            vetoed: new Set(lmBlocked.map(function (x) { return x.stock_code; }))
        };
        var orderedPicks = isFullSlots ? sTierPicks : sTierPicks.concat(aTierPicks);
        if (!isFullSlots && !orderedPicks.length) orderedPicks = unifiedPicks;
        orderedPicks.sort(function (a, b) {
            return ((a.verified_plan || {}).rank || Infinity) - ((b.verified_plan || {}).rank || Infinity);
        });
        var plans = orderedPicks.map(function (x) { return candidateDecision(x, ctx); });
        var executable = plans.filter(function (p) { return !p.reason; });
        var pm = (pulse && pulse.active && pulse.metrics) ? pulse.metrics : null;
        var html = '<div id="scV2Root" class="sc-v2">';
        var bannerStyle = executable.length ? 'background:#f0fdf4;border:2px solid #16a34a;color:#166534'
            : (bLight === 'RED' || fresh.cls === 'is-stale' || brake >= 3 || scale === 0
                ? 'background:#fef2f2;border:2px solid #dc2626;color:#991b1b'
                : 'background:#fffbeb;border:2px solid #d97706;color:#92400e');
        var todayModeLabel = executable.length ? (executable[0].isA ? '⚡ A 级轻仓' : '🔥 S 级优先')
            : (isFullSlots ? '已满 2/2 只' : '暂停开仓');
        var bannerTitle = block || (executable.length
            ? '竞价和账户检查通过 ' + executable.length + ' 只，可用槽位 ' + (MAX_HOLDING_SLOTS - mainHoldings.length) + ' 个'
            : (plans.length ? '目前没有通过全部检查的候选' : '暂无候选，等待计划更新'));
        var bannerSub = dateSpanText + (pulse.active && pulse.regime_label ? ' · 盘中环境 ' + pulse.regime_label : '') +
            (executable.length > 1 ? ' · 仓位按单只测算，成交后请记入并重新核对剩余仓位。' : '');
        var topCoreLineHtml = executable.slice(0, 3).map(function (plan) {
            var x = plan.x;
            return '<button type="button" class="sc-v2-btn" style="padding:2px 8px;font-size:11.5px;margin-right:5px" data-sc-kline="' + esc(x.stock_code) + '" data-sc-name="' + esc(x.stock_name || '') + '">' +
                (plan.isA ? '⚡' : '🔥') + ' <b>' + esc(x.stock_name || x.stock_code) + '</b> ' + esc(x.stock_code) +
                ' · 限≤' + fmtNum(plan.limit, 2) + ' / 计划止损' + fmtNum(plan.stop, 2) + '</button>';
        }).join('') || (plans.length ? '暂无可执行标的，请查看下方逐票检查结果。' : '暂无可执行标的。');
        var holdOneLine = mainHoldings.concat(tinyResidues).map(function (h) {
            var status = [h.label, h.action].filter(Boolean).join(' · ');
            return (h.stock_name || h.stock_code || '未知持仓') + '（' + holdingQuoteLabel(h, data) + '） · ' + (status || '指令未知，请核对持仓');
        }).join(' ｜ ') || (holdingsKnown ? '系统暂无持仓记录，请核对或补录成交。' : '持仓数据未知，请刷新或核对成交。');
        var slotsText = holdingsKnown ? hSplit.usedSlots + '/' + MAX_HOLDING_SLOTS : '未知';


        var modeRouteHtml = '';
        if (modeGuidance && modeGuidance.available) {
            var mgToneBg = modeGuidance.tone === 'danger' ? '#fef2f2' : (modeGuidance.tone === 'safe' ? '#f0fdf4' : '#fffbeb');
            var mgToneBd = modeGuidance.tone === 'danger' ? '#fecaca' : (modeGuidance.tone === 'safe' ? '#bbf7d0' : '#fde68a');
            var mgToneFg = modeGuidance.tone === 'danger' ? '#991b1b' : (modeGuidance.tone === 'safe' ? '#166534' : '#92400e');
            var mgAmtTxt = modeGuidance.amount_wan_yi != null
                ? (fmtNum(modeGuidance.amount_wan_yi, 2) + '万亿' + (modeGuidance.vs_20d_pct != null ? ('（较20日均 ' + (Number(modeGuidance.vs_20d_pct) >= 0 ? '+' : '') + Number(modeGuidance.vs_20d_pct).toFixed(1) + '%）') : ''))
                : '量能未知';
            var mgMaTxt = modeGuidance.ew_above_ma20 === true ? '全A站上20日线' : (modeGuidance.ew_above_ma20 === false ? '全A破20日线' : '20日线未知');
            var mgOpenTxt = modeGuidance.market_open_up_pct != null ? (' · 09:26红开 ' + fmtNum(modeGuidance.market_open_up_pct, 1) + '%') : '';
            var fdg = modeGuidance.first_dip_guard || {};
            var fdWarnLine = (fdg.status === 'WARNING')
                ? ('<div style="margin-top:4px;color:#9f1239;font-weight:700">' + esc(fdg.headline) + ' — ' + esc(fdg.action_hint || '建议跳过首阴') + '</div>')
                : '';
            modeRouteHtml = '<div id="scModeGuidanceBar" style="margin-top:8px;padding:7px 10px;border-radius:8px;background:' + mgToneBg + ';border:1px solid ' + mgToneBd + ';color:' + mgToneFg + ';font-size:12px;line-height:1.55">' +
                '<div><b>💧 市场量能与模式路由：</b><span style="font-weight:800">' + esc(modeGuidance.mode_label || '') + '</span> · ' +
                esc(mgAmtTxt) + ' · ' + esc(mgMaTxt) + esc(mgOpenTxt) + '</div>' +
                '<div style="font-size:11.5px;opacity:.92;margin-top:2px">' + esc(modeGuidance.summary || '') + '</div>' +
                fdWarnLine + '</div>';
        }

        html += '<section id="scQuickDecisionCard" style="border-radius:12px;padding:14px 16px;margin-bottom:13px;' + bannerStyle + '">' +
            '<div class="sc-v2-row">' +
            '<div style="min-width:0;flex:1">' +
            '<div style="display:flex;align-items:center;gap:8px;flex-wrap:wrap">' +
            '<span style="display:inline-block;padding:2px 9px;border-radius:999px;background:rgba(15,23,42,.08);font-size:12px;font-weight:800">' + esc(todayModeLabel) + '</span>' +
            '<span style="font-size:16px;font-weight:800;line-height:1.35">' + esc(bannerTitle) + '</span>' +
            '</div>' +
            (bannerSub ? '<div style="font-size:12px;margin-top:4px;line-height:1.45;opacity:.92">' + esc(bannerSub) + '</div>' : '') +
            '</div>' +
            '<div class="sc-v2-actions">' + freshPillHtml + '<button type="button" class="sc-v2-btn" onclick="switchTab(\'planb-auction\')">🧪 2027前瞻对照</button><button type="button" class="sc-v2-btn" id="scRefreshDecision">刷新计划</button></div>' +
            '</div>' +
            '<div style="margin-top:9px;padding:8px 10px;border-radius:8px;background:rgba(255,255,255,.72);border:1px solid rgba(15,23,42,.08);font-size:12px;line-height:1.65;color:#0f172a">' +
            '<div><b>🎯 今日核心票：</b>' + topCoreLineHtml + '</div>' +
            '<div style="margin-top:2px"><b>💼 持仓指令：</b>' + esc(holdOneLine) + '</div>' +
            '</div>' +
            modeRouteHtml +
            '<div style="display:flex;flex-wrap:wrap;gap:12px;font-size:11.8px;margin-top:8px;opacity:.92">' +
            '<span>复利净值 <b>' + (equity == null ? '未知' : '¥' + fmtNum(equity, 0)) + '</b>' + (cs.total_return_pct != null ? (' (' + (Number(cs.total_return_pct) >= 0 ? '+' : '') + Number(cs.total_return_pct).toFixed(1) + '%)') : '') + '</span>' +
            '<span>槽位 <b>' + esc(slotsText) + '</b></span>' +
            '<span>可用 <b>' + (remainingCash == null ? '未知' : '¥' + fmtNum(remainingCash, 0)) + '</b></span>' +
            '<span>刹车 <b>' + esc(cs.brake_label || '未知') + '</b></span>' +
            '<span>新开仓 <b>' + (executable.length ? '总仓上限 ' + esc(cap) + '%' : '暂停') + '</b></span>' +
            (pm
                ? ('<span>实时红盘 <b>' + fmtNum(pm.up_pct, 1) + '%</b></span><span>实时成交 <b>' + fmtNum(pm.live_amount_yi, 0) + '亿</b></span>')
                : ('<span>红盘 <b>' + fmtNum(mk.breadth_pct, 1) + '%</b></span><span>涨停 <b>' + esc(mk.limit_up) + '</b>/跌停 <b>' + esc(mk.limit_down) + '</b></span>')) +
            (mt20.status === 'READY' && mt20.label ? '<span>' + (mt20.bear_gate_active ? '📉 ' : '📈 ') + esc(mt20.label) + '</span>' : '') +
            '</div></section>';

        // =========================================================================
        // 2. AI TRADING COPILOT HTML (placed right after core execution pool)
        // =========================================================================
        var cpLines = String(copilot.text || '').split(/\n+/).filter(function (l) { return l.trim(); });
        var aiCopilotHtml = '<section id="scAiCopilotCard" class="sc-v2-card" style="border-left:4px solid #2563eb;background:linear-gradient(90deg,#f8fbff,#ffffff)">' +
            '<div class="sc-v2-row" style="margin-bottom:7px;align-items:center">' +
            '<div style="display:flex;align-items:center;gap:8px;flex-wrap:wrap"><b style="font-size:14.5px;color:#0f172a">🧠 AI 交易参谋（结合盘面 / 主线 / 你的持仓）</b><span id="scAiCopilotBadge">' + buildCopilotBadge(copilot, fastMode) + '</span></div>' +
            '<div class="sc-v2-actions">' +
            '<button type="button" id="scOpenAiFloatBtn" class="sc-v2-btn sc-v2-btn-ai">💬 打开 AI 自由问答浮窗</button>' +
            '<button type="button" id="scRefreshCopilotBtn" class="sc-v2-btn">🔄 刷新 AI 研判</button>' +
            '</div></div>' +
            '<div id="scAiCopilotBody" style="font-size:12.8px;color:#1e293b;line-height:1.65">' +
            (cpLines.length
                ? cpLines.map(function (ln) { return '<div style="margin-bottom:2px">' + esc(ln) + '</div>'; }).join('')
                : ('<span style="color:#64748b">' + (fastMode ? '核心交易卡片已秒开，正在后台同步最新 AI 交易参谋研判…' : '点击「刷新 AI 研判」即时生成今日实战参谋，或点「打开 AI 自由问答浮窗」随时提问。') + '</span>')) +
            '</div></section>';

        // =========================================================================
        // 3. REAL HOLDINGS CARD SECTION
        // =========================================================================
        var syncTs = String(data.holdings_last_synced_at || '').trim();
        var holdingsHtml = '<section id="scHoldingsSection" class="sc-v2-card" style="border-left:4px solid ' + ((hg.alert_count || 0) > 0 ? '#dc2626' : '#0f766e') + '">' +
            '<div class="sc-v2-row" style="margin-bottom:10px">' +
            '<div style="min-width:0">' +
            '<h3 style="margin:0;font-size:16px">💼 我的实盘持仓（' + esc(slotsText) + ' 只 · 复利净值 ¥' + fmtNum(hSplit.currentEquity, 0) + ' · 可用 ¥' + fmtNum(remainingCash, 0) + '）</h3>' +
            '<div style="font-size:11.5px;color:#64748b;margin-top:3px">账户风控 · ' + esc(cs.brake_reason || '刹车详情未知') + ' · ' + (syncTs ? ('上次同步 ' + esc(syncTs)) : '上次同步时间未知') + '</div>' +
            '</div>' +
            '<div class="sc-v2-actions">' +
            '<button type="button" id="scCompoundCfgBtn" class="sc-v2-btn">⚙️ 校准复利本金</button>' +
            '<button type="button" id="scManualAddBtn" class="sc-v2-btn sc-v2-btn-primary">➕ 补录持仓</button>' +
            '<button type="button" id="scImportEmBtn" class="sc-v2-btn">📥 导入东财成交</button>' +
            '</div></div>';

        if (mainHoldings.length) {
            holdingsHtml += mainHoldings.map(function (h) { return renderHoldingCardHtml(h, fastMode, data); }).join('');
        } else {
            holdingsHtml += '<div style="padding:12px;border-radius:10px;background:#fffbeb;font-size:12.5px;color:#92400e">' +
                (holdingsKnown ? '当前主账户暂无持仓记录。' : '持仓数据未知，请刷新计划。') +
                ' 请核对实际成交，遗漏时可使用上方「补录持仓」或「导入东财成交」。</div>';
        }
        if (handoffs.length) {
            holdingsHtml += '<div style="margin-top:9px;background:#fff7ed;border:1px solid #fdba74;border-radius:8px;padding:7px 10px;font-size:12px;color:#9a3412"><b>🔄 持仓交接提醒：</b>' +
                handoffs.map(function (hf) { return esc(hf.stock_code + ' ' + hf.stock_name + '[' + hf.rule + ']: ' + hf.action); }).join(' ｜ ') + '</div>';
        }
        if (tinyResidues.length) {
            holdingsHtml += '<div style="margin-top:9px;font-size:11.5px;color:#64748b;padding-top:7px;border-top:1px dashed #e2e8f0">提示：国金小额残留 ' +
                tinyResidues.map(function (r) { return esc(r.stock_code + ' ' + (r.stock_name || '')) + '（约 ¥' + fmtNum(r.market_value || (r.close * r.qty), 0) + '）'; }).join('、') +
                ' 已单独收纳，不占用 5 万主账户 2 只槽位，也不触发回撤冷静期。</div>';
        }
        holdingsHtml += '</section>';

        // =========================================================================
        // 4. ACTIONABLE OPPORTUNITY CARDS (Dual-AI Converged Full-Slot 2/2 Lock)
        // =========================================================================
        var oppTitle = isFullSlots
            ? ('🔇 今日选股池（已满 2/2 只 · A级已隐藏 · S级收进静默备选）')
            : ('🎯 今日候选与逐票检查（最多持有 2 只）');
        var oppHtml = '<section id="scOpportunitiesSection" class="sc-v2-card">' +
            '<div class="sc-v2-row" style="margin-bottom:10px">' +
            '<div style="min-width:0">' +
            '<h3 style="margin:0;font-size:16px">' + esc(oppTitle) + '</h3>' +
            '<div style="font-size:11.5px;color:#64748b;margin-top:3px">先看 09:26 确认灯，东财成交后点「📝 记买入」3秒同步仓位；' + (lmBlocked.length ? ('公告提醒 ' + lmBlocked.length + ' 只') : '今日公告 0 踩雷') + '</div>' +
            '</div>' +
            '<div class="sc-v2-actions">' +
            (lmBlocked.length ? badge('⚠️ 公告提醒 ' + lmBlocked.length + ' 只', 'warning') : badge('🟢 公告 0 踩雷', 'safe')) +
            '<button type="button" class="sc-v2-btn" onclick="switchTab(\'intraday-flow\')">🌊 盘中资金轮动</button>' +
            '</div></div>' +
            (lmBlocked.length ? '<div style="background:#fffbeb;border:1px solid #fde68a;border-radius:8px;padding:7px 10px;font-size:12px;color:#92400e;margin-bottom:10px"><b>⚠️ 公告/资金面提醒：</b>' +
                lmBlocked.map(function (b) { return esc(b.stock_code + ' ' + b.stock_name) + '（' + esc((b.reasons || []).join('；')) + '）'; }).join(' ｜ ') + '</div>' : '');

        if (plans.length) {
            oppHtml += plans.map(function (plan) { return renderCandidateCardHtml(plan, fastMode, modeGuidance); }).join('');
        } else {
            oppHtml += '<div style="padding:12px;color:#475569">' +
                (isFullSlots ? '当前已满 2/2 只，暂无 S 级静默备选。' : '暂无候选，请等待计划更新。') + '</div>';
        }

        if (liveRadarWatches.length) {
            oppHtml += '<div style="margin-top:10px;padding:9px 11px;border-radius:8px;background:#fff7ed;border:1px solid #fed7aa;font-size:12px">' +
                '<div style="font-weight:700;color:#9a3412;margin-bottom:5px">🔭 盘中雷达已点火主线（实时观察 · 禁追涨幅 ≥7%）</div>' +
                '<div style="display:flex;flex-wrap:wrap;gap:6px">' +
                liveRadarWatches.map(function (w) {
                    return '<span style="padding:3px 8px;border-radius:6px;background:#fff;border:1px solid #fed7aa;font-size:11.5px">' +
                        stockLink(w.stock_code, w.stock_name) + ' <b>' + fmtNum(w.live_price, 2) + '</b> ' + fmtPct(w.live_change_pct) +
                        ' <span style="color:#64748b">(' + esc(w.industry) + '·5日流+' + fmtNum(w.cf5_yi, 2) + '亿)</span></span>';
                }).join('') + '</div></div>';
        }
        var abl = data.ablation_audit;
        if (data.selection_rule_version && abl && abl.selection_rule_version === data.selection_rule_version &&
                abl.status === 'BASELINE' && Array.isArray(abl.rules) && abl.rules.length) {
            oppHtml += '<details style="margin-top:10px;font-size:12px;color:#475569">' +
                '<summary style="cursor:pointer;font-weight:700;color:#0f766e">查看本池选股规则与验证范围</summary>' +
                '<div>选股规则版本 ' + esc(data.selection_rule_version) + '</div><ul>' +
                abl.rules.map(function (rule) { return '<li>' + esc(rule) + '</li>'; }).join('') +
                '</ul><div>验证范围与限制 · ' + (Array.isArray(abl.limitations) && abl.limitations.length ?
                    abl.limitations.map(esc).join(' ｜ ') : '未知') + '</div></details>';
        } else {
            oppHtml += '<div style="margin-top:10px;font-size:12px;color:#92400e">' +
                (data.selection_rule_version ? '本池选股规则说明未知，请核对计划版本 ' + esc(data.selection_rule_version) :
                    '历史快照，选股规则版本未记录') + '</div>';
        }
        oppHtml += '</section>';

        // Action-First Hierarchy: Top Quick Decision -> Real Holdings -> Core Refined Picks -> AI Copilot -> Deep Research Layer
        html += holdingsHtml + oppHtml + aiCopilotHtml +
            '<div style="margin:14px 0 8px;display:flex;align-items:center;gap:8px;font-size:12px;font-weight:700;color:#64748b">' +
            '<span>🔬 深度市场研究层（高复杂度环境推演与板块雷达 · 只读参考，不干扰上方买卖执行）</span>' +
            '<span style="flex:1;height:1px;background:#e2e8f0"></span>' +
            '</div>' +
            '<div id="scMarketBehaviorMount"></div>' +
            '<details id="scFollowResearchDrawer" class="sc-v2-card" style="background:#f8fafc;border:1px solid #dbe4f0"' + (prevFmOpen ? ' open' : '') + '>' +
            '<summary style="cursor:pointer;font-size:13.5px;font-weight:800;color:#0f172a;list-style:none;display:flex;justify-content:space-between;align-items:center;gap:8px;flex-wrap:wrap">' +
            '<span>🔎 跟随市场四环雷达（板块五阶段轮动 + 三桶个股观察 · 点击展开）</span>' +
            '<span style="font-size:11.5px;font-weight:600;color:#64748b">持仓指挥棒仍自动同步至上方实盘持仓卡</span>' +
            '</summary>' +
            '<div id="scFollowMarketMount" style="margin-top:10px"></div>' +
            '</details>';

        // =========================================================================
        // 5. COMPACT 2-COL UTILITY ROW: INSTANT DIAGNOSIS + HOTSPOT RADAR
        // =========================================================================
        html += '<div style="display:grid;grid-template-columns:repeat(auto-fit,minmax(320px,1fr));gap:13px;margin-bottom:13px">';
        html += '<section class="sc-v2-card" style="margin-bottom:0">' +
            '<div style="font-size:11px;color:#64748b;font-weight:600">🔍 极速个股秒诊（&lt;0.3秒 · 支撑 / 压力 / 止损 / 明日三剧本）</div>' +
            '<h3 style="margin:2px 0 8px;font-size:15.5px">输 6 位代码，立刻看买卖与防守位</h3>' +
            '<form id="scDiagForm" style="display:flex;gap:8px;flex-wrap:wrap">' +
            '<input id="scDiagInput" maxlength="6" placeholder="输入6位代码如 000938 / 600271" style="flex:1;min-width:160px;padding:8px 10px;border:1px solid #cbd5e1;border-radius:8px;font-size:13px">' +
            '<button type="submit" class="sc-v2-btn sc-v2-btn-primary" style="padding:8px 16px">秒诊</button>' +
            '</form>' +
            '<div id="scDiagOut" style="margin-top:8px;font-size:12.5px;color:#64748b">点击任意股票代码也可秒诊；或点卡片上「🧠 问AI」直接进多轮对话。</div>' +
            (nuc.length ? '<div style="margin-top:10px;padding:6px 9px;border-radius:6px;background:#fef2f2;border:1px solid #fecaca;font-size:11.5px;color:#991b1b">⚠️ 核按钮警示：' + nuc.slice(0, 4).map(function (x) { return esc(x.short_name) + '(' + fmtNum(x.pct, 1) + '%)'; }).join(' · ') + '</div>' : '') +
            '</section>';

        var hotClusters = Array.isArray(radar.hot_clusters) ? radar.hot_clusters : [];
        var domNews = Array.isArray(radar.domestic_news_highlights) ? radar.domestic_news_highlights : [];
        var radarHtml = '<section id="scHotRadarCard" class="sc-v2-card" style="margin-bottom:0">' +
            '<div style="font-size:11px;color:#64748b;font-weight:600">📡 主线抱团与国内快讯雷达</div>' +
            '<h3 style="margin:2px 0 8px;font-size:15.5px">今日资金聚焦方向</h3>';
        if (etfWallet && etfWallet.status === 'READY' && Array.isArray(etfWallet.items) && etfWallet.items.length) {
            radarHtml += '<div style="margin-bottom:8px;padding:8px 10px;border-radius:8px;background:#f0fdf4;border:1px solid #bbf7d0;font-size:11.5px">' +
                '<b style="color:#166534">🛡️ ETF 观察底仓：</b>' +
                etfWallet.items.map(function (it) { return stockLink(it.etf_code, it.name) + ' ' + esc(it.weight_pct) + '%'; }).join(' · ') + '</div>';
        }
        if (radar.label) {
            radarHtml += '<div style="font-size:12.5px;color:#334155;margin-bottom:6px">' + esc(radar.label) + '</div>' +
                (hotClusters.length ? ('<div style="display:flex;flex-direction:column;gap:5px">' + hotClusters.slice(0, 3).map(function (hc) {
                    var lds = (hc.leaders || []).slice(0, 3).map(function (ld) {
                        var liveTag = ld.live_change_pct != null ? (' <b style="color:' + (Number(ld.live_change_pct) >= 0 ? '#dc2626' : '#16a34a') + '">今' + (Number(ld.live_change_pct) >= 0 ? '+' : '') + Number(ld.live_change_pct).toFixed(1) + '%</b>') : '';
                        return stockLink(ld.stock_code, ld.stock_name) + liveTag;
                    }).join(' · ');
                    return '<div style="background:#fff7ed;border:1px solid #fed7aa;border-radius:7px;padding:5px 8px;font-size:11.5px">' +
                        '<b>🔥 ' + esc(hc.concept_name) + '</b> · 涨停 <b>' + esc(hc.zt_count) + '</b>只 · 正流入 <b>' + esc(hc.inflow_yi) + '亿</b>' +
                        '<div style="margin-top:2px">前排：' + lds + '</div></div>';
                }).join('') + '</div>') : '') +
                (domNews.length ? '<div style="margin-top:6px;font-size:11px;color:#64748b">📰 ' + domNews.slice(0, 2).map(function (n) { return esc(n.title); }).join(' ｜ ') + '</div>' : '');
        } else {
            radarHtml += '<div style="font-size:12.5px;color:#64748b">' + (fastMode ? '正在同步热点抱团与快讯数据…' : '今日暂无显著题材抱团信号。') + '</div>';
        }
        radarHtml += '</section>';
        html += radarHtml + '</div>';

        // Compact pointer to moved Paper Ledger / Arena / Backtest tab
        html += '<div class="sc-v2-card" style="padding:11px 15px;background:#f8fafc;border-style:dashed">' +
            '<div class="sc-v2-row" style="align-items:center">' +
            '<span style="font-size:12.5px;color:#475569">📊 <b>5万模拟盘成绩单、擂台赛、AI 每日打脸复盘与历史回测</b>已统一迁入「复盘与验证」，让今日交易台保持极简清爽。</span>' +
            '<button type="button" class="sc-v2-btn" onclick="switchTab(\'trading\')">前往复盘与验证 →</button>' +
            '</div></div>';

        // =========================================================================
        // 6. COLLAPSED SETTINGS & GUOJIN QMT DRAWER (Lazy-loaded on open)
        // =========================================================================
        var opsH = data.system_ops_health || {};
        var cog = data.cool_off_guard || {};
        html += '<details id="scOpsDrawer" class="sc-v2-card" style="background:#f8fafc;border:1px solid #cbd5e1"' + (prevOpsOpen ? ' open' : '') + '>' +
            '<summary style="cursor:pointer;font-size:13px;font-weight:700;color:#334155;list-style:none;display:flex;justify-content:space-between;align-items:center;gap:8px;flex-wrap:wrap">' +
            '<span>⚙️ 国金 QMT 连接 · 企微补推 · 09:10 战前体检 · 外盘门禁（点击展开）</span>' +
            '<span id="scOpsSummaryMeta" style="font-size:11.5px;font-weight:500;color:#64748b">链路 ' + esc(opsH.key_pipeline_passed || 0) + '/' + esc(opsH.key_pipeline_total || 9) + ' · 外盘 ' + esc(ext.label || '—') + ' · 冷静期 ' + (cog.triggered ? '触发' : '正常') + '</span>' +
            '</summary>' +
            '<div style="margin-top:12px;border-top:1px solid #e2e8f0;padding-top:12px">' +
            '<div style="display:grid;grid-template-columns:repeat(auto-fit,minmax(220px,1fr));gap:10px;font-size:12px;margin-bottom:12px">' +
            '<div style="background:#fff;border:1px solid #e2e8f0;border-radius:8px;padding:8px 10px"><div style="color:#64748b;font-weight:600;margin-bottom:4px">🩺 09:10 战前体检</div>' + badge(hlth.label || '待检测', hlth.tone || 'neutral') + '<div style="color:#475569;margin-top:4px">' + (hlth.checks || []).map(function (c) { return (c.ok ? '✅' : '⚠️') + esc(c.name); }).join(' · ') + '</div></div>' +
            '<div style="background:#fff;border:1px solid #e2e8f0;border-radius:8px;padding:8px 10px"><div style="color:#64748b;font-weight:600;margin-bottom:4px">🌍 09:15 外盘门禁</div>' + badge(ext.label || '待同步', ext.tone || 'neutral') + '<div style="color:#475569;margin-top:4px">' + (ext.items || []).slice(0, 4).map(function (x) { return esc(x.name.replace('美股', '').replace('富时中国', '').replace('港股', '')) + ' ' + fmtPct(x.change_pct); }).join(' · ') + '</div></div>' +
            '<div style="background:#fff;border:1px solid #e2e8f0;border-radius:8px;padding:8px 10px"><div style="color:#64748b;font-weight:600;margin-bottom:4px">🛡️ 冷静期刹车 &amp; 运维</div>' + badge(cog.triggered ? '❄️ 冷静期触发' : '🟢 正常', cog.triggered ? 'danger' : 'safe') + '<div style="color:#475569;margin-top:4px">' + esc(cog.reason || gov.label || '正常') + ' · <a href="/api/system/daily-ops-log" target="_blank" style="color:#2563eb;text-decoration:none">运维JSON</a></div></div>' +
            '</div>' +
            '<div style="display:flex;flex-wrap:wrap;gap:6px;margin-bottom:12px;font-size:12px"><b style="color:#b91c1c;align-self:center">领涨：</b>' +
            (sec.leading || []).map(function (s) { return '<span style="background:#fef2f2;border:1px solid #fecaca;border-radius:6px;padding:3px 8px"><b>' + esc(s.industry) + '</b> ' + fmtPct(s.avg_pct) + '</span>'; }).join('') +
            '</div>' +
            '<section id="scGuojinBrokerCard" style="background:#fff;border:1px solid #e2e8f0;border-left:4px solid #0f172a;border-radius:8px;padding:12px;margin-bottom:12px">展开后加载国金 QMT 连接状态…</section>' +
            '<div class="sc-v2-row" style="align-items:center">' +
            '<span style="font-size:12px;color:#64748b">📲 企微手动补推（常规时段由后台定时自动推）</span>' +
            '<div class="sc-v2-actions">' +
            '<button type="button" id="scPushWecomBtn" class="sc-v2-btn">📲 推送持仓预警</button>' +
            '<button type="button" id="scShadowSnapBtn" class="sc-v2-btn">📌 锁定影子快照</button>' +
            '<select id="scWecomWinSel" style="padding:5px 8px;border:1px solid #cbd5e1;border-radius:6px;font-size:12px">' +
            '<option value="premarket">08:45 盘前作战令</option><option value="auction">09:26 竞价确认</option><option value="intraday">盘中重要事件</option><option value="review" selected>18:15 盘后复盘</option><option value="weekly">周五 19:00 周报</option>' +
            '</select>' +
            '<button type="button" id="scWecomWinBtn" class="sc-v2-btn sc-v2-btn-primary">📲 补推选定时段</button>' +
            '</div></div></div></details>';

        html += '</div>';
        container.innerHTML = html;

        // Mount V3 4-Gear Follow-Market Desk (5-Stage Sector Radar <-> 3-Bucket Picker + Holding Command overlay)
        var fmMount = container.querySelector('#scFollowMarketMount');
        if (fmMount && global.FollowMarketPanel && typeof global.FollowMarketPanel.mount === 'function') {
            global.FollowMarketPanel.mount(fmMount, container, {
                tradeDate: currentTradeDate,
                isFullSlots: isFullSlots,
                usedSlots: hSplit.usedSlots,
                remainingCash: remainingCash,
                compoundSizing: cs
            });
        }

        // Mount 5-Dimension Market Behavior & Capital Context Panel (read-only environmental deduction)
        var mbMount = container.querySelector('#scMarketBehaviorMount');
        if (mbMount && global.MarketBehaviorPanel && typeof global.MarketBehaviorPanel.mount === 'function') {
            global.MarketBehaviorPanel.mount(mbMount, {
                tradeDate: currentTradeDate
            });
        }

        // Restore preserved user diagnosis input/output across silent refreshes
        if (prevDiagVal) {
            var dInp = container.querySelector('#scDiagInput');
            if (dInp) dInp.value = prevDiagVal;
        }
        if (prevDiagOut && prevDiagVal) {
            var dOut = container.querySelector('#scDiagOut');
            if (dOut) dOut.innerHTML = prevDiagOut;
        }

        // Lazy-load Guojin QMT only when user expands settings drawer
        var opsDrawer = container.querySelector('#scOpsDrawer');
        if (opsDrawer) {
            var brokerLoaded = false;
            var triggerBroker = function () {
                if (brokerLoaded) return;
                brokerLoaded = true;
                loadLiveBrokerCard(container);
            };
            if (opsDrawer.open) triggerBroker();
            opsDrawer.addEventListener('toggle', function () {
                if (opsDrawer.open) triggerBroker();
            });
        }

        var refreshBtn = container.querySelector('#scRefreshDecision');
        if (refreshBtn) refreshBtn.addEventListener('click', function () {
            global.SoloCockpit.load(currentRequestedDate, container, activeOpts);
        });

        // Bind direct buttons
        var openAiBtn = container.querySelector('#scOpenAiFloatBtn');
        if (openAiBtn) {
            openAiBtn.addEventListener('click', function () { openAiFloatWithContext('', ''); });
        }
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
                    if (lastPayload && doc) lastPayload.ai_copilot = doc;
                    var badgeEl = container.querySelector('#scAiCopilotBadge');
                    if (badgeEl && doc) badgeEl.innerHTML = buildCopilotBadge(doc, false);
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
        var form = container.querySelector('#scDiagForm');
        if (form) {
            form.addEventListener('submit', function (ev) {
                ev.preventDefault();
                runDiagnosis((container.querySelector('#scDiagInput') || {}).value || '', container);
            });
        }
        var manualAddBtn = container.querySelector('#scManualAddBtn');
        if (manualAddBtn) {
            manualAddBtn.addEventListener('click', function () {
                openQuickTradeModal({ side: 'buy', code: '', name: '', price: '', shares: 100 });
            });
        }
        var compBtn = container.querySelector('#scCompoundCfgBtn');
        if (compBtn) {
            compBtn.addEventListener('click', function () {
                openCompoundConfigModal(cs, function () {
                    global.SoloCockpit.load(currentRequestedDate, container, opts);
                });
            });
        }
        var impBtn = container.querySelector('#scImportEmBtn');
        if (impBtn) {
            impBtn.addEventListener('click', function () {
                openEastmoneyImportModal(function () {
                    global.SoloCockpit.load(currentRequestedDate, container, opts);
                });
            });
        }
        var pushBtn = container.querySelector('#scPushWecomBtn');
        if (pushBtn) {
            pushBtn.addEventListener('click', function () { sendHoldingNotify(pushBtn); });
        }
        var snapBtn = container.querySelector('#scShadowSnapBtn');
        if (snapBtn) {
            snapBtn.addEventListener('click', function () {
                snapBtn.disabled = true;
                snapBtn.textContent = '锁定中…';
                var u = '/api/strategy-center/solo-cockpit/shadow-snapshot' + (currentTradeDate ? '?trade_date=' + encodeURIComponent(currentTradeDate) : '');
                fetch(u, { method: 'POST' }).then(function (r) { return r.json(); }).then(function (d) {
                    snapBtn.disabled = false;
                    snapBtn.textContent = '✅ 已锁定 ' + ((d && d.recorded) || 0) + ' 条';
                    setTimeout(function () { global.SoloCockpit.load(currentRequestedDate, container, opts); }, 600);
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
                    setTimeout(function () { winBtn.textContent = '📲 补推选定时段'; }, 3500);
                }).catch(function () {
                    winBtn.disabled = false;
                    winBtn.textContent = '❌ 推送失败';
                    setTimeout(function () { winBtn.textContent = '📲 补推选定时段'; }, 3000);
                });
            });
        }

        // Single delegated click handler for cards (copy, K-line, ask AI, 3s quick-trade, diagnosis)
        if (!container.__scClickBound) {
            container.__scClickBound = true;
            container.addEventListener('click', function (ev) {
                var target = ev.target && ev.target.closest ? ev.target : null;
                if (!target) return;
                var copyEl = target.closest('[data-sc-copy]');
                if (copyEl) {
                    copyText(copyEl.getAttribute('data-sc-copy'), copyEl.getAttribute('data-sc-copy-lbl'));
                    return;
                }
                var aiEl = target.closest('[data-sc-ask-ai]');
                if (aiEl) {
                    openAiFloatWithContext(aiEl.getAttribute('data-sc-ask-ai'), aiEl.getAttribute('data-sc-ask-q'));
                    return;
                }
                var qtEl = target.closest('[data-sc-qt-side]');
                if (qtEl) {
                    if (qtEl.getAttribute('data-sc-qt-side') === 'buy' && Date.now() >= nextQuoteExpiry) {
                        render(lastPayload, container, activeOpts);
                        return;
                    }
                    openQuickTradeModal({
                        stop: qtEl.getAttribute('data-sc-qt-stop'),
                        side: qtEl.getAttribute('data-sc-qt-side'),
                        code: qtEl.getAttribute('data-sc-qt-code'),
                        name: qtEl.getAttribute('data-sc-qt-name'),
                        price: qtEl.getAttribute('data-sc-qt-px'),
                        shares: qtEl.getAttribute('data-sc-qt-shares'),
                        heldShares: qtEl.getAttribute('data-sc-qt-held'),
                        suggestedShares: parseInt(qtEl.getAttribute('data-sc-qt-suggested') || '0', 10) || 0
                    });
                    return;
                }
                var diagEl = target.closest('[data-sc-diag]');
                if (diagEl) {
                    runDiagnosis(diagEl.getAttribute('data-sc-diag'), container);
                    var box = container.querySelector('#scDiagForm');
                    if (box && box.scrollIntoView) box.scrollIntoView({ behavior: 'smooth', block: 'center' });
                    return;
                }
                var klEl = target.closest('[data-sc-kline]');
                if (klEl) {
                    openKline(klEl.getAttribute('data-sc-kline'), klEl.getAttribute('data-sc-name'));
                }
            });
        }
    }

    /* ===== Backtest Scorecard (Relocated to 复盘与验证 tab; exported for compatibility) ===== */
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
        var pendingBody = null, pendingName = '', pendingDate = '';
        ['#emImpFile', '#emImpDate', '#emImpText'].forEach(function (selector) {
            wrap.querySelector(selector).addEventListener('input', function () {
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
                if (!pendingBody) { outEl.textContent = '内容已更改，请重新预览'; return; }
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

    function stopTimers() {
        if (refreshTimer) { clearInterval(refreshTimer); refreshTimer = null; }
        if (freshnessTimer) { clearInterval(freshnessTimer); freshnessTimer = null; }
    }

    function startTimers(dateParam, container, opts, seq) {
        stopTimers();
        freshnessTimer = setInterval(function () {
            if (seq !== loadSeq || !container) return;
            if (lastPayload && Date.now() >= nextQuoteExpiry) render(lastPayload, container, opts);
            else updateFreshnessPill(container);
        }, 1000);

        refreshTimer = setInterval(function () {
            if (seq !== loadSeq || !container) return;
            if (typeof document !== 'undefined' && document.hidden) return;
            if (global._activeTab && global._activeTab !== 'my-cockpit') { stopTimers(); return; }
            if (typeof document !== 'undefined' && (document.getElementById('scQuickTradeOverlay') || document.getElementById('emImportOverlay'))) return;
            var shouldPoll = isCnTradingWindow() || !!(lastPayload && lastPayload.quote_is_live);
            if (!shouldPoll) return;
            var fastUrl = '/api/strategy-center/solo-cockpit?mode=fast' + (dateParam ? '&trade_date=' + encodeURIComponent(dateParam) : '');
            var requestAt = Date.now();
            fetch(fastUrl, { cache: 'no-store' })
                .then(function (r) { return r.json(); })
                .then(function (d) {
                    if (seq !== loadSeq || requestAt < lastLoadedAtMs || !d || d.status !== 'ok') return;
                    if (lastPayload) {
                        if (!d.ai_copilot && lastPayload.ai_copilot) d.ai_copilot = lastPayload.ai_copilot;
                        if (!d.mainline_radar && lastPayload.mainline_radar) d.mainline_radar = lastPayload.mainline_radar;
                        if (!d.live_intraday_pulse && lastPayload.live_intraday_pulse) d.live_intraday_pulse = lastPayload.live_intraday_pulse;
                        var prevCf = Object.create(null);
                        var collectCf = function (arr) {
                            (arr || []).forEach(function (it) {
                                if (it && it.stock_code && it.capital_flow_breakdown && it.capital_flow_breakdown.available) {
                                    prevCf[it.stock_code] = it.capital_flow_breakdown;
                                }
                            });
                        };
                        collectCf((lastPayload.holdings_guard || {}).items);
                        collectCf((lastPayload.playbooks || {}).dragons);
                        collectCf((lastPayload.playbooks || {}).pullbacks);
                        var restoreCf = function (arr) {
                            (arr || []).forEach(function (it) {
                                if (it && it.stock_code && (!it.capital_flow_breakdown || !it.capital_flow_breakdown.available) && prevCf[it.stock_code]) {
                                    it.capital_flow_breakdown = prevCf[it.stock_code];
                                }
                            });
                        };
                        restoreCf((d.holdings_guard || {}).items);
                        restoreCf((d.playbooks || {}).dragons);
                        restoreCf((d.playbooks || {}).pullbacks);
                        if (!lastPayload.fast_mode) d.fast_mode = false;
                    }
                    lastPayload = d;
                    lastLoadedAtMs = requestAt;
                    render(d, container, opts);
                }).catch(function () {});
        }, REFRESH_INTERVAL_MS);
    }

    global.openEastmoneyImportModal = openEastmoneyImportModal;
    global.SoloCockpit = {
        renderBacktestCardHtml: renderBacktestCardHtml,
        openQuickTradeModal: openQuickTradeModal,
        stop: stopTimers,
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
            stopTimers();
            var seq = ++loadSeq;
            var requestAt = Date.now();
            activeContainer = container;
            activeOpts = opts || {};
            currentRequestedDate = String(dateStr || '').slice(0, 10);
            var tdParam = /^\d{4}-\d{2}-\d{2}$/.test(currentRequestedDate) ? currentRequestedDate : '';
            container.innerHTML = '<div class="loading">正在同步今日交易台…</div>';

            var fastUrl = '/api/strategy-center/solo-cockpit?mode=fast' + (tdParam ? '&trade_date=' + encodeURIComponent(tdParam) : '');
            var fullUrl = '/api/strategy-center/solo-cockpit' + (tdParam ? '?trade_date=' + encodeURIComponent(tdParam) : '');

            // Phase 1: Fast Core Render (<300ms cached)
            return fetch(fastUrl, { cache: 'no-store' })
                .then(function (r) { return r.json(); })
                .then(function (d) {
                    if (seq !== loadSeq) return;
                    if (!d || d.status !== 'ok') {
                        container.innerHTML = '<div class="loading" style="color:#b91c1c">加载今日交易台失败：' + esc((d && d.reason) || '未知错误') + '</div>';
                        return;
                    }
                    lastPayload = d;
                    lastLoadedAtMs = requestAt;
                    render(d, container, activeOpts);
                    startTimers(tdParam, container, activeOpts, seq);
                    if (activeOpts && typeof activeOpts.status === 'function') activeOpts.status('今日交易台已秒开');

                    // Phase 2: Async Full Hydration (AI Copilot + Capital Flow + Radar + Intraday Pulse)
                    var fullAt = Date.now();
                    fetch(fullUrl, { cache: 'no-store' })
                        .then(function (r2) { return r2.json(); })
                        .then(function (fullDoc) {
                            if (seq !== loadSeq || fullAt < lastLoadedAtMs || !fullDoc || fullDoc.status !== 'ok') return;
                            if (typeof document !== 'undefined' && (document.getElementById('scQuickTradeOverlay') || document.getElementById('emImportOverlay'))) return;
                            lastPayload = fullDoc;
                            lastLoadedAtMs = fullAt;
                            render(fullDoc, container, activeOpts);
                            if (activeOpts && typeof activeOpts.status === 'function') activeOpts.status('今日交易台已同步');
                        }).catch(function () {});
                })
                .catch(function (err) {
                    if (seq !== loadSeq) return;
                    container.innerHTML = '<div class="loading" style="color:#b91c1c">请求失败：' + esc(err && err.message || err) + '</div>';
                });
        }
    };
})(window);
