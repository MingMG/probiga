/* ProBigA V2 'See the Market Clearly' Panorama Desk
 * Converged Gemini + GPT-6.3 design:
 *  - Verdict + async AI inflection attribution + 7 indices + read-only strategy bridge
 *  - 09:26 open vs current comparison + synchronized dual-panel intraday pulse <-> 10-day thermometer
 *  - Leading mainline sectors (consecutive strong days + holding badges) vs lagging ebb sectors
 *  - Real-time news catalysts (holding priority + 15m continuity + clickable sectors)
 *  - Right slide-over sector -> constituent stocks drawer (Active/Follower, 688 hide, landmines, pullback guard)
 */
(function (global) {
    'use strict';

    var REFRESH_MS = 15000;
    var state = {
        container: null,
        opts: {},
        requestedDate: '',
        data: null,
        chartView: 'intraday',
        hoverIdx: null,
        timer: null,
        reqSeq: 0,
        drawerOpen: false,
        drawerSector: null,
        drawerNews: null,
        drawerData: null,
        drawerFilter: 'all',
        drawerHideTraps: false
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

    function toneCls(v) {
        if (v == null || isNaN(Number(v))) return 'mp-flat';
        return Number(v) > 0 ? 'mp-up' : (Number(v) < 0 ? 'mp-down' : 'mp-flat');
    }

    function showToast(msg) {
        if (typeof document === 'undefined') return;
        var old = document.getElementById('mpV2Toast');
        if (old) old.remove();
        var t = document.createElement('div');
        t.id = 'mpV2Toast';
        t.className = 'mp-toast';
        t.textContent = String(msg || '');
        document.body.appendChild(t);
        setTimeout(function () { if (t.parentNode) t.remove(); }, 2400);
    }

    function copyText(code, label) {
        var val = String(code || '').trim();
        if (!val) return;
        if (typeof navigator !== 'undefined' && navigator.clipboard && navigator.clipboard.writeText) {
            navigator.clipboard.writeText(val).then(function () {
                showToast('📋 已复制 ' + (label || val));
            }).catch(function () { showToast('已复制 ' + (label || val)); });
        } else {
            showToast('代码：' + (label || val));
        }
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

    function ensureStyles() {
        if (typeof document === 'undefined' || document.getElementById('mpV2Styles')) return;
        var st = document.createElement('style');
        st.id = 'mpV2Styles';
        st.textContent = [
            '.mp-wrap,.mp-wrap *{box-sizing:border-box}',
            '.mp-wrap{max-width:1280px;margin:0 auto;padding:2px 0 28px;color:#0f172a;font-variant-numeric:tabular-nums}',
            '.mp-card{background:#fff;border:1px solid #e2e8f0;border-radius:12px;padding:15px 16px;margin-bottom:13px;box-shadow:0 1px 2px rgba(15,23,42,.04);min-width:0}',
            '.mp-row{display:flex;justify-content:space-between;align-items:flex-start;flex-wrap:wrap;gap:8px;min-width:0}',
            '.mp-actions{display:flex;flex-wrap:wrap;gap:6px;align-items:center;max-width:100%}',
            '.mp-up{color:#dc2626}.mp-down{color:#16a34a}.mp-flat{color:#64748b}',
            '.mp-btn{display:inline-flex;align-items:center;gap:4px;padding:5px 10px;border-radius:7px;font-size:12px;font-weight:600;cursor:pointer;white-space:nowrap;border:1px solid #cbd5e1;background:#fff;color:#334155;transition:all .12s;line-height:1.25}',
            '.mp-btn:hover:not(:disabled){background:#f1f5f9;border-color:#94a3b8;color:#0f172a}',
            '.mp-btn.pri{background:#2563eb;border-color:#2563eb;color:#fff}',
            '.mp-btn.pri:hover:not(:disabled){background:#1d4ed8;border-color:#1d4ed8;color:#fff}',
            '.mp-btn.ai{background:#f5f3ff;border-color:#c4b5fd;color:#6d28d9}',
            '.mp-btn.ai:hover:not(:disabled){background:#ede9fe;border-color:#a78bfa}',
            '.mp-badge{display:inline-flex;align-items:center;padding:2px 8px;border-radius:999px;font-size:11.5px;font-weight:700;white-space:nowrap;border:1px solid #cbd5e1;background:#f8fafc;color:#475569}',
            '.mp-badge.bull{background:#dcfce7;border-color:#86efac;color:#166534}',
            '.mp-badge.warn{background:#fef3c7;border-color:#fcd34d;color:#92400e}',
            '.mp-badge.danger{background:#fee2e2;border-color:#fca5a5;color:#991b1b}',
            '.mp-badge.hold{background:#fee2e2;border-color:#f87171;color:#b91c1c}',
            '.mp-idx-grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(138px,1fr));gap:8px;margin-top:10px}',
            '.mp-idx{border:1px solid #e2e8f0;border-radius:8px;padding:7px 10px;background:#f8fafc;min-width:0}',
            '.mp-main-grid{display:grid;grid-template-columns:minmax(0,2fr) minmax(240px,1fr);gap:12px;margin-top:10px}',
            '.mp-two-col{display:grid;grid-template-columns:minmax(0,7fr) minmax(0,5fr);gap:13px;margin-bottom:13px}',
            '.mp-kpi{background:#f8fafc;border:1px solid #e2e8f0;border-radius:9px;padding:9px 11px;min-width:0}',
            '.mp-open-bar{margin-top:10px;padding:8px 11px;border-radius:8px;font-size:12.5px;font-weight:700;line-height:1.45;word-break:break-word;white-space:normal}',
            '.mp-open-bar.bull{background:#f0fdf4;border:1px solid #86efac;color:#166534}',
            '.mp-open-bar.warn{background:#fffbeb;border:1px solid #fcd34d;color:#92400e}',
            '.mp-open-bar.danger{background:#fef2f2;border:1px solid #fca5a5;color:#991b1b}',
            '.mp-open-bar.neutral{background:#f8fafc;border:1px solid #cbd5e1;color:#334155}',
            '.mp-sec-btn{width:100%;text-align:left;border:1px solid #e2e8f0;border-radius:9px;background:#f8fafc;padding:9px 11px;cursor:pointer;display:flex;justify-content:space-between;align-items:center;flex-wrap:wrap;gap:8px;transition:border-color .12s,background .12s}',
            '.mp-sec-btn:hover{border-color:#2563eb;background:#f8fbff}',
            '.mp-news-card{border:1px solid #e2e8f0;border-left:4px solid #f59e0b;border-radius:9px;background:#f8fafc;padding:10px 12px;margin-bottom:8px;min-width:0}',
            '.mp-news-card.is-bull{border-left-color:#dc2626}.mp-news-card.is-bear{border-left-color:#16a34a}',
            '.mp-chip{display:inline-flex;align-items:center;gap:5px;padding:4px 10px;border-radius:999px;font-size:12px;font-weight:700;border:1px solid #2563eb;background:#fff;color:#1d4ed8;cursor:pointer;transition:all .12s}',
            '.mp-chip:hover{background:#2563eb;color:#fff}',
            '.mp-chip:hover .mp-up,.mp-chip:hover .mp-down{color:#fff}',
            '.mp-backdrop-grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(240px,1fr));gap:10px;font-size:12px;color:#475569}',
            '.mp-drawer-bg{position:fixed;inset:0;z-index:1250;background:rgba(15,23,42,.48);backdrop-filter:blur(2px);display:flex;justify-content:flex-end}',
            '.mp-drawer-bg[hidden]{display:none}',
            '.mp-drawer{width:min(600px,100vw);height:100%;overflow-y:auto;background:#fff;color:#0f172a;padding:16px 18px;box-shadow:-16px 0 42px rgba(15,23,42,.28)}',
            '.mp-stk-card{border:1px solid #e2e8f0;border-radius:10px;background:#f8fafc;padding:11px 12px;margin-bottom:9px;min-width:0}',
            '.mp-stk-card.muted{opacity:.78;border-style:dashed}',
            '.mp-toast{position:fixed;left:50%;bottom:24px;transform:translateX(-50%);z-index:10060;padding:8px 16px;border-radius:999px;background:#0f172a;color:#f8fafc;font-size:12.5px;font-weight:600;box-shadow:0 10px 28px rgba(15,23,42,.35);pointer-events:none}',
            '@media (max-width:960px){.mp-main-grid,.mp-two-col{grid-template-columns:1fr}}'
        ].join('\n');
        document.head.appendChild(st);
    }

    function polylineSegments(vals, xAt, yAt) {
        var segs = [], cur = [];
        (vals || []).forEach(function (v, i) {
            if (v == null || isNaN(Number(v))) {
                if (cur.length) { segs.push(cur); cur = []; }
            } else {
                cur.push(xAt(i).toFixed(1) + ',' + yAt(Number(v)).toFixed(1));
            }
        });
        if (cur.length) segs.push(cur);
        return segs;
    }

    function renderIntradaySvg(intr) {
        if (!intr || !intr.available || !(intr.times || []).length) {
            return '<div style="padding:24px;text-align:center;font-size:13px;color:#64748b;background:#f8fafc;border-radius:9px;border:1px dashed #cbd5e1">当日暂无分钟级大盘观测点，可点击右上角切至「近 10 日温度计」。</div>';
        }
        var times = intr.times, n = times.length;
        var W = 680, H1 = 158, H2 = 112, PADL = 46, PADR = 16, PADT = 14, PADB = 22;
        var plotW = W - PADL - PADR;
        var xAt = function (i) { return n <= 1 ? PADL : (PADL + (i / (n - 1)) * plotW); };

        var allIdx = [].concat(intr.hs300 || [], intr.zz1000 || [], intr.eq_all || []).filter(function (v) { return v != null && !isNaN(Number(v)); });
        var minY = allIdx.length ? Math.min(-0.5, Math.min.apply(null, allIdx) - 0.25) : -1.0;
        var maxY = allIdx.length ? Math.max(0.5, Math.max.apply(null, allIdx) + 0.25) : 1.0;
        var y1At = function (v) { return PADT + ((maxY - v) / (maxY - minY)) * (H1 - PADT - 12); };
        var yZero = y1At(0);
        var y2At = function (v) { return 14 + ((100 - v) / 100) * (H2 - 14 - PADB); };
        var y50 = y2At(50);

        var hIdx = state.hoverIdx;
        if (hIdx == null || hIdx < 0 || hIdx >= n) {
            hIdx = n - 1;
            for (var k = n - 1; k >= 0; k--) {
                if ((intr.breadth || [])[k] != null) { hIdx = k; break; }
            }
        }
        var hx = xAt(hIdx);

        // Shaded gap bands (transparently mark genuine missing minutes instead of silent blank holes)
        var gapBandsTop = (intr.gaps || []).map(function (g) {
            var gx = xAt(g.index);
            var bw = Math.max(18, plotW / Math.max(n, 16));
            return '<rect x="' + (gx - bw / 2).toFixed(1) + '" y="6" width="' + bw.toFixed(1) + '" height="' + (H1 - 12) + '" fill="rgba(148,163,184,0.18)" />' +
                '<text x="' + gx.toFixed(1) + '" y="22" text-anchor="middle" fill="#64748b" font-size="10">数据缺口</text>';
        }).join('');
        var gapBandsBot = (intr.gaps || []).map(function (g) {
            var gx = xAt(g.index);
            var bw = Math.max(18, plotW / Math.max(n, 16));
            return '<rect x="' + (gx - bw / 2).toFixed(1) + '" y="6" width="' + bw.toFixed(1) + '" height="' + (H2 - PADB - 6) + '" fill="rgba(148,163,184,0.18)" />';
        }).join('');

        function drawLine(arr, stroke, width) {
            return polylineSegments(arr, xAt, y1At).map(function (pts) {
                return '<polyline fill="none" stroke="' + stroke + '" stroke-width="' + width + '" stroke-linecap="round" stroke-linejoin="round" points="' + pts.join(' ') + '" />';
            }).join('');
        }
        var bLines = polylineSegments(intr.breadth, xAt, y2At).map(function (pts) {
            return '<polyline fill="none" stroke="#2563eb" stroke-width="2.2" stroke-linecap="round" stroke-linejoin="round" points="' + pts.join(' ') + '" />';
        }).join('');

        var lowI = intr.low_idx || 0;
        var lowV = (intr.breadth || [])[lowI];
        var lowMark = lowV != null
            ? ('<circle cx="' + xAt(lowI).toFixed(1) + '" cy="' + y2At(lowV).toFixed(1) + '" r="4" fill="#16a34a" />' +
               '<text x="' + Math.min(W - 86, xAt(lowI) + 7).toFixed(1) + '" y="' + Math.min(H2 - 26, y2At(lowV) + 4).toFixed(1) + '" fill="#16a34a" font-size="11.5" font-weight="700">低点 ' + fmtNum(lowV, 1) + '%</text>')
            : '';

        var pinsSvg = (intr.news_pins || []).map(function (np, pi) {
            var nx = xAt(np.index);
            var nv = (intr.breadth || [])[np.index];
            var ny = y2At(nv != null ? nv : 50);
            var rx = Math.min(W - 124, Math.max(PADL, nx - 56));
            return '<g style="cursor:pointer" data-mp-pin="' + pi + '">' +
                '<line x1="' + nx.toFixed(1) + '" y1="8" x2="' + nx.toFixed(1) + '" y2="' + (H2 - PADB) + '" stroke="#f59e0b" stroke-width="1.3" stroke-dasharray="3,3" />' +
                '<circle cx="' + nx.toFixed(1) + '" cy="' + ny.toFixed(1) + '" r="4.5" fill="#f59e0b" stroke="#fff" stroke-width="1.5" />' +
                '<rect x="' + rx.toFixed(1) + '" y="1" width="116" height="17" rx="8.5" fill="#f59e0b" />' +
                '<text x="' + (rx + 58).toFixed(1) + '" y="13" text-anchor="middle" fill="#fff" font-size="10.5" font-weight="700">📰 ' + esc(String(np.label || '').slice(0, 12)) + '</text>' +
                '</g>';
        }).join('');

        // Pick 5 evenly spaced X labels
        var labelIdxs = n <= 5 ? times.map(function (_, i) { return i; }) : [0, Math.floor(n * 0.25), Math.floor(n * 0.5), Math.floor(n * 0.75), n - 1];
        var xLabels = labelIdxs.map(function (ti) {
            return '<text x="' + xAt(ti).toFixed(1) + '" y="' + (H2 - 5) + '" text-anchor="middle" fill="#64748b" font-size="11">' + esc(times[ti]) + '</text>';
        }).join('');

        // Interactive hover hit targets (coalesce to <= 48 strips for smooth zero-lag hover)
        var stepHit = Math.max(1, Math.floor(n / 48));
        var hitW = (plotW / Math.max(1, Math.ceil(n / stepHit)));
        var hitTop = '', hitBot = '';
        for (var hi = 0; hi < n; hi += stepHit) {
            var bx = xAt(hi) - hitW / 2;
            hitTop += '<rect x="' + bx.toFixed(1) + '" y="0" width="' + hitW.toFixed(1) + '" height="' + H1 + '" fill="transparent" data-mp-hover="' + hi + '" />';
            hitBot += '<rect x="' + bx.toFixed(1) + '" y="0" width="' + hitW.toFixed(1) + '" height="' + H2 + '" fill="transparent" data-mp-hover="' + hi + '" />';
        }

        var readout = '<div style="display:flex;flex-wrap:wrap;gap:12px;font-size:12px;background:#f8fafc;border:1px solid #e2e8f0;border-radius:8px;padding:6px 10px;margin-bottom:7px">' +
            '<b>时间 ' + esc(times[hIdx] || '—') + '</b>' +
            '<span><span style="color:#f59e0b">●</span> 沪深300 <b class="' + toneCls((intr.hs300 || [])[hIdx]) + '">' + fmtSigned((intr.hs300 || [])[hIdx]) + '</b></span>' +
            '<span><span style="color:#2563eb">●</span> 中证1000 <b class="' + toneCls((intr.zz1000 || [])[hIdx]) + '">' + fmtSigned((intr.zz1000 || [])[hIdx]) + '</b></span>' +
            '<span><span style="color:#dc2626">●</span> 全A等权 <b class="' + toneCls((intr.eq_all || [])[hIdx]) + '">' + fmtSigned((intr.eq_all || [])[hIdx]) + '</b></span>' +
            '<span>红盘率 <b>' + ((intr.breadth || [])[hIdx] != null ? fmtNum(intr.breadth[hIdx], 1) + '%' : '数据缺口') + '</b></span>' +
            '<span>累计额 <b>' + ((intr.amount_yi || [])[hIdx] != null ? fmtNum(intr.amount_yi[hIdx], 0) + '亿' : '—') + '</b></span>' +
            '</div>';

        var gapNote = (intr.gaps || []).length
            ? ('灰带为真实采集缺口（' + intr.gaps.length + '处 · 绝不插值造点）')
            : ('全天 ' + esc(intr.point_count) + ' 个真实观测点连续完整');

        return readout +
            '<div style="background:#f8fafc;border:1px solid #e2e8f0;border-radius:9px;padding:8px 10px">' +
            '<div style="display:flex;justify-content:space-between;flex-wrap:wrap;gap:6px;font-size:11.5px;color:#64748b;margin-bottom:4px">' +
            '<span>上图：沪深300(黄) vs 中证1000(蓝) vs 全A等权(红) · 共用零轴</span><span>' + gapNote + '</span></div>' +
            '<svg viewBox="0 0 ' + W + ' ' + H1 + '" style="width:100%;height:auto;display:block">' +
            gapBandsTop +
            '<line x1="' + PADL + '" y1="' + yZero.toFixed(1) + '" x2="' + (W - PADR) + '" y2="' + yZero.toFixed(1) + '" stroke="#cbd5e1" stroke-width="1.2" stroke-dasharray="4,4" />' +
            '<text x="4" y="' + (yZero + 4).toFixed(1) + '" fill="#64748b" font-size="11">0%</text>' +
            '<text x="4" y="18" fill="#64748b" font-size="11">' + fmtSigned(maxY) + '</text>' +
            '<text x="4" y="' + (H1 - 8) + '" fill="#64748b" font-size="11">' + fmtSigned(minY) + '</text>' +
            drawLine(intr.hs300, '#f59e0b', 2) +
            drawLine(intr.zz1000, '#2563eb', 2) +
            drawLine(intr.eq_all, '#dc2626', 2.4) +
            '<line x1="' + hx.toFixed(1) + '" y1="6" x2="' + hx.toFixed(1) + '" y2="' + (H1 - 6) + '" stroke="#94a3b8" stroke-width="1" stroke-dasharray="2,2" />' +
            hitTop + '</svg>' +
            '<div style="border-top:1px solid #e2e8f0;margin-top:4px;padding-top:4px;font-size:11.5px;color:#64748b">下图：全市场红盘率曲线（虚线 50% 强弱线 · 点橙色 📰 锚点直达催化板块个股）</div>' +
            '<svg viewBox="0 0 ' + W + ' ' + H2 + '" style="width:100%;height:auto;display:block">' +
            gapBandsBot +
            '<line x1="' + PADL + '" y1="' + y50.toFixed(1) + '" x2="' + (W - PADR) + '" y2="' + y50.toFixed(1) + '" stroke="#cbd5e1" stroke-width="1.2" stroke-dasharray="4,4" />' +
            '<text x="4" y="' + (y50 + 4).toFixed(1) + '" fill="#64748b" font-size="11">50%</text>' +
            '<text x="4" y="20" fill="#64748b" font-size="11">100%</text>' +
            bLines + lowMark + pinsSvg +
            '<line x1="' + hx.toFixed(1) + '" y1="6" x2="' + hx.toFixed(1) + '" y2="' + (H2 - PADB) + '" stroke="#94a3b8" stroke-width="1" stroke-dasharray="2,2" />' +
            xLabels + hitBot + '</svg></div>';
    }

    function renderTenDaySvg(rows) {
        if (!rows || !rows.length) {
            return '<div style="padding:24px;text-align:center;font-size:13px;color:#64748b;background:#f8fafc;border-radius:9px">暂无近 10 日历史汇总数据。</div>';
        }
        var W = 680, H = 240, PADL = 44, PADR = 24, PADT = 24, PADB = 28;
        var plotW = W - PADL - PADR;
        var step = plotW / rows.length;
        var maxAmt = Math.max(10000, Math.max.apply(null, rows.map(function (r) { return Number(r.amount_yi || 0); })) * 1.15);
        var yBr = function (b) { return PADT + ((100 - b) / 100) * (H - PADT - PADB); };
        var y50 = yBr(50);

        var bars = rows.map(function (pt, i) {
            var cx = PADL + i * step + step * 0.5;
            var bw = Math.min(34, step * 0.48);
            var bh = (Number(pt.amount_yi || 0) / maxAmt) * (H - PADT - PADB) * 0.72;
            var by = H - PADB - bh;
            var fill = pt.above_ma20 === true ? 'rgba(220,38,38,0.20)' : (pt.above_ma20 === false ? 'rgba(100,116,139,0.24)' : 'rgba(37,99,235,0.18)');
            return '<rect x="' + (cx - bw / 2).toFixed(1) + '" y="' + by.toFixed(1) + '" width="' + bw.toFixed(1) + '" height="' + bh.toFixed(1) + '" rx="4" fill="' + fill + '" />' +
                '<text x="' + cx.toFixed(1) + '" y="' + (H - 8) + '" text-anchor="middle" fill="#64748b" font-size="11">' + esc(pt.short_date) + '</text>' +
                '<text x="' + cx.toFixed(1) + '" y="' + (by - 4).toFixed(1) + '" text-anchor="middle" fill="#64748b" font-size="10">' + (Number(pt.amount_yi || 0) / 10000).toFixed(2) + '万亿</text>';
        }).join('');

        var pts = rows.map(function (pt, i) {
            return (PADL + i * step + step * 0.5).toFixed(1) + ',' + yBr(Number(pt.breadth_pct || 0)).toFixed(1);
        }).join(' ');
        var dots = rows.map(function (pt, i) {
            var cx = PADL + i * step + step * 0.5;
            var cy = yBr(Number(pt.breadth_pct || 0));
            return '<circle cx="' + cx.toFixed(1) + '" cy="' + cy.toFixed(1) + '" r="4" fill="' + (pt.breadth_pct >= 50 ? '#dc2626' : '#16a34a') + '" />' +
                '<text x="' + cx.toFixed(1) + '" y="' + (cy - 8).toFixed(1) + '" text-anchor="middle" fill="#0f172a" font-size="10.5" font-weight="700">' + fmtNum(pt.breadth_pct, 0) + '%</text>';
        }).join('');

        return '<div style="background:#f8fafc;border:1px solid #e2e8f0;border-radius:9px;padding:10px">' +
            '<div style="display:flex;justify-content:space-between;flex-wrap:wrap;gap:6px;font-size:11.5px;color:#64748b;margin-bottom:5px">' +
            '<span>近 10 个交易日：成交额柱（红底=全A等权站上20日线 / 灰底=20日线下方）+ 红盘率折线</span>' +
            '<span>区间累计等权 ' + fmtSigned((rows[rows.length - 1] || {}).eq_cum_pct) + '</span></div>' +
            '<svg viewBox="0 0 ' + W + ' ' + H + '" style="width:100%;height:auto;display:block">' +
            '<line x1="' + PADL + '" y1="' + y50.toFixed(1) + '" x2="' + (W - PADR) + '" y2="' + y50.toFixed(1) + '" stroke="#cbd5e1" stroke-dasharray="4,4" />' +
            '<text x="4" y="' + (y50 + 4).toFixed(1) + '" fill="#64748b" font-size="11">50%</text>' +
            bars + '<polyline fill="none" stroke="#2563eb" stroke-width="2.2" points="' + pts + '" />' + dots +
            '</svg></div>';
    }

    function renderDrawer() {
        var bg = document.getElementById('mpSectorDrawerBg');
        if (!bg) return;
        if (!state.drawerOpen || !state.drawerSector) {
            bg.hidden = true;
            return;
        }
        bg.hidden = false;
        var sec = state.drawerSector;
        var dd = state.drawerData;
        var news = state.drawerNews;
        var panel = bg.querySelector('#mpDrawerPanel');
        if (!panel) return;

        var headerHtml =
            '<div class="mp-row" style="border-bottom:1px solid #e2e8f0;padding-bottom:11px;margin-bottom:12px">' +
            '  <div style="min-width:0;flex:1">' +
            '    <div style="display:flex;align-items:center;gap:8px;flex-wrap:wrap">' +
            '      <h3 style="margin:0;font-size:16.5px">' + esc(sec.name) + '</h3>' +
            (sec.pct != null ? '<span class="' + toneCls(sec.pct) + '" style="font-size:15px;font-weight:800">' + fmtSigned(sec.pct) + '</span>' : '') +
            (dd && dd.membership_source_label ? '<span class="mp-badge">' + esc(dd.membership_source_label) + '</span>' : '') +
            '    </div>' +
            '    <div style="font-size:12px;color:#64748b;margin-top:4px">' +
            (sec.streak_label ? esc(sec.streak_label) + ' · ' : '') +
            (sec.breadth_pct != null ? ('红盘 ' + fmtNum(sec.breadth_pct, 0) + '% · ') : '') +
            (dd ? ('共收录 ' + esc(dd.total) + ' 只成分股（展示前 ' + esc((dd.stocks || []).length) + ' 只活跃股）') : '正在读取该板块当前涉及个股、主动/跟风与排雷信息…') +
            '    </div>' +
            '  </div>' +
            '  <button type="button" id="mpDrawerClose" class="mp-btn">关闭 ✕</button>' +
            '</div>';

        var newsHtml = news
            ? '<div style="background:#fffbeb;border:1px solid #fde68a;border-radius:8px;padding:9px 11px;margin-bottom:11px;font-size:12px;line-height:1.55">' +
              '  <div style="font-weight:700;color:#92400e">📰 关联实时新闻（' + esc(news.time) + ' · ' + esc(news.continuity || '') + '）</div>' +
              '  <div style="font-weight:600;color:#0f172a;margin-top:2px">' + esc(news.title) + '</div>' +
              '  <div style="color:#475569;margin-top:2px">' + esc(news.impact || '') + '</div>' +
              '</div>'
            : '';

        var bodyHtml = '';
        if (!dd) {
            bodyHtml = '<div style="padding:28px;text-align:center;color:#64748b;font-size:13px">正在加载板块成分股（含主动/跟风、688不可买、公告排雷与回落警示）…</div>';
        } else if (dd.error) {
            bodyHtml = '<div style="padding:18px;color:#b91c1c;background:#fef2f2;border-radius:8px;font-size:13px">加载失败：' + esc(dd.error) + '</div>';
        } else {
            var allStks = dd.stocks || [];
            var filters = [
                ['all', '全部 (' + allStks.length + ')'],
                ['leader', '板块先锋'],
                ['core', '趋势中军'],
                ['dip', '低位/首阴观察']
            ];
            bodyHtml += '<div class="mp-row" style="margin-bottom:10px;align-items:center">' +
                '<div class="mp-actions">' +
                filters.map(function (f) {
                    var act = state.drawerFilter === f[0];
                    return '<button type="button" data-mp-df="' + f[0] + '" class="mp-btn' + (act ? ' pri' : '') + '">' + f[1] + '</button>';
                }).join('') +
                '</div>' +
                '<label style="display:inline-flex;align-items:center;gap:5px;font-size:12px;font-weight:600;cursor:pointer;padding:4px 9px;border:1px solid #cbd5e1;border-radius:7px;background:#f8fafc">' +
                '<input type="checkbox" id="mpHideTrapsChk"' + (state.drawerHideTraps ? ' checked' : '') + '> 隐藏不可买(688)/排雷股' +
                '</label></div>';

            var visible = allStks.filter(function (st) {
                if (state.drawerFilter !== 'all' && st.role_key !== state.drawerFilter) return false;
                if (state.drawerHideTraps && (st.is_688 || st.is_st || (st.landmines && st.landmines.length))) return false;
                return true;
            });

            if (!visible.length) {
                bodyHtml += '<div style="padding:24px;text-align:center;color:#64748b;font-size:13px">当前筛选下无匹配个股，请取消隐藏或切回「全部」。</div>';
            } else {
                bodyHtml += visible.map(function (st) {
                    var isTrapped = st.is_688 || st.is_st || (st.landmines && st.landmines.length);
                    var dn = st.drive_nature || null;
                    var cf = st.capital_flow_breakdown || null;
                    var cfTxt = (cf && cf.available) ? esc(cf.main_label || '—') : '—';
                    var warns = [];
                    if (st.is_688) warns.push('<div style="padding:4px 8px;border-radius:6px;background:#f1f5f9;border:1px solid #cbd5e1;font-size:11.5px;color:#475569">🚫 688 科创板：5万主账户不可买，仅作板块风向标观察</div>');
                    if (st.is_st) warns.push('<div style="padding:4px 8px;border-radius:6px;background:#fef2f2;border:1px solid #fca5a5;font-size:11.5px;color:#991b1b;font-weight:700">💣 ST 风险警示股，坚决回避</div>');
                    if (st.landmines && st.landmines.length) warns.push('<div style="padding:4px 8px;border-radius:6px;background:#fef2f2;border:1px solid #fca5a5;font-size:11.5px;color:#991b1b;font-weight:700">💣 排雷警示：' + esc(st.landmines.join('；')) + '</div>');
                    if (Number(st.pullback_pct || 0) >= 4.0) warns.push('<div style="padding:4px 8px;border-radius:6px;background:#fffbeb;border:1px solid #fcd34d;font-size:11.5px;color:#92400e;font-weight:700">⚠️ 日内已从高点回落 -' + fmtNum(st.pullback_pct, 1) + '%，切忌盲目接盘</div>');

                    var aiQ = '请结合板块「' + sec.name + '」和今日量价资金，分析 ' + st.stock_code + ' ' + st.stock_name + ' 是主动领涨还是跟风，接下来买点与止损位在哪？';
                    return '<div class="mp-stk-card' + (isTrapped ? ' muted' : '') + '">' +
                        '<div class="mp-row">' +
                        '  <div style="display:flex;align-items:center;gap:6px;flex-wrap:wrap;min-width:0">' +
                        '    <strong style="font-size:14.5px">' + esc(st.stock_name) + '</strong>' +
                        '    <code style="font-size:12px;color:#64748b">' + esc(st.stock_code) + '</code>' +
                        '    <button type="button" class="mp-btn" style="padding:2px 6px;font-size:11px" data-mp-copy="' + esc(st.stock_code) + '" data-mp-copy-lbl="' + esc(st.stock_code + ' ' + st.stock_name) + '">📋 复制</button>' +
                        (st.is_held ? '<span class="mp-badge hold">💼 你已持有</span>' : '') +
                        '    <span class="mp-badge">' + esc(st.role_label) + '</span>' +
                        ((dn && dn.label) ? '<span class="mp-badge ' + (dn.tone === 'safe' ? 'bull' : (dn.tone === 'danger' ? 'danger' : 'warn')) + '" title="' + esc(dn.reason || '') + '">' + esc(dn.label) + '</span>' : '') +
                        '  </div>' +
                        '  <div class="mp-actions">' +
                        '    <button type="button" class="mp-btn" data-mp-kline="' + esc(st.stock_code) + '" data-mp-name="' + esc(st.stock_name) + '">📈 K线</button>' +
                        '    <button type="button" class="mp-btn ai" data-mp-ask="' + esc(st.stock_code) + '" data-mp-ask-q="' + esc(aiQ) + '">🧠 问AI</button>' +
                        '  </div>' +
                        '</div>' +
                        (warns.length ? '<div style="display:grid;gap:4px;margin-top:7px">' + warns.join('') + '</div>' : '') +
                        '<div style="display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:6px;margin-top:8px;font-size:12px">' +
                        '  <div style="background:#fff;border:1px solid #e2e8f0;border-radius:7px;padding:6px 8px"><div style="color:#64748b;font-size:11px">现价 / 今日</div><div style="font-weight:800;margin-top:1px">' + fmtNum(st.price, 2) + ' <span class="' + toneCls(st.change_pct) + '">' + fmtSigned(st.change_pct) + '</span></div></div>' +
                        '  <div style="background:#fff;border:1px solid #e2e8f0;border-radius:7px;padding:6px 8px"><div style="color:#64748b;font-size:11px">成交额</div><div style="font-weight:800;margin-top:1px">' + fmtNum(st.amount_yi, 1) + ' 亿</div></div>' +
                        '  <div style="background:#fff;border:1px solid #e2e8f0;border-radius:7px;padding:6px 8px"><div style="color:#64748b;font-size:11px">主力净流入</div><div style="font-weight:800;margin-top:1px">' + cfTxt + '</div></div>' +
                        '</div>' +
                        ((dn && dn.reason) ? '<div style="font-size:11.5px;color:#475569;margin-top:6px">👉 ' + esc(dn.reason) + '</div>' : '') +
                        '</div>';
                }).join('');
            }
        }

        panel.innerHTML = headerHtml + newsHtml + bodyHtml;
        var closeBtn = panel.querySelector('#mpDrawerClose');
        if (closeBtn) closeBtn.addEventListener('click', closeDrawer);
        panel.querySelectorAll('[data-mp-df]').forEach(function (b) {
            b.addEventListener('click', function () { state.drawerFilter = b.getAttribute('data-mp-df'); renderDrawer(); });
        });
        var hideChk = panel.querySelector('#mpHideTrapsChk');
        if (hideChk) {
            hideChk.addEventListener('change', function () { state.drawerHideTraps = !!hideChk.checked; renderDrawer(); });
        }
        panel.querySelectorAll('[data-mp-copy]').forEach(function (b) {
            b.addEventListener('click', function () { copyText(b.getAttribute('data-mp-copy'), b.getAttribute('data-mp-copy-lbl')); });
        });
        panel.querySelectorAll('[data-mp-kline]').forEach(function (b) {
            b.addEventListener('click', function () {
                var c = b.getAttribute('data-mp-kline'), n = b.getAttribute('data-mp-name');
                if (typeof global.openKlineModal === 'function') global.openKlineModal(c, n || c);
                else if (typeof global.openStockDetail === 'function') global.openStockDetail(c);
            });
        });
        panel.querySelectorAll('[data-mp-ask]').forEach(function (b) {
            b.addEventListener('click', function () {
                var c = b.getAttribute('data-mp-ask'), q = b.getAttribute('data-mp-ask-q');
                if (typeof global.openAiStockFloat === 'function') global.openAiStockFloat({ stockCode: c, question: q });
                else if (typeof global.switchTab === 'function') global.switchTab('ai-stock');
            });
        });
    }

    function openSectorDrawer(sec, newsItem) {
        if (!sec || !sec.name) return;
        state.drawerOpen = true;
        state.drawerSector = sec;
        state.drawerNews = newsItem || null;
        state.drawerData = null;
        state.drawerFilter = 'all';
        renderDrawer();

        var td = (state.data && state.data.trade_date) || state.requestedDate || '';
        var url = '/api/market/sector-stocks?kind=' + encodeURIComponent(sec.kind || 'industry') +
            '&name=' + encodeURIComponent(sec.name) +
            '&code=' + encodeURIComponent(sec.code || '') +
            (td ? '&date=' + encodeURIComponent(td) : '') + '&limit=25';
        fetch(url, { cache: 'no-store' })
            .then(function (r) { return r.json(); })
            .then(function (d) {
                if (!state.drawerOpen || !state.drawerSector || state.drawerSector.name !== sec.name) return;
                state.drawerData = d;
                renderDrawer();
            })
            .catch(function (err) {
                if (!state.drawerOpen) return;
                state.drawerData = { error: (err && err.message) || '请求失败' };
                renderDrawer();
            });
    }

    function closeDrawer() {
        state.drawerOpen = false;
        renderDrawer();
    }

    function ensureDrawerDom() {
        if (typeof document === 'undefined' || document.getElementById('mpSectorDrawerBg')) return;
        var bg = document.createElement('div');
        bg.id = 'mpSectorDrawerBg';
        bg.className = 'mp-drawer-bg';
        bg.hidden = true;
        bg.innerHTML = '<aside id="mpDrawerPanel" class="mp-drawer"></aside>';
        bg.addEventListener('click', function (ev) { if (ev.target === bg) closeDrawer(); });
        document.body.appendChild(bg);
    }

    function render(data, container) {
        ensureStyles();
        ensureDrawerDom();
        var v = data.verdict || {};
        var intr = data.intraday || {};
        var lm = intr.latest_metrics || {};
        var sb = data.strategy_bridge || {};
        var heat = data.short_term_heat || {};
        var lead = data.leading_sectors || [];
        var lag = data.lagging_sectors || [];
        var news = data.news_catalysts || [];
        var bk = data.backdrop || {};
        var aiAttr = data.ai_attribution || null;

        var toneColor = v.tone === 'danger' ? '#dc2626' : (v.tone === 'bull' ? '#16a34a' : (v.tone === 'warn' ? '#d97706' : '#64748b'));
        var askMarketQ = '请结合今天(' + (data.trade_date || '') + ')大盘真实数据（' + (v.headline || '') + '，' + (v.evidence || '') +
            '，领涨板块：' + lead.slice(0, 3).map(function (s) { return s.name + fmtSigned(s.pct); }).join('、') +
            '），直接告诉我今天该如何跟随市场、避开垃圾板块以及持仓应对重点。';

        var html = '<div id="mpV2Root" class="mp-wrap">';

        // 1. VERDICT + AI INFLECTION ATTRIBUTION + 7 INDICES + STRATEGY BRIDGE
        html += '<section class="mp-card" style="border:2px solid ' + toneColor + '">' +
            '<div class="mp-row">' +
            '  <div style="min-width:0;flex:1">' +
            '    <div style="display:flex;align-items:center;gap:8px;flex-wrap:wrap;margin-bottom:5px">' +
            '      <span class="mp-badge ' + esc(v.tone || '') + '">' + esc(v.direction_tag || '盘面已同步') + '</span>' +
            '      <span style="font-size:12px;color:#64748b">' + esc(data.phase_label || '') + (data.is_live ? ' · 15s自动刷' : '') + '</span>' +
            '    </div>' +
            '    <h2 style="margin:0;font-size:17px;font-weight:800;line-height:1.38">' + esc(v.headline || '正在分析大盘结构…') + '</h2>' +
            '  </div>' +
            '  <div class="mp-actions">' +
            '    <button type="button" id="mpAskAiBtn" class="mp-btn ai">🧠 问AI今天大盘</button>' +
            '    <button type="button" class="mp-btn pri" onclick="switchTab(\'my-cockpit\')">去今日交易 →</button>' +
            '  </div>' +
            '</div>' +
            '<div id="mpAiAttrBox" style="margin-top:9px;padding:8px 11px;border-radius:8px;background:#faf5ff;border:1px solid #e9d5ff;font-size:12.5px;line-height:1.55">' +
            '  <div class="mp-row" style="align-items:center">' +
            '    <div style="min-width:0;flex:1"><b style="color:#6d28d9">🧠 AI 盘面拐点归因：</b><span id="mpAiAttrText">' +
            (aiAttr && aiAttr.text ? esc(aiAttr.text) : '点击右侧按钮即时生成大盘拉升/跳水因果归因（不阻塞首屏加载）。') + '</span></div>' +
            '    <button type="button" id="mpRefreshAiAttrBtn" class="mp-btn ai" style="padding:3px 9px;font-size:11.5px">🔄 生成/刷新归因</button>' +
            '  </div>' +
            '</div>' +
            '<details style="margin-top:7px;font-size:12px;color:#64748b"><summary style="cursor:pointer;font-weight:600;color:#334155">展开纯数据依据</summary><div style="margin-top:4px">' + esc(v.evidence || '') + '</div></details>' +
            '<div class="mp-idx-grid">' +
            (data.indices || []).map(function (ix) {
                return '<div class="mp-idx"><div style="font-size:11.5px;color:#64748b">' + esc(ix.name) + ' <span style="opacity:.7">' + esc(ix.basis || '') + '</span></div>' +
                    '<div style="display:flex;justify-content:space-between;align-items:baseline;gap:6px;margin-top:2px">' +
                    '<span style="font-size:12.5px;font-weight:600">' + fmtNum(ix.price, 2) + '</span>' +
                    '<span class="' + toneCls(ix.change_pct) + '" style="font-size:13px;font-weight:800">' + fmtSigned(ix.change_pct) + '</span>' +
                    '</div></div>';
            }).join('') +
            '</div>' +
            '<div style="margin-top:9px;padding:8px 11px;border-radius:8px;background:#f8fafc;border:1px solid #e2e8f0;font-size:12px" class="mp-row">' +
            '  <div style="min-width:0;flex:1"><b>对 5 万策略意味着什么：</b>' + esc(sb.text || '') + '</div>' +
            '  <span style="color:#64748b;flex-shrink:0">' + esc(sb.stamp || '') + '</span>' +
            '</div></section>';

        // 2. HERO CHART (09:26 OPEN COMPARE + DUAL VIEW: INTRADAY PULSE <-> 10-DAY THERMOMETER)
        var oc = intr.open_compare || {};
        var sizeSpTxt = lm.size_spread_pct != null
            ? ('小盘 vs 大盘权重：' + (lm.size_spread_pct >= 0 ? '+' : '') + fmtNum(lm.size_spread_pct, 2) + ' pct' + (lm.size_spread_pct > 0.3 ? '（小盘占优）' : (lm.size_spread_pct < -0.3 ? '（大盘权重占优）' : '（均衡）')))
            : '大小盘风格：—';
        var atkSpTxt = lm.attack_spread_pct != null
            ? ('科技进攻 vs 防御：' + (lm.attack_spread_pct >= 0 ? '+' : '') + fmtNum(lm.attack_spread_pct, 2) + ' pct')
            : '攻防风格：—';
        var amtMain = lm.live_amount_yi ? ((lm.live_amount_yi / 10000).toFixed(2) + ' 万亿') : '—';
        var vsPrev = lm.vs_prev_amount_pct != null
            ? (' <span class="' + toneCls(lm.vs_prev_amount_pct) + '">(较昨 ' + (lm.vs_prev_amount_pct >= 0 ? '+' : '') + fmtNum(lm.vs_prev_amount_pct, 1) + '%)</span>')
            : '';

        html += '<section class="mp-card">' +
            '<div class="mp-row">' +
            '  <div><h3 style="margin:0;font-size:15.5px">📈 大盘真实脉搏（真假指数 + 红盘温度曲线）</h3>' +
            '  <div style="font-size:11.5px;color:#64748b;margin-top:2px">交易日默认今日分时，周末休市默认近10日温度计；悬停同步看任意分钟</div></div>' +
            '  <div class="mp-actions">' +
            '    <button type="button" data-mp-cview="intraday" class="mp-btn' + (state.chartView === 'intraday' ? ' pri' : '') + '">今日分时脉搏</button>' +
            '    <button type="button" data-mp-cview="tenDay" class="mp-btn' + (state.chartView === 'tenDay' ? ' pri' : '') + '">近 10 日温度计</button>' +
            '  </div>' +
            '</div>' +
            (oc.label ? '<div class="mp-open-bar ' + esc(oc.tone || 'neutral') + '">⚡ 开盘 vs 当前对照：' + esc(oc.label) + '</div>' : '') +
            '<div class="mp-main-grid">' +
            '  <div id="mpChartArea" style="min-width:0">' + (state.chartView === 'intraday' ? renderIntradaySvg(intr) : renderTenDaySvg(data.ten_day)) + '</div>' +
            '  <div style="display:grid;gap:8px;align-content:start;min-width:0">' +
            '    <div class="mp-kpi"><div style="font-size:11.5px;color:#64748b">全A涨幅中位数</div><div class="' + toneCls(lm.median_pct) + '" style="font-size:19px;font-weight:800;margin-top:2px">' + fmtSigned(lm.median_pct) + '</div><div style="font-size:11px;color:#64748b">比上证指数更能反映多数个股真实盈亏</div></div>' +
            '    <div class="mp-kpi"><div style="font-size:11.5px;color:#64748b">成交额 &amp; 预估全天较昨</div><div style="font-size:15.5px;font-weight:800;margin-top:2px">' + amtMain + vsPrev + '</div><div style="font-size:11px;color:#64748b">' + (lm.est_amount_yi ? ('预估全天约 ' + (lm.est_amount_yi / 10000).toFixed(2) + ' 万亿') : '成交口径已同步') + '</div></div>' +
            '    <div class="mp-kpi"><div style="font-size:11.5px;color:#64748b">风格强弱风向标（纯百分点）</div><div style="font-size:12px;font-weight:700;margin-top:3px">' + esc(sizeSpTxt) + '</div><div style="font-size:12px;font-weight:700;margin-top:3px">' + esc(atkSpTxt) + '</div></div>' +
            '    <div class="mp-kpi" style="font-size:11.5px;color:#64748b"><b>口径：</b>' + esc(intr.trade_date || data.trade_date) + ' ' + esc(intr.latest_time || '') + ' · 观测 ' + esc(intr.observed_count || '—') + '/' + esc(intr.expected_count || '—') + ' 只 (' + fmtNum(intr.coverage_pct, 1) + '%)</div>' +
            '  </div>' +
            '</div></section>';

        // 3. WHERE MONEY FLOWS (MAINLINE VS EBB) + SHORT-TERM HEAT
        function secRowHtml(s, listKey, idx) {
            var hBadge = (s.holding_hits && s.holding_hits.length)
                ? (' <span class="mp-badge hold">📌 持仓：' + esc(s.holding_hits.join('、')) + '</span>')
                : '';
            var ldPrev = (s.leaders_preview || []).map(function (ld) {
                return esc(ld.stock_name) + '(' + fmtSigned(ld.change_pct) + ')';
            }).join(' · ');
            return '<button type="button" class="mp-sec-btn" data-mp-sec-list="' + listKey + '" data-mp-sec-idx="' + idx + '">' +
                '<div style="min-width:0;flex:1">' +
                '  <div style="display:flex;align-items:center;gap:6px;flex-wrap:wrap">' +
                '    <strong style="font-size:14px">' + esc(s.name) + '</strong>' +
                '    <span class="mp-badge">' + esc(s.streak_label || '') + '</span>' + hBadge +
                '  </div>' +
                '  <div style="font-size:11.5px;color:#64748b;margin-top:3px">红盘 ' + fmtNum(s.breadth_pct, 0) + '% · 成交 ' + fmtNum(s.amount_yi, 0) + '亿' + (ldPrev ? (' · 前排：' + ldPrev) : '') + '</div>' +
                '</div>' +
                '<div style="display:flex;align-items:center;gap:8px;flex-shrink:0">' +
                '  <span class="' + toneCls(s.pct) + '" style="font-size:14.5px;font-weight:800">' + fmtSigned(s.pct) + '</span>' +
                '  <span style="font-size:12px;font-weight:700;color:#2563eb">看个股 ›</span>' +
                '</div></button>';
        }

        html += '<div class="mp-two-col">' +
            '<section class="mp-card" style="margin-bottom:0">' +
            '  <div class="mp-row" style="margin-bottom:8px"><h3 style="margin:0;font-size:15.5px">💰 钱往哪里走（主线 vs 退潮垃圾板块）</h3><span style="font-size:11.5px;color:#64748b">点击任意板块看当前涉及个股</span></div>' +
            '  <div style="font-size:12px;font-weight:700;color:#dc2626;margin-bottom:5px">🔥 领涨放量主线（优先跟随）</div>' +
            '  <div style="display:grid;gap:7px;margin-bottom:10px">' + (lead.length ? lead.map(function (s, i) { return secRowHtml(s, 'lead', i); }).join('') : '<div style="font-size:12px;color:#64748b">暂无板块数据</div>') + '</div>' +
            '  <div style="font-size:12px;font-weight:700;color:#16a34a;margin-bottom:5px">❄️ 退潮 / 抽血方向（远离垃圾板块）</div>' +
            '  <div style="display:grid;gap:7px">' + (lag.length ? lag.map(function (s, i) { return secRowHtml(s, 'lag', i); }).join('') : '<div style="font-size:12px;color:#64748b">暂无退潮数据</div>') + '</div>' +
            '</section>' +
            '<section class="mp-card" style="margin-bottom:0">' +
            '  <div class="mp-row" style="margin-bottom:8px"><h3 style="margin:0;font-size:15.5px">🌡️ 短线赚钱 / 亏钱效应</h3><span style="font-size:11.5px;color:#64748b">' + esc(heat.basis || '') + '</span></div>' +
            '  <div style="display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:8px;margin-bottom:10px">' +
            '    <div class="mp-kpi"><div style="font-size:11.5px;color:#64748b">非ST 涨停 / 跌停</div><div style="font-size:18px;font-weight:800;margin-top:2px"><span class="mp-up">' + (heat.limit_up != null ? esc(heat.limit_up) : '—') + '</span> <span style="color:#94a3b8;font-size:12px">/</span> <span class="mp-down">' + (heat.limit_down != null ? esc(heat.limit_down) : '—') + '</span></div><div style="font-size:11px;color:#64748b">' + (heat.max_boards ? ('最高 ' + esc(heat.max_boards) + ' 连板') : '涨跌停家数对比') + '</div></div>' +
            '    <div class="mp-kpi"><div style="font-size:11.5px;color:#64748b">昨涨停今日均溢价</div><div class="' + toneCls(heat.prev_zt_avg_pct) + '" style="font-size:18px;font-weight:800;margin-top:2px">' + fmtSigned(heat.prev_zt_avg_pct) + '</div><div style="font-size:11px;color:#64748b">正溢价&gt;+1.5%接力才吃肉</div></div>' +
            '    <div class="mp-kpi"><div style="font-size:11.5px;color:#64748b">炸板率</div><div style="font-size:18px;font-weight:800;margin-top:2px">' + (heat.broken_rate_pct != null ? fmtNum(heat.broken_rate_pct, 1) + '%' : '—') + '</div><div style="font-size:11px;color:#64748b">高过 35% 慎追打板</div></div>' +
            '    <div class="mp-kpi"><div style="font-size:11.5px;color:#64748b">日内高点回落 &gt;7%</div><div style="font-size:18px;font-weight:800;margin-top:2px">' + (heat.drawdown_gt7 != null ? (esc(heat.drawdown_gt7) + ' 只') : '盘后核验') + '</div><div style="font-size:11px;color:#64748b">大面数量越少越安全</div></div>' +
            '  </div>' +
            '  <div style="padding:9px 11px;border-radius:8px;background:#f8fafc;border:1px solid #e2e8f0;font-size:12px;color:#475569;line-height:1.55">' +
            '    <b>跟随市场铁律：</b>主线连涨 + 昨涨停正溢价 + 红盘站上 50%，顺势跟主线核心；一旦板块掉进下方退潮区或全市场高开跳水，立刻管住手、持仓破线就跑。' +
            '  </div>' +
            '  <div style="margin-top:10px;display:flex;gap:8px;flex-wrap:wrap">' +
            '    <button type="button" class="mp-btn" onclick="switchTab(\'intraday-flow\')">🌊 看盘中板块分时资金曲线 →</button>' +
            '  </div>' +
            '</section></div>';

        // 4. REAL-TIME NEWS CATALYSTS -> CLICKABLE SECTORS -> STOCKS
        html += '<section class="mp-card">' +
            '<div class="mp-row" style="margin-bottom:9px">' +
            '  <div><h3 style="margin:0;font-size:15.5px">📰 实时新闻催化与大盘异动归因（持仓优先 · 15分钟延续性 · 点板块看个股）</h3>' +
            '  <div style="font-size:11.5px;color:#64748b;margin-top:2px">点任意涉及板块标签，右侧直接滑出该板块的当前核心个股（自带主动/跟风、688不可买、排雷过滤）</div></div>' +
            '  <span style="font-size:11.5px;color:#64748b">共 ' + news.length + ' 条重点催化</span>' +
            '</div>';
        if (news.length) {
            html += news.map(function (n, ni) {
                var cardCls = n.level === 'bull' ? 'is-bull' : (n.level === 'bear' ? 'is-bear' : '');
                var hBadge = (n.holding_hits && n.holding_hits.length)
                    ? '<span class="mp-badge hold">📌 涉及你的持仓：' + esc(n.holding_hits.join('、')) + '</span>'
                    : '';
                var chips = (n.sectors || []).map(function (s, si) {
                    return '<button type="button" class="mp-chip" data-mp-news-i="' + ni + '" data-mp-news-si="' + si + '">' +
                        '<span>' + esc(s.name) + '</span>' +
                        (s.pct != null ? '<span class="' + toneCls(s.pct) + '">' + fmtSigned(s.pct) + '</span>' : '') +
                        '<span style="opacity:.78">看个股 ›</span></button>';
                }).join('');
                return '<article class="mp-news-card ' + cardCls + '">' +
                    '<div style="display:flex;align-items:center;gap:6px;flex-wrap:wrap;margin-bottom:5px">' +
                    '  <code style="font-size:11.5px;padding:1px 6px;border-radius:5px;background:#fff;border:1px solid #cbd5e1;font-weight:700">' + esc(n.time) + '</code>' +
                    '  <span style="font-size:12px;font-weight:700">' + esc(n.badge || '') + '</span>' + hBadge +
                    '  <span class="' + (n.continuity_tone === 'up' ? 'mp-up' : (n.continuity_tone === 'down' ? 'mp-down' : 'mp-flat')) + '" style="font-size:12px;font-weight:700">' + esc(n.continuity || '') + '</span>' +
                    '</div>' +
                    '<div style="font-size:13.5px;font-weight:700;color:#0f172a;line-height:1.4">' + esc(n.title) + '</div>' +
                    '<div style="font-size:12px;color:#475569;margin-top:4px;line-height:1.5">' + esc(n.impact || '') + '</div>' +
                    '<div style="display:flex;align-items:center;gap:6px;flex-wrap:wrap;margin-top:7px"><span style="font-size:11.5px;color:#64748b;font-weight:600">涉及板块：</span>' + chips + '</div>' +
                    '</article>';
            }).join('');
        } else {
            html += '<div style="padding:14px;border-radius:8px;background:#f8fafc;color:#64748b;font-size:12.5px">当前窗口暂无与主线板块匹配的重磅快讯（常规快讯仍可在「研究与后台 → 财经快讯」查看）。</div>';
        }
        html += '</section>';

        // 5. COMPACT BACKDROP STRIP
        html += '<section class="mp-card" style="padding:11px 15px;margin-bottom:0"><div class="mp-backdrop-grid">' +
            '<div><b style="color:#0f172a">🧭 中期底色：</b>' + esc(bk.trend || '—') + '</div>' +
            '<div><b style="color:#0f172a">🌍 外围定调：</b>' + esc(bk.overseas || '—') + '</div>' +
            '<div><b style="color:#0f172a">🏛️ 宽基ETF：</b>' + esc(bk.etf || '—') + '</div>' +
            '</div></section></div>';

        container.innerHTML = html;

        // Bind interactions
        var askBtn = container.querySelector('#mpAskAiBtn');
        if (askBtn) {
            askBtn.addEventListener('click', function () {
                if (typeof global.openAiStockFloat === 'function') global.openAiStockFloat({ stockCode: '', question: askMarketQ });
                else if (typeof global.switchTab === 'function') global.switchTab('ai-general');
            });
        }
        var attrBtn = container.querySelector('#mpRefreshAiAttrBtn');
        if (attrBtn) {
            attrBtn.addEventListener('click', function () {
                attrBtn.disabled = true;
                attrBtn.textContent = '⏳ AI 归因中…';
                var td = data.trade_date ? ('?date=' + encodeURIComponent(data.trade_date) + '&force=true') : '?force=true';
                fetch('/api/market/panorama/ai-attribution' + td, { method: 'POST' })
                    .then(function (r) { return r.json(); })
                    .then(function (res) {
                        attrBtn.disabled = false;
                        attrBtn.textContent = '🔄 刷新归因';
                        var tx = container.querySelector('#mpAiAttrText');
                        if (tx && res && res.text) {
                            tx.textContent = res.text + (res.generated_at ? ('（' + res.generated_at + '）') : '');
                            if (state.data) state.data.ai_attribution = res;
                        }
                    }).catch(function () {
                        attrBtn.disabled = false;
                        attrBtn.textContent = '❌ 重试归因';
                    });
            });
        }
        container.querySelectorAll('[data-mp-cview]').forEach(function (b) {
            b.addEventListener('click', function () {
                state.chartView = b.getAttribute('data-mp-cview');
                render(data, container);
            });
        });
        container.querySelectorAll('[data-mp-hover]').forEach(function (r) {
            r.addEventListener('mouseenter', function () {
                var ni = Number(r.getAttribute('data-mp-hover'));
                if (state.hoverIdx !== ni) {
                    state.hoverIdx = ni;
                    var area = container.querySelector('#mpChartArea');
                    if (area && state.chartView === 'intraday') {
                        area.innerHTML = renderIntradaySvg(intr);
                        bindChartEvents(area, intr, data);
                    }
                }
            });
        });
        bindChartEvents(container.querySelector('#mpChartArea'), intr, data);

        container.querySelectorAll('[data-mp-sec-list]').forEach(function (b) {
            b.addEventListener('click', function () {
                var lk = b.getAttribute('data-mp-sec-list');
                var idx = Number(b.getAttribute('data-mp-sec-idx'));
                var sec = (lk === 'lead' ? lead : lag)[idx];
                if (sec) openSectorDrawer(sec, null);
            });
        });
        container.querySelectorAll('[data-mp-news-i]').forEach(function (b) {
            b.addEventListener('click', function () {
                var ni = Number(b.getAttribute('data-mp-news-i'));
                var si = Number(b.getAttribute('data-mp-news-si'));
                var nItem = news[ni];
                var sec = nItem && (nItem.sectors || [])[si];
                if (sec) openSectorDrawer(sec, nItem);
            });
        });
    }

    function bindChartEvents(area, intr, data) {
        if (!area) return;
        area.querySelectorAll('[data-mp-hover]').forEach(function (r) {
            r.addEventListener('mouseenter', function () {
                var ni = Number(r.getAttribute('data-mp-hover'));
                if (state.hoverIdx !== ni) {
                    state.hoverIdx = ni;
                    area.innerHTML = renderIntradaySvg(intr);
                    bindChartEvents(area, intr, data);
                }
            });
        });
        area.querySelectorAll('[data-mp-pin]').forEach(function (g) {
            g.addEventListener('click', function () {
                var pin = (intr.news_pins || [])[Number(g.getAttribute('data-mp-pin'))];
                if (pin && pin.sector) {
                    var matchNews = (data.news_catalysts || []).find(function (n) { return n.title === pin.catalyst_title; }) || null;
                    openSectorDrawer(pin.sector, matchNews);
                }
            });
        });
    }

    function stop() {
        if (state.timer) { clearInterval(state.timer); state.timer = null; }
    }

    function load(dateStr, container, opts) {
        if (!container) return;
        stop();
        var seq = ++state.reqSeq;
        state.container = container;
        state.opts = opts || {};
        state.requestedDate = String(dateStr || '').slice(0, 10);
        var tdParam = /^\d{4}-\d{2}-\d{2}$/.test(state.requestedDate) ? state.requestedDate : '';
        if (!container.querySelector('#mpV2Root')) {
            container.innerHTML = '<div class="loading">正在加载大盘全景脉搏（真假指数 / 红盘曲线 / 主线板块 / 实时新闻催化）…</div>';
        }
        var url = '/api/market/panorama' + (tdParam ? '?date=' + encodeURIComponent(tdParam) : '');
        return fetch(url, { cache: 'no-store' })
            .then(function (r) { return r.json(); })
            .then(function (d) {
                if (seq !== state.reqSeq) return;
                if (!d || d.status !== 'ok') {
                    container.innerHTML = '<div class="loading" style="color:#b91c1c">加载大盘全景失败：' + esc((d && (d.detail || d.reason)) || '未知错误') + '</div>';
                    return;
                }
                var isFirst = !state.data || state.data.trade_date !== d.trade_date;
                state.data = d;
                if (isFirst) {
                    state.chartView = d.default_view || 'intraday';
                    state.hoverIdx = null;
                }
                render(d, container);
                if (state.opts && typeof state.opts.status === 'function') state.opts.status('大盘全景已更新');

                // 15-second silent intraday refresh
                state.timer = setInterval(function () {
                    if (seq !== state.reqSeq || !container.isConnected) { stop(); return; }
                    if (typeof document !== 'undefined' && document.hidden) return;
                    if (global._activeTab && global._activeTab !== 'workbench') { stop(); return; }
                    if (state.drawerOpen) return;
                    if (!isCnTradingWindow() && !(state.data && state.data.is_live)) return;
                    fetch(url, { cache: 'no-store' })
                        .then(function (r2) { return r2.json(); })
                        .then(function (d2) {
                            if (seq !== state.reqSeq || !d2 || d2.status !== 'ok') return;
                            if (state.data && state.data.ai_attribution && !d2.ai_attribution) d2.ai_attribution = state.data.ai_attribution;
                            state.data = d2;
                            render(d2, container);
                        }).catch(function () {});
                }, REFRESH_MS);
            })
            .catch(function (err) {
                if (seq !== state.reqSeq) return;
                container.innerHTML = '<div class="loading" style="color:#b91c1c">请求大盘全景失败：' + esc((err && err.message) || err) + '</div>';
            });
    }

    var api = { load: load, stop: stop, openSectorDrawer: openSectorDrawer, closeDrawer: closeDrawer };
    if (typeof module !== 'undefined' && module.exports) module.exports = api;
    if (global) global.MarketPanorama = api;
})(typeof window !== 'undefined' ? window : globalThis);
