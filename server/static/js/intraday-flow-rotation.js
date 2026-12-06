/* Intraday sector & concept capital flow rotation view. */
(function (root) {
    'use strict';

    var PALETTE = [
        '#ef4444', '#06b6d4', '#f59e0b', '#f97316', '#8b5cf6',
        '#3b82f6', '#ec4899', '#10b981', '#14b8a6', '#a855f7',
        '#22c55e', '#0ea5e9', '#64748b', '#e11d48', '#84cc16'
    ];
    var INDEX_COLORS = {
        '000001': '#f8fafc',
        '000300': '#facc15',
        '399006': '#38bdf8',
        '000852': '#c084fc'
    };

    var state = {
        date: '',
        kind: 'concept',
        metric: 'net_inflow',
        session: 'all',
        windowMin: 15,
        pinned: [],
        overlayIndices: { '000001': true },
        focusCode: null,
        data: null,
        timer: null,
        reqSeq: 0,
        container: null,
        deps: null,
        visHandler: null
    };

    function esc(s) {
        return String(s == null ? '' : s)
            .replace(/&/g, '&amp;').replace(/</g, '&lt;')
            .replace(/>/g, '&gt;').replace(/"/g, '&quot;');
    }

    function fmtNum(v, unit) {
        if (v == null || isNaN(Number(v))) return '-';
        var n = Number(v);
        var sign = n > 0 ? '+' : '';
        return sign + n.toFixed(2) + (unit || '');
    }

    function toneClass(v) {
        if (v == null || isNaN(Number(v))) return 'ifr-flat';
        return Number(v) > 0 ? 'ifr-up' : (Number(v) < 0 ? 'ifr-down' : 'ifr-flat');
    }

    function ensureStyle() {
        if (document.getElementById('ifr-style')) return;
        var st = document.createElement('style');
        st.id = 'ifr-style';
        st.textContent = [
            '.ifr-wrap{display:flex;flex-direction:column;gap:14px;padding:4px 0 24px}',
            '.ifr-indices{display:grid;grid-template-columns:repeat(4,minmax(0,1fr));gap:10px}',
            '.ifr-idx-card{background:#fff;border:1px solid #e2e8f0;border-radius:10px;padding:10px 14px;cursor:pointer;display:flex;justify-content:space-between;align-items:center;transition:border-color .15s,box-shadow .15s}',
            '.ifr-idx-card.active{border-color:#2563eb;box-shadow:0 0 0 2px rgba(37,99,235,.12);background:#f8fbff}',
            '.ifr-idx-name{font-size:13px;font-weight:600;color:#1e293b;display:flex;align-items:center;gap:6px}',
            '.ifr-idx-dot{width:8px;height:8px;border-radius:50%;display:inline-block}',
            '.ifr-idx-price{font-size:12px;color:#64748b;margin-top:2px}',
            '.ifr-idx-pct{font-size:18px;font-weight:700;font-variant-numeric:tabular-nums}',
            '.ifr-bar{background:#fff;border:1px solid #e2e8f0;border-radius:10px;padding:12px 14px;display:flex;flex-wrap:wrap;gap:10px;align-items:center}',
            '.ifr-seg{display:inline-flex;background:#f1f5f9;border-radius:8px;padding:3px;gap:2px}',
            '.ifr-seg button{border:0;background:transparent;padding:5px 11px;border-radius:6px;font-size:12px;font-weight:600;color:#475569;cursor:pointer}',
            '.ifr-seg button.active{background:#1e40af;color:#fff}',
            '.ifr-search-wrap{position:relative;flex:1;min-width:220px;max-width:320px;display:flex;align-items:center}',
            '.ifr-search{width:100%;padding:6px 32px 6px 10px;border:1px solid #cbd5e1;border-radius:7px;font-size:12px;outline:none;background:#fff}',
            '.ifr-search:focus{border-color:#2563eb}',
            '.ifr-dd-btn{position:absolute;right:4px;top:50%;transform:translateY(-50%);width:24px;height:24px;border:0;background:transparent;color:#475569;cursor:pointer;border-radius:5px;font-size:13px;line-height:1;display:flex;align-items:center;justify-content:center}',
            '.ifr-dd-btn:hover{background:#eff6ff;color:#1d4ed8}',
            '.ifr-suggest{position:absolute;top:100%;left:0;right:0;z-index:30;background:#fff;border:1px solid #cbd5e1;border-radius:8px;margin-top:4px;max-height:300px;overflow-y:auto;box-shadow:0 8px 24px rgba(15,23,42,.12);display:none}',
            '.ifr-suggest.open{display:block}',
            '.ifr-suggest-head{padding:6px 10px;font-size:11px;color:#64748b;background:#f8fafc;border-bottom:1px solid #e2e8f0;display:flex;justify-content:space-between;align-items:center;position:sticky;top:0}',
            '.ifr-suggest-item{padding:7px 10px;font-size:12px;cursor:pointer;display:flex;justify-content:space-between;align-items:center;gap:8px;border-bottom:1px solid #f1f5f9}',
            '.ifr-suggest-item.pinned{background:#eff6ff}',
            '.ifr-suggest-item:hover{background:#eff6ff}',
            '.ifr-pinned{display:flex;flex-wrap:wrap;gap:6px;align-items:center}',
            '.ifr-chip{display:inline-flex;align-items:center;gap:5px;padding:3px 9px;border-radius:999px;background:#eff6ff;border:1px solid #bfdbfe;color:#1d4ed8;font-size:12px;font-weight:600}',
            '.ifr-chip button{border:0;background:transparent;color:#1d4ed8;cursor:pointer;font-size:13px;padding:0;line-height:1}',
            '.ifr-status{margin-left:auto;font-size:12px;color:#64748b;display:flex;align-items:center;gap:8px}',
            '.ifr-btn{padding:5px 11px;border:1px solid #cbd5e1;border-radius:7px;background:#fff;color:#1e293b;font-size:12px;font-weight:600;cursor:pointer}',
            '.ifr-btn:hover{border-color:#2563eb;color:#1d4ed8}',
            '.ifr-chart-card{background:linear-gradient(180deg,#0b172e 0%,#0f1e3a 100%);border:1px solid #1e3a5f;border-radius:12px;padding:16px 18px;color:#e2e8f0}',
            '.ifr-chart-head{display:flex;justify-content:space-between;align-items:flex-start;flex-wrap:wrap;gap:8px;margin-bottom:10px}',
            '.ifr-chart-title{font-size:15px;font-weight:700;color:#f8fafc}',
            '.ifr-chart-sub{font-size:12px;color:#93c5fd;margin-top:2px}',
            '.ifr-legend{display:flex;flex-wrap:wrap;gap:6px;margin-top:10px}',
            '.ifr-leg-item{display:inline-flex;align-items:center;gap:5px;padding:4px 8px;border-radius:6px;background:rgba(15,23,42,.55);border:1px solid rgba(148,163,184,.25);font-size:11px;color:#e2e8f0;cursor:pointer;user-select:none}',
            '.ifr-leg-item.dim{opacity:.38}',
            '.ifr-leg-item.focused{border-color:#60a5fa;background:rgba(37,99,235,.28)}',
            '.ifr-leg-swatch{width:10px;height:3px;border-radius:2px;display:inline-block}',
            '.ifr-grid{display:grid;grid-template-columns:1.15fr 1fr;gap:14px}',
            '.ifr-panel{background:#fff;border:1px solid #e2e8f0;border-radius:10px;padding:14px 16px}',
            '.ifr-panel h3{margin:0 0 4px;font-size:15px;color:#0f172a}',
            '.ifr-panel-sub{font-size:12px;color:#64748b;margin-bottom:12px}',
            '.ifr-tl-list{display:flex;flex-direction:column;gap:8px;max-height:460px;overflow-y:auto}',
            '.ifr-tl-row{border:1px solid #e2e8f0;border-left:3px solid #2563eb;border-radius:8px;padding:9px 11px;background:#f8fafc}',
            '.ifr-tl-top{display:flex;justify-content:space-between;align-items:center;font-size:12px;font-weight:700;color:#1e293b;margin-bottom:6px}',
            '.ifr-tl-tags{display:flex;flex-wrap:wrap;gap:6px;font-size:12px}',
            '.ifr-tag{padding:2px 7px;border-radius:5px;cursor:pointer;font-weight:600;border:1px solid transparent}',
            '.ifr-tag.in{background:#fef2f2;color:#dc2626;border-color:#fecaca}',
            '.ifr-tag.out{background:#ecfdf5;color:#059669;border-color:#a7f3d0}',
            '.ifr-pulse-cols{display:grid;grid-template-columns:1fr 1fr;gap:12px}',
            '.ifr-pulse-box h4{margin:0 0 8px;font-size:13px}',
            '.ifr-table{width:100%;border-collapse:collapse;font-size:12px}',
            '.ifr-table th,.ifr-table td{padding:6px 5px;border-bottom:1px solid #f1f5f9;text-align:left;white-space:nowrap}',
            '.ifr-table th{color:#64748b;font-weight:600}',
            '.ifr-link{color:#1d4ed8;cursor:pointer;font-weight:600;text-decoration:none}',
            '.ifr-link:hover{text-decoration:underline}',
            '.ifr-up{color:#dc2626}.ifr-down{color:#059669}.ifr-flat{color:#64748b}',
            '.ifr-svg-box{position:relative;width:100%;overflow-x:auto}',
            '.ifr-tip{position:absolute;pointer-events:none;z-index:20;background:rgba(15,23,42,.95);border:1px solid #334155;border-radius:8px;padding:8px 10px;font-size:11px;color:#f8fafc;min-width:170px;box-shadow:0 8px 20px rgba(0,0,0,.35);display:none}',
            '@media(max-width:1024px){.ifr-indices{grid-template-columns:repeat(2,minmax(0,1fr))}.ifr-grid,.ifr-pulse-cols{grid-template-columns:1fr}}'
        ].join('');
        document.head.appendChild(st);
    }

    function stop() {
        if (state.timer) {
            clearInterval(state.timer);
            state.timer = null;
        }
        if (state.visHandler) {
            document.removeEventListener('visibilitychange', state.visHandler);
            state.visHandler = null;
        }
    }

    function togglePin(name) {
        name = String(name || '').trim();
        if (!name) return;
        var idx = state.pinned.indexOf(name);
        if (idx >= 0) {
            state.pinned.splice(idx, 1);
        } else {
            if (state.pinned.length >= 8) state.pinned.shift();
            state.pinned.push(name);
        }
        fetchData(false);
    }

    function buildChartHtml(payload) {
        var allTimes = payload.times || [];
        var idxs = [];
        for (var i = 0; i < allTimes.length; i++) {
            var t = allTimes[i];
            if (state.session === 'am' && t > '11:30') continue;
            if (state.session === 'pm' && t < '13:00') continue;
            idxs.push(i);
        }
        if (idxs.length < 1) idxs = allTimes.map(function (_, k) { return k; });
        var times = idxs.map(function (k) { return allTimes[k]; });
        var isNet = state.metric === 'net_inflow';
        var unit = isNet ? '亿' : '%';
        var baseIdx = state.session === 'pm' ? Math.max(0, idxs[0] - 1) : -1;

        var series = (payload.series || []).map(function (s, idx) {
            var raw = isNet ? (s.inflow_values || []) : (s.change_values || []);
            var baseVal = (baseIdx >= 0 && raw[baseIdx] != null) ? Number(raw[baseIdx]) : 0;
            var vals = idxs.map(function (k) {
                var v = raw[k];
                if (v == null) return null;
                return Number((Number(v) - (baseIdx >= 0 ? baseVal : 0)).toFixed(2));
            });
            var lastVal = null;
            for (var j = vals.length - 1; j >= 0; j--) {
                if (vals[j] != null) { lastVal = vals[j]; break; }
            }
            return {
                code: s.code,
                name: s.name,
                direction: s.direction,
                color: PALETTE[idx % PALETTE.length],
                values: vals,
                lastVal: lastVal,
                latestChange: s.latest_change_pct,
                latestInflow: s.latest_inflow_yi
            };
        });

        var activeIndices = (payload.indices || []).filter(function (ix) {
            return !!state.overlayIndices[ix.code];
        }).map(function (ix) {
            var raw = ix.change_values || [];
            var vals = idxs.map(function (k) { return raw[k] == null ? null : Number(raw[k]); });
            return {
                code: ix.code,
                name: ix.name,
                color: INDEX_COLORS[ix.code] || '#f8fafc',
                values: vals,
                latest: ix.change_pct
            };
        });

        if (times.length < 2) {
            return '<div class="ifr-chart-card">' +
                '<div class="ifr-chart-head"><div><div class="ifr-chart-title">' + esc(payload.kind_label || '板块') + ' 盘中' + (isNet ? '主力资金流向' : '涨跌幅') + '轮动</div>' +
                '<div class="ifr-chart-sub">' + esc(payload.note || '') + '</div></div></div>' +
                '<div style="padding:28px 12px;text-align:center;color:#93c5fd;font-size:13px">' +
                (times.length === 1
                    ? '已记录首个盘中快照（' + esc(times[0]) + '），下一分钟采集完成后自动绘制连续轮动曲线；下方可先查看当前实时榜单。'
                    : '暂无可绘制的盘中分钟轨迹，交易时段 09:25 后将每分钟自动累积。') +
                '</div></div>';
        }

        var minL = 0, maxL = 0;
        series.forEach(function (s) {
            s.values.forEach(function (v) {
                if (v == null) return;
                if (v < minL) minL = v;
                if (v > maxL) maxL = v;
            });
        });
        var padL = Math.max(isNet ? 2 : 0.5, (maxL - minL) * 0.14);
        maxL = maxL + padL;
        minL = minL - padL;
        if (maxL <= minL) { maxL = isNet ? 5 : 2; minL = isNet ? -5 : -2; }

        var minR = -1, maxR = 1;
        activeIndices.forEach(function (ix) {
            ix.values.forEach(function (v) {
                if (v == null) return;
                if (v < minR) minR = v;
                if (v > maxR) maxR = v;
            });
        });
        var padR = Math.max(0.2, (maxR - minR) * 0.18);
        maxR += padR;
        minR -= padR;

        var W = 980, H = 410, ML = 62, MR = 64, MT = 20, MB = 34;
        var plotW = W - ML - MR, plotH = H - MT - MB;
        function xAt(i) { return ML + (times.length > 1 ? (i / (times.length - 1)) * plotW : 0); }
        function yL(v) { return MT + ((maxL - v) / (maxL - minL)) * plotH; }
        function yR(v) { return MT + ((maxR - v) / (maxR - minR)) * plotH; }

        var svg = '';
        for (var g = 0; g <= 4; g++) {
            var lv = minL + ((maxL - minL) * g) / 4;
            var y = yL(lv);
            svg += '<line x1="' + ML + '" y1="' + y.toFixed(1) + '" x2="' + (W - MR) + '" y2="' + y.toFixed(1) + '" stroke="rgba(148,163,184,0.16)" stroke-dasharray="3,3"/>';
            svg += '<text x="' + (ML - 8) + '" y="' + (y + 4).toFixed(1) + '" text-anchor="end" fill="#94a3b8" font-size="11">' + lv.toFixed(1) + unit + '</text>';
            if (activeIndices.length) {
                var rv = minR + ((maxR - minR) * g) / 4;
                svg += '<text x="' + (W - MR + 8) + '" y="' + (y + 4).toFixed(1) + '" text-anchor="start" fill="#cbd5e1" font-size="11">' + rv.toFixed(2) + '%</text>';
            }
        }
        if (minL < 0 && maxL > 0) {
            var y0 = yL(0);
            svg += '<line x1="' + ML + '" y1="' + y0.toFixed(1) + '" x2="' + (W - MR) + '" y2="' + y0.toFixed(1) + '" stroke="rgba(248,250,252,0.42)" stroke-width="1.2"/>';
        }

        // X axis labels (~8 ticks)
        var step = Math.max(1, Math.floor((times.length - 1) / 8));
        for (var xi = 0; xi < times.length; xi += step) {
            var xx = xAt(xi);
            svg += '<text x="' + xx.toFixed(1) + '" y="' + (H - 10) + '" text-anchor="middle" fill="#94a3b8" font-size="11">' + esc(times[xi]) + '</text>';
        }
        if ((times.length - 1) % step !== 0) {
            svg += '<text x="' + xAt(times.length - 1).toFixed(1) + '" y="' + (H - 10) + '" text-anchor="middle" fill="#94a3b8" font-size="11">' + esc(times[times.length - 1]) + '</text>';
        }

        // Sector series paths
        series.forEach(function (s) {
            var dParts = [];
            var open = false;
            for (var k = 0; k < s.values.length; k++) {
                var v = s.values[k];
                if (v == null) { open = false; continue; }
                dParts.push((open ? 'L' : 'M') + xAt(k).toFixed(1) + ',' + yL(v).toFixed(1));
                open = true;
            }
            if (!dParts.length) return;
            var dimmed = state.focusCode && state.focusCode !== s.code;
            var sw = state.focusCode === s.code ? 3.2 : (s.direction === 'pinned' ? 2.6 : 1.9);
            var op = dimmed ? 0.16 : 0.95;
            svg += '<path d="' + dParts.join(' ') + '" fill="none" stroke="' + s.color + '" stroke-width="' + sw + '" stroke-opacity="' + op + '" stroke-linejoin="round"/>';
        });

        // Index overlay dashed paths (right axis)
        activeIndices.forEach(function (ix) {
            var dParts = [];
            var open = false;
            for (var k = 0; k < ix.values.length; k++) {
                var v = ix.values[k];
                if (v == null) { open = false; continue; }
                dParts.push((open ? 'L' : 'M') + xAt(k).toFixed(1) + ',' + yR(v).toFixed(1));
                open = true;
            }
            if (!dParts.length) return;
            svg += '<path d="' + dParts.join(' ') + '" fill="none" stroke="' + ix.color + '" stroke-width="2.2" stroke-dasharray="6,4" stroke-opacity="0.9"/>';
        });

        svg += '<line id="ifr-crosshair" x1="0" y1="' + MT + '" x2="0" y2="' + (H - MB) + '" stroke="rgba(226,232,240,0.45)" stroke-dasharray="3,3" style="display:none"/>';
        svg += '<rect id="ifr-hit" x="' + ML + '" y="' + MT + '" width="' + plotW + '" height="' + plotH + '" fill="transparent" style="cursor:crosshair"/>';

        var legendHtml = series.map(function (s) {
            var cls = 'ifr-leg-item' + (state.focusCode === s.code ? ' focused' : (state.focusCode ? ' dim' : ''));
            var tag = s.direction === 'pinned' ? ' ★' : '';
            return '<span class="' + cls + '" data-ifr-focus="' + esc(s.code) + '">' +
                '<i class="ifr-leg-swatch" style="background:' + s.color + '"></i>' +
                esc(s.name) + tag + ' <b>' + fmtNum(s.lastVal, unit) + '</b></span>';
        }).join('') + activeIndices.map(function (ix) {
            return '<span class="ifr-leg-item" style="border-style:dashed">' +
                '<i class="ifr-leg-swatch" style="background:' + ix.color + '"></i>' +
                esc(ix.name) + '(右轴) <b>' + fmtNum(ix.latest, '%') + '</b></span>';
        }).join('');

        var sessionName = state.session === 'am' ? '上午' : (state.session === 'pm' ? '午后增量' : '全天');
        return '<div class="ifr-chart-card">' +
            '<div class="ifr-chart-head">' +
                '<div><div class="ifr-chart-title">' + esc(payload.kind_label) + ' · 盘中' + (isNet ? '主力资金净流入' : '涨跌幅') + '分时轮动（' + sessionName + '）</div>' +
                '<div class="ifr-chart-sub">' + esc(payload.note || '') + ' · 实线为板块(左轴)，虚线为大盘指数(右轴)，点击图例可聚焦单条曲线</div></div>' +
            '</div>' +
            '<div class="ifr-svg-box" id="ifr-svg-box">' +
                '<svg id="ifr-svg" viewBox="0 0 ' + W + ' ' + H + '" style="width:100%;max-width:' + W + 'px;height:auto;display:block;margin:0 auto">' + svg + '</svg>' +
                '<div id="ifr-tip" class="ifr-tip"></div>' +
            '</div>' +
            '<div class="ifr-legend">' + legendHtml + '</div>' +
        '</div>';
    }

    function bindChartHover(container, payload) {
        var hit = container.querySelector('#ifr-hit');
        var cross = container.querySelector('#ifr-crosshair');
        var tip = container.querySelector('#ifr-tip');
        var box = container.querySelector('#ifr-svg-box');
        var svgEl = container.querySelector('#ifr-svg');
        if (!hit || !cross || !tip || !box || !svgEl) return;

        var allTimes = payload.times || [];
        var idxs = [];
        for (var i = 0; i < allTimes.length; i++) {
            var t = allTimes[i];
            if (state.session === 'am' && t > '11:30') continue;
            if (state.session === 'pm' && t < '13:00') continue;
            idxs.push(i);
        }
        if (idxs.length < 2) return;
        var times = idxs.map(function (k) { return allTimes[k]; });
        var isNet = state.metric === 'net_inflow';
        var unit = isNet ? '亿' : '%';
        var baseIdx = state.session === 'pm' ? Math.max(0, idxs[0] - 1) : -1;
        var W = 980, ML = 62, MR = 64, plotW = W - ML - MR;

        hit.addEventListener('mousemove', function (e) {
            var rect = svgEl.getBoundingClientRect();
            if (!rect.width) return;
            var svgX = ((e.clientX - rect.left) / rect.width) * W;
            var ratio = Math.max(0, Math.min(1, (svgX - ML) / plotW));
            var pos = Math.round(ratio * (times.length - 1));
            var rawIdx = idxs[pos];
            var cx = ML + (pos / (times.length - 1)) * plotW;
            cross.setAttribute('x1', cx.toFixed(1));
            cross.setAttribute('x2', cx.toFixed(1));
            cross.style.display = '';

            var rows = [];
            (payload.indices || []).forEach(function (ix) {
                if (!state.overlayIndices[ix.code]) return;
                var v = (ix.change_values || [])[rawIdx];
                if (v != null) rows.push('<div style="color:#cbd5e1;border-bottom:1px solid #334155;padding-bottom:3px;margin-bottom:3px">' + esc(ix.name) + '：<b>' + fmtNum(v, '%') + '</b></div>');
            });
            var items = (payload.series || []).map(function (s, si) {
                var arr = isNet ? (s.inflow_values || []) : (s.change_values || []);
                var v = arr[rawIdx];
                if (v == null) return null;
                if (baseIdx >= 0 && arr[baseIdx] != null) v = Number((Number(v) - Number(arr[baseIdx])).toFixed(2));
                return { name: s.name, val: Number(v), color: PALETTE[si % PALETTE.length] };
            }).filter(Boolean).sort(function (a, b) { return b.val - a.val; });

            items.forEach(function (it) {
                rows.push('<div style="display:flex;justify-content:space-between;gap:12px"><span><i style="display:inline-block;width:7px;height:7px;border-radius:50%;background:' + it.color + ';margin-right:5px"></i>' + esc(it.name) + '</span><b>' + fmtNum(it.val, unit) + '</b></div>');
            });

            tip.innerHTML = '<div style="font-weight:700;color:#93c5fd;margin-bottom:4px">' + esc(times[pos]) + '</div>' + rows.join('');
            tip.style.display = 'block';
            var boxRect = box.getBoundingClientRect();
            var left = e.clientX - boxRect.left + 14;
            if (left + 210 > boxRect.width) left = Math.max(6, e.clientX - boxRect.left - 215);
            tip.style.left = left + 'px';
            tip.style.top = Math.max(8, e.clientY - boxRect.top - 20) + 'px';
        });
        hit.addEventListener('mouseleave', function () {
            cross.style.display = 'none';
            tip.style.display = 'none';
        });
    }

    function render(payload) {
        var c = state.container;
        if (!c) return;
        ensureStyle();
        state.data = payload;

        var indicesHtml = (payload.indices || []).map(function (ix) {
            var active = !!state.overlayIndices[ix.code];
            var dotColor = INDEX_COLORS[ix.code] || '#334155';
            return '<div class="ifr-idx-card' + (active ? ' active' : '') + '" data-ifr-idx="' + esc(ix.code) + '" title="点击叠加/取消叠加到曲线右轴">' +
                '<div><div class="ifr-idx-name"><i class="ifr-idx-dot" style="background:' + (dotColor === '#f8fafc' ? '#1e293b' : dotColor) + '"></i>' + esc(ix.name) + '</div>' +
                '<div class="ifr-idx-price">' + (ix.price != null ? Number(ix.price).toFixed(2) : '等待快照') + (active ? ' · 已叠加' : '') + '</div></div>' +
                '<div class="ifr-idx-pct ' + toneClass(ix.change_pct) + '">' + fmtNum(ix.change_pct, '%') + '</div></div>';
        }).join('');

        var pinnedHtml = state.pinned.map(function (name) {
            return '<span class="ifr-chip">' + esc(name) + '<button type="button" data-ifr-unpin="' + esc(name) + '" aria-label="移除">×</button></span>';
        }).join('');

        var pulse = payload.pulse || {};
        var pulseRange = (pulse.base_minute && pulse.latest_minute) ? (pulse.base_minute + ' → ' + pulse.latest_minute) : ('近' + state.windowMin + '分钟');
        function renderPulseTable(rows, emptyText) {
            if (!rows || !rows.length) return '<div style="color:#94a3b8;font-size:12px;padding:10px 0">' + esc(emptyText) + '</div>';
            return '<table class="ifr-table"><thead><tr><th>板块</th><th>窗口净流</th><th>累计净流</th><th>涨跌幅</th></tr></thead><tbody>' +
                rows.map(function (r) {
                    return '<tr><td><a class="ifr-link" data-ifr-pin="' + esc(r.name) + '" title="点击叠加到曲线">' + esc(r.name) + '</a></td>' +
                        '<td class="' + toneClass(r.delta_inflow_yi != null ? r.delta_inflow_yi : r.delta_change_pct) + '"><b>' + (r.delta_inflow_yi != null ? fmtNum(r.delta_inflow_yi, '亿') : fmtNum(r.delta_change_pct, '%')) + '</b></td>' +
                        '<td class="' + toneClass(r.inflow_yi) + '">' + fmtNum(r.inflow_yi, '亿') + '</td>' +
                        '<td class="' + toneClass(r.change_pct) + '">' + fmtNum(r.change_pct, '%') + '</td></tr>';
                }).join('') + '</tbody></table>';
        }

        var timeline = payload.timeline || [];
        var timelineHtml = timeline.length ? timeline.map(function (item) {
            var shText = item.sh_delta_pct != null ? ('上证 ' + fmtNum(item.sh_delta_pct, '%')) : '';
            var leaders = (item.leaders || []).map(function (l) {
                return '<span class="ifr-tag in" data-ifr-pin="' + esc(l.name) + '">↑ ' + esc(l.name) + ' ' + fmtNum(l.delta_inflow_yi, '亿') + '</span>';
            }).join('');
            var laggards = (item.laggards || []).map(function (l) {
                return '<span class="ifr-tag out" data-ifr-pin="' + esc(l.name) + '">↓ ' + esc(l.name) + ' ' + fmtNum(l.delta_inflow_yi, '亿') + '</span>';
            }).join('');
            return '<div class="ifr-tl-row">' +
                '<div class="ifr-tl-top"><span>' + esc(item.start) + ' – ' + esc(item.end) + '</span>' +
                '<span class="' + toneClass(item.sh_delta_pct) + '">' + esc(shText) + '</span></div>' +
                '<div class="ifr-tl-tags">' + (leaders || '<span style="color:#94a3b8">无显著流入</span>') + laggards + '</div></div>';
        }).join('') : '<div style="color:#94a3b8;font-size:12px;padding:12px 0">分钟点累积达到 2 个以上后，将按每 ' + state.windowMin + ' 分钟自动拆解领涨接力与砸盘流出顺序。</div>';

        c.innerHTML = '<div class="ifr-wrap">' +
            (indicesHtml ? '<div class="ifr-indices">' + indicesHtml + '</div>' : '') +
            '<div class="ifr-bar">' +
                '<div class="ifr-seg" role="group" aria-label="板块维度">' +
                    '<button type="button" class="' + (state.kind === 'concept' ? 'active' : '') + '" data-ifr-kind="concept">概念板块</button>' +
                    '<button type="button" class="' + (state.kind === 'industry' ? 'active' : '') + '" data-ifr-kind="industry">行业板块</button>' +
                '</div>' +
                '<div class="ifr-seg" role="group" aria-label="指标">' +
                    '<button type="button" class="' + (state.metric === 'net_inflow' ? 'active' : '') + '" data-ifr-metric="net_inflow">主力净流入(亿)</button>' +
                    '<button type="button" class="' + (state.metric === 'change_pct' ? 'active' : '') + '" data-ifr-metric="change_pct">涨跌幅(%)</button>' +
                '</div>' +
                '<div class="ifr-seg" role="group" aria-label="时段">' +
                    '<button type="button" class="' + (state.session === 'all' ? 'active' : '') + '" data-ifr-session="all">全天</button>' +
                    '<button type="button" class="' + (state.session === 'am' ? 'active' : '') + '" data-ifr-session="am">上午</button>' +
                    '<button type="button" class="' + (state.session === 'pm' ? 'active' : '') + '" data-ifr-session="pm">午后增量</button>' +
                '</div>' +
                '<div class="ifr-seg" role="group" aria-label="脉冲窗口">' +
                    '<button type="button" class="' + (state.windowMin === 15 ? 'active' : '') + '" data-ifr-win="15">15分钟轮动</button>' +
                    '<button type="button" class="' + (state.windowMin === 30 ? 'active' : '') + '" data-ifr-win="30">30分钟轮动</button>' +
                '</div>' +
                '<div class="ifr-search-wrap">' +
                    '<input id="ifr-search" class="ifr-search" type="text" placeholder="点击下拉或输入板块（如：华为、机器人、银行）" autocomplete="off">' +
                    '<button type="button" id="ifr-dd-toggle" class="ifr-dd-btn" aria-label="展开全部板块下拉框" title="展开/收起全部板块列表">▾</button>' +
                    '<div id="ifr-suggest" class="ifr-suggest"></div>' +
                '</div>' +
                '<div class="ifr-status"><span>' + esc(payload.as_of || payload.trade_date || '') + ' · 20秒自动刷新</span>' +
                '<button type="button" class="ifr-btn" id="ifr-refresh-btn">立即刷新</button></div>' +
                (pinnedHtml ? '<div class="ifr-pinned" style="width:100%"><span style="font-size:12px;color:#64748b">已固定对比：</span>' + pinnedHtml + '</div>' : '') +
            '</div>' +
            buildChartHtml(payload) +
            '<div class="ifr-grid">' +
                '<section class="ifr-panel"><h3>盘中轮动接力时间轴（每 ' + state.windowMin + ' 分钟）</h3>' +
                '<div class="ifr-panel-sub">最新时段置顶，直观查看先是谁吸金领涨、后面谁接力起来、谁在砸盘流出（点击板块名可叠加到曲线）</div>' +
                '<div class="ifr-tl-list">' + timelineHtml + '</div></section>' +
                '<section class="ifr-panel"><h3>近期资金脉冲榜（' + esc(pulseRange) + '）</h3>' +
                '<div class="ifr-panel-sub">按最近 ' + state.windowMin + ' 分钟主力资金净流入增量排序，捕捉正在加速启动和加速砸盘的方向</div>' +
                '<div class="ifr-pulse-cols">' +
                    '<div class="ifr-pulse-box"><h4 class="ifr-up">🔥 加速流入 Top 8</h4>' + renderPulseTable(pulse.top_surge, '当前窗口暂无显著净流入增量') + '</div>' +
                    '<div class="ifr-pulse-box"><h4 class="ifr-down">❄️ 加速流出 Top 8</h4>' + renderPulseTable(pulse.top_dump, '当前窗口暂无显著净流出增量') + '</div>' +
                '</div></section>' +
            '</div>' +
        '</div>';

        bindEvents(c, payload);
        bindChartHover(c, payload);
    }

    function bindEvents(c, payload) {
        c.querySelectorAll('[data-ifr-kind]').forEach(function (btn) {
            btn.onclick = function () {
                var v = btn.getAttribute('data-ifr-kind');
                if (v !== state.kind) { state.kind = v; state.focusCode = null; fetchData(false); }
            };
        });
        c.querySelectorAll('[data-ifr-metric]').forEach(function (btn) {
            btn.onclick = function () {
                var v = btn.getAttribute('data-ifr-metric');
                if (v !== state.metric) { state.metric = v; state.focusCode = null; fetchData(false); }
            };
        });
        c.querySelectorAll('[data-ifr-session]').forEach(function (btn) {
            btn.onclick = function () {
                state.session = btn.getAttribute('data-ifr-session');
                render(payload);
            };
        });
        c.querySelectorAll('[data-ifr-win]').forEach(function (btn) {
            btn.onclick = function () {
                var v = Number(btn.getAttribute('data-ifr-win'));
                if (v !== state.windowMin) { state.windowMin = v; fetchData(false); }
            };
        });
        c.querySelectorAll('[data-ifr-idx]').forEach(function (card) {
            card.onclick = function () {
                var code = card.getAttribute('data-ifr-idx');
                state.overlayIndices[code] = !state.overlayIndices[code];
                render(payload);
            };
        });
        c.querySelectorAll('[data-ifr-focus]').forEach(function (el) {
            el.onclick = function () {
                var code = el.getAttribute('data-ifr-focus');
                state.focusCode = state.focusCode === code ? null : code;
                render(payload);
            };
        });
        c.querySelectorAll('[data-ifr-pin]').forEach(function (el) {
            el.onclick = function () { togglePin(el.getAttribute('data-ifr-pin')); };
        });
        c.querySelectorAll('[data-ifr-unpin]').forEach(function (el) {
            el.onclick = function () { togglePin(el.getAttribute('data-ifr-unpin')); };
        });
        var refreshBtn = c.querySelector('#ifr-refresh-btn');
        if (refreshBtn) refreshBtn.onclick = function () { fetchData(false); };

        var input = c.querySelector('#ifr-search');
        var ddToggle = c.querySelector('#ifr-dd-toggle');
        var suggest = c.querySelector('#ifr-suggest');
        if (input && suggest) {
            var allBoards = payload.all_boards || [];
            function showMatches() {
                var q = input.value.trim().toLowerCase();
                var matched = q
                    ? allBoards.filter(function (b) {
                        return String(b[1] || '').toLowerCase().indexOf(q) >= 0 || String(b[0] || '').toLowerCase().indexOf(q) >= 0;
                    }).slice(0, 60)
                    : allBoards.slice(0, 60);
                if (!allBoards.length) {
                    suggest.innerHTML = '<div style="padding:10px;color:#94a3b8;font-size:12px">当前暂无可选板块列表（等待收盘或盘中数据同步）</div>';
                } else if (!matched.length) {
                    suggest.innerHTML = '<div style="padding:8px 10px;color:#94a3b8;font-size:12px">当前维度未找到匹配板块（可切换概念/行业试试）</div>';
                } else {
                    var headHtml = '<div class="ifr-suggest-head"><span>' +
                        (q ? ('匹配 ' + matched.length + ' 个板块') : ('全部可叠加板块（共 ' + allBoards.length + ' 个，展示前 ' + matched.length + '）')) +
                        '</span>' +
                        (state.pinned.length ? '<button type="button" id="ifr-clear-pins" style="border:0;background:transparent;color:#2563eb;cursor:pointer;font-size:11px;padding:0">清空已选(' + state.pinned.length + ')</button>' : '') +
                        '</div>';
                    suggest.innerHTML = headHtml + matched.map(function (b) {
                        var isPinned = state.pinned.indexOf(String(b[1] || '')) >= 0;
                        return '<div class="ifr-suggest-item' + (isPinned ? ' pinned' : '') + '" data-ifr-pick="' + esc(b[1]) + '">' +
                            '<span><b>' + esc(b[1]) + '</b> <small style="color:#94a3b8">' + esc(b[0]) + '</small>' +
                            (isPinned ? ' <small style="color:#1d4ed8;font-weight:700">✓ 已叠加</small>' : '') + '</span>' +
                            '<span class="' + toneClass(b[3] != null ? b[3] : b[2]) + '">' +
                            (b[3] != null ? fmtNum(b[3], '亿') + ' / ' : '') + fmtNum(b[2], '%') + '</span></div>';
                    }).join('');
                    var clearBtn = suggest.querySelector('#ifr-clear-pins');
                    if (clearBtn) {
                        clearBtn.onmousedown = function (ev) {
                            ev.preventDefault();
                            state.pinned = [];
                            suggest.classList.remove('open');
                            fetchData(false);
                        };
                    }
                    suggest.querySelectorAll('[data-ifr-pick]').forEach(function (row) {
                        row.onmousedown = function (ev) {
                            ev.preventDefault();
                            input.value = '';
                            suggest.classList.remove('open');
                            togglePin(row.getAttribute('data-ifr-pick'));
                        };
                    });
                }
                suggest.classList.add('open');
            }
            if (ddToggle) {
                ddToggle.onmousedown = function (ev) {
                    ev.preventDefault();
                    if (suggest.classList.contains('open')) {
                        suggest.classList.remove('open');
                    } else {
                        showMatches();
                        input.focus();
                    }
                };
            }
            input.addEventListener('input', showMatches);
            input.addEventListener('focus', showMatches);
            input.addEventListener('click', showMatches);
            input.addEventListener('blur', function () { setTimeout(function () { suggest.classList.remove('open'); }, 150); });
        }
    }

    function fetchData(silent) {
        if (!state.container || !state.deps) return Promise.resolve();
        if (typeof state.deps.isActive === 'function' && !state.deps.isActive()) return Promise.resolve();
        state.reqSeq += 1;
        var seq = state.reqSeq;
        if (!silent && !state.data) {
            state.container.innerHTML = '<div class="loading">正在读取盘中板块资金流向与轮动轨迹…</div>';
        }
        var url = '/api/monitor/sector-intraday-rotation?kind=' + encodeURIComponent(state.kind) +
            '&metric=' + encodeURIComponent(state.metric) +
            '&window_min=' + encodeURIComponent(String(state.windowMin)) +
            (state.date ? '&date=' + encodeURIComponent(state.date) : '') +
            (state.pinned.length ? '&extra=' + encodeURIComponent(state.pinned.join(',')) : '') +
            '&_=' + Date.now();
        var reqFn = state.deps.request || function (u) { return fetch(u).then(function (r) { return r.json(); }); };
        return reqFn(url, 15000).then(function (payload) {
            if (seq !== state.reqSeq) return;
            if (typeof state.deps.isActive === 'function' && !state.deps.isActive()) return;
            render(payload);
            if (typeof state.deps.status === 'function') {
                state.deps.status(payload.as_of ? ('盘中资金轮动 · 更新至 ' + payload.as_of) : '盘中资金轮动');
            }
        }).catch(function (err) {
            if (seq !== state.reqSeq) return;
            if (!silent && !state.data && state.container) {
                state.container.innerHTML = '<div class="loading" style="color:#dc2626">盘中资金轮动加载失败：' + esc(err && err.message || '网络异常') + '</div>';
            }
        });
    }

    function load(dateStr, container, deps) {
        stop();
        state.date = dateStr || '';
        state.container = container;
        state.deps = deps || {};
        state.data = null;
        fetchData(false);
        state.timer = setInterval(function () {
            if (document.hidden) return;
            if (typeof state.deps.isActive === 'function' && !state.deps.isActive()) { stop(); return; }
            fetchData(true);
        }, 20000);
        state.visHandler = function () {
            if (!document.hidden && typeof state.deps.isActive === 'function' && state.deps.isActive()) {
                fetchData(true);
            }
        };
        document.addEventListener('visibilitychange', state.visHandler);
    }

    root.IntradayFlowRotation = { load: load, stop: stop };
})(window);
