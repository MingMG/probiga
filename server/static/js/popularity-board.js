/* ProBigA 人气票排行榜 (144-Model Consensus Popularity Board)
 * Visual podium (Top 3) + progress-bar ranking (04-30) + clickable voter roster modal
 * + historical closing date switcher with real next-day settlement verification.
 */
(function (root) {
    'use strict';

    var STYLE_TAG_ID = 'pb-popularity-board-styles';
    var MODAL_ID = 'pbPopularityVoterModal';
    var state = {
        date: '',
        scope: 'non688',
        contestants: 'all',
        style: 'all',
        exclude_yz: false,
        data: null,
        loading: false,
        container: null,
        statusFn: null
    };

    function esc(v) {
        return String(v == null ? '' : v)
            .replace(/&/g, '&amp;')
            .replace(/</g, '&lt;')
            .replace(/>/g, '&gt;')
            .replace(/"/g, '&quot;')
            .replace(/'/g, '&#39;');
    }

    function fmtPct(v, showPlus) {
        if (v == null || !isFinite(Number(v))) return '—';
        var n = Number(v);
        var s = n.toFixed(2) + '%';
        return (showPlus !== false && n > 0) ? ('+' + s) : s;
    }

    function pctClass(v) {
        if (v == null || !isFinite(Number(v))) return 'pb-flat';
        var n = Number(v);
        return n > 0 ? 'pb-up' : (n < 0 ? 'pb-down' : 'pb-flat');
    }

    function fmtNum(v, unit, digits) {
        if (v == null || !isFinite(Number(v))) return '—';
        return Number(v).toFixed(digits == null ? 2 : digits) + (unit || '');
    }

    function injectStyles() {
        if (typeof document === 'undefined' || document.getElementById(STYLE_TAG_ID)) return;
        var css = [
            '.pb-wrap{max-width:1280px;margin:0 auto;padding:8px 4px 28px;color:#0f172a;font-family:-apple-system,BlinkMacSystemFont,"PingFang SC","Microsoft YaHei",sans-serif;}',
            '.pb-head{display:flex;align-items:flex-start;justify-content:space-between;gap:16px;flex-wrap:wrap;margin-bottom:14px;}',
            '.pb-title-row{display:flex;align-items:center;gap:10px;}',
            '.pb-accent-bar{width:4px;height:22px;border-radius:3px;background:#0d9488;flex:none;}',
            '.pb-title{font-size:21px;font-weight:800;color:#0f172a;margin:0;letter-spacing:-0.2px;}',
            '.pb-sub{font-size:13px;color:#475569;margin:6px 0 2px;line-height:1.5;}',
            '.pb-settle-line{font-size:12px;color:#64748b;display:flex;align-items:center;gap:10px;flex-wrap:wrap;}',
            '.pb-settle-chip{display:inline-flex;align-items:center;gap:6px;padding:2px 10px;border-radius:999px;background:#f0fdfa;border:1px solid #99f6e4;color:#0f766e;font-weight:600;font-size:12px;}',
            '.pb-controls-right{display:flex;align-items:center;gap:10px;flex-wrap:wrap;}',
            '.pb-date-lbl{font-size:13px;color:#64748b;font-weight:600;}',
            '.pb-date-sel{height:36px;padding:0 12px;border-radius:10px;border:1px solid #cbd5e1;background:#fff;color:#0f172a;font-size:13px;font-weight:600;cursor:pointer;box-shadow:0 1px 2px rgba(15,23,42,.04);}',
            '.pb-btn{height:36px;padding:0 12px;border-radius:10px;border:1px solid #cbd5e1;background:#fff;color:#334155;font-size:12px;font-weight:600;cursor:pointer;transition:all .15s;}',
            '.pb-btn:hover{border-color:#0d9488;color:#0f766e;background:#f0fdfa;}',
            '.pb-filter-bar{display:flex;align-items:center;justify-content:space-between;gap:10px;flex-wrap:wrap;background:#fff;border:1px solid #e2e8f0;border-radius:12px;padding:10px 14px;margin-bottom:14px;box-shadow:0 1px 3px rgba(15,23,42,.03);}',
            '.pb-pill-group{display:flex;align-items:center;gap:6px;flex-wrap:wrap;}',
            '.pb-pill{padding:5px 11px;border-radius:999px;border:1px solid #e2e8f0;background:#f8fafc;color:#475569;font-size:12px;font-weight:600;cursor:pointer;transition:all .15s;}',
            '.pb-pill:hover{border-color:#0d9488;color:#0f766e;}',
            '.pb-pill.active{background:#0d9488;border-color:#0d9488;color:#fff;}',
            '.pb-pill.hot.active{background:#dc2626;border-color:#dc2626;color:#fff;}',
            '.pb-style-strip{display:flex;gap:6px;overflow-x:auto;padding-bottom:4px;margin-bottom:14px;scrollbar-width:thin;}',
            '.pb-style-pill{flex:none;display:inline-flex;align-items:center;gap:6px;padding:5px 10px;border-radius:8px;border:1px solid #e2e8f0;background:#fff;color:#334155;font-size:12px;font-weight:600;cursor:pointer;}',
            '.pb-style-pill.active{background:#0f172a;color:#fff;border-color:#0f172a;}',
            '.pb-style-dot{width:7px;height:7px;border-radius:50%;flex:none;}',
            /* Top 3 Podium Cards matching screenshot */
            '.pb-podium{display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:14px;margin-bottom:16px;}',
            '@media(max-width:960px){.pb-podium{grid-template-columns:1fr;}}',
            '.pb-pod-card{position:relative;overflow:hidden;border-radius:16px;padding:18px 20px 16px;color:#fff;cursor:pointer;transition:transform .16s ease,box-shadow .16s ease;min-height:142px;display:flex;flex-direction:column;justify-content:space-between;box-shadow:0 8px 22px rgba(15,23,42,.12);}',
            '.pb-pod-card:hover{transform:translateY(-2px);box-shadow:0 12px 28px rgba(15,23,42,.18);}',
            '.pb-pod-1{background:linear-gradient(135deg,#064e3b 0%,#0f766e 60%,#115e59 100%);}',
            '.pb-pod-2{background:linear-gradient(135deg,#1e3a5f 0%,#334155 58%,#1e293b 100%);}',
            '.pb-pod-3{background:linear-gradient(135deg,#1e293b 0%,#164e63 58%,#0f172a 100%);}',
            '.pb-pod-bg{position:absolute;inset:0;opacity:.14;pointer-events:none;}',
            '.pb-pod-top{position:relative;z-index:1;display:flex;align-items:flex-start;justify-content:space-between;gap:10px;}',
            '.pb-pod-id{display:flex;align-items:center;gap:12px;}',
            '.pb-coin{width:38px;height:38px;border-radius:50%;display:flex;align-items:center;justify-content:center;font-size:15px;font-weight:800;flex:none;box-shadow:0 2px 8px rgba(0,0,0,.25);}',
            '.pb-coin-1{background:linear-gradient(145deg,#fde68a,#d97706);color:#451a03;}',
            '.pb-coin-2{background:linear-gradient(145deg,#f1f5f9,#94a3b8);color:#0f172a;}',
            '.pb-coin-3{background:linear-gradient(145deg,#fed7aa,#c2410c);color:#431407;}',
            '.pb-pod-name{font-size:21px;font-weight:800;line-height:1.2;letter-spacing:.2px;}',
            '.pb-pod-code{font-size:13px;color:rgba(255,255,255,.76);margin-top:3px;font-variant-numeric:tabular-nums;}',
            '.pb-pod-badge-wrap{display:flex;align-items:center;gap:8px;}',
            '.pb-pod-pct{min-width:78px;text-align:center;padding:6px 12px;border-radius:10px;background:rgba(255,255,255,.92);color:#334155;font-size:13px;font-weight:800;font-variant-numeric:tabular-nums;}',
            '.pb-pod-pct.pb-up{color:#dc2626;background:#fef2f2;}',
            '.pb-pod-pct.pb-down{color:#15803d;background:#f0fdf4;}',
            '.pb-pod-meter{width:7px;height:38px;border-radius:999px;background:rgba(255,255,255,.22);position:relative;overflow:hidden;}',
            '.pb-pod-meter-fill{position:absolute;bottom:0;left:0;right:0;border-radius:999px;background:#fff;}',
            '.pb-pod-bot{position:relative;z-index:1;display:flex;align-items:flex-end;justify-content:space-between;gap:8px;margin-top:14px;}',
            '.pb-pod-meta{font-size:11.5px;color:rgba(255,255,255,.78);display:flex;flex-direction:column;gap:3px;}',
            '.pb-pod-tags{display:flex;gap:5px;flex-wrap:wrap;}',
            '.pb-pod-tag{padding:1px 7px;border-radius:6px;background:rgba(255,255,255,.15);font-size:11px;color:#f8fafc;}',
            '.pb-pod-tag-warn{background:rgba(245,158,11,.35);color:#fef3c7;}',
            '.pb-pod-votes{text-align:right;}',
            '.pb-pod-vnum{font-size:28px;font-weight:900;line-height:1;color:#fde047;font-variant-numeric:tabular-nums;}',
            '.pb-pod-2 .pb-pod-vnum,.pb-pod-3 .pb-pod-vnum{color:#fff;}',
            '.pb-pod-vunit{font-size:13px;font-weight:600;margin-left:2px;color:rgba(255,255,255,.88);}',
            '.pb-pod-prim{font-size:12px;color:rgba(255,255,255,.82);margin-top:4px;}',
            /* Rank 4-30 Table Card */
            '.pb-list-card{background:#fff;border:1px solid #e2e8f0;border-radius:16px;overflow:hidden;box-shadow:0 2px 10px rgba(15,23,42,.04);margin-bottom:16px;}',
            '.pb-row{display:grid;grid-template-columns:48px 180px 92px 96px 96px 1fr 110px;align-items:center;gap:12px;padding:13px 20px;border-bottom:1px solid #f1f5f9;cursor:pointer;transition:background .12s;}',
            '.pb-row:last-child{border-bottom:none;}',
            '.pb-row:hover{background:#f8fafc;}',
            '.pb-row-head{background:#f8fafc;cursor:default;padding:9px 20px;font-size:11.5px;font-weight:700;color:#64748b;}',
            '.pb-row-head:hover{background:#f8fafc;}',
            '@media(max-width:960px){.pb-row{grid-template-columns:36px 1fr 78px 80px;}.pb-col-hide-sm{display:none!important;}}',
            '.pb-rk{font-size:14px;font-weight:700;color:#64748b;font-variant-numeric:tabular-nums;}',
            '.pb-nm-wrap{display:flex;flex-direction:column;gap:2px;min-width:0;}',
            '.pb-nm{font-size:15px;font-weight:700;color:#0f172a;display:flex;align-items:center;gap:6px;flex-wrap:wrap;}',
            '.pb-nm-sub{font-size:11px;color:#64748b;}',
            '.pb-code{font-size:13px;color:#64748b;font-variant-numeric:tabular-nums;}',
            '.pb-mini-tag{padding:1px 6px;border-radius:5px;font-size:10.5px;font-weight:600;background:#f1f5f9;color:#475569;}',
            '.pb-mini-tag.zt{background:#fef2f2;color:#dc2626;}',
            '.pb-mini-tag.yz{background:#fffbeb;color:#b45309;}',
            '.pb-mini-tag.kcb{background:#eef2ff;color:#4338ca;}',
            '.pb-pill-ret{display:inline-flex;align-items:center;justify-content:center;min-width:74px;height:28px;padding:0 10px;border-radius:8px;background:#f1f5f9;color:#64748b;font-size:12.5px;font-weight:700;font-variant-numeric:tabular-nums;}',
            '.pb-pill-ret.pb-up{background:#fef2f2;color:#dc2626;}',
            '.pb-pill-ret.pb-down{background:#f0fdf4;color:#15803d;}',
            '.pb-bar-track{height:7px;border-radius:999px;background:#f1f5f9;overflow:hidden;position:relative;}',
            '.pb-bar-fill{height:100%;border-radius:999px;background:linear-gradient(90deg,#14b8a6,#059669);transition:width .25s ease;}',
            '.pb-votes-col{text-align:right;font-variant-numeric:tabular-nums;}',
            '.pb-votes-main{font-size:15px;font-weight:800;color:#0f766e;}',
            '.pb-votes-sub{font-size:11px;color:#64748b;margin-top:1px;}',
            /* Rolling 10d History Verification Strip */
            '.pb-hist-card{background:#fff;border:1px solid #e2e8f0;border-radius:14px;padding:14px 18px;}',
            '.pb-hist-head{display:flex;align-items:center;justify-content:space-between;flex-wrap:wrap;gap:10px;margin-bottom:10px;}',
            '.pb-hist-title{font-size:14px;font-weight:700;color:#0f172a;}',
            '.pb-hist-grid{display:grid;grid-template-columns:repeat(auto-fill,minmax(175px,1fr));gap:8px;}',
            '.pb-hist-day{border:1px solid #e2e8f0;border-radius:10px;padding:8px 10px;background:#f8fafc;cursor:pointer;transition:all .12s;}',
            '.pb-hist-day:hover{border-color:#0d9488;background:#f0fdfa;}',
            '.pb-hist-dtop{display:flex;justify-content:space-between;font-size:11.5px;color:#64748b;margin-bottom:3px;}',
            '.pb-hist-dmain{font-size:13px;font-weight:700;color:#0f172a;display:flex;justify-content:space-between;align-items:center;}',
            '.pb-hist-dsub{font-size:11px;color:#64748b;margin-top:2px;}',
            '.pb-up{color:#dc2626;} .pb-down{color:#15803d;} .pb-flat{color:#64748b;}',
            /* Voter Modal */
            '.pb-modal-mask{position:fixed;inset:0;background:rgba(15,23,42,.55);backdrop-filter:blur(2px);z-index:9999;display:flex;align-items:center;justify-content:center;padding:18px;}',
            '.pb-modal{background:#fff;border-radius:16px;width:min(860px,96vw);max-height:86vh;display:flex;flex-direction:column;overflow:hidden;box-shadow:0 24px 60px rgba(15,23,42,.28);}',
            '.pb-modal-hd{display:flex;align-items:center;justify-content:space-between;gap:12px;padding:16px 20px;border-bottom:1px solid #e2e8f0;background:#f8fafc;}',
            '.pb-modal-bd{padding:16px 20px;overflow-y:auto;}',
            '.pb-metric-grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(108px,1fr));gap:8px;margin-bottom:14px;}',
            '.pb-metric{background:#f8fafc;border:1px solid #e2e8f0;border-radius:10px;padding:8px 10px;}',
            '.pb-metric-l{font-size:11px;color:#64748b;}',
            '.pb-metric-v{font-size:14px;font-weight:800;color:#0f172a;margin-top:2px;font-variant-numeric:tabular-nums;}',
            '.pb-voter-tbl{width:100%;border-collapse:collapse;font-size:12.5px;}',
            '.pb-voter-tbl th,.pb-voter-tbl td{padding:8px 10px;border-bottom:1px solid #f1f5f9;text-align:left;}',
            '.pb-voter-tbl th{background:#f8fafc;color:#64748b;font-weight:700;position:sticky;top:0;}',
            '.pb-vbadge-p{display:inline-block;padding:2px 8px;border-radius:999px;background:#fef3c7;color:#92400e;font-weight:700;font-size:11px;}',
            '.pb-vbadge-b{display:inline-block;padding:2px 8px;border-radius:999px;background:#f1f5f9;color:#475569;font-weight:600;font-size:11px;}',
            '.pb-empty{padding:40px 18px;text-align:center;color:#64748b;font-size:14px;}'
        ].join('');
        var st = document.createElement('style');
        st.id = STYLE_TAG_ID;
        st.textContent = css;
        document.head.appendChild(st);
    }

    function podiumSvgBg() {
        return '<svg class="pb-pod-bg" viewBox="0 0 360 150" preserveAspectRatio="none"><path d="M-20,130 C70,30 160,170 260,50 C310,-10 350,40 390,10" fill="none" stroke="#fff" stroke-width="18"/><path d="M-20,90 C90,-10 190,130 290,20" fill="none" stroke="#fff" stroke-width="8"/></svg>';
    }

    function renderPodiumCard(item, idx) {
        var rankNum = item.rank < 10 ? ('0' + item.rank) : String(item.rank);
        var podCls = 'pb-pod-' + (idx + 1);
        var coinCls = 'pb-coin-' + (idx + 1);
        var nextRet = item.next_close_pct;
        var nextTxt = nextRet != null ? fmtPct(nextRet) : '—';
        var nextCls = pctClass(nextRet);
        var fillH = Math.max(18, Math.min(100, Math.round(item.bar_pct || 100)));
        var tags = '<span class="pb-pod-tag">' + esc(item.industry) + '</span>' +
            '<span class="pb-pod-tag">' + esc(item.board_label) + '</span>';
        if (item.is_one_word_zt) tags += '<span class="pb-pod-tag pb-pod-tag-warn">一字板难买</span>';
        else if (item.zt_streak >= 2) tags += '<span class="pb-pod-tag pb-pod-tag-warn">' + item.zt_streak + '连板</span>';
        else if (item.is_zt) tags += '<span class="pb-pod-tag">涨停</span>';
        if (item.regulatory_anomaly && item.regulatory_anomaly.has_risk) {
            tags += '<span class="pb-pod-tag pb-pod-tag-warn" title="' + esc(item.regulatory_anomaly.reason || '') + '">' + esc(item.regulatory_anomaly.short_label || '异动红线') + '</span>';
        }

        var dayMeta = '当日 ' + fmtPct(item.change_pct) + ' · 额 ' + fmtNum(item.amount_yi, '亿', 1);
        if (item.main_inflow_yi != null) dayMeta += ' · 主力 ' + (item.main_inflow_yi >= 0 ? '+' : '') + item.main_inflow_yi.toFixed(2) + '亿';

        return '' +
            '<div class="pb-pod-card ' + podCls + '" data-pb-code="' + esc(item.code) + '" role="button" tabindex="0">' +
              podiumSvgBg() +
              '<div class="pb-pod-top">' +
                '<div class="pb-pod-id">' +
                  '<div class="pb-coin ' + coinCls + '">' + rankNum + '</div>' +
                  '<div>' +
                    '<div class="pb-pod-name">' + esc(item.name) + '</div>' +
                    '<div class="pb-pod-code">' + esc(item.code) + '</div>' +
                  '</div>' +
                '</div>' +
                '<div class="pb-pod-badge-wrap">' +
                  '<div class="pb-pod-pct ' + nextCls + '" title="' + (nextRet != null ? '次日收盘真实涨幅' : '待下一交易日收盘结算') + '">' + nextTxt + '</div>' +
                  '<div class="pb-pod-meter"><div class="pb-pod-meter-fill" style="height:' + fillH + '%"></div></div>' +
                '</div>' +
              '</div>' +
              '<div class="pb-pod-bot">' +
                '<div class="pb-pod-meta">' +
                  '<div class="pb-pod-tags">' + tags + '</div>' +
                  '<div>' + esc(dayMeta) + '</div>' +
                '</div>' +
                '<div class="pb-pod-votes">' +
                  '<div><span class="pb-pod-vnum">' + item.votes + '</span><span class="pb-pod-vunit">人</span></div>' +
                  '<div class="pb-pod-prim">' + item.primary_votes + ' 人首选</div>' +
                '</div>' +
              '</div>' +
            '</div>';
    }

    function renderRow(item) {
        var rankNum = item.rank < 10 ? ('0' + item.rank) : String(item.rank);
        var nextRet = item.next_close_pct;
        var nextHi = item.next_high_pct;
        var pills = '';
        if (item.is_one_word_zt) pills += '<span class="pb-mini-tag yz">一字</span>';
        else if (item.zt_streak >= 2) pills += '<span class="pb-mini-tag zt">' + item.zt_streak + '板</span>';
        else if (item.is_zt) pills += '<span class="pb-mini-tag zt">涨停</span>';
        if (!item.buyable_5w) pills += '<span class="pb-mini-tag kcb">688</span>';
        if (item.regulatory_anomaly && item.regulatory_anomaly.has_risk) {
            pills += '<span class="pb-mini-tag yz" title="' + esc(item.regulatory_anomaly.reason || '') + '">' + esc(item.regulatory_anomaly.short_label || '异动') + '</span>';
        }

        var subInfo = esc(item.industry) + ' · 当日 ' + fmtPct(item.change_pct) + ' · 额 ' + fmtNum(item.amount_yi, '亿', 1);
        if (item.float_mv_yi != null) subInfo += ' · 市值 ' + Math.round(item.float_mv_yi) + '亿';
        var primTxt = item.primary_votes > 0 ? (item.primary_votes + ' 人首选') : '均为备选';

        return '' +
            '<div class="pb-row" data-pb-code="' + esc(item.code) + '" role="button" tabindex="0">' +
              '<div class="pb-rk">' + rankNum + '</div>' +
              '<div class="pb-nm-wrap">' +
                '<div class="pb-nm"><span>' + esc(item.name) + '</span>' + pills + '</div>' +
                '<div class="pb-nm-sub">' + subInfo + '</div>' +
              '</div>' +
              '<div class="pb-code pb-col-hide-sm">' + esc(item.code) + '</div>' +
              '<div><span class="pb-pill-ret ' + pctClass(nextRet) + '" title="次日收盘涨幅">' + (nextRet != null ? fmtPct(nextRet) : '—') + '</span></div>' +
              '<div class="pb-col-hide-sm"><span class="pb-pill-ret ' + pctClass(nextHi) + '" title="次日盘中最高涨幅">' + (nextHi != null ? fmtPct(nextHi) : '—') + '</span></div>' +
              '<div class="pb-col-hide-sm"><div class="pb-bar-track"><div class="pb-bar-fill" style="width:' + Math.max(4, Math.min(100, item.bar_pct || 0)) + '%"></div></div></div>' +
              '<div class="pb-votes-col">' +
                '<div class="pb-votes-main">' + item.votes + ' 人</div>' +
                '<div class="pb-votes-sub">' + primTxt + '</div>' +
              '</div>' +
            '</div>';
    }

    function openVoterModal(code) {
        if (!state.data || !state.data.items) return;
        var item = null;
        for (var i = 0; i < state.data.items.length; i++) {
            if (state.data.items[i].code === code) { item = state.data.items[i]; break; }
        }
        if (!item) return;
        closeVoterModal();

        var settledMetrics = '';
        if (state.data.is_settled) {
            settledMetrics = '' +
                '<div class="pb-metric"><div class="pb-metric-l">次日开盘</div><div class="pb-metric-v ' + pctClass(item.next_open_pct) + '">' + fmtPct(item.next_open_pct) + '</div></div>' +
                '<div class="pb-metric"><div class="pb-metric-l">次日最高</div><div class="pb-metric-v ' + pctClass(item.next_high_pct) + '">' + fmtPct(item.next_high_pct) + '</div></div>' +
                '<div class="pb-metric"><div class="pb-metric-l">次日收盘</div><div class="pb-metric-v ' + pctClass(item.next_close_pct) + '">' + fmtPct(item.next_close_pct) + '</div></div>';
        } else {
            settledMetrics = '<div class="pb-metric"><div class="pb-metric-l">次日收盘结算</div><div class="pb-metric-v pb-flat">待结算</div></div>';
        }

        var voterRows = (item.voters || []).map(function (v) {
            var badge = v.is_primary
                ? '<span class="pb-vbadge-p">★ 首选</span>'
                : '<span class="pb-vbadge-b">第' + v.rank_in_pick + '备选</span>';
            var perf = v.recent_avg_pct != null
                ? '<span class="' + pctClass(v.recent_avg_pct) + '" style="font-weight:700">' + fmtPct(v.recent_avg_pct) + '</span> <span style="color:#64748b">(' + fmtNum(v.recent_win_rate, '%', 0) + ')</span>'
                : '<span style="color:#94a3b8">—</span>';
            var hotMark = v.is_hot ? ' <span style="color:#dc2626;font-size:11px;font-weight:700">红榜</span>' : '';
            return '<tr>' +
                '<td><b>' + esc(v.name) + '</b> <span style="color:#94a3b8;font-size:11px">' + esc(v.cid) + '</span>' + hotMark + '</td>' +
                '<td><span style="display:inline-flex;align-items:center;gap:5px"><span class="pb-style-dot" style="background:' + esc(v.style_color) + '"></span>' + esc(v.style_short) + '</span></td>' +
                '<td>' + badge + '</td>' +
                '<td>' + perf + '</td>' +
                '<td style="color:#475569">' + esc(v.rule_summary) + '</td>' +
            '</tr>';
        }).join('');

        var modalHtml = '' +
            '<div class="pb-modal-mask" id="' + MODAL_ID + '">' +
              '<div class="pb-modal" role="dialog" aria-modal="true">' +
                '<div class="pb-modal-hd">' +
                  '<div>' +
                    '<div style="font-size:18px;font-weight:800;color:#0f172a">' +
                      '#' + item.rank + ' ' + esc(item.name) + ' <span style="color:#64748b;font-weight:600;font-size:14px">' + esc(item.code) + '</span>' +
                      ' <span class="pb-mini-tag">' + esc(item.industry) + '</span>' +
                      ' <span class="pb-mini-tag">' + esc(item.board_label) + '</span>' +
                    '</div>' +
                    '<div style="font-size:12px;color:#64748b;margin-top:3px">共 <b>' + item.votes + '</b> 位选手选中（<b>' + item.primary_votes + '</b> 人首选 · ' + item.backup_votes + ' 人备选） · 信号日 ' + esc(state.data.trade_date) + '</div>' +
                  '</div>' +
                  '<div style="display:flex;align-items:center;gap:8px">' +
                    '<button type="button" class="pb-btn" data-pb-action="kline" data-pb-code="' + esc(item.code) + '" data-pb-name="' + esc(item.name) + '">📈 K线</button>' +
                    '<button type="button" class="pb-btn" data-pb-action="detail" data-pb-code="' + esc(item.code) + '">🔍 个股详情</button>' +
                    '<button type="button" class="pb-btn" data-pb-action="close-modal">✕ 关闭</button>' +
                  '</div>' +
                '</div>' +
                '<div class="pb-modal-bd">' +
                  ((item.regulatory_anomaly && item.regulatory_anomaly.has_risk)
                    ? '<div style="margin-bottom:10px;padding:8px 10px;border-radius:8px;background:#fef2f2;border:1px solid #fecaca;color:#991b1b;font-size:12px"><b>' + esc(item.regulatory_anomaly.label) + '：</b>' + esc(item.regulatory_anomaly.reason || '') + '</div>'
                    : '') +
                  '<div class="pb-metric-grid">' +
                    '<div class="pb-metric"><div class="pb-metric-l">信号日收盘</div><div class="pb-metric-v">' + fmtNum(item.close, '', 2) + '</div></div>' +
                    '<div class="pb-metric"><div class="pb-metric-l">信号日涨幅</div><div class="pb-metric-v ' + pctClass(item.change_pct) + '">' + fmtPct(item.change_pct) + '</div></div>' +
                    '<div class="pb-metric"><div class="pb-metric-l">成交额 / 流通市值</div><div class="pb-metric-v">' + fmtNum(item.amount_yi, '亿', 1) + ' / ' + (item.float_mv_yi != null ? Math.round(item.float_mv_yi) + '亿' : '—') + '</div></div>' +
                    '<div class="pb-metric"><div class="pb-metric-l">换手 / 5日量比</div><div class="pb-metric-v">' + fmtNum(item.turnover_pct, '%', 1) + ' / ' + fmtNum(item.vol_ratio5, 'x', 2) + '</div></div>' +
                    '<div class="pb-metric"><div class="pb-metric-l">当日主力净流</div><div class="pb-metric-v ' + pctClass(item.main_inflow_yi) + '">' + (item.main_inflow_yi != null ? ((item.main_inflow_yi > 0 ? '+' : '') + item.main_inflow_yi.toFixed(2) + '亿') : '—') + '</div></div>' +
                    '<div class="pb-metric"><div class="pb-metric-l">5日主力净流</div><div class="pb-metric-v ' + pctClass(item.cf5_yi) + '">' + (item.cf5_yi != null ? ((item.cf5_yi > 0 ? '+' : '') + item.cf5_yi.toFixed(2) + '亿') : '—') + '</div></div>' +
                    settledMetrics +
                  '</div>' +
                  '<div style="font-size:13px;font-weight:700;color:#0f172a;margin:4px 0 8px">投票选手名单（按首选优先、近10日真实次日平均收益排序）</div>' +
                  '<div style="max-height:46vh;overflow:auto;border:1px solid #e2e8f0;border-radius:10px">' +
                    '<table class="pb-voter-tbl"><thead><tr><th>模型选手</th><th>流派</th><th>席位</th><th>近10日次日均(胜率)</th><th>选股硬规则</th></tr></thead><tbody>' + voterRows + '</tbody></table>' +
                  '</div>' +
                '</div>' +
              '</div>' +
            '</div>';

        var holder = document.createElement('div');
        holder.innerHTML = modalHtml;
        var mask = holder.firstChild;
        mask.addEventListener('click', function (ev) {
            if (ev.target === mask) { closeVoterModal(); return; }
            var btn = ev.target.closest('[data-pb-action]');
            if (!btn) return;
            var act = btn.getAttribute('data-pb-action');
            if (act === 'close-modal') closeVoterModal();
            else if (act === 'kline' && typeof root.openKlineModal === 'function') {
                closeVoterModal();
                root.openKlineModal(btn.getAttribute('data-pb-code'), btn.getAttribute('data-pb-name'));
            } else if (act === 'detail' && typeof root.openStockDetail === 'function') {
                closeVoterModal();
                root.openStockDetail(btn.getAttribute('data-pb-code'));
            }
        });
        document.body.appendChild(mask);
    }

    function closeVoterModal() {
        if (typeof document === 'undefined') return;
        var old = document.getElementById(MODAL_ID);
        if (old && old.parentNode) old.parentNode.removeChild(old);
    }

    function renderHtml(data) {
        var items = data.items || [];
        var top3 = items.slice(0, 3);
        var rest = items.slice(3);

        var dateOpts = (data.available_dates || []).map(function (d) {
            return '<option value="' + esc(d) + '"' + (d === data.trade_date ? ' selected' : '') + '>' + esc(d) + '</option>';
        }).join('');

        var settleChip = '';
        if (data.settled_summary) {
            var ss = data.settled_summary;
            settleChip = '<span class="pb-settle-chip">前三均次日 <b class="' + pctClass(ss.top3_avg_close_pct) + '">' + fmtPct(ss.top3_avg_close_pct) + '</b> · 前十均 <b class="' + pctClass(ss.top10_avg_close_pct) + '">' + fmtPct(ss.top10_avg_close_pct) + '</b> (冲高 ' + fmtPct(ss.top10_avg_high_pct) + ' · 胜率 ' + fmtNum(ss.top10_win_rate, '%', 0) + ')</span>';
        }
        var hotFallbackNote = data.hot_fallback ? '<span style="color:#b45309;font-size:12px;font-weight:600">（当前阶段无近10日正收益红榜选手，已自动回退显示全部选手）</span>' : '';

        var stylePills = '<button type="button" class="pb-style-pill' + (state.style === 'all' ? ' active' : '') + '" data-pb-style="all">全部8大流派 (144)</button>' +
            (data.styles || []).map(function (st) {
                var avgTxt = st.avg_next_pct != null ? (' <span class="' + pctClass(st.avg_next_pct) + '">' + fmtPct(st.avg_next_pct) + '</span>') : '';
                var dlt = st.momentum_delta_pct;
                var momTxt = (dlt != null && Math.abs(dlt) >= 0.25) ? (' <span style="font-size:10px;color:' + (dlt > 0 ? '#dc2626' : '#16a34a') + '">' + (dlt > 0 ? '↗' : '↘') + '</span>') : '';
                var tip = (st.desc || '') + (st.avg_next_5d_pct != null ? (' | 近5日次日均 ' + fmtPct(st.avg_next_5d_pct) + ' vs 近10日 ' + fmtPct(st.avg_next_pct)) : '');
                return '<button type="button" class="pb-style-pill' + (state.style === st.id ? ' active' : '') + '" data-pb-style="' + esc(st.id) + '" title="' + esc(tip) + '">' +
                    '<span class="pb-style-dot" style="background:' + esc(st.color) + '"></span>' +
                    esc(st.short) + avgTxt + momTxt + '</button>';
            }).join('');

        var podiumHtml = top3.length
            ? '<div class="pb-podium">' + top3.map(renderPodiumCard).join('') + '</div>'
            : '<div class="pb-list-card"><div class="pb-empty">当前筛选条件下暂无获选股票，可放宽流派或取消“剔除一字板”查看。</div></div>';

        var listHtml = '';
        if (rest.length) {
            listHtml = '<div class="pb-list-card">' +
                '<div class="pb-row pb-row-head"><div>排名</div><div>股票 / 行业</div><div class="pb-col-hide-sm">代码</div><div>次日收盘</div><div class="pb-col-hide-sm">次日最高</div><div class="pb-col-hide-sm">共识热度</div><div style="text-align:right">票数</div></div>' +
                rest.map(renderRow).join('') +
                '</div>';
        }

        // Rolling 10-day historical consensus verification strip
        var r10 = data.rolling_10d || {};
        var histCards = (r10.daily || []).map(function (d) {
            return '<div class="pb-hist-day" data-pb-jump-date="' + esc(d.signal_date) + '" title="点击查看 ' + esc(d.signal_date) + ' 完整人气票排行榜">' +
                '<div class="pb-hist-dtop"><span>信号 ' + esc(d.signal_date.slice(5)) + '</span><span>结 ' + esc(d.settle_date.slice(5)) + '</span></div>' +
                '<div class="pb-hist-dmain"><span>' + esc(d.top1_name) + '</span><span class="' + pctClass(d.top1_next_pct) + '">' + fmtPct(d.top1_next_pct) + '</span></div>' +
                '<div class="pb-hist-dsub">榜一 ' + d.top1_votes + '票 · 前三均 <b class="' + pctClass(d.top3_avg_next_pct) + '">' + fmtPct(d.top3_avg_next_pct) + '</b></div>' +
                '</div>';
        }).join('');

        var histSection = histCards ? (
            '<div class="pb-hist-card">' +
              '<div class="pb-hist-head">' +
                '<div class="pb-hist-title">📅 近 ' + (r10.sessions || 0) + ' 个交易日共识次日真实结算（点任意一天直接回看当日榜单）</div>' +
                '<div style="font-size:12.5px;color:#475569">榜一均次日 <b class="' + pctClass(r10.top1_avg_next_pct) + '">' + fmtPct(r10.top1_avg_next_pct) + '</b>（胜率 ' + fmtNum(r10.top1_win_rate, '%', 0) + '） · 前三均次日 <b class="' + pctClass(r10.top3_avg_next_pct) + '">' + fmtPct(r10.top3_avg_next_pct) + '</b>（胜率 ' + fmtNum(r10.top3_win_rate, '%', 0) + '）</div>' +
              '</div>' +
              '<div class="pb-hist-grid">' + histCards + '</div>' +
            '</div>'
        ) : '';

        return '' +
            '<div class="pb-wrap">' +
              '<div class="pb-head">' +
                '<div>' +
                  '<div class="pb-title-row"><span class="pb-accent-bar"></span><h2 class="pb-title">人气票排行榜</h2></div>' +
                  '<div class="pb-sub">' + esc(data.subtitle) + '</div>' +
                  '<div class="pb-settle-line"><span>' + esc(data.settlement_banner) + '</span>' + settleChip + hotFallbackNote + '</div>' +
                '</div>' +
                '<div class="pb-controls-right">' +
                  '<label class="pb-date-lbl" for="pbDateSelect">收盘日</label>' +
                  '<select id="pbDateSelect" class="pb-date-sel">' + dateOpts + '</select>' +
                  '<button type="button" class="pb-btn" data-pb-refresh="1">↻ 刷新</button>' +
                '</div>' +
              '</div>' +
              '<div class="pb-filter-bar">' +
                '<div class="pb-pill-group">' +
                  '<button type="button" class="pb-pill' + (state.scope === 'non688' ? ' active' : '') + '" data-pb-scope="non688">5万可买 · 非688</button>' +
                  '<button type="button" class="pb-pill' + (state.scope === 'mainboard' ? ' active' : '') + '" data-pb-scope="mainboard">纯主板 00/60</button>' +
                  '<button type="button" class="pb-pill' + (state.scope === 'all' ? ' active' : '') + '" data-pb-scope="all">全A含688</button>' +
                '</div>' +
                '<div class="pb-pill-group">' +
                  '<button type="button" class="pb-pill' + (state.contestants === 'all' ? ' active' : '') + '" data-pb-mode="all">全部 ' + data.total_contestants + ' 位模型选手</button>' +
                  '<button type="button" class="pb-pill hot' + (state.contestants === 'hot' ? ' active' : '') + '" data-pb-mode="hot">🔥 仅近10日红榜选手 (' + data.hot_contestants + '位)</button>' +
                  '<button type="button" class="pb-pill' + (state.exclude_yz ? ' active' : '') + '" data-pb-eyz="1">' + (state.exclude_yz ? '✓ 已剔除一字板' : '剔除一字死板') + '</button>' +
                '</div>' +
              '</div>' +
              '<div class="pb-style-strip">' + stylePills + '</div>' +
              podiumHtml +
              listHtml +
              histSection +
            '</div>';
    }

    function bindEvents(container) {
        if (!container || container._pbBound) return;
        container._pbBound = true;
        container.addEventListener('change', function (ev) {
            if (ev.target && ev.target.id === 'pbDateSelect') {
                state.date = ev.target.value;
                fetchAndRender(false);
            }
        });
        container.addEventListener('click', function (ev) {
            var t = ev.target;
            var scopeBtn = t.closest('[data-pb-scope]');
            if (scopeBtn) { state.scope = scopeBtn.getAttribute('data-pb-scope'); fetchAndRender(false); return; }
            var modeBtn = t.closest('[data-pb-mode]');
            if (modeBtn) { state.contestants = modeBtn.getAttribute('data-pb-mode'); fetchAndRender(false); return; }
            var eyzBtn = t.closest('[data-pb-eyz]');
            if (eyzBtn) { state.exclude_yz = !state.exclude_yz; fetchAndRender(false); return; }
            var styleBtn = t.closest('[data-pb-style]');
            if (styleBtn) { state.style = styleBtn.getAttribute('data-pb-style'); fetchAndRender(false); return; }
            var refBtn = t.closest('[data-pb-refresh]');
            if (refBtn) { fetchAndRender(true); return; }
            var jumpBtn = t.closest('[data-pb-jump-date]');
            if (jumpBtn) { state.date = jumpBtn.getAttribute('data-pb-jump-date'); fetchAndRender(false); return; }
            var stockCard = t.closest('[data-pb-code]');
            if (stockCard) { openVoterModal(stockCard.getAttribute('data-pb-code')); }
        });
    }

    async function fetchAndRender(force) {
        var c = state.container;
        if (!c) return;
        state.loading = true;
        if (!state.data) {
            c.innerHTML = '<div class="loading">正在聚合 144 位模型选手共识并核验次日真实结算…</div>';
        }
        var qs = new URLSearchParams();
        if (state.date) qs.set('date', state.date);
        qs.set('scope', state.scope);
        qs.set('contestants', state.contestants);
        qs.set('style', state.style);
        qs.set('exclude_yz', state.exclude_yz ? 'true' : 'false');
        if (force) qs.set('force', 'true');

        try {
            var url = '/api/market/popularity-board?' + qs.toString();
            var data;
            if (typeof root.fetchRawJsonWithTimeout === 'function') {
                data = await root.fetchRawJsonWithTimeout(url, 20000, { cache: 'no-store' });
            } else {
                var resp = await fetch(url, { cache: 'no-store' });
                if (!resp.ok) throw new Error('HTTP ' + resp.status);
                data = await resp.json();
            }
            state.data = data;
            state.date = data.trade_date || state.date;
            c.innerHTML = renderHtml(data);
            bindEvents(c);
            if (typeof state.statusFn === 'function') {
                state.statusFn('人气票排行榜已同步 · ' + data.trade_date + ' (' + data.active_contestants + '位选手)');
            }
        } catch (err) {
            c.innerHTML = '<div class="pb-wrap"><div class="pb-list-card"><div class="pb-empty">人气票排行榜加载失败：' + esc(err && err.message ? err.message : String(err)) + ' <br><br><button type="button" class="pb-btn" data-pb-refresh="1">重新加载</button></div></div></div>';
            bindEvents(c);
        } finally {
            state.loading = false;
        }
    }

    root.PopularityBoard = {
        load: function (dateStr, container, opts) {
            injectStyles();
            state.container = container;
            state.statusFn = opts && opts.status ? opts.status : null;
            if (dateStr && !state.date) state.date = String(dateStr).slice(0, 10);
            return fetchAndRender(false);
        },
        renderHtmlForTest: renderHtml,
        openVoterModal: openVoterModal,
        closeVoterModal: closeVoterModal
    };
})(typeof window !== 'undefined' ? window : globalThis);
