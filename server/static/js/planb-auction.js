(function () {
    'use strict';
    const labels = {NOT_STARTED:'等待结算', COMPLETE:'已结算', BLOCKED:'暂停结算，等待核对'};
    const sides = [['filtered', 'A · 保留过滤'], ['unfiltered', 'B · 取消过滤']];
    const day = d => /^\d{4}-\d{2}-\d{2}$/.test(d) ? d : '';
    const link = d => '/?tab=planb-auction' + (day(d) ? '&amp;trade_date=' + d : '');
    const help = '<a class="qr-button" href="/?tab=datasource">检查行情</a> ' +
        '<a class="qr-button" href="/?tab=scheduler">查看调度</a>';
    const amount = (n, digits = 2) => Number.isFinite(n) ? n.toLocaleString('zh-CN', {
        minimumFractionDigits:digits, maximumFractionDigits:digits
    }) : '—';
    const pct = n => Number.isFinite(n) ? amount(n) + '%' : '—';
    function signed(n, percent = false) {
        if (!Number.isFinite(n)) return '—';
        return '<b class="' + (n > 0 ? 'qr-up' : n < 0 ? 'qr-down' : '') + '">' +
            (n > 0 ? '+' : '') + (percent ? pct(n) : amount(n)) + '</b>';
    }
    function table(title, headers, rows) {
        const body = '<div class="qr-table-wrap" tabindex="0" aria-label="' + title + '">' +
            '<table class="qr-table"><thead><tr>' + headers.map(h => '<th scope="col">' + h + '</th>').join('') +
            '</tr></thead><tbody>' + rows.map(row => '<tr>' + row.map(c => '<td>' + c + '</td>').join('') +
                '</tr>').join('') + '</tbody></table></div>';
        return '<section class="qr-panel"><div class="qr-panel-head"><h3>' + title + '</h3></div>' + body + '</section>';
    }

    function render(data, date, esc) {
        const done = data.status === 'COMPLETE';
        const latest = day(data.latest_date);
        const current = day(data.trade_date);
        if (!Object.hasOwn(labels, data.status) || (done && (!current || (date && date !== current)))) {
            throw new Error('账本状态或日期不符');
        }
        let html = '<div class="qmt-results"><div class="qr-heading"><div><h2>Plan B 竞价对照</h2>' +
            '<p>国内主线 · 两个账户独立记账，共用盘前候选。收盘后自动模拟结算，不发送真实委托。</p>' +
            '<p>A 要求全市场高开比例达到 50% 且低于 85%，B 不看这项比例。两边都要求个股开盘涨跌幅达到 −3.5% 且低于 4%。每边计 0.5% 滑点，另扣税费。</p>' +
            '</div><span class="qr-simulation">仅模拟 · 金额单位为元</span></div>' +
            '<div class="qr-toolbar"><button type="button" data-reload>刷新对照</button>' +
            (date ? '<a class="qr-button" href="' + link() + '">返回最新</a>' : '') +
            (latest && latest !== current && latest !== date ?
                '<a class="qr-button" href="' + link(latest) + '">最近已结算 · ' + latest + '</a>' : '') +
            (data.status === 'BLOCKED' ? help : '') + '</div>' +
            '<section class="qr-panel"><div class="qr-hero-top"><h3>' +
            [date || current, labels[data.status]].filter(Boolean).join(' · ') + '</h3>' +
            '<span>首个交易日 ' + (day(data.first_date) || '2027-01-04') +
            (Number.isFinite(data.initial_cash) ? ' · 每户起始资金 ' + amount(data.initial_cash, 0) + ' 元' : '') + '</span></div>';
        if (data.message) html += '<p class="qr-run-note" role="status">' + esc(data.message) + '</p>';
        if (!done) {
            html += '<p class="qr-run-note">本期结算后显示高开比例、选股、模拟成交、持仓和净收益。</p></section>';
        } else {
            const summary = sides.map(([key, label]) => {
                const v = data[key];
                if (!v || ![v.equity, v.cash, v.daily_pnl, v.total_pnl, v.return_pct, v.drawdown_pct].every(Number.isFinite)
                    || ![v.picks, v.trades, v.positions].every(Array.isArray)) throw new Error('账户数据不完整');
                return [label, amount(v.equity), signed(v.daily_pnl), signed(v.total_pnl),
                    signed(v.return_pct, true), pct(v.drawdown_pct), amount(v.cash)];
            });
            const diff = data.filtered.equity - data.unfiltered.equity;
            html += '<div class="qr-roster"><span>全市场高开比例 ' + pct(data.breadth) +
                '</span><span>累计净收益差额（A 减 B） ' + signed(diff) + ' 元</span></div></section>';
            html += table('两账对照', ['账户','总资产','当日净收益','累计净收益','累计收益率','最大回撤','可用现金'], summary);
            const rows = (key, cells, empty) => sides.flatMap(([k, label]) => data[k][key].length ?
                data[k][key].map(v => [label, ...cells(v)]) : [[label, empty]]);
            const stock = x => esc(x.name) + '<small>' + esc(x.code) + '</small>';
            html += table('当日预选与处理', ['账户','证券','开盘涨跌幅','处理','原因'],
                rows('picks', x => [stock(x), signed(x.gap_pct, true), esc(x.action), esc(x.reason)], '无候选'));
            html += table('模拟买卖记录', ['账户','证券','时间','方向','数量','成交价','交易成本','平仓净利','原因'],
                rows('trades', x => [stock(x), esc(x.time), esc(x.side), amount(x.qty, 0), amount(x.price, 4),
                    amount(x.fees), signed(x.pnl), esc(x.reason)], '无成交'));
            html += table('收盘持仓', ['账户','证券','买入日','数量','成本价','收盘价','浮动盈亏'],
                rows('positions', x => [stock(x), day(x.buy_date), amount(x.qty, 0), amount(x.cost, 4),
                    amount(x.price), signed(x.pnl)], '空仓'));
        }
        if (data.history && data.history.length) {
            html += table('逐日对照 · 点击日期查看明细', ['交易日','高开比例','数据来源','A 总资产','B 总资产','差额（A 减 B）'],
                data.history.map(x => {
                    if (!day(x.date) || !Number.isFinite(x.filtered) || !Number.isFinite(x.unfiltered)) {
                        throw new Error('历史对照数据不完整');
                    }
                    return ['<a href="' + link(x.date) + '">' + x.date + '</a>', pct(x.breadth), esc(x.source || '—'),
                        amount(x.filtered), amount(x.unfiltered), signed(x.filtered - x.unfiltered)];
                }));
        }
        return html + '</div>';
    }

    function renderDipPair(arms, env, esc) {
        const base = arms?.fixed8_vol90, capped = arms?.fixed8_vol90_fdcap;
        let html = '<section class="qr-panel"><div class="qr-panel-head"><h3>首阴成交占比对照</h3>' +
            '<span>两组均按固定池排名，主线门槛 8%，保留冰点，单股仓位上限 50%</span></div>' +
            '<p>常规股成交额较 20 日均额缩量超过 10% 时，两组都暂停首阴。均额含信号日。' +
            '低量组仅在沪深成交额低于 2.5 万亿元时，额外要求首阴个股成交占比低于 0.1%。主线和冰点不受此限制。</p>' +
            '<p>两组首阴单股上限 20%，目标往返总成本 0.25%，仍计最低佣金。原 8 组沿用原仓位和费用设置，比较过滤效果请看这两组的权益差。</p>';
        if (!arms) return html + '<p class="qr-run-note">结算后可查看两组权益差和首阴候选处理记录。</p></section>';
        const status = env.regular_ratio < 0.9 ? '两组暂停首阴' :
            env.turnover < 2.5e12 ? '低量组启用 0.1% 上限' : '两组均不限制成交占比';
        html += '<div class="qr-schedule" style="margin-top:14px">' +
            '<div><span>基础组权益（元）</span><strong>' + amount(base.equity) + '</strong></div>' +
            '<div><span>低量组权益（元）</span><strong>' + amount(capped.equity) + '</strong></div>' +
            '<div><span>低量组减基础组（元）</span><strong>' + signed(capped.paired_delta) + '</strong></div></div>' +
            '<div class="qr-roster"><span>沪深成交 ' + amount(env.turnover / 1e8) + ' 亿元</span>' +
            '<span>常规股成交额 / 20 日均额 ' + pct(env.regular_ratio * 100) + '</span><span>' + status + '</span></div>';
        const rows = [[base, '基础组'], [capped, '低量组']].flatMap(([arm, label]) =>
            arm.picks.filter(p => p.strategy === 'first_dip').map(p => [label, esc(p.name) + '<small>' + esc(p.code) + '</small>',
                Number.isFinite(p.stock_share_pct) ? amount(p.stock_share_pct, 4) + '%' : '—', esc(p.action), esc(p.reason)]));
        return rows.length ? html + '</section>' + table('两组首阴候选', ['分组','证券','个股成交占比','处理','原因'], rows)
            : html + '<p class="qr-run-note">当日无首阴候选。</p></section>';
    }

    function renderMatrix(mdata, date, esc) {
        const unavailable = '<div class="qmt-results"><section class="qr-empty" role="alert"><strong>前瞻对照暂不可用</strong>' +
            '<p>未收到完整的分组数据，请重新加载或检查调度。</p><a class="qr-button" href="' + link(date) + '">重新加载</a> ' +
            help + '</section></div>';
        if (!mdata || !Object.hasOwn(labels, mdata.status)) return unavailable;
        const done = mdata.status === 'COMPLETE';
        const specs = Array.isArray(mdata.arm_specs) ? mdata.arm_specs : [];
        if (!specs.length || specs.some(a => !a?.key)) return unavailable;
        const dayArms = done ? mdata.arm_results : null;
        const env = mdata.env || {};
        const paired = specs.some(a => a.key === 'fixed8_vol90_fdcap');
        const current = day(mdata.trade_date);
        if (done) {
            if (!current || (date && date !== current) || specs.some(a => !Number.isFinite(dayArms?.[a.key]?.equity))) return unavailable;
            if (paired && !mdata.no_signal) {
                const base = dayArms.fixed8_vol90, capped = dayArms.fixed8_vol90_fdcap;
                if (![env.turnover, env.regular_ratio, capped.paired_delta].every(Number.isFinite) ||
                    !Array.isArray(base?.picks) || !Array.isArray(capped.picks) ||
                    Math.abs(capped.equity - base.equity - capped.paired_delta) > 0.005) return unavailable;
            }
        }
        let html = '<div class="qmt-results" style="margin-top:18px"><div class="qr-heading"><div>' +
            '<h2>2027 前瞻并行对照矩阵（' + specs.length + ' 组纯模拟）</h2>' +
            '<p>比较主线资金门槛、排序和首阴入场条件。各组独立记账，不发送真实委托。</p>' +
            '</div><span class="qr-simulation">每组起始 ' + amount(mdata.initial_cash, 0) + ' 元</span></div>';
        html += '<section class="qr-panel"><div class="qr-hero-top"><h3>' +
            [current || day(mdata.latest_date) || day(mdata.first_date), labels[mdata.status]].filter(Boolean).join(' · ') +
            '</h3><span>已结算 ' + amount(mdata.settled_sessions, 0) + ' 个交易日 · 首个交易日 ' + day(mdata.first_date) + '</span></div>';
        if (mdata.message) html += '<p class="qr-run-note" role="status">' + esc(mdata.message) + '</p>';
        if (mdata.prepared && !date) {
            const p = mdata.prepared;
            html += '<p class="qr-run-note">已固定 ' + day(p.date) + ' 盘前候选，信号日 ' + day(p.env.signal) +
                '。沪深成交 ' + amount(p.env.turnover / 1e8) + ' 亿元，常规股成交额相对 20 日均额 ' +
                pct(p.env.regular_ratio * 100) + '。待竞价确认，尚未记入成交。</p>';
        }
        if (mdata.no_signal) html += '<div class="qr-toolbar">' + help + '</div>';
        if (mdata.status === 'BLOCKED') html += '<div class="qr-toolbar">' + help + '</div>';
        html += '</section>';
        if (paired && !mdata.no_signal) html += renderDipPair(dayArms, env, esc);
        if (dayArms) {
            const amtWy = Number.isFinite(env.amount_yi) ? (env.amount_yi / 10000).toFixed(2) + '万亿' : '—';
            const vs20 = Number.isFinite(env.amt_vs_20d_pct) ? ((env.amt_vs_20d_pct >= 0 ? '+' : '') + env.amt_vs_20d_pct.toFixed(1) + '%') : '—';
            const ma20 = env.ew_above_ma20 === true ? '站上20日线' : (env.ew_above_ma20 === false ? '破20日线' : '—');
            html += '<div class="qr-roster"><span>原分组信号日成交 ' + esc(amtWy) + '（较此前20日均 ' + esc(vs20) + '）</span>' +
                '<span>' + esc(ma20) + '</span><span>次日高开比例 ' + pct(mdata.breadth) + '</span></div>';
            const baseEq = dayArms.ml_base_8pct ? dayArms.ml_base_8pct.equity : NaN;
            const rows = specs.map(a => {
                const v = dayArms[a.key];
                const winRate = v.closed_count > 0 ? ((v.win_count / v.closed_count) * 100).toFixed(1) + '% (' + v.win_count + '/' + v.closed_count + ')' : '—';
                const diffBase = Number.isFinite(baseEq) && a.key !== 'ml_base_8pct' ? signed(v.equity - baseEq) : '基准';
                return ['<b>' + esc(a.label) + '</b><small style="display:block;color:#64748b">' + esc(a.group) + '</small>',
                    amount(v.equity), diffBase, signed(v.daily_pnl), signed(v.total_pnl),
                    signed(v.return_pct, true), pct(v.drawdown_pct), esc(winRate), amount(v.cash)];
            });
            html += table(specs.length + ' 组模拟净值对照', ['分组与口径', '总资产', '较基准差额（原小池）', '当日净利', '累计净利', '累计收益率', '最大回撤', '平仓胜率', '可用现金'], rows);
        } else {
            html += table('已登记并行对照分组', ['规则说明', '对照维度', '起始资金', '分组代码'],
                specs.map(a => [esc(a.label), esc(a.group), amount(mdata.initial_cash, 0), esc(a.key)]));
        }
        return html + '</div>';
    }

    async function load(container, date, request, esc) {
        const token = {};
        container.auctionRequest = token;
        try {
            const qs = day(date) ? '?date=' + date : '';
            const [data, mdata] = await Promise.all([
                request('/api/planb-auction' + qs, 12000, {cache:'no-store'}),
                request('/api/planb-forward-matrix' + qs, 12000, {cache:'no-store'}).catch(() => null),
            ]);
            if (container.auctionRequest === token) {
                container.innerHTML = render(data, date, esc) + renderMatrix(mdata, date, esc);
            }
        } catch (err) {
            if (container.auctionRequest !== token) return;
            container.innerHTML = '<div class="qmt-results"><section class="qr-empty" role="alert">' +
                '<strong>暂时无法读取两本模拟账</strong><p>请重新加载或检查调度，未核对完整前暂停展示收益。</p>' +
                '<button type="button" data-reload class="qr-button">重新加载</button> ' +
                '<a href="/?tab=planb-auction">返回最新</a> ' + help +
                '<details><summary>技术详情</summary>' + esc(err.message) + '</details></section></div>';
            return {loadError:'暂时无法读取竞价对照'};
        } finally {
            if (container.auctionRequest === token) container.querySelector('[data-reload]').onclick = window.refreshAll;
        }
    }
    window.PlanBAuction = {load};
})();
