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

    async function load(container, date, request, esc) {
        const token = {};
        container.auctionRequest = token;
        try {
            const data = await request('/api/planb-auction' + (day(date) ? '?date=' + date : ''), 12000, {cache:'no-store'});
            if (container.auctionRequest === token) container.innerHTML = render(data, date, esc);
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
