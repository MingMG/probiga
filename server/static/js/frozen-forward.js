(function () {
    'use strict';

    const labels = { NOT_STARTED:'等待首次结算', RUNNING:'正在核算', COMPLETE:'已结算', BLOCKED:'等待数据', FAILED:'本次核算失败' };
    const day = value => /^\d{4}-\d{2}-\d{2}$/.test(value) ? value : '';
    const link = date => '/?tab=frozen-forward' + (day(date) ? '&amp;trade_date=' + date : '');
    const valid = n => n !== null && n !== undefined && String(n).trim() !== '' && Number.isFinite(Number(n));
    const amount = (n, digits = 2) => valid(n) ? Number(n).toLocaleString('zh-CN', {
        minimumFractionDigits: digits, maximumFractionDigits: digits
    }) : '—';
    function profit(n, unit = '') {
        if (!valid(n)) return '—';
        const tone = n > 0 ? 'qr-up' : n < 0 ? 'qr-down' : '';
        return '<b class="' + tone + '">' + (n > 0 ? '+' : '') + amount(n) + unit + '</b>';
    }

    function table(title, headers, rows, cells, empty) {
        const head = '<section class="qr-panel"><div class="qr-panel-head"><h3>' + title + '</h3></div>';
        if (!rows.length) return head + '<p class="qr-run-note">' + empty + '</p></section>';
        return head + '<div class="qr-table-wrap" tabindex="0" aria-label="' + title + '"><table class="qr-table">' +
            '<thead><tr>' + headers.map(h => '<th scope="col">' + h + '</th>').join('') + '</tr></thead><tbody>' +
            rows.map(row => '<tr>' + cells(row).map(x => '<td>' + x + '</td>').join('') + '</tr>').join('') +
            '</tbody></table></div></section>';
    }

    function render(data, date, esc) {
        const done = data.status === 'COMPLETE';
        const problem = data.status === 'BLOCKED' || data.status === 'FAILED';
        if (!Object.hasOwn(labels, data.status) || (done && (
            !day(data.trade_date) || (date && date !== data.trade_date) ||
            ![data.equity, data.cash, data.daily_pnl, data.total_pnl, data.return_pct].every(valid) ||
            ![data.trades, data.positions, data.picks].every(Array.isArray)
        ))) throw new Error('账本日期或字段不完整');
        const asOf = date || day(data.trade_date);
        const latest = day(data.latest_date);
        const initial = valid(data.initial_cash) ? '初始资金 ' + amount(data.initial_cash, 0) + ' 元' : '';
        const metric = (name, value) => '<div><span>' + name + '</span><strong>' + value + '</strong></div>';
        const stock = row => (esc(row.name) || esc(row.code) || '—') +
            (row.name && row.code ? '<small>' + esc(row.code) + '</small>' : '');
        let html = '<div class="qmt-results"><div class="qr-heading"><div><h2>2027 冻结组合</h2>' +
            '<p>B 超短 · 平稳回踩 · 创业板 ETF（159915）</p>' +
            '<p>收盘后按当日行情模拟成交，独立记账。无盘中提示，不发送真实委托。</p></div>' +
            '<span class="qr-simulation">仅模拟 · 规则已冻结</span></div>' +
            '<div class="qr-toolbar"><button type="button" data-reload>刷新账本</button>' +
            (date ? '<a class="qr-button" href="' + link() + '">返回最新</a>' : '') +
            (latest && (!done || asOf !== latest) && latest !== date ?
                '<a class="qr-button" href="' + link(latest) + '">最近已结算 · ' + latest + '</a>' : '') +
            (problem ? '<a class="qr-button" href="/?tab=datasource">检查行情</a>' +
                '<a class="qr-button" href="/?tab=scheduler">查看调度</a>' : '') +
            '</div><section class="qr-hero"><div class="qr-hero-top"><h3>' +
            (asOf ? asOf + ' · ' : '') + labels[data.status] + '</h3><span>' + initial + '</span></div>';
        if (data.message) html += '<p class="qr-run-note" role="status">' + esc(data.message) + '</p>';
        if (done) {
            const nav = valid(data.initial_cash) && data.initial_cash > 0 ? '单位净值 ' + amount(data.equity / data.initial_cash, 4) : '';
            const exposure = data.equity > 0 ? '仓位 ' + amount(100 * (1 - data.cash / data.equity), 1) + '%' : '';
            html += '<p class="qr-run-note">' + [nav, exposure].filter(Boolean).join(' · ') + '</p>';
            html += '<div class="qr-metrics">' + metric('收盘总资产（元）', amount(data.equity)) +
                metric('当日净收益（元）', profit(data.daily_pnl)) + metric('累计净收益（元）', profit(data.total_pnl)) +
                metric('累计收益率', profit(data.return_pct, '%')) + '</div></section>';
            html += table('当日选股与处理', ['策略','证券','处理','原因'], data.picks,
                x => [esc(x.source), stock(x), esc(x.action), esc(x.reason)], '本交易日没有候选。');
            html += table('模拟买卖记录', ['时间','方向','证券','策略','数量','成交价','成交额','滑点及税费','平仓净利','原因'],
                data.trades, x => [esc(x.time), esc(x.side), stock(x), esc(x.source), amount(x.qty, 0), amount(x.price, 4),
                    amount(x.amount), amount(x.fees), profit(x.pnl), esc(x.reason)], '本交易日没有模拟成交。');
            html += table('收盘持仓 · 可用现金 ' + amount(data.cash) + ' 元',
                ['证券','策略','买入日期','数量','含费成本价','收盘价','浮动盈亏'], data.positions,
                x => [stock(x), esc(x.source), esc(x.buy_date), amount(x.qty, 0), amount(x.cost, 4),
                    amount(x.price, 3), profit(x.pnl)], '收盘时空仓。');
        } else {
            html += '<div class="qr-roster"><p>' + (day(data.first_date) ? '跟踪起点 ' + data.first_date + '。' : '') +
                '本期尚未结算。选股、成交、持仓和净收益将在结算后显示。</p></div></section>';
        }
        if (data.history && data.history.length) {
            html += table('每日账本 · 选择交易日查看明细', ['交易日','收盘总资产','当日净收益','累计净收益','买入笔数','卖出笔数'],
                data.history, x => ['<a href="' + link(x.date) + '">' + day(x.date) + '</a>', amount(x.equity),
                    profit(x.daily_pnl), profit(x.total_pnl), amount(x.buys, 0), amount(x.sells, 0)]);
        }
        return html + '<p class="qr-run-note">金额单位为元。每边按 0.5% 模拟滑点，另计适用税费。' +
            (data.version ? ' 规则版本 ' + esc(data.version) : '') +
            (data.updated_at ? ' · 更新于 ' + esc(data.updated_at) : '') + '</p></div>';
    }

    async function load(container, date, request, esc) {
        const token = {};
        container.forwardRequest = token;
        const url = '/api/frozen-forward' + (day(date) ? '?date=' + date : '');
        try {
            const data = await request(url, 12000, {cache:'no-store'});
            if (container.forwardRequest !== token) return;
            container.innerHTML = render(data, date, esc);
        } catch (err) {
            if (container.forwardRequest !== token) return;
            container.innerHTML = '<div class="qmt-results"><section class="qr-empty" role="alert">' +
                '<strong>冻结组合账本暂时无法读取</strong><p>请重新加载或查看调度记录，收益以完成结算的账本为准。</p>' +
                '<button type="button" data-reload class="qr-button">重新加载</button> ' +
                '<a href="/?tab=frozen-forward">返回最新</a> · <a href="/?tab=scheduler">查看调度</a>' +
                '<details><summary>技术详情</summary>' + esc(err.message) + '</details></section></div>';
            return {loadError:'冻结组合账本暂时无法读取'};
        } finally {
            if (container.forwardRequest === token) container.querySelector('[data-reload]').onclick = window.refreshAll;
        }
    }
    window.FrozenForward = {load:load};
})();
