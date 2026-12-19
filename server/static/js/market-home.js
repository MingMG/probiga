/* Read-only market dashboard. Every observation keeps its source and date. */
(function (root) {
    'use strict';

    const indices = [
        ['000001.SH', '上证指数'], ['399001.SZ', '深证成指'], ['399006.SZ', '创业板指'],
        ['000680.SH', '科创综指'], ['000688.SH', '科创50'], ['000852.SH', '中证1000'], ['000300.SH', '沪深300']
    ];
    const rankings = [
        ['gainers', '涨幅榜', 'change_pct', '%'], ['losers', '跌幅榜', 'change_pct', '%'],
        ['amount', '成交额榜', 'amount', '亿'], ['turnover', '活跃换手', 'turnover_rate', '%']
    ];
    const heatModes = [
        ['change', '行情'], ['net_inflow', '资金净流入'], ['five_day_return', '5日涨幅榜']
    ];
    const homeSections = [
        ['信息和数据看板', [
            ['review', '盘前盘后', '同一交易日的收盘复盘、下一交易日早报与假设验证。', 'review'],
            ['quant-workbench', '量化工作台', '查看量化能力、运行证据与任务进度。', 'delivery'],
            ['trading-day', '今日看盘', '按交易阶段查看市场状态、观察条件与候选。'],
            ['research-radar', '研报与题材雷达', '汇总研报、新闻催化、题材强度和研究对象。'],
            ['news', '财经信息看板', '按来源查看快讯和重点新闻。'],
            ['notice', 'A股公告', '按日期查询市场公告和个股披露。'],
            ['market-context', '市场环境', '查看全市场广度、指数趋势、轮动与假设。', 'quotes'],
            ['monitor', '市场监控中心', '成交、涨跌分布、板块表现和市场证据。', 'monitor'],
            ['market-stage', '大盘与指数结构', '对照日、周、月阶段及其验证条件。', 'indices'],
            ['macro-release', '宏观经济原表', '核对国家统计局经济运行发布，分别展示当月与累计指标。'],
            ['global-context', '外围与大类资产', '按采集批次核对海外指数、期货、商品、汇率和行业ETF。'],
            ['global-futures', '全球期货监测', '查看当前期货与CFD报价，对照30分钟、1小时及更长窗口的实际分钟价。'],
            ['market-radar', '盘中异动雷达', '跟踪个股与板块异动，进入明细核对。'],
            ['intraday-alert', '实时盯盘与播报', '查看盘中事件、阶段观察与已保存播报。'],
            ['broad-etf-flow', '宽基ETF资金', '对照成交额、公开份额变化和金额估算。'],
            ['sentiment', '涨跌停与市场情绪', '查看市场情绪、连板反馈与风格变化。', 'ladder'],
            ['sector', '行业与板块热度', '对照行业行情、资金及近五日表现。', 'sectors', 'heat'],
            ['industry-breadth', '行业均线宽度', '逐只核验20或30日均线，比较行业内站上均线的比例。'],
            ['concept', '概念与行业', '查看概念、成分和多日热度。', 'concepts'],
            ['commentary', '股评监控', '跟踪公开市场观点与相关标的。']
        ]],
        ['选股专题', [
            ['daily-pool', '每日研究票池', '按交易日查看已保存的研究候选与排除信息。', 'delivery'],
            ['recommended', 'AI研究建议', '查看事件和量价研究、入选依据及风险条件。'],
            ['screen', '条件选股', '按趋势、放量、连板或龙虎榜等条件缩小范围。'],
            ['strong', '强势股研究', '查看强势股票及对应交易日的排名。'],
            ['period-drawdowns', '区间高点回撤', '在完整行情窗口的成交额前100样本中研究高点回撤与TMT行业。'],
            ['fused', '个股热榜', '交叉查看多源个股热度与市场表现。'],
            ['portfolio', '自选股跟踪', '集中查看自选股票、行情、资金和异动。'],
            ['stock-list', '全市场股票', '查询股票并打开个股行情与研究资料。', 'quotes']
        ]],
        ['策略跟踪', [
            ['alist', '龙虎榜与公开席位', '从每日披露清单进入单股公开席位明细。'],
            ['seat-observation', '公开席位交易观察', '追踪榜单披露、后续股价分布和共同上榜，核对成熟样本。'],
            ['trading-v3-candidates', '策略选股结果', '查看正式候选、确认条件和阻断理由。'],
            ['trading-v3-hypotheses', '策略与假设跟踪', '查阅持续跟踪的市场或策略假设。'],
            ['strategy-center', '策略研究与竞技', '对照策略版本、研究表现和正式资格。'],
            ['strategy-backtest', '策略回测', '按已有登记版本查看或运行可复算的回测。'],
            ['qmt-strategy-results', 'QMT每日模拟', '查看每日模拟结果和执行记录。'],
            ['weekly-strategy', '周度策略', '用完整收盘周的证据回顾市场变化。']
        ]],
        ['资料与运行', [
            ['ai-stock', '个股研究问答', '围绕个股行情、公告和研究问题提问。'],
            ['ai-general', '通用研究问答', '梳理市场、资料与研究方法。'],
            ['datasource', '数据获取监控', '核对数据来源、完成记录和真实缺口。'],
            ['engineering-acceptance', '工程验收', '查看发布版本、运行状态及验收证据。']
        ]]
    ];
    const deliveryStates = {
        SUCCESS: '阶段完成', RUNNING: '运行中', FAILED: '失败', BLOCKED: '受阻',
        DEGRADED: '部分可用', TIMEOUT: '超时', STOPPED: '已停止', SUPERSEDED: '已被替代'
    };
    const dailyStages = {
        stock_daily: '股票日线', qmt_stock_daily_canonical: '股票日线', stock_finance: '财务数据',
        target_turnover_snapshot: '换手率快照', qmt_membership_snapshot: '行业与板块成员',
        capital_flow_batch_fast: '股票资金流', notice_eastmoney: '东方财富公告',
        qmt_announcement_pit: '公告历史证据', qmt_announcement_premarket_prepare: '盘前公告准备',
        stock_notice: '公告', stock_minute: '分钟行情', score: '策略评分', stock_score: '策略评分',
        publish: '结果发布', stock_pool: '股票池', analysis_premarket_external: '盘前外围',
        analysis_upper_evidence_prepare: '涨停证据准备', analysis_fast: '盘后分析',
        strategy_governance_daily: '策略验证'
    };
    const stagePages = {
        stock_daily: 'stock-list', qmt_stock_daily_canonical: 'stock-list', stock_finance: 'datasource',
        target_turnover_snapshot: 'monitor', qmt_membership_snapshot: 'concept',
        capital_flow_batch_fast: 'monitor', notice_eastmoney: 'notice', stock_notice: 'notice',
        qmt_announcement_pit: 'datasource', qmt_announcement_premarket_prepare: 'datasource',
        stock_minute: 'datasource', analysis_upper_evidence_prepare: 'sentiment',
        analysis_fast: 'recommended', strategy_governance_daily: 'trading-v3-candidates',
        score: 'recommended', stock_score: 'recommended', publish: 'daily-pool', stock_pool: 'daily-pool'
    };
    const boardFields = {
        limit_ladder: '连板梯队', events: '异动事件', indices: '指数行情', distribution: '涨跌分布',
        'rankings.amount': '成交额榜', 'rankings.turnover': '活跃换手',
        'liquidity.volume_ratio5': '收盘日量比',
        'limit_ladder.limit_down_count': '跌停数据', 'limit_ladder.opened_limit_up_count': '炸板数据'
    };
    let active = null;

    function escape(value) {
        return String(value ?? '').replace(/[&<>"']/g, char => ({
            '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;'
        })[char]);
    }

    function number(value) {
        if (typeof value !== 'number' && (typeof value !== 'string' || !value.trim())) return null;
        const parsed = Number(value);
        return Number.isFinite(parsed) ? parsed : null;
    }

    function day(value) {
        const text = typeof value === 'string' ? value.slice(0, 10) : '';
        return /^\d{4}-\d{2}-\d{2}$/.test(text) ? text : '';
    }

    function observationLag(market, clock, requested) {
        if (market?.is_realtime !== true || market.trade_date !== requested || market.timezone !== 'Asia/Shanghai') return '';
        function timestamp(value) {
            if (typeof value !== 'string' || !/^\d{4}-\d{2}-\d{2}[ T]\d{2}:\d{2}/.test(value)) return NaN;
            const iso = value.replace(' ', 'T');
            return Date.parse(/(?:Z|[+-]\d{2}:\d{2})$/.test(iso) ? iso : iso + '+08:00');
        }
        if (day(market.data_time) !== requested || day(clock?.server_time) !== requested) return '';
        const seconds = Math.floor((timestamp(clock.server_time) - timestamp(market.data_time)) / 1000);
        return Number.isFinite(seconds) && seconds >= 0 ? ` · 延迟 ${seconds < 60 ? seconds + '秒' : Math.floor(seconds / 60) + '分钟'}` : '';
    }

    function rows(value) { return Array.isArray(value) ? value : []; }

    function metric(value, suffix = '', digits = 2) {
        const parsed = number(value);
        return parsed === null ? '—' : parsed.toLocaleString('zh-CN', {minimumFractionDigits: digits, maximumFractionDigits: digits}) + suffix;
    }

    function amount(value) {
        const parsed = number(value);
        return parsed === null || parsed < 0 ? '—' : metric(parsed / 100000000, '亿');
    }

    function tone(value) {
        const n = number(value);
        return n === null || n === 0 ? 'mh-neutral' : n > 0 ? 'mh-up' : 'mh-down';
    }

    function signed(value, unit = '%') {
        const n = number(value);
        return `<span class="${tone(n)}">${n !== null && n > 0 ? '+' : ''}${metric(n, unit)}</span>`;
    }

    function link(tab, text, view) {
        return `<button type="button" class="mh-link" data-mh-tab="${tab}"${view ? ` data-mh-view="${view}"` : ''}>${text}</button>`;
    }

    function stock(code, name) {
        return /^\d{6}$/.test(code || '')
            ? `<button type="button" class="mh-link mh-stock" data-mh-stock="${code}">${escape(name || code)}</button>`
            : escape(name || code || '—');
    }

    function eastmoneyExchangePrefix(code) {
        const c = String(code || '').trim().split('.')[0];
        if (/^(?:92|4|8)/.test(c)) return 'bj';
        if (/^[569]/.test(c)) return 'sh';
        return 'sz';
    }

    function eastmoneyStockUrl(code) {
        const c = String(code || '').trim().split('.')[0];
        return /^\d{6}$/.test(c) ? `https://quote.eastmoney.com/${eastmoneyExchangePrefix(c)}${c}.html#fullScreenChart` : '';
    }

    function eastmoneyLinkHtml(code, label = '东财 ↗') {
        const url = eastmoneyStockUrl(code);
        return url ? `<a class="mh-em-link" href="${escape(url)}" target="_blank" rel="noopener noreferrer">${escape(label)}</a>` : '';
    }

    function panel(title, meta, body, span = 'mh-quarter') {
        return `<section class="mh-panel ${span}${String(meta).includes('mh-observation-expired') ? ' mh-panel-stale' : ''}" data-mh-key="panel:${escape(title)}"><header class="mh-panel-head"><h3>${title}</h3><span class="mh-meta">${meta}</span></header>${body}</section>`;
    }

    function empty(text) { return `<p class="mh-empty">${escape(text)}</p>`; }

    function tile(name, value, foot, extra = '') {
        return `<article class="mh-tile ${extra}${String(foot).includes('mh-observation-expired') ? ' mh-tile-stale' : ''}" data-mh-key="tile:${escape(name)}"><span class="mh-tile-name">${name}</span><strong class="mh-tile-value">${value}</strong><small class="mh-meta">${foot}</small></article>`;
    }

    function marketObservation(payload, requested, fallback) {
        const date = day(payload?.trade_date);
        if (date < requested && day(fallback?.trade_date) === requested) {
            const newer = marketObservation(fallback, requested);
            if (newer?.breadth) return newer;
        }
        if (!date || !requested || date > requested || payload.error || payload.status === 'unavailable') return fallback ? marketObservation(fallback, requested) : null;
        const counts = [payload.up_count, payload.flat_count, payload.down_count, payload.total_count].map(number);
        const [up, flat, down, total] = counts;
        const valid = counts.every(count => Number.isInteger(count) && count >= 0) && total > 0 && up + flat + down === total;
        if (!valid && fallback) return marketObservation(fallback, requested);
        return {...payload, trade_date: date, breadth: valid ? {up, flat, down, total} : null};
    }

    function snapshotObservation(payload, requested) {
        return requested && day(payload?.trade_date) === requested && ['available', 'partial', 'stale'].includes(payload.status) ? payload : null;
    }

    function observationState(meta, clock) {
        if (!meta) return {};
        const source = meta.age_basis === 'observation' ? meta.observation_at : meta.source_at || meta.received_at;
        const parsed = Date.parse(source || '');
        const current = Date.parse(clock?.server_time || '');
        const age = Number.isFinite(parsed) && Number.isFinite(current)
            ? Math.max(0, Math.floor((current-parsed)/1000)) : meta.age_seconds;
        const local = new Date(current+8*3600000);
        const minute = local.getUTCHours()*60+local.getUTCMinutes();
        const lunch = Number.isFinite(current) && source?.slice(0,10) === local.toISOString().slice(0,10) && minute > 690 && minute < 780;
        const fixed = ['closed', 'reference'].includes(meta.state) || meta.state === 'paused' && lunch;
        const state = fixed ? meta.state : age > meta.expired_seconds ? 'expired' : age > meta.fresh_seconds ? 'delayed' : meta.last_error ? 'retained' : meta.state;
        return {state,age,source,fixed};
    }

    function observationBadge(meta, clock) {
        if (!meta) return '';
        const {state,age,source,fixed} = observationState(meta,clock);
        const names = {fresh:'新近观测',delayed:'数据延迟',expired:'已过期，保留参考',retained:'上次观测',paused:'午间暂停',closed:'收盘观测',reference:'历史参照'};
        const shortNames = {fresh:'新近',delayed:'延迟',expired:'过期',retained:'上次',paused:'午休',closed:'收盘',reference:'历史'};
        const basis = meta.age_basis === 'observation' ? '观察采样时间' : meta.age_basis === 'received' ? '接收时间' : '数据时间';
        const stamp = source ? source.replace('T',' ').slice(0,19) : '';
        const text = (names[state] || '观测状态待核验') + (stamp ? ` · ${basis} ${stamp}` : '') +
            (!fixed && Number.isFinite(age) ? ` · ${age}秒前` : '') + (meta.age_basis === 'received' ? ' · 源端更新时间未提供' : '') +
            (!fixed && meta.last_error ? ' · 本次采集失败' : '');
        const compactStamp = stamp ? (fixed ? stamp.slice(5, 16) : stamp.slice(11, 19)) : '';
        const compactText = (shortNames[state] || '观测') + (compactStamp ? ` ${compactStamp}` : '') +
            (!fixed && Number.isFinite(age) ? ` · ${age}s` : '') + (!fixed && meta.last_error ? ' · 失败' : '');
        return `<small class="mh-observation mh-observation-${escape(state)}" title="${escape(text)}"><span class="mh-obs-short">${escape(compactText)}</span><span class="mh-sr-only">${escape(text)}</span></small>`;
    }

    function nodeKey(node) {
        return node.nodeType === 1 ? node.getAttribute('data-mh-key') || node.id || null : null;
    }

    function patchNode(current, next) {
        if (current === next || current.isEqualNode(next)) return;
        if (current.nodeType !== next.nodeType || current.nodeName !== next.nodeName) {
            current.replaceWith(next);
            return;
        }
        if (current.nodeType !== 1 && current.nodeType !== 11) {
            current.nodeValue = next.nodeValue;
            return;
        }
        if (current === document.activeElement && current.nodeName === 'SELECT') return;
        if (current.nodeType === 1) {
            for (const name of current.getAttributeNames()) if (!next.hasAttribute(name)) current.removeAttribute(name);
            for (const name of next.getAttributeNames()) if (current.getAttribute(name) !== next.getAttribute(name)) current.setAttribute(name,next.getAttribute(name));
        }
        const keyed = new Map(Array.from(current.childNodes).filter(nodeKey).map(node => [nodeKey(node),node]));
        let cursor = current.firstChild;
        for (const child of Array.from(next.childNodes)) {
            const key = nodeKey(child);
            let match = key ? keyed.get(key) : cursor && !nodeKey(cursor) && cursor.nodeName === child.nodeName ? cursor : null;
            if (!match) {
                match = child.cloneNode(true);
                current.insertBefore(match,cursor);
            } else if (match !== cursor) current.insertBefore(match,cursor);
            patchNode(match,child);
            cursor = match.nextSibling;
        }
        while (cursor) { const following = cursor.nextSibling; cursor.remove(); cursor = following; }
    }

    function monthShift(month, offset) {
        const [year, index] = month.split('-').map(Number);
        return new Date(Date.UTC(year, index - 1 + offset, 1)).toISOString().slice(0, 7);
    }

    function dashboardFacts(state, requested, market, snapshot) {
        const reviewDates = new Set(rows(state.reviewDates?.dates).map(day).filter(Boolean));
        const delivery = day(state.delivery?.trade_date) === requested ? state.delivery.data : null;
        const receipt = delivery?.receipt;
        const deliveryStatus = state.delivery?.status;
        const receiptMatches = receipt?.schema === 'probiga.daily-delivery.v1' &&
            day(receipt.trade_date) === requested && receipt.status === deliveryStatus;
        const deliveryLabel = receiptMatches && deliveryStatus === 'PASS' ? '交付已验收' :
            receiptMatches && deliveryStatus === 'DEGRADED' ? '交付部分可用' :
            deliveryStatus === 'BLOCKED' ? '交付受阻' :
            deliveryStatus === 'RUNNING' ? '交付运行中' : '有交付记录';
        const trend = rows(state.trend?.indices).map(row => day(row.data_cutoff)).filter(date => date && date <= requested).sort().at(-1);
        const heatmap = day(state.heatmap?.trade_date) === requested ? state.heatmap : null;
        const boardStamp = snapshot?.as_of || market?.data_time || market?.trade_date;
        const ladder = day(snapshot?.limit_ladder?.trade_date) === requested ? snapshot.limit_ladder : null;
        const missing = rows(snapshot?.unavailable_fields).map(field =>
            Object.hasOwn(boardFields, field) ? boardFields[field] : null).filter(Boolean);
        if (snapshot?.turnover_coverage?.status === 'partial' && !missing.includes('活跃换手')) missing.push('活跃换手');
        const facts = {
            review: reviewDates.has(requested) ? ['有复盘记录', requested] : null,
            delivery: delivery?.session ? [deliveryLabel, delivery.session.updated_at] : null,
            quotes: boardStamp ? [
                !snapshot && market?.trade_date !== requested ? '历史行情' :
                    market?.freshness_status === 'stale' ? '行情已过期' : '有行情记录',
                boardStamp
            ] : null,
            monitor: snapshot ? [missing.length ? '待补：' + missing.join('、') :
                snapshot.status === 'partial' ? '部分市场指标待核验' : '有市场数据', boardStamp] : null,
            indices: trend ? ['指数截止', trend] : null,
            ladder: ladder ? ['有连板记录', ladder.trade_date] : null,
            sectors: rows(heatmap?.industry?.change?.rows).length ? ['有行业记录', requested] : null,
            concepts: rows(heatmap?.concept?.change?.rows).length ? ['有概念记录', requested] : null
        };
        return {facts, reviewDates, delivery};
    }

    function renderCalendar(requested, clock, reviewDates, month, reviewDatesState) {
        if (!month || !requested) return empty('观察日期待核验');
        const [year, index] = month.split('-').map(Number);
        const firstWeekday = (new Date(Date.UTC(year, index - 1, 1)).getUTCDay() + 6) % 7;
        const days = new Date(Date.UTC(year, index, 0)).getUTCDate();
        const end = day(clock?.today) || requested;
        const cells = Array.from({length: firstWeekday}, () => '<span aria-hidden="true"></span>');
        for (let n = 1; n <= days; n++) {
            const date = month + '-' + String(n).padStart(2, '0');
            const hasReview = reviewDates.has(date);
            cells.push(`<button type="button" data-mh-date="${date}" aria-label="${date}${hasReview ? '，有复盘记录' : ''}" aria-pressed="${date === requested}"${date > end ? ' disabled' : ''}>${n}${hasReview ? '<i aria-hidden="true"></i>' : ''}</button>`);
        }
        const legend = reviewDatesState === undefined ? '正在读取复盘记录' :
            reviewDatesState === null || reviewDatesState.warnings?.length ? '复盘日期索引未完整返回 · 金点为已返回的复盘记录' :
            '金点为有复盘记录 · 选择日期查看当日看板';
        return `<div class="mh-calendar-head"><h3>研究日历</h3><div>
            <button type="button" class="mh-hub-button" data-mh-month="-1" aria-label="上个月"${month <= '1900-01' ? ' disabled' : ''}>‹</button>
            <time datetime="${month}">${year}年${index}月</time>
            <button type="button" class="mh-hub-button" data-mh-month="1" aria-label="下个月"${month >= end.slice(0, 7) ? ' disabled' : ''}>›</button>
            </div></div><div class="mh-calendar-grid">
            ${['一','二','三','四','五','六','日'].map(name => `<span>${name}</span>`).join('')}${cells.join('')}
            </div><p class="mh-hub-meta">${legend}</p>`;
    }

    function renderTimeline(requested, market, snapshot, reviewDates, delivery, filter) {
        const items = [];
        if (snapshot || market?.trade_date === requested) {
            const count = number(snapshot?.sample_size ?? market?.breadth?.total);
            items.push({kind:'行情', tab:'monitor', stamp:snapshot?.as_of || market?.data_time || requested,
                text: (snapshot?.as_of_basis === 'exchange_close' ? '收盘行情' : '行情观测') + (count === null ? '' : ` · ${metric(count, '只', 0)}样本`)});
        }
        if (reviewDates.has(requested)) items.push({kind:'复盘', tab:'review', stamp:requested, text:'可查看所选日期的复盘记录'});
        for (const attempt of rows(delivery?.attempts)) {
            const label = deliveryStates[attempt.status];
            const stamp = attempt.finished_at || attempt.started_at;
            if (!label || !day(stamp)) continue;
            const stage = Object.hasOwn(dailyStages, attempt.stage_name) ? dailyStages[attempt.stage_name] : '其他交付阶段';
            const tab = Object.hasOwn(stagePages, attempt.stage_name) ? stagePages[attempt.stage_name] : 'scheduler';
            items.push({kind:'交付', tab, stamp, text:`${stage} · ${label}`, reason:attempt.error_code});
        }
        const visible = items.filter(item => filter === '全部' || filter === item.kind)
            .sort((left, right) => String(right.stamp).replace('T', ' ').localeCompare(String(left.stamp).replace('T', ' '))).slice(0, 10);
        return `<div class="mh-calendar-head"><h3>更新时间流</h3>
            <label><span class="sr-only">筛选更新类型</span><select data-mh-feed>
            ${['全部', '行情', '复盘', '交付'].map(kind => `<option${filter === kind ? ' selected' : ''}>${kind}</option>`).join('')}
            </select></label></div>
            ${visible.length ? `<ol class="mh-update-feed">${visible.map(item => `<li><button type="button" data-mh-tab="${item.tab}"${item.reason ? ` title="${escape(item.reason)}"` : ''}>
                <time datetime="${escape(String(item.stamp).replace(' ', 'T'))}">${escape(String(item.stamp).length >= 16 ?
                    item.stamp.slice(day(item.stamp) === requested ? 11 : 5, 16).replace('T', ' ') : day(item.stamp))}</time><span>${item.kind}</span><strong>${escape(item.text)}</strong></button></li>`).join('')}</ol>` :
            empty('所选日期暂无此类可核验记录')}`;
    }

    function renderHub(state, requested, clock, modes, market, snapshot) {
        const {facts, reviewDates, delivery} = dashboardFacts(state, requested, market, snapshot);
        const month = modes.month || requested.slice(0, 7);
        const sections = homeSections.map(([title, cards]) => `<section class="mh-hub-section">
            <h3>${title}</h3><div class="mh-hub-cards">${cards.map(([tab, name, description, key, view]) => {
                const fact = facts[key];
                return `<article class="mh-hub-card">
                    <h4>${name}</h4><p>${description}</p>
                    <footer>${fact ? `<span class="mh-card-state"><strong>${escape(fact[0])}</strong><small>${escape(String(fact[1] || '').replace('T', ' ').slice(0, 16))}</small></span>` : ''}
                    <button type="button" class="mh-hub-button" data-mh-tab="${tab}"${view ? ` data-mh-view="${view}"` : ''} aria-label="打开${name}">打开 <span aria-hidden="true">↗</span></button></footer>
                    </article>`;
            }).join('')}</div></section>`).join('');
        return `<section class="mh-hub" aria-label="A股大看板">
            <header class="mh-hub-head"><div><h2>A股大看板</h2><p>观察日期 <time>${escape(requested || '待核验')}</time></p></div>
            <div><button type="button" class="mh-hub-button" data-mh-tab="market-overview">行情概览新页（含策略池与持仓） ↗</button>
            <button type="button" class="mh-hub-button" data-mh-observation>行情概览 ↓</button>
            <button type="button" class="mh-hub-button" data-mh-refresh>检查更新</button></div></header>
            <div class="mh-hub-top"><div class="mh-hub-panel">${renderTimeline(requested, market, snapshot, reviewDates, delivery, modes.feed || '全部')}</div>
            <div class="mh-hub-panel">${renderCalendar(requested, clock, reviewDates, month, state.reviewDates)}</div></div>${sections}</section>`;
    }

    function freshestIndex(code, requested, market, trend, snapshot) {
        const identity = code.split('.')[0];
        const sources = rows(snapshot?.indices).filter(item => String(item.index_code || '').split('.')[0] === identity);
        for (const item of rows(trend?.indices)) {
            if (item.index_code !== identity || item.source_status === 'missing') continue;
            sources.push({price: item.periods?.daily?.metrics?.close, trade_date: item.data_cutoff,
                source: trend.source?.table || '日线行情', data_time: item.data_cutoff});
        }
        return sources.filter(item => day(item.trade_date) && day(item.trade_date) <= requested && number(item.price) > 0)
            .sort((a, b) => indexStamp(b).localeCompare(indexStamp(a)))[0];
    }

    function indexStamp(row) { return String(row.as_of || row.data_time || row.trade_date).replace('T', ' '); }

    function renderIndexStrip(requested, market, trend, snapshot, clock) {
        return '<div class="mh-tape">' + indices.map(([code, name]) => {
            const row = freshestIndex(code, requested, market, trend, snapshot);
            const stampText = row ? indexStamp(row) + ' · ' + (row.source || '来源待核验') : '';
            const foot = row
                ? `<div class="mh-index-spark-row">${rowSparkSlot(code, row.trade_date || requested, row.change_pct)}</div>` +
                  `<div class="mh-index-sub"><span>${code}</span><span title="${escape(stampText)}">${escape(day(row.trade_date))}${row.evidence_mode === 'LIVE_OBSERVATION' ? ' ' + escape(indexStamp(row).slice(11, 19)) : ''}${row.retained_observation ? ' · 上次观测' : day(row.trade_date) < requested ? ' · 历史' : ''}</span></div>`
                : `<div class="mh-index-sub"><span>${code}</span><span>行情待核验</span></div>`;
            return tile(name, `<span class="mh-tile-change">${signed(row?.change_pct)}</span><span class="${tone(row?.change_pct)}">${metric(row?.price)}</span>`, foot+observationBadge(row?.observation,clock), 'mh-index-tile');
        }).join('') + '</div>';
    }

    function observationMeta(market, clock) {
        return market ? `${escape(market.trade_date)} · ${escape(market.data_source || '来源待核验')}${market.scope_label ? ' · ' + escape(market.scope_label) : ''}${observationBadge(market.observation,clock)}` : '证据待核验';
    }

    function snapshotMeta(snapshot, clock) {
        if (!snapshot) return '证据待核验';
        const kind = {qmt_snapshot: '盘中样本', exchange_close: '收盘样本', public_index_snapshot: '盘中指数', public_stock_ranking: '盘中排名'}[snapshot.as_of_basis];
        return `${kind ? kind + ' · ' : ''}${escape(snapshot.as_of || snapshot.trade_date)} · ${escape(snapshot.source || '来源待核验')}${observationBadge(snapshot.observation,clock)}`;
    }

    function pair(a, b, af = '', bf = '', digits = 0) {
        return `<span class="mh-up">${metric(a, af, digits)}</span><span class="mh-muted"> / </span><span class="mh-down">${metric(b, bf, digits)}</span>`;
    }

    function renderMetrics(market, snapshot, liveLiquidity, requested, clock) {
        const breadth = market?.breadth;
        const strong = snapshot?.strong || {};
        const limits = snapshot?.limit_ladder;
        const hasLiveLiquidity = snapshot?.as_of_basis !== 'exchange_close' && ['available','stale'].includes(liveLiquidity?.status) && liveLiquidity.trade_date === requested;
        const liquidity = hasLiveLiquidity ? liveLiquidity : snapshot?.liquidity;
        const ratio = hasLiveLiquidity ? liquidity.volume_ratio_median : liquidity?.volume_ratio5;
        const limitMeta = limits ? [limits.scope, limits.source].filter(Boolean).map(escape).join(' · ')+observationBadge(limits.observation,clock) : '涨跌停证据待核验';
        const count = breadth ? `<span class="mh-up">${metric(breadth.up, '', 0)}</span><span class="mh-muted"> / ${metric(breadth.flat, '', 0)} / </span><span class="mh-down">${metric(breadth.down, '', 0)}</span>` : '—';
        return '<div class="mh-metrics">' +
            tile('个股涨 / 平 / 跌', count, breadth ? `上涨占比 ${metric(100 * breadth.up / breadth.total, '%', 1)} · ${observationMeta(market,clock)}` : '涨跌家数待核验') +
            tile('强势 / 弱势', pair(strong.up_3pct, strong.down_3pct), number(strong.up_3pct) !== null || number(strong.down_3pct) !== null ? `涨跌幅达到 ±3% · ${snapshotMeta(snapshot,clock)}` : '涨跌幅分布待核验') +
            tile('涨停 / 跌停', pair(limits?.limit_up_count, limits?.limit_down_count), limitMeta) +
            tile('最高连板', metric(limits?.max_streak, '板', 0), limits ? limitMeta : '连板证据待核验') +
            tile('成交额', amount(market?.total_amount), observationMeta(market,clock)) +
            tile(hasLiveLiquidity ? '换手中位 / 盘中量比中位' : '换手中位 / 收盘日量比', metric(liquidity?.turnover_median_pct, '%') + ' / ' + metric(ratio, '倍'),
                liquidity ? `换手 ${metric(liquidity.turnover_sample_count, '只', 0)} · ${hasLiveLiquidity ? '量比' : '日量比同样本'} ${metric(liquidity.volume_sample_count, '只', 0)} · ` +
                    (hasLiveLiquidity ? `${escape(liquidity.definition)} · 源报价 ${escape(liquidity.source_time_min || liquidity.as_of)} ～ ${escape(liquidity.source_time_max || liquidity.as_of)}${observationBadge(liquidity.observation,clock)}` : '较前5个完整交易日均量') : '换手和量比数据待核验') + '</div>';
    }

    function renderBreadth(market, snapshot, clock) {
        const b = market?.breadth;
        const observed = rows(snapshot?.distribution).filter(item => Number.isInteger(item.count) && item.count >= 0 && typeof item.label === 'string').map(item => ({
            ...item, direction: item.key === 'flat' ? '' : typeof item.upper === 'number' && item.upper <= 0 ? 'down' : typeof item.lower === 'number' && item.lower >= 0 ? 'up' : ''
        }));
        if (!b && !observed.length) return panel('涨跌分布 / 广度', '样本待核验', empty('暂无可用涨跌分布'));
        const bins = observed.length ? observed : [{label: '下跌', count: b.down, direction: 'down'}, {label: '持平', count: b.flat}, {label: '上涨', count: b.up, direction: 'up'}];
        const max = Math.max(1, ...bins.map(item => item.count));
        const color = {up: 'mh-up', down: 'mh-down'};
        const plot = '<div class="mh-spark" aria-label="涨跌样本分布">' + bins.map(item =>
            `<div><strong>${metric(item.count, '', 0)}</strong><i class="${color[item.direction] || 'mh-neutral'}" style="--mh-height:${100 * item.count / max}%"></i><span>${escape(item.label)}</span></div>`).join('') + '</div>';
        const marketMeta = b ? `${metric(b.total, '只', 0)} · ${observationMeta(market,clock)}` : '';
        const sampleMeta = observed.length ? `分布样本 ${metric(snapshot.sample_size, '只', 0)} · ${snapshotMeta(snapshot,clock)}` : '';
        const bar = b ? '<div class="mh-breadth-bar" aria-hidden="true">' + [[b.down, 'mh-down'], [b.flat, 'mh-neutral'], [b.up, 'mh-up']].map(([count, cls]) =>
            `<span class="mh-breadth-part ${cls}" style="width:${100 * count / b.total}%"></span>`).join('') + '</div>' +
            `<div class="mh-meta">跌 ${metric(b.down, '', 0)} · 平 ${metric(b.flat, '', 0)} · 涨 ${metric(b.up, '', 0)}${sampleMeta ? ' · ' + marketMeta : ''}</div>` : '';
        return panel('涨跌分布 / 广度', sampleMeta || marketMeta, plot + bar);
    }

    function stat(label, value) { return `<div><span class="mh-meta">${label}</span><strong>${value}</strong></div>`; }

    function renderEmotion(market, clock) {
        const b = market?.breadth;
        const percentile = number(market?.heat_percentile);
        if (!b) return panel('情绪观察', '广度证据', empty('市场情绪观察待核验'));
        return panel('情绪观察', observationMeta(market,clock),
            `<div class="mh-section-label">${escape(market.heat_status || '涨跌广度')}</div><div class="mh-stat-grid">` +
            stat('上涨占比', metric(100 * b.up / b.total, '%', 1)) +
            stat('历史广度分位', percentile !== null ? 'P' + metric(percentile, '', 0) : '—') +
            stat('较可比交易日', signed(market.breadth_change_pp, '个百分点')) + '</div>' +
            `<p class="mh-meta">${escape(market.heat_percentile_method || '分位使用已发布的可比历史样本')} · ${metric(market.heat_percentile_sample_count, '日', 0)}</p>`);
    }

    function renderTrend(trend, market, snapshot, requested, clock) {
        const index = rows(trend?.indices).find(item => item.index_code === '000300' && day(item.data_cutoff) && day(item.data_cutoff) <= requested);
        const measures = index?.periods?.daily?.metrics;
        const title = index ? `沪深300 · ${escape(index.data_cutoff)}` : '指数证据待核验';
        return '<div class="mh-stack mh-quarter">' +
            panel('趋势强度', title, measures ? '<div class="mh-stat-grid">' +
                stat('指数点位', metric(measures.close)) + stat('SMA20', metric(measures.sma20)) + stat('SMA60', metric(measures.sma60)) +
                stat('SMA20近5根斜率', signed(measures.sma20_slope_5_pct)) + '</div>' : empty('暂无可核验的指数日线趋势')) +
            panel('实用监控', observationMeta(market,clock), '<div class="mh-stat-grid">' +
                stat('涨停开板样本', metric(snapshot?.limit_ladder?.opened_limit_up_count, '只', 0)) +
                stat('小盘代码样本', metric(market?.board_sample?.count, '只', 0)) +
                stat('小盘样本平均涨跌', signed(market?.board_sample?.change)) + '</div>') + '</div>';
    }

    function renderLadder(snapshot, clock) {
        const notes = snapshot?.limit_ladder || {};
        const exact = day(notes.trade_date) && day(notes.trade_date) === day(snapshot?.trade_date) && notes.source;
        const ladder = exact
            ? rows(notes.rows).filter(item => Number.isInteger(item.streak) && item.streak > 0 && Number.isInteger(item.count) && item.count > 0)
            : [];
        const streakMembers = notes.streak_members && typeof notes.streak_members === 'object' ? notes.streak_members : {};
        const max = Math.max(1, ...ladder.map(item => item.count));
        const meta = exact ? [notes.trade_date, notes.scope, notes.source].filter(Boolean).map(escape).join(' · ')+observationBadge(notes.observation,clock) : snapshotMeta(snapshot,clock);
        const captured = exact && notes.available_at ? `证据可用 ${escape(notes.available_at)} · ` : '';
        const tradeDate = day(notes.trade_date) || day(snapshot?.trade_date) || '';
        const listHtml = ladder.slice(0, 8).map((item, idx) => {
            const rawMembers = rows(streakMembers[String(item.streak)]);
            const fallbackNames = !rawMembers.length ? rows(item.stocks).map(name => ({stock_code: '', short_name: name})) : [];
            const members = rawMembers.length ? rawMembers : fallbackNames;
            const memberListHtml = members.length ? '<div class="mh-ladder-members">' + members.slice(0, 24).map(m => {
                const mc = String(m.stock_code || '').trim();
                const mn = String(m.short_name || mc).trim();
                if (!/^\d{6}$/.test(mc)) return `<span class="mh-ladder-chip">${escape(mn)}</span>`;
                return `<div class="mh-ladder-stock" data-mh-key="ladder:${escape(mc)}">` +
                    `${stock(mc, mn)}${rowSparkSlot(mc, tradeDate)}${eastmoneyLinkHtml(mc)}` +
                    `</div>`;
            }).join('') + '</div>' : '';
            const memberBlock = members.length
                ? (item.streak >= 2 && members.length <= 8
                    ? memberListHtml
                    : `<details class="mh-ladder-details"${idx === 0 && members.length <= 10 ? ' open' : ''}><summary>查看 ${item.streak}板 个股（${members.length} 只 · 折线/东财）</summary>${memberListHtml}</details>`)
                : '';
            return `<div class="mh-ladder-group"><div class="mh-row"><b>${item.streak}板</b><span class="mh-breadth-bar" aria-hidden="true"><span class="mh-breadth-part mh-up" style="width:${100 * item.count / max}%"></span></span><span>${item.count}只</span></div>${memberBlock}</div>`;
        }).join('');
        return panel('涨停梯队', meta, (ladder.length ? '<div class="mh-list">' + listHtml + '</div>' :
            empty(exact && notes.count === 0 ? '东财收录样本为 0 只' : '暂无可核验的连续涨停梯队')) + `<p class="mh-meta">${captured}封板率 ${metric(ladder.length ? notes.seal_rate_pct : null, '%', 1)} · ${link('intraday-alert', '查看盘中播报')}</p>`);
    }

    function heatValue(value, mode) {
        const sign = value > 0 ? '+' : '';
        if (mode !== 'net_inflow') return sign + metric(value, '%');
        const magnitude = Math.abs(value);
        if (magnitude >= 100000000) return sign + metric(value / 100000000, '亿');
        if (magnitude >= 10000) return sign + metric(value / 10000, '万');
        return sign + metric(value, '元');
    }

    const sparkCache = new Map();
    const sparkPending = new Set();

    function sparkSvgInner(item, code) {
        const samples = rows(item?.points).map(number).filter(v => v !== null);
        if (samples.length < 2) return '';
        const pre = number(item?.pre_close);
        const lo = pre && item?.kind === 'intraday' ? Math.min(pre, ...samples) : Math.min(...samples);
        const hi = pre && item?.kind === 'intraday' ? Math.max(pre, ...samples) : Math.max(...samples);
        const span = hi - lo;
        const pts = samples.map((v, i) =>
            `${(i * 100 / (samples.length - 1)).toFixed(1)},${(span > 1e-9 ? 18 - 16 * (v - lo) / span : 10).toFixed(1)}`
        ).join(' ');
        const base = pre && item?.kind === 'intraday'
            ? `<line x1="0" y1="${(span > 1e-9 ? 18 - 16 * (pre - lo) / span : 10).toFixed(1)}" x2="100" y2="${(span > 1e-9 ? 18 - 16 * (pre - lo) / span : 10).toFixed(1)}"></line>`
            : '';
        return `<svg viewBox="0 0 100 20" preserveAspectRatio="none" aria-hidden="true">${base}<polyline points="${pts}"></polyline></svg>`;
    }

    function rowSparkSlot(code, tradeDate, changePct = null) {
        const norm = String(code || '').trim().toUpperCase();
        if (!/^\d{6}(?:\.(?:SH|SZ))?$/.test(norm)) return '<span></span>';
        const td = day(tradeDate) || '';
        const cached = sparkCache.get(`${td}|${norm}`);
        const cls = cached ? tone(changePct !== null && changePct !== undefined ? changePct : cached.change_pct) : (changePct !== null && changePct !== undefined ? tone(changePct) : 'mh-neutral');
        const inner = cached ? sparkSvgInner(cached, norm) : '';
        return `<span class="mh-row-spark ${cls}" data-mh-spark="${escape(norm)}" data-mh-spark-date="${escape(td)}">${inner}</span>`;
    }

    function heatSeries(values, label) {
        const samples = rows(values);
        if (samples.length < 2 || samples.length > 60) return '';
        const series = samples.map(number);
        if (series.some(value => value === null)) return '';
        const min = Math.min(...series);
        const span = Math.max(...series) - min;
        if (!Number.isFinite(span)) return '';
        const points = series.map((value, i) =>
            `${(i * 100 / (series.length - 1)).toFixed(2)},${(span ? 19 - 18 * (value - min) / span : 10).toFixed(2)}`
        ).join(' ');
        const caption = typeof label === 'string' && label.trim() ? `<small>${escape(label)}</small>` : '';
        return `<div class="mh-heat-trend">${caption}<svg class="mh-heat-series" viewBox="0 0 100 20" preserveAspectRatio="none" aria-hidden="true" focusable="false"><polyline points="${points}"></polyline></svg></div>`;
    }

    function renderSector(kind, title, payload, requested, mode, clock) {
        const label = heatModes.find(([key]) => key === mode)[1];
        const exact = requested && payload?.requested_date === requested && payload.trade_date === requested;
        const metricResult = exact ? payload[kind]?.[mode] : null;
        const sample = metricResult?.status === 'available'
            ? rows(metricResult.rows).filter(item => typeof item?.name === 'string' && item.name.trim() && number(item.value) !== null).slice(0, 24)
            : [];
        const max = Math.max(0, ...sample.map(item => Math.abs(number(item.value))));
        const controls = `<div class="mh-heat-modes" role="group" aria-label="${title}指标">` + heatModes.map(([key, text]) =>
            `<button type="button" aria-pressed="${mode === key}" aria-controls="mh-heatmap-${kind}" data-mh-heat-mode="${kind}:${key}">${text}</button>`
        ).join('') + '</div>';
        const plot = sample.length ? `<ul class="mh-heat-grid" aria-label="${title}${label}热力图">` + sample.map(item => {
            const value = number(item.value) || 0;
            const fill = max && value !== 0 ? Math.round(12 + 26 * (Math.abs(value) / max)) : 0;
            const source = escape(item.source || '来源待核验');
            return `<li class="mh-heat-cell ${tone(value)}" style="--mh-heat-fill:${fill}%"><button type="button" class="mh-link mh-heat-name" data-mh-board-name="${escape(item.name)}" title="点击查看 ${escape(item.name)} 成分股与折线" data-mh-board="${kind}" data-mh-board-code="${escape(item.code)}">${escape(item.name)} <span class="mh-heat-arrow" aria-hidden="true">›</span></button>` +
                `<strong>${heatValue(value, mode)}</strong>${heatSeries(item.series, item.series_label)}<small class="mh-heat-source">${source}</small></li>`;
        }).join('') + '</ul>' : empty(payload === undefined && requested ? '正在加载板块热力图…' : `所选交易日暂无可核验的${label}数据`);
        const stamp = metricResult?.as_of ? ` · 数据时间 ${metricResult.as_of}` : '';
        const noteText = (metricResult?.retained_observation ? '上次观测 · ' : '') + (metricResult?.note || '');
        const note = noteText || stamp ? `<p class="mh-meta mh-heat-note">${escape(noteText + stamp)} · 点击板块看个股/东财</p>` : '';
        return panel(title, escape(exact ? requested : '证据待核验')+observationBadge(metricResult?.observation,clock), controls +
            `<div id="mh-heatmap-${kind}">${plot}${note}</div>` +
            (kind === 'concept' ? link('concept', '查看概念详情', mode === 'five_day_return' ? 'c5' : 'c0') :
                link('sector', '查看行业热度矩阵', 'heat')), 'mh-third');
    }

    function openBoardDetail(container, payload, tradeDate, kind, mode, code, boardName = '', helpers = {}) {
        if (payload?.trade_date !== tradeDate || payload?.requested_date !== tradeDate) return;
        const item = rows(payload[kind]?.[mode]?.rows).find(row => String(row.code) === code || (boardName && String(row.name) === boardName));
        if (!item) return;
        const sameBoard = heatModes.flatMap(([metricKey, title]) => {
            const match = rows(payload[kind]?.[metricKey]?.rows).find(row => String(row.code) === String(item.code) || String(row.name) === String(item.name));
            if (!match || number(match.value) === null) return [];
            const observation = payload[kind][metricKey];
            return [`<div class="mh-row"><span>${title}<small class="mh-meta">${escape(match.source || '')}</small><small class="mh-meta">${escape(observation.as_of || '')}${observation.retained_observation ? ' · 上次观测' : ''}</small></span>
                <strong class="${tone(match.value)}">${heatValue(match.value, metricKey)}</strong></div>`];
        });
        const dialog = document.createElement('dialog');
        dialog.className = 'mh-board-detail market-home';
        const bkCode = [item.code, ...heatModes.map(([metricKey]) =>
            rows(payload[kind]?.[metricKey]?.rows).find(row => String(row.code) === String(item.code) || String(row.name) === String(item.name))?.code
        )].find(c => /^BK\d{4,8}$/.test(String(c || '')));
        const bkHref = bkCode
            ? `<a class="mh-em-link" href="https://quote.eastmoney.com/bk/90.${escape(bkCode)}.html" target="_blank" rel="noopener noreferrer">东财板块 ↗</a>`
            : '';
        dialog.innerHTML = `<header class="mh-panel-head"><div><h3 id="mh-board-title">${escape(item.name)}</h3>
            <p class="mh-meta">${kind === 'industry' ? '行业' : '概念'} · <time>${escape(tradeDate)}</time> · 点击个股看详情或跳转东财 ${bkHref}</p></div>
            <form method="dialog"><button class="mh-retry" autofocus>关闭</button></form></header>
            <div class="mh-list">${sameBoard.join('')}</div>${heatSeries(item.series, item.series_label)}` +
            `<section class="mh-board-members-sec"><h4>板块成分股（${escape(tradeDate)}）</h4>` +
            `<div class="mh-board-members" data-mh-board-members><p class="mh-meta">正在读取成分股、走势折线与东财链接…</p></div></section>`;
        dialog.setAttribute('aria-labelledby', 'mh-board-title');
        dialog.addEventListener('click', ev => {
            const stockBtn = ev.target.closest('button[data-mh-stock]');
            if (stockBtn) {
                const sc = stockBtn.dataset.mhStock;
                dialog.close();
                helpers.onStock?.(sc);
            }
        });
        dialog.addEventListener('close', () => dialog.remove(), {once:true});
        container.appendChild(dialog);
        dialog.showModal();

        const box = dialog.querySelector('[data-mh-board-members]');
        const url = `/api/monitor/sector-members?kind=${encodeURIComponent(kind)}&code=${encodeURIComponent(item.code || '')}&name=${encodeURIComponent(item.name || '')}&date=${encodeURIComponent(tradeDate)}&limit=30`;
        const doFetch = typeof helpers.request === 'function'
            ? helpers.request(url, 12000, {cache: 'no-store'})
            : (typeof root.fetch === 'function' ? root.fetch(url, {cache: 'no-store'}).then(r => r.ok ? r.json() : Promise.reject(new Error('HTTP ' + r.status))) : Promise.resolve(null));
        Promise.resolve(doFetch).then(res => {
            if (!dialog.isConnected || !box) return;
            const list = rows(res?.members);
            if (!list.length) {
                box.innerHTML = empty('当前板块暂无已收录的成分股映射（可点击上方切换“概念详情/行业矩阵”查看）');
                return;
            }
            box.innerHTML = `<p class="mh-meta">共 ${metric(res.total || list.length, '只', 0)}（展示前 ${list.length} 只 · 来源 ${escape(res.membership_source || '板块目录')}）</p>` +
                '<div class="mh-list mh-board-member-list">' + list.map(m => {
                    const mc = String(m.stock_code || '').trim();
                    const mn = String(m.short_name || mc).trim();
                    const chg = m.change_pct;
                    return `<div class="mh-row mh-row-with-spark">` +
                        `<span>${stock(mc, mn)}<small class="mh-meta">${escape(mc)} · 价 ${metric(m.price)}${m.amount ? ' · 额 ' + amount(m.amount) : ''}</small></span>` +
                        `${rowSparkSlot(mc, tradeDate, chg)}` +
                        `<div class="mh-desk-actions">${signed(chg)}${eastmoneyLinkHtml(mc)}</div>` +
                        `</div>`;
                }).join('') + '</div>';
            helpers.hydrateSparks?.(dialog, tradeDate);
        }).catch(() => {
            if (dialog.isConnected && box) box.innerHTML = empty('成分股加载失败，请稍后重载');
        });
        return dialog;
    }

    function eventIdentity(item) {
        return JSON.stringify([item.event_family,item.event_type,item.stock_code,item.sector_name,item.snapshot_at,item.available_at,item.detail_json]);
    }

    function renderEvents(snapshot, requested, clock, waiting) {
        const events = rows(snapshot?.events).filter(item => day(item.snapshot_at) === requested && requested);
        const heading = escape(requested || '日期待核验')+observationBadge(snapshot?.observation,clock);
        if (!events.length && !snapshot?.next_cursor) return panel('监控中心', heading,
            empty(snapshot?.requested_date === requested && Array.isArray(snapshot.events) ? '当日暂无已记录的监控事件' : '所选交易日的异动事件证据待核验') + link('market-radar', '查看异动雷达'), 'mh-third');
        const limitLabels = {TOUCH:'触及涨停', SEAL:'涨停封板', RESEAL:'涨停回封', BREAK:'涨停开板'};
        return panel('监控中心', heading, (waiting ? '<button type="button" class="mh-retry" data-mh-events-latest data-mh-key="events-latest">有新事件 · 回到最新</button>' : '') + '<div class="mh-list mh-event-scroll" data-mh-key="events-list" data-mh-events tabindex="0" role="region" aria-label="监控事件，向下滚动查看更早记录">' + events.map(item => {
            const detail = item.detail_json || {};
            const name = item.stock_code ? stock(item.stock_code, detail.short_name) : escape(item.sector_name || '板块异动');
            const limitEvent = item.event_family === 'LIMIT_UP_LIFECYCLE' && Object.hasOwn(limitLabels, item.event_type);
            const label = limitEvent ? limitLabels[item.event_type] : item.direction === 'UP' ? '上涨异动' : item.direction === 'DOWN' ? '下跌异动' : '市场异动';
            const tone = limitEvent ? (item.event_type === 'BREAK' ? 'mh-down' : 'mh-up') : item.direction === 'UP' ? 'mh-up' : item.direction === 'DOWN' ? 'mh-down' : 'mh-neutral';
            const provider = limitEvent ? '国金 QMT 涨停生命周期' : item.data_source || '来源待核验';
            return `<div class="mh-row" data-mh-key="event:${escape(eventIdentity(item))}"><span>${name}<small class="mh-meta">${escape(provider)}</small></span>` +
                `<span class="mh-badge ${tone}">${label}</span>` +
                `<span class="mh-meta">${escape(item.snapshot_at)}${item.available_at ? `<small class="mh-meta">记录 ${escape(item.available_at)}</small>` : ''}</span></div>`;
        }).join('') + (snapshot?.next_cursor ? '<button type="button" class="mh-retry" data-mh-events-more' +
            (snapshot.loading ? ' disabled' : '') + '>' + (snapshot.loading ? '正在加载…' : snapshot.error ? '加载失败，点击重试' : '加载更早事件') + '</button>' : '<p class="mh-meta">已显示当天全部事件</p>') + '</div>', 'mh-third');
    }

    function renderRanking(snapshot, key, title, field, unit, clock) {
        const sourceRows = rows(snapshot?.rankings?.[key]);
        const data = sourceRows.filter(item => day(item.trade_date) === day(snapshot.trade_date) &&
            /^\d{6}$/.test(item.stock_code || '') && number(item[field]) !== null);
        const display = data.slice(0, 8);
        const noMatches = !sourceRows.length && ['gainers', 'losers'].includes(key) && number(snapshot?.sample_size) > 0 &&
            Array.isArray(snapshot?.unavailable_fields) && !snapshot.unavailable_fields.includes('rankings.' + key);
        const coverage = key === 'turnover' ? snapshot?.turnover_coverage : null;
        let scope = '';
        if (Number.isInteger(coverage?.verified_count) && Number.isInteger(coverage?.sample_size)) {
            scope = ` · 已核验 ${metric(coverage.verified_count, '', 0)}/${metric(coverage.sample_size, '只', 0)}`;
        } else if (key === 'amount' && Number.isInteger(snapshot?.price_sample_size)) {
            scope = ` · 价量样本 ${metric(snapshot.price_sample_size, '只', 0)}`;
        }
        const observation = snapshot?.ranking_observations?.[key];
        const origin = observation && observation.trade_date === snapshot?.trade_date
            ? `${escape(observation.scope)} · ${escape(observation.as_of)} · ${escape(observation.source)}` : `${escape(snapshot?.as_of || snapshot?.trade_date || '')} · ${escape(snapshot?.source || '来源待核验')}`;
        const meta = (display.length ? `TOP ${display.length}${scope} · ${origin}` : noMatches ? origin : '排名待核验') +
            observationBadge(observation?.observation || snapshot?.observation,clock);
        return panel(title, meta, display.length ?
            '<div class="mh-list">' + display.map((item, i) => {
                const source = key === 'turnover' ? item.turnover_rate_source || item.source : item.source;
                const value = field === 'change_pct' ? signed(item[field]) : unit === '亿' ? amount(item[field]) : metric(item[field], unit);
                return `<div class="mh-row mh-row-with-spark" data-mh-key="stock:${escape(item.stock_code)}"><span class="mh-muted">${i + 1}</span>` +
                    `<span>${stock(item.stock_code, item.short_name)}<small class="mh-meta">${escape(item.stock_code)}${source ? ' · ' + escape(source) : ''}</small></span>` +
                    `${rowSparkSlot(item.stock_code, snapshot?.trade_date || item.trade_date)}` +
                    `<span>${value}</span></div>`;
            }).join('') + '</div>' :
            empty(noMatches ? (key === 'gainers' ? '当日样本无上涨标的' : '当日样本无下跌标的') : '缺少所选交易日可核验的排名') + link('stock-list', '查看全市场股票'));
    }

    function renderDrawdowns(snapshot) {
        const data = snapshot?.close_drawdowns;
        const valid = snapshot?.as_of_basis === 'exchange_close' && data && number(data.sample_count) > 0;
        const heading = snapshot?.trade_date || '交易日待核验';
        if (!valid) return panel('大幅回撤', heading, empty('收盘后按已核验的当日最高价与收盘价统计'));
        const samples = `有效最高价 ${metric(data.sample_count, '只', 0)} / 行情样本 ${metric(data.expected_sample_count, '只', 0)}`;
        return panel('大幅回撤', heading, '<div class="mh-stat-grid">' +
            stat('日内高点回落超过7%', metric(data.count, '只', 0)) + '</div>' +
            `<p class="mh-meta">${escape(data.formula)} · ${escape(samples)}</p>` +
            (rows(data.rows).length ? '<div class="mh-list">' + rows(data.rows).map(row =>
                `<div class="mh-row mh-row-with-spark" data-mh-key="drawdown:${escape(row.stock_code)}"><span>${stock(row.stock_code, row.short_name)}<small class="mh-meta">最高 ${metric(row.high)} → 收盘 ${metric(row.price)}</small></span>` +
                `${rowSparkSlot(row.stock_code, snapshot?.trade_date)}` +
                `<span class="mh-down">-${metric(row.drawdown_pct, '%')}</span></div>`).join('') + '</div>' :
                '<p class="mh-meta">有效样本中没有超过阈值的股票</p>'));
    }

    function askExpectationLinkHtml(code, name) {
        const c = String(code || '').trim().split('.')[0];
        if (!/^\d{6}$/.test(c)) return '';
        const cleanName = String(name || '').trim();
        const label = cleanName && cleanName !== c ? `${cleanName}（${c}）` : c;
        const q = `请结合系统最新行情、分时黄线、近10日量价资金、公告和我的持仓，推演 ${label} 接下来的预期情景（高开/平开/低开应对）、关键支撑压力位与失效条件。`;
        return `<a class="mh-ask-btn" data-ai-float="1" href="/?tab=ai-stock&amp;stock_code=${encodeURIComponent(c)}&amp;question=${encodeURIComponent(q)}">问预期</a>`;
    }

    function deskPill(text, toneKey) {
        const cls = toneKey === 'buy' ? 'mh-pill-buy' : toneKey === 'risk' ? 'mh-pill-risk' : 'mh-pill-watch';
        return `<span class="mh-pill ${cls}">${escape(text || '—')}</span>`;
    }

    function quotePill(status) {
        const s = String(status || '').toLowerCase();
        if (s === 'fresh') return deskPill('实时', 'buy');
        if (s === 'closed' || s === 'previous_close') return deskPill('收盘', 'watch');
        if (s === 'stale') return deskPill('过期', 'watch');
        return deskPill('缺行情', 'risk');
    }

    function normalizeDeskPool(raw) {
        if (!raw || raw.error) return raw || null;
        if (Array.isArray(raw.data) && Object.hasOwn(raw, 'formal_current')) return raw;
        const payload = raw.data && typeof raw.data === 'object' && !Array.isArray(raw.data) ? raw.data : raw;
        const items = Array.isArray(payload.items) ? payload.items : Array.isArray(raw.data) ? raw.data : [];
        const formal = raw.formal_current === true || (payload.pool_readable === true &&
            String(payload.run_status || '').toUpperCase() === 'COMPLETED' &&
            payload.decision_integrity_verified === true &&
            payload.is_historical_fallback !== true && payload.historical_read_only !== true);
        const mapped = items.filter(item => item && (item.is_strategy_candidate === true || Object.hasOwn(item, 'action')))
            .map(item => ({
                stock_code: item.stock_code,
                short_name: item.stock_name || item.short_name || item.stock_code,
                preferred_strategy_name: item.preferred_strategy_name || (Array.isArray(item.strategy_keys) ? item.strategy_keys.join(' / ') : item.primary_strategy || ''),
                action: formal && item.paper_execution_ready === true && item.action === 'BUY_READY' ? 'BUY_READY' : 'WAIT',
                action_label: item.action_label || (formal ? '策略参考' : '旧批次观察'),
                action_reason: item.action_reason || (Array.isArray(item.reasons) ? item.reasons.join('；') : ''),
                ai_score: item.final_trade_score ?? item.ai_score ?? item.raw_score,
                formal_pool_current: formal,
                paper_execution_ready: item.paper_execution_ready === true,
                trade_date: payload.trade_date || payload.decision_session_date || raw.data_date || '',
            }));
        return {
            data: mapped,
            formal_current: formal,
            decision_date: raw.decision_date || payload.decision_session_date || '',
            data_date: raw.data_date || payload.trade_date || '',
            blocking_reason: raw.blocking_reason || '',
        };
    }

    function renderStrategyCandidateRows(items, sparkDate, emptyText) {
        const list = rows(items).slice(0, 8);
        if (!list.length) return empty(emptyText || '今日暂无入选标的');
        return '<div class="mh-list mh-desk-scroll">' + list.map(r => {
            const code = String(r.stock_code || '').trim();
            const name = String(r.short_name || r.stock_name || code).trim();
            const strat = String(r.preferred_strategy_name || r.primary_strategy || '').trim();
            const stratText = /^auto_[0-9a-f]{8,}$/i.test(strat) ? '量化多因子策略' : (strat || '量化策略');
            const scoreVal = number(r.final_trade_score ?? r.ai_score ?? r.raw_score);
            const ready = r.paper_execution_ready === true;
            const pill = ready ? deskPill(r.action_label || 'BUY_READY', 'buy') : deskPill(r.formal_pool_current ? '策略参考' : '旧批次观察', 'watch');
            const sub = `${r.formal_pool_current ? '仅作参考' : '旧批次观察'} · ${stratText}${r.action_reason ? ' · ' + String(r.action_reason).slice(0, 68) : ''}`;
            return `<div class="mh-row mh-row-with-spark" data-mh-key="pool:${escape(code)}">` +
                `<span>${stock(code, name)}<small class="mh-meta">${escape(code)} · ${escape(sub)}</small></span>` +
                `${rowSparkSlot(code, r.trade_date || sparkDate)}` +
                `<div class="mh-desk-side">${scoreVal !== null && scoreVal > 0 ? `<strong>${metric(scoreVal, '', 0)}</strong>` : ''}<div class="mh-desk-actions">${pill}${askExpectationLinkHtml(code, name)}</div></div>` +
                `</div>`;
        }).join('') + '</div>';
    }

    function renderStrategyPoolPanel(strategyPool, requested) {
        const pool = normalizeDeskPool(strategyPool);
        const navLink = link('trading-v3-candidates', '去策略页看明细 ↗');
        if (strategyPool === undefined) {
            return panel('我的策略票池', navLink, empty('正在读取策略票池…'), 'mh-half');
        }
        if (strategyPool?.error) {
            return panel('我的策略票池', navLink, empty('策略票池暂不可用：' + String(strategyPool.error)), 'mh-half');
        }
        const formal = pool?.formal_current === true;
        const rowsList = rows(pool?.data);
        const meta = deskPill(formal ? '已出最新 · 仅作参考' : '仅看旧批次 · 暂不出买点', formal ? 'buy' : 'watch') + ' ' + navLink;
        const sparkDate = pool?.data_date || requested;
        let body = '';
        if (formal) {
            body = renderStrategyCandidateRows(rowsList, sparkDate, '今日暂无入选标的');
        } else {
            const batchDate = pool?.decision_date || pool?.data_date || '上一批次';
            body = `<p class="mh-desk-summary">最新正式策略只跑到 <strong>${escape(batchDate)}</strong>，今日新批次未产出，防误判已暂停给出买点。</p>` +
                (rowsList.length
                    ? `<details class="mh-desk-details"><summary>展开查看旧批次观察标的（共 ${rowsList.length} 只）</summary>${renderStrategyCandidateRows(rowsList, sparkDate, '暂无旧批次标的')}</details>`
                    : '');
        }
        return panel('我的策略票池', meta, body, 'mh-half');
    }

    function filterDefaultHoldingRisks(rawList) {
        return rows(rawList).filter(r => {
            if (!(number(r?.shares) > 0)) return false;
            const watch = r.watch_analysis || {};
            const guard = String((watch.drawdown_guard || {}).level || '').toUpperCase();
            const advice = String(watch.operation_advice || '');
            const t0 = r.t0_pullback_alert || watch.t0_pullback_alert || {};
            const newsHits = rows(r.holding_news_hits).filter(nh => ['RISK', 'CATALYST'].includes(String(nh?.direction || '')));
            return Boolean(r.macro_risk_triggered || (t0 && (t0.triggered || t0.buyback_triggered)) || newsHits.length ||
                guard === 'HIGH' || guard === 'MEDIUM' || (number(r.profit_pct) ?? 0) <= -2 || /卖|减|风险|止损|做T|接回/.test(advice));
        }).sort((a, b) => (number(a?.profit_pct) ?? 0) - (number(b?.profit_pct) ?? 0));
    }

    function riskPriceFmt(val) {
        const n = number(val);
        if (n === null) return '—';
        return Math.abs(n) < 5 ? metric(n, '', 3) : metric(n, '', 2);
    }

    function resolveRiskSignalModel(r, requested) {
        const watch = r.watch_analysis || {};
        const t0 = r.t0_pullback_alert || watch.t0_pullback_alert || {};
        const t0Hit = Boolean(t0 && t0.triggered);
        const bbHit = Boolean(t0 && t0.buyback_triggered);
        const newsHits = rows(r.holding_news_hits).length ? rows(r.holding_news_hits) : rows(t0.news_hits);
        const topNews = newsHits[0] || null;
        const side = String(t0.action_side || '').toUpperCase();
        const isBuyActive = (side === 'BUY') || (bbHit && (!t0Hit || (number(r.today_sell_shares) ?? 0) > 0));
        const guard = String((watch.drawdown_guard || {}).level || '').toUpperCase();
        const sellable = number(r.sellable_shares) ?? number(r.shares) ?? 0;

        let primaryTag = '风控观察';
        let qtyText = '';
        let priceRange = '';
        let timeText = String(t0.signal_time_label || r.snapshot_at || r.quote_trade_date || requested || '').slice(-16);
        let pairTag = '';
        let pairQty = '';
        let pairPriceRange = '';
        let toneCls = 'mh-signal-watch';

        if (isBuyActive) {
            toneCls = 'mh-signal-buy';
            primaryTag = '▲ 建议买入';
            const bQty = number(t0.buyback_shares) ?? number(t0.suggested_shares) ?? 0;
            qtyText = bQty > 0 ? `${metric(bQty, ' 股', 0)}` : '分批接回';
            priceRange = t0.buyback_price_range || '分时均价企稳区';
            timeText = t0.signal_time_label || (t0.buyback_time ? `企稳 ${t0.buyback_time}` : timeText);
        } else if (t0Hit) {
            toneCls = t0.can_sell_t0 === false ? 'mh-signal-watch' : 'mh-signal-sell';
            primaryTag = t0.can_sell_t0 === false ? '⏳ T+1受限' : (t0.severity === 'HIGH' ? '▼ 建议卖出' : '▼ 准备先卖');
            const sQty = number(t0.suggested_shares) ?? 0;
            const pctPart = sQty > 0 && sellable > 0 ? ` (${Math.round(100 * sQty / sellable)}%)` : '';
            qtyText = sQty > 0 ? `${metric(sQty, ' 股', 0)}${pctPart}` : '暂不可卖';
            priceRange = t0.sell_price_range || `${riskPriceFmt(r.cur_price)} 元`;
            timeText = t0.signal_time_label || (t0.first_trigger_time ? `首触 ${t0.first_trigger_time}` : (t0.as_of || timeText));
            if (t0.buyback_price_range) {
                pairTag = '▲ 企稳接回(买)';
                pairQty = `${metric(number(t0.buyback_shares) || sQty, ' 股', 0)}`;
                pairPriceRange = `${t0.buyback_price_range}${t0.metrics?.vwap ? '（或站回 ' + riskPriceFmt(t0.metrics.vwap) + '）' : ''}`;
            }
        } else if (r.macro_risk_triggered || (topNews && ['RISK', 'CATALYST'].includes(String(topNews.direction || '')))) {
            const isRiskNews = r.macro_risk_triggered || topNews?.direction === 'RISK';
            toneCls = isRiskNews ? 'mh-signal-sell' : 'mh-signal-buy';
            primaryTag = isRiskNews ? '📰 消息风险' : '📰 消息催化';
            qtyText = watch.operation_advice || (isRiskNews ? '注意控仓' : '跟踪承接');
            priceRange = `现价 ${riskPriceFmt(r.cur_price)} 元`;
            timeText = topNews?.publish_time || timeText;
        } else {
            primaryTag = guard === 'HIGH' ? '▼ 风险预警' : (guard || '持仓观察');
            qtyText = watch.operation_advice || '持有';
            priceRange = `现价 ${riskPriceFmt(r.cur_price)} 元`;
        }

        const hook = t0Hit
            ? `${t0.peak_time ? t0.peak_time + '冲高 ' : ''}${t0.pattern_label || '冲高回落'}${t0.first_trigger_time ? ' · ' + t0.first_trigger_time + '破位' : ''}${t0.metrics?.vwap ? '（均价 ' + metric(t0.metrics.vwap, '', 3) + '）' : ''}`
            : (isBuyActive ? (t0.buyback_reason || '盘中跌破后企稳回升') : ([watch.operation_advice, watch.primary_reason, r.macro_risk_reason].filter(Boolean).join(' · ') || '点击查看详细依据'));

        const fullReason = t0Hit
            ? (t0.reason || '')
            : (isBuyActive ? (t0.buyback_reason || '') : ([watch.primary_reason, r.macro_risk_reason].filter(Boolean).join(' ') || ''));
        const discipline = t0.buyback_note || t0.buyback_reason || watch.operation_advice || '';
        return {
            t0, t0Hit, bbHit, isBuyActive, newsHits, topNews, toneCls,
            primaryTag, qtyText, priceRange, timeText,
            pairTag, pairQty, pairPriceRange, hook, fullReason, discipline,
        };
    }

    function openRiskDetail(container, r, market, snapshot, heatmap, requested, clock, helpers = {}) {
        const code = String(r.stock_code || '').trim();
        const name = String(r.display_name || r.short_name || code).trim();
        const watch = r.watch_analysis || {};
        const model = resolveRiskSignalModel(r, requested);
        const t0 = model.t0;
        const m = t0.metrics || {};
        const profit = number(r.profit_pct);
        const today = number(r.today_profit);
        const todayText = today === null ? '—' : `${today >= 0 ? '+' : ''}${metric(today, ' 元', 0)}`;
        const priceLine = `现价 ${riskPriceFmt(r.cur_price)} · 成本 ${metric(r.cost_price, '', 3)} · 持仓 ${metric(r.shares, ' 股', 0)}` +
            (r.sellable_shares != null ? `（可卖 ${metric(r.sellable_shares, '', 0)}）` : '');

        const idxMap = new Map(rows(snapshot?.indices).map(item => [String(item.index_code || '').split('.')[0], item]));
        const sh = idxMap.get('000001');
        const cy = idxMap.get('399006');
        const breadth = market?.breadth;
        const mktParts = [];
        if (number(sh?.change_pct) !== null) mktParts.push(`上证 ${sh.change_pct > 0 ? '+' : ''}${metric(sh.change_pct, '%')}`);
        if (number(cy?.change_pct) !== null) mktParts.push(`创业板 ${cy.change_pct > 0 ? '+' : ''}${metric(cy.change_pct, '%')}`);
        if (breadth?.total) mktParts.push(`全市场涨 ${metric(breadth.up, '', 0)} / 跌 ${metric(breadth.down, '', 0)} (${metric(100 * breadth.up / breadth.total, '%', 1)})`);
        const indName = String(r.industry_name || '').trim();
        const indMatch = indName ? rows(heatmap?.industry?.change?.rows).find(b => b.name === indName) : null;
        const envDesc = (mktParts.join(' · ') || '大盘数据待核验') +
            (indMatch && number(indMatch.value) !== null ? `；所属行业「${indName}」${indMatch.value > 0 ? '+' : ''}${metric(indMatch.value, '%')}` : (indName ? `；所属行业「${indName}」` : ''));

        const keyLevelParts = [
            m.open_price != null ? `开盘 ${riskPriceFmt(m.open_price)}` : '',
            m.high_price != null ? `最高 ${riskPriceFmt(m.high_price)}${t0.peak_time ? '(' + t0.peak_time + ')' : ''}` : '',
            t0.first_trigger_time ? `首触 ${t0.first_trigger_time}${t0.first_trigger_price_range ? '(' + t0.first_trigger_price_range + ')' : ''}` : '',
            m.vwap != null ? `均价 ${riskPriceFmt(m.vwap)}` : '',
            m.low_price != null ? `最低 ${riskPriceFmt(m.low_price)}` : '',
            `现价 ${riskPriceFmt(r.cur_price)}`,
        ].filter(Boolean).join(' · ');

        const newsHtml = model.newsHits.length
            ? `<div class="mh-risk-detail-box"><h4>直连快讯与公司公告</h4><ul class="mh-risk-news-list">${model.newsHits.map(nh => {
                const tag = nh.direction === 'RISK' ? '利空/风险' : nh.direction === 'CATALYST' ? '利好/催化' : '关联资讯';
                const u = nh.detail_url ? ` <a class="mh-em-link" href="${escape(nh.detail_url)}" target="_blank" rel="noopener noreferrer">原文 ↗</a>` : '';
                return `<li><span class="mh-pill ${nh.direction === 'RISK' ? 'mh-pill-risk' : nh.direction === 'CATALYST' ? 'mh-pill-buy' : 'mh-pill-watch'}">${tag}</span> <span class="mh-muted">${escape(nh.publish_time || nh.source || '')}</span> ${escape(nh.title || '')}${u}</li>`;
            }).join('')}</ul></div>`
            : '';

        const dialog = document.createElement('dialog');
        dialog.className = 'mh-board-detail mh-risk-detail market-home';
        dialog.innerHTML = `<header class="mh-panel-head"><div><h3 id="mh-risk-title">${escape(name)} <span class="mh-muted">${escape(code)}</span></h3>` +
            `<p class="mh-meta">${escape(priceLine)} · <strong class="${tone(profit)}">总 ${signed(profit)}</strong> · <span class="${tone(today)}">今日 ${escape(todayText)}</span></p></div>` +
            `<div class="mh-desk-actions"><button type="button" class="mh-ask-btn" data-mh-stock="${escape(code)}">个股详情</button>${askExpectationLinkHtml(code, name)}${eastmoneyLinkHtml(code)}<form method="dialog"><button class="mh-retry" autofocus>关闭</button></form></div></header>` +
            `<div class="mh-t0-signal-box ${model.toneCls} mh-risk-detail-signal">` +
            `<div class="mh-signal-line"><strong>${escape(model.primaryTag)} ${escape(model.qtyText)}</strong><span>价区 ${escape(model.priceRange)}</span><span>时间 ${escape(model.timeText)}</span></div>` +
            (model.pairTag ? `<div class="mh-signal-sub"><span>${escape(model.pairTag)} ${escape(model.pairQty)}</span><span>参考价 ${escape(model.pairPriceRange)}</span></div>` : '') +
            `</div>` +
            `<div class="mh-risk-detail-box"><h4>完整触发依据</h4><p>${escape(model.fullReason || '暂无完整依据文本')}</p></div>` +
            `<div class="mh-risk-detail-grid">` +
            `<div class="mh-risk-detail-box"><h4>大盘与行业环境</h4><p>${escape(envDesc)}</p></div>` +
            `<div class="mh-risk-detail-box"><h4>关键时间与价位</h4><p>${escape(keyLevelParts || '待核验')}</p></div>` +
            `</div>` +
            newsHtml +
            `<div class="mh-risk-detail-box"><h4>后续接回与风控纪律（仅提示，不自动下单）</h4><p>${escape(model.discipline || watch.decision_rule || '继续跟踪分时均价得失。')}</p></div>`;
        dialog.setAttribute('aria-labelledby', 'mh-risk-title');
        dialog.addEventListener('click', ev => {
            const stockBtn = ev.target.closest('button[data-mh-stock]');
            if (stockBtn) {
                const sc = stockBtn.dataset.mhStock;
                dialog.close();
                helpers.onStock?.(sc);
            }
        });
        dialog.addEventListener('close', () => dialog.remove(), {once: true});
        container.appendChild(dialog);
        dialog.showModal();
        return dialog;
    }

    function buildRiskCalloutHtml(riskRows, market, snapshot, heatmap, requested, clock) {
        const t0Hits = riskRows.filter(r => (r.t0_pullback_alert || r.watch_analysis?.t0_pullback_alert || {}).triggered);
        const buyHits = riskRows.filter(r => (r.t0_pullback_alert || r.watch_analysis?.t0_pullback_alert || {}).buyback_triggered);
        const newsHits = riskRows.filter(r => rows(r.holding_news_hits).some(nh => nh?.direction === 'RISK') || r.macro_risk_triggered);
        const isLive = market?.freshness_status === 'realtime' || clock?.is_intraday === true;
        const isLunch = !isLive && clock?.phase === 'midday_break';
        const modeTag = isLive ? '盘中实时联动' : isLunch ? `午间休市 · ${escape(requested || '')}` : `盘后/盘前预演 · ${escape(requested || '')}`;
        const idxMap = new Map(rows(snapshot?.indices).map(item => [String(item.index_code || '').split('.')[0], item]));
        const sh = idxMap.get('000001');
        const cy = idxMap.get('399006');
        const breadth = market?.breadth;
        const mktParts = [];
        if (number(sh?.change_pct) !== null) mktParts.push(`上证 ${sh.change_pct > 0 ? '+' : ''}${metric(sh.change_pct, '%')}`);
        if (number(cy?.change_pct) !== null) mktParts.push(`创业板 ${cy.change_pct > 0 ? '+' : ''}${metric(cy.change_pct, '%')}`);
        if (breadth?.total) {
            const upPct = 100 * breadth.up / breadth.total;
            mktParts.push(`涨${breadth.up}/跌${breadth.down} (${metric(upPct, '%', 1)})`);
        }
        const marketWeak = Boolean((number(cy?.change_pct) !== null && cy.change_pct <= -1.5) ||
            (number(sh?.change_pct) !== null && sh.change_pct <= -0.8) ||
            (breadth?.total && (breadth.up / breadth.total) < 0.35));
        const weakBoards = [];
        const indRows = rows(heatmap?.industry?.change?.rows);
        for (const r of riskRows) {
            const indName = String(r.industry_name || '').trim();
            if (!indName) continue;
            const matched = indRows.find(b => b.name === indName);
            if (matched && number(matched.value) !== null && matched.value < 0 && !weakBoards.some(x => x.name === indName)) {
                weakBoards.push(matched);
            }
        }
        const sectorPart = weakBoards.length
            ? '；持仓行业走弱：' + weakBoards.slice(0, 2).map(b => `${b.name} ${b.value > 0 ? '+' : ''}${metric(b.value, '%')}`).join(' / ')
            : '';
        if (!t0Hits.length && !buyHits.length && !newsHits.length && !marketWeak && !riskRows.length) return '';
        const urgent = t0Hits.length > 0 || newsHits.length > 0 || marketWeak;
        const headParts = [];
        if (t0Hits.length) headParts.push(`先卖做T ${t0Hits.length} 只`);
        if (buyHits.length) headParts.push(`低吸接回 ${buyHits.length} 只`);
        if (newsHits.length) headParts.push(`消息风险 ${newsHits.length} 只`);
        const headline = headParts.length
            ? `⚠️ 持仓买卖提醒：${headParts.join(' · ')}（点击下方卡片看详情）`
            : marketWeak
                ? `⚠️ 大盘偏弱（防跌破均价），${riskRows.length} 只持仓注意高抛减仓`
                : `持仓风险监控（${riskRows.length} 只需跟踪）`;
        const summaryLine = (mktParts.length ? `大盘：${mktParts.join(' · ')}` : '大盘情绪承压') +
            sectorPart +
            (t0Hits.length ? ' — 直接看各卡片右上红框「数量 · 价区 · 时间」，点开看完整依据' : ' — 关注分时均线与快讯变动');
        const chipList = [...t0Hits, ...buyHits.filter(x => !t0Hits.includes(x)), ...newsHits.filter(x => !t0Hits.includes(x) && !buyHits.includes(x))].slice(0, 4);
        const chipsHtml = chipList.map(r => {
            const code = String(r.stock_code || '').trim();
            const name = String(r.display_name || r.short_name || code).trim();
            const model = resolveRiskSignalModel(r, requested);
            const chg = number(r.change_pct);
            return `<span class="mh-callout-chip">${stock(code, name)}${chg !== null ? `<span class="${tone(chg)}">${chg > 0 ? '+' : ''}${metric(chg, '%')}</span>` : ''}<b>${escape(model.primaryTag)} ${escape(model.qtyText)}</b>${eastmoneyLinkHtml(code, '东财')}</span>`;
        }).join('');
        return `<div class="mh-risk-callout${urgent ? ' mh-risk-callout-urgent' : ''}">` +
            `<div class="mh-callout-top"><span class="mh-pill ${isLive ? 'mh-pill-risk' : 'mh-pill-watch'}">${modeTag}</span><strong>${escape(headline)}</strong></div>` +
            `<p class="mh-callout-desc">${escape(summaryLine)}</p>` +
            (chipsHtml ? `<div class="mh-callout-chips">${chipsHtml}</div>` : '') +
            `</div>`;
    }

    function renderHoldingRiskPanel(portfolioState, requested, market, snapshot, heatmap, clock, notifyMeta = {}) {
        const navLink = link('portfolio', '自选股全页 ↗');
        if (portfolioState === undefined) {
            return panel('持仓风险', navLink, empty('正在读取持仓与做T预警…'), 'mh-half');
        }
        if (portfolioState?.error) {
            return panel('持仓风险', navLink, empty('持仓数据读取失败：' + String(portfolioState.error)), 'mh-half');
        }
        const riskRows = Array.isArray(portfolioState.risks) ? portfolioState.risks : filterDefaultHoldingRisks(portfolioState.data);
        const holdingCount = Number.isInteger(portfolioState.holdingCount)
            ? portfolioState.holdingCount
            : rows(portfolioState.data).filter(r => (number(r?.shares) ?? 0) > 0).length;
        const t0Count = riskRows.filter(r => {
            const t0 = r.t0_pullback_alert || r.watch_analysis?.t0_pullback_alert || {};
            return Boolean(t0.triggered || t0.buyback_triggered);
        }).length;
        const callout = buildRiskCalloutHtml(riskRows, market, snapshot, heatmap, requested, clock);
        const liveSyncText = clock?.is_intraday
            ? deskPill('盘中10s实时联动' + (notifyMeta.lastSync ? ' ' + notifyMeta.lastSync : ''), 'buy')
            : (clock?.phase === 'midday_break' ? deskPill('午间休市 · 13:00续10s监控', 'watch') : '');
        const notifyBtn = (clock?.is_intraday && typeof root.Notification === 'function' && root.Notification.permission === 'default')
            ? '<button type="button" class="mh-ask-btn" data-mh-enable-notify>开启桌面提醒</button>'
            : '';
        const meta = `持仓 ${holdingCount} 只` + (t0Count ? ` · ${deskPill('买卖信号 ' + t0Count + ' 只', 'risk')}` : '') +
            (liveSyncText ? ' · ' + liveSyncText : '') + (notifyBtn ? ' ' + notifyBtn : '') + ' ' + navLink;
        if (!riskRows.length) {
            return panel('持仓风险', meta, callout + empty('暂无持仓风险或做T提醒'), 'mh-half');
        }
        const body = callout + '<div class="mh-list mh-desk-scroll">' + riskRows.slice(0, 10).map(r => {
            const code = String(r.stock_code || '').trim();
            const name = String(r.display_name || r.short_name || code).trim();
            const model = resolveRiskSignalModel(r, requested);
            const profit = number(r.profit_pct);
            const today = number(r.today_profit);
            const priceLine = `现价 ${riskPriceFmt(r.cur_price)} · 成本 ${metric(r.cost_price, '', 3)} · 持仓 ${metric(r.shares, ' 股', 0)}` +
                (r.sellable_shares != null ? `（可卖 ${metric(r.sellable_shares, '', 0)}）` : '');
            const todayText = today === null ? '—' : `${today >= 0 ? '+' : ''}${metric(today, ' 元', 0)}`;
            const newTag = notifyMeta.newCodes?.has(code) ? '<span class="mh-pill mh-pill-new">新提醒</span>' : '';
            const newsLine = model.topNews
                ? `<div class="mh-signal-news"><span>📰 ${escape(model.topNews.direction === 'RISK' ? '利空' : model.topNews.direction === 'CATALYST' ? '催化' : '快讯')}</span> ${escape(model.topNews.publish_time || '')} ${escape(model.topNews.title || '')}</div>`
                : '';
            return `<div class="mh-row mh-risk-card" data-mh-key="risk:${escape(code)}" data-mh-risk-row="${escape(code)}" role="button" tabindex="0">` +
                `<div class="mh-risk-top">` +
                `<div class="mh-risk-id"><div class="mh-risk-title-line">${stock(code, name)} <span class="mh-muted">${escape(code)}</span> ${quotePill(r.quote_status)}${newTag}</div>` +
                `<small class="mh-meta">${escape(priceLine)}</small></div>` +
                `<div class="mh-t0-signal-box ${model.toneCls}">` +
                `<div class="mh-signal-line"><strong>${escape(model.primaryTag)} ${escape(model.qtyText)}</strong><span class="mh-sep">|</span><span>价区 <b>${escape(model.priceRange)}</b></span><span class="mh-sep">|</span><span>时间 ${escape(model.timeText)}</span></div>` +
                (model.pairTag ? `<div class="mh-signal-sub"><span>${escape(model.pairTag)} ${escape(model.pairQty)}</span><span class="mh-sep">|</span><span>价区 ${escape(model.pairPriceRange)}</span></div>` : '') +
                `${newsLine}</div></div>` +
                `<div class="mh-risk-foot"><span class="mh-meta mh-risk-hook" title="${escape(model.fullReason || model.hook)}">${escape(model.hook)}</span>` +
                `<div class="mh-risk-right">${rowSparkSlot(code, r.quote_trade_date || requested)}` +
                `<span class="mh-risk-pnl"><strong class="${tone(profit)}">总 ${signed(profit)}</strong> <span class="${tone(today)}">今日 ${escape(todayText)}</span></span>` +
                `<div class="mh-desk-actions"><button type="button" class="mh-reason-btn" data-mh-risk-detail="${escape(code)}">查看理由 ›</button>${askExpectationLinkHtml(code, name)}${eastmoneyLinkHtml(code)}</div></div></div>` +
                `</div>`;
        }).join('') + '</div>';
        return panel('持仓风险', meta, body, 'mh-half');
    }

    function renderDeskFocusPanels(state, requested, market, snapshot, clock) {
        return '<div class="mh-grid mh-desk-focus">' +
            renderHoldingRiskPanel(state.portfolio, requested, market, snapshot, state.heatmap, clock, state.deskNotifyMeta) +
            renderStrategyPoolPanel(state.strategyPool, requested) +
            '</div>';
    }

    function render(state, requested, clock, modes = {}, viewOptions = {}) {
        const snapshot = snapshotObservation(state.snapshot, requested);
        const market = marketObservation(state.market, requested, snapshot?.market_overview);
        const onlyOverview = Boolean(viewOptions && viewOptions.onlyOverview);
        const showDeskFocus = onlyOverview || Object.hasOwn(state || {}, 'strategyPool') || Object.hasOwn(state || {}, 'portfolio');
        const failed = Object.keys(state.refreshErrors || {});
        const labels = {realtime: '盘中快照', close: '收盘观察', paused: '午间快照', stale: '行情已过期'};
        const boardPhase = {qmt_snapshot: '盘中快照', exchange_close: '收盘观察', public_index_snapshot: '盘中指数', public_stock_ranking: '盘中排名'}[snapshot?.as_of_basis] || '数据待核验';
        const phase = observationState(snapshot?.observation,clock).state === 'expired' ? '上次观测（已过期）' : !market ? boardPhase : market.trade_date < requested ? '历史回退' : labels[market.freshness_status] || '已存行情';
        const stamp = market?.data_time || market?.trade_date || snapshot?.as_of;
        const sourceNames = {stream:'快照读取', trend:'指数历史趋势', snapshot:'行情与榜单', heatmap:'板块热度', liquidity:'换手与量比', events:'监控事件', reviewDates:'复盘日历', delivery:'交付记录'};
        const transports = {connecting:'正在连接实时推送…',connected:'实时推送已连接 · 后台约每20秒更新，数据时间见各卡片',
            disconnected:'推送已断开，正在自动重连；保留已显示的观测',paused:'页面在后台，推送已暂停；后台采集继续运行',historical:'历史日期 · 显示已保存观测'};
        const refreshText = (transports[state.transport] || '正在同步市场观测…') + (failed.length
            ? ` · 更新失败：${failed.map(key => sourceNames[key] || key).join('、')}，保留原观测时间。` : '');
        const headNavBtn = onlyOverview
            ? '<button type="button" class="mh-retry" data-mh-tab="workbench">A股大看板</button>'
            : '<button type="button" class="mh-retry" data-mh-tab="market-overview">独立专页 ↗</button>';
        const markup = '<section class="market-home" id="mh-market-observation" tabindex="-1" aria-label="行情概览"><header class="mh-head"><div>' +
            '<h2>行情概览</h2><span class="mh-badge">' + phase + '</span>' + link('market-context', '市场环境') + '</div>' +
            `<div class="mh-head-actions"><span class="mh-meta">请求 ${escape(requested || '日期待核验')} · 行情 ${escape(stamp || '待核验')}${observationLag(market, clock, requested)}</span>` +
            headNavBtn + '<button type="button" class="mh-retry" data-mh-refresh>重载</button></div></header>' +
            `<p class="mh-meta" role="status" data-mh-refresh-status>${escape(refreshText)}</p>`;
        const lead = onlyOverview ? '' : renderHub(state, requested, clock, modes, market, snapshot);
        const focusSection = showDeskFocus ? renderDeskFocusPanels(state, requested, market, snapshot, clock) : '';
        return lead + markup +
            renderIndexStrip(requested, market, state.trend, snapshot,clock) + renderMetrics(market, snapshot, state.liquidity, requested,clock) +
            focusSection +
            '<div class="mh-grid">' + renderBreadth(market, snapshot,clock) + renderEmotion(market,clock) + renderTrend(state.trend, market, snapshot, requested,clock) +
            renderLadder(snapshot,clock) + renderDrawdowns(snapshot) +
            renderSector('concept', '概念热度', state.heatmap, requested, modes.concept || 'change',clock) +
            renderSector('industry', '行业热度', state.heatmap, requested, modes.industry || 'change',clock) +
            renderEvents(state.events, requested,clock,state.pendingEvents) + rankings.map(([key, title, field, unit]) =>
                renderRanking(snapshot,key,title,field,unit,clock)).join('') +
            '</div></section>';
    }

    function stop() {
        if (!active) return;
        active.cleanup?.();
        active.detail?.remove();
        active = null;
    }

    function load(date, container, options = {}) {
        const requested = day(date) || day(options.clock?.()?.ui_trade_date);
        if (!requested) return Promise.resolve({loadError:'交易日期待核验'});
        const retained = active?.container === container && active.requested === requested ? active.state : {};
        const modes = active?.container === container && active.requested === requested ? active.modes :
            {concept:'change',industry:'change',month:requested.slice(0,7),feed:'全部'};
        stop();
        const session = {container,requested,state:retained,modes,socket:null,failures:0,timers:{},pointer:false};
        active = session;
        const current = () => active === session;
        const liveKeys = ['snapshot','heatmap','liquidity','events'];
        const referenceKeys = ['trend','reviewDates','delivery'];
        const activeDay = day(options.clock?.()?.active_trade_date);
        const streaming = !activeDay || requested >= activeDay;
        const query = encodeURIComponent(requested);
        const paths = {snapshot:'/api/monitor/board?date='+query,heatmap:'/api/monitor/sector-heatmap?date='+query,
            liquidity:'/api/monitor/liquidity?date='+query,events:'/api/monitor/events?date='+query,
            trend:'/api/hot-data/market-trend?date='+query,reviewDates:'/api/hot-data/daily-review-dates',
            delivery:'/api/scheduler/daily-delivery?trade_date='+query+'&attempt_limit=12'};
        let firstResolve;
        const firstState = new Promise(resolve => {firstResolve=resolve;});
        function finishInitial(outcome={}) {
            if (!firstResolve) return;
            clearTimeout(session.timers.initial);
            firstResolve(outcome);firstResolve=null;
        }
        function renderClock() {
            const value = {...options.clock?.()};
            if (session.serverTime) value.server_time = new Date(session.serverTime.value+performance.now()-session.serverTime.at).toISOString();
            return value;
        }
        function hydrateRowSparks(scope = container, overrideDate = '') {
            if (typeof root.fetch !== 'function' || !scope) return;
            const slots = [...scope.querySelectorAll('[data-mh-spark]')];
            if (!slots.length) return;
            const td = day(overrideDate) || slots.find(el => day(el.dataset.mhSparkDate))?.dataset.mhSparkDate || requested;
            const missing = [];
            for (const slot of slots) {
                const code = String(slot.dataset.mhSpark || '').trim().toUpperCase();
                if (!code) continue;
                const key = `${td}|${code}`;
                const hit = sparkCache.get(key);
                if (hit) {
                    if (!slot.querySelector('polyline')) {
                        slot.innerHTML = sparkSvgInner(hit, code);
                    }
                    continue;
                }
                if (sparkPending.has(key)) continue;
                missing.push(code);
            }
            const unique = [...new Set(missing)].slice(0, 60);
            if (!unique.length) return;
            for (const code of unique) sparkPending.add(`${td}|${code}`);
            root.fetch(`/api/hot-data/stock-sparklines?codes=${encodeURIComponent(unique.join(','))}&trade_date=${encodeURIComponent(td)}`, {cache: 'no-store'})
                .then(res => res.ok ? res.json() : null)
                .then(payload => {
                    const items = payload?.items || {};
                    for (const code of unique) sparkCache.set(`${td}|${code}`, items[code] || null);
                    if (!current() && scope === container) return;
                    for (const slot of scope.querySelectorAll('[data-mh-spark]')) {
                        const code = String(slot.dataset.mhSpark || '').trim().toUpperCase();
                        const item = sparkCache.get(`${td}|${code}`);
                        if (!item) continue;
                        if (slot.classList.contains('mh-neutral')) slot.className = `mh-row-spark ${tone(item.change_pct)}`;
                        slot.innerHTML = sparkSvgInner(item, code);
                    }
                })
                .catch(() => {})
                .finally(() => { for (const code of unique) sparkPending.delete(`${td}|${code}`); });
        }
        function paint() {
            if (!current()) return;
            if (session.pointer) {session.needsPaint=true;return;}
            const focused = document.activeElement;
            const next = container.cloneNode(false);
            next.innerHTML = render(session.state,requested,renderClock(),session.modes,{onlyOverview: Boolean(options.onlyOverview)});
            patchNode(container,next);
            hydrateRowSparks();
            if (focused?.isConnected && document.activeElement !== focused) focused.focus?.({preventScroll:true});
            session.needsPaint=false;
        }
        function trackPortfolioAlerts(patch) {
            if (!patch || !patch.portfolio || patch.portfolio.error) return;
            const rowsList = Array.isArray(patch.portfolio.risks) ? patch.portfolio.risks : filterDefaultHoldingRisks(patch.portfolio.data);
            const initialized = Boolean(session.seenRiskAlerts);
            if (!session.seenRiskAlerts) session.seenRiskAlerts = new Set();
            const meta = (session.state.deskNotifyMeta ||= {newCodes: new Set(), lastSync: ''});
            meta.lastSync = new Date().toTimeString().slice(0, 5);
            const freshHits = [];
            for (const r of rowsList) {
                const code = String(r.stock_code || '').trim();
                const name = String(r.display_name || r.short_name || code).trim();
                const t0 = r.t0_pullback_alert || r.watch_analysis?.t0_pullback_alert || {};
                const topNews = rows(r.holding_news_hits)[0] || null;
                const sig = `${code}|${t0.action_side || ''}|${t0.severity || ''}|${t0.triggered ? 1 : 0}|${t0.buyback_triggered ? 1 : 0}|${topNews ? topNews.title : ''}`;
                if (!session.seenRiskAlerts.has(sig)) {
                    session.seenRiskAlerts.add(sig);
                    if (initialized && (t0.triggered || t0.buyback_triggered || (topNews && topNews.direction === 'RISK'))) {
                        meta.newCodes.add(code);
                        freshHits.push({code, name, model: resolveRiskSignalModel(r, requested)});
                    }
                }
            }
            if (freshHits.length && typeof root.Notification === 'function' && root.Notification.permission === 'granted') {
                try {
                    const summary = freshHits.map(x => `${x.name}: ${x.model.primaryTag} ${x.model.qtyText} (${x.model.priceRange})`).join('；');
                    new root.Notification('ProBigA 持仓买卖提醒', {body: summary, tag: 'probiga-holding-alert'});
                } catch {}
            }
        }
        function refreshDeskExtras() {
            if (typeof options.loadDeskExtras !== 'function') return;
            options.loadDeskExtras(requested, patch => {
                if (!current() || !patch || typeof patch !== 'object') return;
                Object.assign(session.state, patch);
                trackPortfolioAlerts(patch);
                paint();
            });
        }
        function accept(key,value) {
            const errors = session.state.refreshErrors ||= {};
            if (value === null) return;
            if (key === 'portfolio_alerts') {
                if (day(value?.requested_date || value?.trade_date) !== requested) return;
                if (value?.portfolio && typeof value.portfolio === 'object') {
                    session.state.portfolio = value.portfolio;
                    const meta = (session.state.deskNotifyMeta ||= {newCodes: new Set(), lastSync: ''});
                    meta.mode = 'ws10s';
                    trackPortfolioAlerts({portfolio: value.portfolio});
                }
                delete errors[key];
                return;
            }
            if (['snapshot','heatmap','liquidity','events'].includes(key) &&
                day(value?.requested_date || value?.trade_date) !== requested) {errors[key]=true;return;}
            if (key === 'events') {
                if (!Array.isArray(value.events)) {errors.events=true;return;}
                const list = container.querySelector('[data-mh-events]');
                if (list?.scrollTop > 0 && session.state.events) {
                    const known = new Set(rows(session.state.events.events).map(eventIdentity));
                    if (value.events.some(item => !known.has(eventIdentity(item)))) session.state.pendingEvents=value;
                    delete errors.events;
                    return;
                }
                session.state.pendingEvents=null;
            }
            session.state[key]=value;
            delete errors[key];
        }
        async function requestPart(key) {
            try {
                const value = await options.request(paths[key],key === 'trend' ? 30000 : 15000,{cache:'no-store'});
                if (!current()) return;
                accept(key,value);paint();
                if (liveKeys.includes(key)) finishInitial();
            } catch {
                if (!current()) return;
                (session.state.refreshErrors ||= {})[key]=true;paint();
            }
        }
        function references() {referenceKeys.forEach(key => {void requestPart(key);});}
        function disconnect() {
            clearTimeout(session.timers.connection);
            if (!session.socket) return;
            const socket=session.socket;session.socket=null;
            socket.onopen=socket.onmessage=socket.onclose=socket.onerror=null;
            socket.close(1000,'view changed');
        }
        function reconnectLater() {
            if (!current() || document.hidden) return;
            session.state.transport='disconnected';paint();
            finishInitial({loadError:'推送暂不可用，正在自动重连'});
            const wait=[1000,2000,5000,10000,20000][Math.min(session.failures++,4)];
            clearTimeout(session.timers.reconnect);
            session.timers.reconnect=setTimeout(connect,wait);
        }
        function connect() {
            if (!current() || document.hidden) return;
            disconnect();clearTimeout(session.timers.reconnect);
            session.state.transport='connecting';paint();
            try {
                const address=new URL('/api/monitor/stream?date='+query,root.location.href);
                address.protocol=address.protocol === 'https:' ? 'wss:' : 'ws:';
                const socket=options.streamFactory ? options.streamFactory(address.href) : new root.WebSocket(address.href);
                session.socket=socket;
                const valid=()=>current() && session.socket===socket;
                session.timers.connection=setTimeout(()=>{if(valid()){disconnect();reconnectLater();}},8000);
                socket.onopen=()=>{
                    if(!valid())return;
                    clearTimeout(session.timers.connection);session.failures=0;
                    session.lastMessage=performance.now();session.state.transport='connected';paint();
                };
                socket.onmessage=event=>{
                    if(!valid())return;
                    try {
                        if(typeof event.data!=='string'||event.data.length>2500000)throw new Error('invalid frame');
                        const message=JSON.parse(event.data);
                        if(message.trade_date!==requested)throw new Error('wrong session');
                        const at=Date.parse(message.server_time);
                        if(Number.isFinite(at))session.serverTime={value:at,at:performance.now()};
                        session.lastMessage=performance.now();
                        if(message.type==='closing'){disconnect();reconnectLater();return;}
                        if(message.type==='error'){
                            (session.state.refreshErrors ||= {}).stream=true;
                            finishInitial({loadError:'后台快照暂不可读，保留已显示观测'});
                        } else {
                            delete (session.state.refreshErrors ||= {}).stream;
                            for(const key of [...liveKeys, 'portfolio_alerts'])if(Object.hasOwn(message.components||{},key))accept(key,message.components[key]);
                            if(message.type==='update')finishInitial();
                        }
                        paint();
                    } catch {disconnect();reconnectLater();}
                };
                socket.onclose=()=>{if(valid()){session.socket=null;reconnectLater();}};
                socket.onerror=()=>{if(valid()){disconnect();reconnectLater();}};
            } catch {reconnectLater();}
        }
        async function olderEvents() {
            const feed=session.state.events;
            if(!current()||!feed?.next_cursor||feed.loading)return;
            feed.loading=true;feed.error=false;paint();
            try {
                const page=await options.request(paths.events+'&before='+encodeURIComponent(feed.next_cursor),15000,{cache:'no-store'});
                if(current()&&session.state.events===feed){
                    if(page?.requested_date!==requested||!Array.isArray(page.events))throw new Error('invalid event page');
                    const known=new Set(feed.events.map(eventIdentity));
                    feed.events.push(...page.events.filter(item=>!known.has(eventIdentity(item))));
                    feed.next_cursor=page.next_cursor;
                }
            } catch {feed.error=true;}
            finally {feed.loading=false;paint();}
        }
        session.click=event=>{
            if (event.target.closest('a[href]')) return;
            const button=event.target.closest('button');
            if(button&&container.contains(button)){
                if(button.hasAttribute('data-mh-events-latest')){
                    if(session.state.pendingEvents)session.state.events=session.state.pendingEvents;
                    session.state.pendingEvents=null;
                    const list=container.querySelector('[data-mh-events]');if(list)list.scrollTop=0;
                    paint();
                } else if(button.hasAttribute('data-mh-events-more'))void olderEvents();
                else if(button.hasAttribute('data-mh-enable-notify')){
                    if(typeof root.Notification==='function'&&root.Notification.requestPermission){
                        Promise.resolve(root.Notification.requestPermission()).finally(()=>paint());
                    }
                }
                else if(button.dataset.mhRiskDetail){
                    const rc=button.dataset.mhRiskDetail;
                    const rRows=Array.isArray(session.state.portfolio?.risks)?session.state.portfolio.risks:filterDefaultHoldingRisks(session.state.portfolio?.data);
                    const found=rRows.find(x=>String(x.stock_code||'').trim()===rc);
                    if(found){
                        session.detail?.remove();
                        session.detail=openRiskDetail(document.body,found,session.state.market,session.state.snapshot,session.state.heatmap,requested,renderClock(),{onStock:c=>options.stock?.(c)});
                    }
                }
                else if(button.dataset.mhTab)options.navigate?.(button.dataset.mhTab,button.dataset.mhView);
                else if(button.dataset.mhBoard){
                    const kind=button.dataset.mhBoard;session.detail?.remove();
                    session.detail=openBoardDetail(document.body,session.state.heatmap,requested,kind,session.modes[kind],button.dataset.mhBoardCode,button.dataset.mhBoardName,{
                        request:options.request,
                        onStock:code=>options.stock?.(code),
                        hydrateSparks:(scopeEl,td)=>hydrateRowSparks(scopeEl,td)
                    });
                } else if(button.dataset.mhStock)options.stock?.(button.dataset.mhStock);
                else if(button.dataset.mhDate)options.selectDate?.(button.dataset.mhDate);
                else if(button.dataset.mhMonth){
                    const shift=Number(button.dataset.mhMonth);
                    if(shift!==-1&&shift!==1)return;
                    const month=monthShift(session.modes.month,shift);
                    if(month>='1900-01'&&month<=(day(options.clock?.()?.today)||requested).slice(0,7)){session.modes.month=month;paint();}
                } else if(button.dataset.mhHeatMode){
                    const [kind,mode]=button.dataset.mhHeatMode.split(':');
                    if(Object.hasOwn(session.modes,kind)&&heatModes.some(([key])=>key===mode)){session.modes[kind]=mode;paint();}
                } else if(button.hasAttribute('data-mh-refresh')){
                    if(streaming)connect();else liveKeys.forEach(key=>{void requestPart(key);});
                    references();
                    refreshDeskExtras();
                } else if(button.hasAttribute('data-mh-observation')){
                    const observation=container.querySelector('#mh-market-observation');
                    observation?.focus({preventScroll:true});observation?.scrollIntoView({block:'start'});
                }
                return;
            }
            const riskCard=event.target.closest('[data-mh-risk-row]');
            if(riskCard&&container.contains(riskCard)){
                const rc=riskCard.dataset.mhRiskRow;
                const rRows=Array.isArray(session.state.portfolio?.risks)?session.state.portfolio.risks:filterDefaultHoldingRisks(session.state.portfolio?.data);
                const found=rRows.find(x=>String(x.stock_code||'').trim()===rc);
                if(found){
                    session.detail?.remove();
                    session.detail=openRiskDetail(document.body,found,session.state.market,session.state.snapshot,session.state.heatmap,requested,renderClock(),{onStock:c=>options.stock?.(c)});
                }
            }
        };
        session.change=event=>{
            if(event.target.hasAttribute('data-mh-feed')&&['全部','行情','复盘','交付'].includes(event.target.value)){
                session.modes.feed=event.target.value;paint();
            }
        };
        session.scroll=event=>{
            const list=event.target;
            if(list.hasAttribute?.('data-mh-events')&&list.scrollTop+list.clientHeight>=list.scrollHeight-80&&!session.state.events?.error)void olderEvents();
        };
        session.pointerDown=()=>{session.pointer=true;};
        session.pointerUp=()=>{
            clearTimeout(session.timers.pointer);
            session.timers.pointer=setTimeout(()=>{session.pointer=false;if(session.needsPaint)paint();},0);
        };
        session.blur=()=>{clearTimeout(session.timers.blur);session.timers.blur=setTimeout(paint,0);};
        session.visibility=()=>{
            if(!streaming)return;
            if(document.hidden){disconnect();clearTimeout(session.timers.reconnect);session.state.transport='paused';paint();}
            else {connect();refreshDeskExtras();}
        };
        const listeners=[['click',session.click],['change',session.change],['scroll',session.scroll,true],
            ['pointerdown',session.pointerDown,true],['focusout',session.blur]];
        listeners.forEach(args=>container.addEventListener(...args));
        document.addEventListener('pointerup',session.pointerUp,true);
        document.addEventListener('pointercancel',session.pointerUp,true);
        document.addEventListener('visibilitychange',session.visibility);
        session.cleanup=()=>{
            disconnect();Object.values(session.timers).forEach(clearTimeout);
            listeners.forEach(args=>container.removeEventListener(...args));
            document.removeEventListener('pointerup',session.pointerUp,true);
            document.removeEventListener('pointercancel',session.pointerUp,true);
            document.removeEventListener('visibilitychange',session.visibility);
            finishInitial({loadError:'页面已切换'});
        };
        function tick(){
            if(!current())return;
            if(!document.hidden){
                if(streaming&&session.socket&&session.lastMessage&&performance.now()-session.lastMessage>25000){disconnect();reconnectLater();}
                paint();
            }
            session.timers.freshness=setTimeout(tick,5000);
        }
        function deskPoll(){
            if(!current())return;
            if(!document.hidden&&streaming&&options.clock?.()?.is_intraday){refreshDeskExtras();}
            session.timers.desk=setTimeout(deskPoll,30000);
        }
        session.state.transport=streaming?'connecting':'historical';paint();references();refreshDeskExtras();
        session.timers.initial=setTimeout(()=>finishInitial({loadError:streaming?'推送暂不可用，正在自动重连':'历史观测暂未返回'}),10000);
        if(streaming)connect();else liveKeys.forEach(key=>{void requestPart(key);});
        tick();
        if(streaming)deskPoll();
        return firstState;
    }

    const api = {load, stop, render};
    root.MarketHome = api;
    if (typeof module !== 'undefined' && module.exports) module.exports = api;
})(typeof window === 'undefined' ? globalThis : window);
