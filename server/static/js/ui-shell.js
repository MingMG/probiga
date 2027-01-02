/* Unified shell mode controller (Modern 8-workspace shell <-> Classic 14-group shell).
 * Keeps A股大看板 (workbench) and 盘中资金轮动 (intraday-flow) pinned and intact,
 * shares 100% of underlying tab containers, switchTab(), and API loaders with zero duplication.
 */
(function (root) {
    'use strict';

    var STORAGE_KEY = 'probiga_ui_shell_mode_v1';
    var PRESERVED_TABS = {
        workbench: true,
        'intraday-flow': true
    };

    var PINNED_ITEMS = [
        { id: 'my-cockpit', label: '🎯 今日交易', badge: '默认', matchTabs: ['my-cockpit'] },
        { id: 'popularity-board', label: '🔥 人气票榜', badge: '144人', matchTabs: ['popularity-board'] },
        { id: 'portfolio', label: '💼 我的持仓', badge: '实盘', matchTabs: ['portfolio'] },
        { id: 'workbench', label: '🌊 大盘与资金', badge: '盘面', matchTabs: ['workbench', 'intraday-flow'] },
        { id: 'trading', label: '📊 复盘与验证', badge: '复盘', matchTabs: ['trading', 'planb-auction', 'strategy-center', 'frozen-forward'] },
        { id: 'command-center', label: '🧭 全景指挥中心', badge: '总控', matchTabs: ['command-center'] }
    ];
    var MORE_WS_STORAGE_KEY = 'probiga_ui_more_ws_open_v1';
    var PINNED_IDS = {
        'my-cockpit': true, 'popularity-board': true, portfolio: true, workbench: true, 'intraday-flow': true,
        trading: true, 'planb-auction': true, 'strategy-center': true, 'frozen-forward': true,
        'command-center': true
    };
    var FOREGROUND_SUBTAB_GROUPS = {
        workbench: {
            label: '🌊 大盘与资金',
            items: [
                { id: 'workbench', label: '大盘全景' },
                { id: 'intraday-flow', label: '盘中资金轮动' }
            ]
        },
        'intraday-flow': {
            label: '🌊 大盘与资金',
            items: [
                { id: 'workbench', label: '大盘全景' },
                { id: 'intraday-flow', label: '盘中资金轮动' }
            ]
        },
        trading: {
            label: '📊 复盘与验证',
            items: [
                { id: 'trading', label: '统一模拟盘与复盘' },
                { id: 'planb-auction', label: 'Plan B 竞价对照' },
                { id: 'strategy-center', label: '策略灵不灵' },
                { id: 'frozen-forward', label: '2027 冻结组合' }
            ]
        },
        'planb-auction': {
            label: '📊 复盘与验证',
            items: [
                { id: 'trading', label: '统一模拟盘与复盘' },
                { id: 'planb-auction', label: 'Plan B 竞价对照' },
                { id: 'strategy-center', label: '策略灵不灵' },
                { id: 'frozen-forward', label: '2027 冻结组合' }
            ]
        },
        'strategy-center': {
            label: '📊 复盘与验证',
            items: [
                { id: 'trading', label: '统一模拟盘与复盘' },
                { id: 'planb-auction', label: 'Plan B 竞价对照' },
                { id: 'strategy-center', label: '策略灵不灵' },
                { id: 'frozen-forward', label: '2027 冻结组合' }
            ]
        },
        'frozen-forward': {
            label: '📊 复盘与验证',
            items: [
                { id: 'trading', label: '统一模拟盘与复盘' },
                { id: 'planb-auction', label: 'Plan B 竞价对照' },
                { id: 'strategy-center', label: '策略灵不灵' },
                { id: 'frozen-forward', label: '2027 冻结组合' }
            ]
        }
    };
    var HIDDEN_SUBTAB_IDS = { 'my-cockpit': true, 'popularity-board': true, portfolio: true, 'command-center': true };

    var WORKSPACES = [
        {
            id: 'cockpit',
            label: '今日驾驶舱',
            icon: '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8"><rect x="3" y="3" width="8" height="8" rx="2"/><rect x="13" y="3" width="8" height="5" rx="2"/><rect x="13" y="10" width="8" height="11" rx="2"/><rect x="3" y="13" width="8" height="8" rx="2"/></svg>',
            items: [
                { id: 'my-cockpit', label: '今日交易', keep: true, keywords: '今日交易 实战 交易台 龙头 低吸 持仓 预警 秒诊 竞价 5万' },
                { id: 'popularity-board', label: '🔥 人气票排行榜', keep: true, keywords: '人气票 排行榜 144 选手 共识 投票 首选 顽主杯 次日结算' },
                { id: 'workbench', label: '大盘全景', keep: true, keywords: '首页 总览 大看板 A股大看板 大盘全景 真假指数 红盘率 催化' },
                { id: 'intraday-flow', label: '盘中资金轮动', keep: true, keywords: '资金 分时 板块 轮动 脉冲 接力' },
                { id: 'market-overview', label: '行情概览', keywords: '行情概览 指数 涨跌分布 情绪 涨停梯队 持仓风险 我的策略票池 做T预警' },
                { id: 'early-briefing', label: '盘前早报', keywords: '早报 盘前 计划' },
                { id: 'trading-day', label: '今日看盘', keywords: '看盘 阶段 观察' },
                { id: 'command', label: '智能决策', keywords: '决策 指挥' },
                { id: 'review', label: '每日复盘', keywords: '复盘 盘后' },
                { id: 'review-deduction', label: '复盘演绎与视频', keywords: '复盘 演绎 视频 复盘视频 每日演绎 看板 客观复盘' },
                { id: 'zhukuang-funnel', label: '🧺 竹筐30天跟踪（实验归档）', keywords: '竹筐 盲选 复盘 缩量 回踩 低吸 反向排序 板块共振 模拟成绩单 归档' },
                { id: 'market-outlook', label: '明日推演', keywords: '推演 次日 预判' },
                { id: 'weekly-strategy', label: '周度策略', keywords: '周报 周策略' }
            ]
        },
        {
            id: 'intraday',
            label: '盘中监控',
            icon: '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8"><path d="M3 12h4l3-7 4 14 3-7h4"/></svg>',
            items: [
                {
                    id: 'monitor', label: '盘中盯盘台',
                    keywords: '监控 市场监控 涨跌分布 播报 应急 红线',
                    views: [
                        { id: 'monitor', label: '盘中监控详情', keywords: '监控 市场监控 涨跌分布' },
                        { id: 'intraday-alert', label: '盘中播报', keywords: '播报 实时盯盘 预警' },
                        { id: 'trading-v3-intraday', label: '盘中应急', tradingView: 'intraday', keywords: '红线 应急 退出 v3' }
                    ]
                },
                {
                    id: 'market-radar', label: '异动与机会',
                    keywords: '雷达 盘中异动 拉升 狩猎 作战',
                    views: [
                        { id: 'market-radar', label: '异动雷达', keywords: '雷达 盘中异动 拉升' },
                        { id: 'hunter', label: '狩猎场', keywords: '狩猎 机会' },
                        { id: 'intraday-battle', label: '盘中作战', keywords: '作战 实盘盯盘' }
                    ]
                }
            ]
        },
        {
            id: 'market',
            label: '大盘与板块',
            icon: '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8"><circle cx="12" cy="12" r="9"/><path d="M3.6 9h16.8M3.6 15h16.8M12 3a14 14 0 0 0 0 18M12 3a14 14 0 0 1 0 18"/></svg>',
            items: [
                { id: 'market-context', label: '市场环境', keywords: '广度 指数 环境' },
                { id: 'market-stage', label: '大盘走势阶段', keywords: '日周月 走势 阶段' },
                { id: 'sentiment', label: '市场情绪与风格', keywords: '情绪 连板 风格 涨跌停' },
                { id: 'sector', label: '板块分析', keywords: '板块 异动 热度 轮动 sector-movement sector-rotation sector-heat' },
                { id: 'concept', label: '概念与行业', keywords: '概念 行业 题材 concept3 concept5 industry3 industry5' },
                { id: 'industry-breadth', label: '行业均线宽度', keywords: '均线 宽度 20日 30日' },
                { id: 'period-drawdowns', label: '区间高点回撤', keywords: '回撤 高点 TMT' },
                { id: 'macro-release', label: '宏观经济原表', keywords: '宏观 统计局 CPI PMI' },
                { id: 'global-context', label: '外围与大类资产', keywords: '外围 美股 商品 汇率 ETF' },
                { id: 'global-futures', label: '全球期货监测', keywords: '期货 CFD 纳指 黄金 原油' }
            ]
        },
        {
            id: 'flow',
            label: '资金与个股',
            icon: '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8"><path d="M4 19V9M10 19V5M16 19v-7M22 19v-10"/></svg>',
            items: [
                { id: 'capital', label: '个股资金', keywords: '资金流 主力净流入 capital-rt' },
                { id: 'broad-etf-flow', label: '宽基 ETF 资金', keywords: '宽基 ETF 申赎 份额 机构' },
                { id: 'mainforce', label: '主力行为', keywords: '主力 行为 建仓 出货' },
                { id: 'alist', label: '龙虎榜', keywords: '龙虎榜 席位 游资' },
                { id: 'seat-observation', label: '公开席位观察', keywords: '席位 观察 营业部' },
                { id: 'fused', label: '个股热榜', keywords: '热榜 人气 东财 同花顺 雪球 新浪 ths east xq sina' },
                { id: 'strong', label: '强势股', keywords: '强势 连板 多日 multi3 multi5' },
                { id: 'stock-list', label: '全市场股票', keywords: '全市场 股票列表 查股' }
            ]
        },
        {
            id: 'strategy',
            label: '选股与策略',
            icon: '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8"><path d="M12 2l3 7h7l-5.5 4.2L18.5 21 12 16.5 5.5 21l2-7.8L2 9h7z"/></svg>',
            items: [
                {
                    id: 'strategy-today', label: '票池',
                    keywords: '票池 活水池 今日策略 策略选股结果 候选 AI推荐 建议 持仓 动态变化'
                },
                { id: 'screen', label: '自己选股', keywords: '条件 筛选 选股器' },
                {
                    id: 'strategy-center', label: '策略灵不灵',
                    keywords: '竞技 策略中心 排名 回测 验证 跟踪 自进化 进化日志',
                    views: [
                        { id: 'strategy-center', label: '哪个策略准', keywords: '竞技 策略中心 排名' },
                        { id: 'strategy-backtest', label: '历史回测', keywords: '回测 验证 validation' },
                        { id: 'trading-v3-hypotheses', label: '之前的判断对没对', keywords: '假设 连续跟踪 复盘 v3' },
                        { id: 'evolution-log', label: '系统进化日志', keywords: '自进化 权重 影子对照 复盘 概率校准' }
                    ]
                }
            ]
        },
        {
            id: 'portfolio',
            label: '持仓与模拟盘',
            icon: '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8"><rect x="3" y="6" width="18" height="14" rx="2"/><path d="M8 6V4a2 2 0 0 1 2-2h4a2 2 0 0 1 2 2v2M15 13h3"/></svg>',
            items: [
                { id: 'portfolio', label: '我的实盘持仓', keywords: '实盘 自选 真实持仓 盈亏 加减仓 5档资金流' },
                { id: 'trading', label: '统一模拟盘', keywords: '统一模拟盘 模拟交易账本 净值 09:26 竞价建仓 模拟持仓' },
                { id: 'planb-auction', label: 'Plan B 竞价对照', keywords: '国内主线 模拟盘 竞价过滤 高开比例 收益 回撤' },
                { id: 'frozen-forward', label: '2027 冻结组合', keywords: '模拟盘 每日选股 买卖 收益 净值 B超短 平稳回踩 创业板ETF 159915' }
            ]
        },
        {
            id: 'intel',
            label: '资讯与AI',
            icon: '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8"><path d="M4 5h16v11H8l-4 4V5z"/></svg>',
            items: [
                { id: 'news', label: '财经快讯', keywords: '快讯 新闻 财联社' },
                { id: 'notice', label: '个股公告', keywords: '公告 披露 业绩' },
                { id: 'research-radar', label: '研报雷达', keywords: '研报 券商 题材雷达' },
                { id: 'commentary', label: '股评监控', keywords: '股评 观点 舆情' },
                { id: 'ai-stock', label: '股票问答', keywords: 'AI 个股问答 诊断' },
                { id: 'ai-general', label: '通用问答', keywords: 'AI 通用助手 对话' }
            ]
        },
        {
            id: 'ops',
            label: '系统运维',
            icon: '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8"><circle cx="12" cy="12" r="3"/><path d="M19.4 15a1.7 1.7 0 0 0 .3 1.8l.1.1a2 2 0 1 1-2.8 2.8l-.1-.1a1.7 1.7 0 0 0-1.8-.3 1.7 1.7 0 0 0-1 1.5V21a2 2 0 1 1-4 0v-.1a1.7 1.7 0 0 0-1-1.5 1.7 1.7 0 0 0-1.8.3l-.1.1a2 2 0 1 1-2.8-2.8l.1-.1a1.7 1.7 0 0 0 .3-1.8 1.7 1.7 0 0 0-1.5-1H3a2 2 0 1 1 0-4h.1a1.7 1.7 0 0 0 1.5-1 1.7 1.7 0 0 0-.3-1.8l-.1-.1a2 2 0 1 1 2.8-2.8l.1.1a1.7 1.7 0 0 0 1.8.3h.1a1.7 1.7 0 0 0 1-1.5V3a2 2 0 1 1 4 0v.1a1.7 1.7 0 0 0 1 1.5 1.7 1.7 0 0 0 1.8-.3l.1-.1a2 2 0 1 1 2.8 2.8l-.1.1a1.7 1.7 0 0 0-.3 1.8v.1a1.7 1.7 0 0 0 1.5 1H21a2 2 0 1 1 0 4h-.1a1.7 1.7 0 0 0-1.5 1z"/></svg>',
            items: [
                { id: 'command-center', label: '🧭 全景指挥中心', keywords: '全景 指挥中心 双AI Gemini GPT 阿里云 电脑 流程 续推 用量 缓存' },
                { id: 'scheduler', label: '调度管理', keywords: '调度 定时任务 cron' },
                { id: 'quant-workbench', label: '量化工作台', keywords: '量化 能力 证据' },
                {
                    id: 'datasource', label: '诊断与验收',
                    keywords: '数据源 监控 采集 覆盖率 验收 发布 版本 部署',
                    views: [
                        { id: 'datasource', label: '数据获取监控', keywords: '数据源 监控 采集 覆盖率' },
                        { id: 'engineering-acceptance', label: '工程验收', keywords: '验收 发布 版本 部署' }
                    ]
                }
            ]
        }
    ];

    var workspaceByTab = Object.create(null);
    var itemByTab = Object.create(null);
    // A view is a page shown under one menu item; it keeps its own tab id so old links still work.
    var canonicalByTab = Object.create(null);
    var viewByTab = Object.create(null);
    WORKSPACES.forEach(function (ws) {
        ws.items.forEach(function (it) {
            workspaceByTab[it.id] = ws;
            itemByTab[it.id] = it;
            canonicalByTab[it.id] = it.id;
            (it.views || []).forEach(function (view) {
                workspaceByTab[view.id] = ws;
                canonicalByTab[view.id] = it.id;
                viewByTab[view.id] = view;
            });
        });
    });
    // Keep archived simulation tab IDs routable under the portfolio workspace without cluttering the top nav bar.
    var portfolioWsRef = WORKSPACES.find(function (w) { return w.id === 'portfolio'; });
    if (portfolioWsRef) {
        ['trading-v3-positions', 'qmt-strategy-results', 'sim-trade'].forEach(function (legacyId) {
            workspaceByTab[legacyId] = portfolioWsRef;
            canonicalByTab[legacyId] = 'trading';
        });
    }

    var currentMode = 'modern';
    var activeTabId = 'my-cockpit';
    var activeCanonicalId = 'my-cockpit';
    var cmdSelectedIndex = 0;
    var cmdVisibleItems = [];
    var booted = false;

    function esc(value) {
        return String(value == null ? '' : value)
            .replace(/&/g, '&amp;')
            .replace(/</g, '&lt;')
            .replace(/>/g, '&gt;')
            .replace(/"/g, '&quot;')
            .replace(/'/g, '&#39;');
    }

    function normalizeMode(raw) {
        var s = String(raw || '').trim().toLowerCase();
        if (s === 'classic' || s === 'old' || s === 'legacy') return 'classic';
        if (s === 'modern' || s === 'new' || s === 'v2') return 'modern';
        return '';
    }

    function readStorageMode() {
        try {
            if (typeof localStorage !== 'undefined' && localStorage) {
                return normalizeMode(localStorage.getItem(STORAGE_KEY));
            }
        } catch (e) {}
        return '';
    }

    function writeStorageMode(mode) {
        try {
            if (typeof localStorage !== 'undefined' && localStorage) {
                localStorage.setItem(STORAGE_KEY, mode);
            }
        } catch (e) {}
    }

    function resolveInitialMode(searchStr) {
        try {
            var q = searchStr != null ? searchStr : (typeof window !== 'undefined' && window.location ? window.location.search : '');
            var params = new URLSearchParams(q || '');
            var fromUrl = normalizeMode(params.get('ui'));
            if (fromUrl) {
                writeStorageMode(fromUrl);
                return fromUrl;
            }
        } catch (e) {}
        return readStorageMode() || 'modern';
    }

    function findWorkspaceForTab(tabId) {
        var key = String(tabId || 'workbench');
        return workspaceByTab[key] || WORKSPACES[0];
    }

    function cleanDisplayTitle(tabId, rawTitle) {
        var item = itemByTab[canonicalByTab[tabId]] || itemByTab[activeCanonicalId];
        var view = viewByTab[tabId];
        if (item && item.label) return view && view.id !== item.id ? item.label + ' · ' + view.label : item.label;
        var text = String(rawTitle || tabId || '').trim();
        return text.replace(/^[^\u4e00-\u9fa5A-Za-z0-9]+/, '').trim() || text;
    }

    function refreshTitle(tabId) {
        if (typeof document === 'undefined') return;
        var titleEl = document.getElementById('pageTitle');
        if (!titleEl) return;
        var id = String(tabId || activeTabId || 'workbench');
        var raw = (typeof root !== 'undefined' && root.PAGE_TITLES && root.PAGE_TITLES[id]) || id;
        titleEl.textContent = currentMode === 'modern' ? cleanDisplayTitle(id, raw) : raw;
    }

    function updateToggleButton() {
        if (typeof document === 'undefined') return;
        var btn = document.getElementById('uiShellToggleBtn');
        if (!btn) return;
        var isModern = currentMode === 'modern';
        btn.setAttribute('aria-pressed', isModern ? 'true' : 'false');
        btn.setAttribute('title', isModern ? '当前为新版布局，点击切回旧版整体页面' : '当前为旧版整体页面，点击切换新版布局');
        btn.innerHTML =
            '<span class="ui-shell-toggle-dot" aria-hidden="true"></span>' +
            '<span class="ui-shell-toggle-tag">' + (isModern ? '新版' : '旧版') + '</span>' +
            '<span>' + (isModern ? '切回旧版' : '体验新版') + '</span>';
    }

    function activateTab(tabId) {
        var item = itemByTab[tabId];
        if (item && item.tradingView && typeof root.openTradingModule === 'function') {
            root.openTradingModule(item.id);
            return;
        }
        if (typeof root.switchTab === 'function') {
            root.switchTab(tabId);
        }
    }

    function renderModernRail() {
        if (typeof document === 'undefined') return;
        var rail = document.getElementById('modernRail');
        if (!rail) return;
        var activeWs = findWorkspaceForTab(activeCanonicalId);
        var html = '' +
            '<div class="modern-rail-head">' +
                '<button type="button" class="modern-brand" onclick="ProBigAUiShell.navigate(\'my-cockpit\')" aria-label="返回今日交易">' +
                    '<span class="modern-brand-mark">PB</span>' +
                    '<span class="modern-brand-text"><strong>ProBigA</strong><span>5万纯股实战台</span></span>' +
                '</button>' +
            '</div>' +
            '<div class="modern-rail-search">' +
                '<button type="button" class="modern-rail-search-btn" onclick="ProBigAUiShell.openCommandPalette()">' +
                    '<span>搜代码或任意功能…</span><kbd>⌘K</kbd>' +
                '</button>' +
            '</div>' +
            '<div class="modern-rail-scroll">' +
                '<div class="modern-rail-section-label">核心实战（5页直达）</div>' +
                '<div class="modern-pin-list">';
        PINNED_ITEMS.forEach(function (pin) {
            var isCurrent = Array.isArray(pin.matchTabs)
                ? pin.matchTabs.indexOf(activeCanonicalId) !== -1
                : activeCanonicalId === pin.id;
            html += '<button type="button" class="modern-pin-btn' + (isCurrent ? ' active' : '') + '" data-modern-pin="' + esc(pin.id) + '" onclick="ProBigAUiShell.navigate(\'' + esc(pin.id) + '\')">' +
                '<span>' + esc(pin.label) + '</span>' +
                '<span class="modern-pin-badge">' + esc(pin.badge) + '</span>' +
                '</button>';
        });
        var moreOpen = !PINNED_IDS[activeCanonicalId];
        try {
            if (typeof localStorage !== 'undefined' && localStorage.getItem(MORE_WS_STORAGE_KEY) === '1') moreOpen = true;
        } catch (e) {}
        html += '</div>' +
            '<div style="margin-top:12px;border-top:1px solid rgba(148,163,184,0.18);padding-top:10px">' +
            '<button type="button" id="modernMoreWsToggle" onclick="ProBigAUiShell.toggleMoreWorkspaces()" style="width:100%;display:flex;justify-content:space-between;align-items:center;padding:6px 8px;border:none;border-radius:8px;background:rgba(148,163,184,0.1);color:#94a3b8;font-size:11.5px;font-weight:700;cursor:pointer">' +
                '<span>🔬 研究与系统后台</span><span>' + (moreOpen ? '▾' : '▸') + '</span>' +
            '</button>' +
            '<div class="modern-ws-list" id="modernMoreWsList" style="margin-top:6px;' + (moreOpen ? '' : 'display:none') + '">';
        WORKSPACES.forEach(function (ws) {
            var isWsActive = activeWs && activeWs.id === ws.id;
            var targetTab = ws.items[0] ? ws.items[0].id : 'workbench';
            html += '<button type="button" class="modern-ws-btn' + (isWsActive ? ' active' : '') + '" data-modern-ws="' + esc(ws.id) + '" aria-current="' + (isWsActive ? 'true' : 'false') + '" onclick="ProBigAUiShell.openWorkspace(\'' + esc(ws.id) + '\',\'' + esc(targetTab) + '\')">' +
                ws.icon +
                '<span>' + esc(ws.label) + '</span>' +
                '<span class="modern-ws-count">' + ws.items.length + '</span>' +
                '</button>';
        });
        html += '</div></div></div>' +
            '<div class="modern-rail-foot">' +
                '<div class="modern-safety-pill">' +
                    '<span class="modern-safety-dot" aria-hidden="true"></span>' +
                    '<div><strong>V2 极简实战模式</strong><span>绝不自动下单 · ⌘K 随时搜全站</span></div>' +
                '</div>' +
            '</div>';
        rail.innerHTML = html;
    }

    function renderModernSubTabs() {
        if (typeof document === 'undefined') return;
        var bar = document.getElementById('modernSubTabs');
        if (!bar) return;
        if (HIDDEN_SUBTAB_IDS[activeCanonicalId]) {
            bar.style.display = 'none';
            bar.innerHTML = '';
            return;
        }
        var fg = FOREGROUND_SUBTAB_GROUPS[activeCanonicalId];
        if (fg) {
            bar.style.display = '';
            var fgHtml = '<span class="modern-subtab-ws">' + esc(fg.label) + '</span><div class="modern-subtab-list" role="tablist">';
            fg.items.forEach(function (item) {
                var isCurrent = item.id === activeCanonicalId;
                fgHtml += '<button type="button" role="tab" aria-selected="' + (isCurrent ? 'true' : 'false') + '" class="modern-subtab-btn' + (isCurrent ? ' active' : '') + '" data-modern-subtab="' + esc(item.id) + '" onclick="ProBigAUiShell.navigate(\'' + esc(item.id) + '\')">' +
                    '<span>' + esc(item.label) + '</span>' +
                    '</button>';
            });
            fgHtml += '</div>';
            bar.innerHTML = fgHtml;
            return;
        }
        bar.style.display = '';
        var activeWs = findWorkspaceForTab(activeCanonicalId);
        var html = '<span class="modern-subtab-ws">' + esc(activeWs.label) + '</span><div class="modern-subtab-list" role="tablist">';
        activeWs.items.forEach(function (item) {
            var isCurrent = item.id === activeCanonicalId;
            html += '<button type="button" role="tab" aria-selected="' + (isCurrent ? 'true' : 'false') + '" class="modern-subtab-btn' + (isCurrent ? ' active' : '') + '" data-modern-subtab="' + esc(item.id) + '" onclick="ProBigAUiShell.navigate(\'' + esc(item.id) + '\')">' +
                '<span>' + esc(item.label) + '</span>' +
                (item.keep ? '<span class="modern-subtab-keep">保留</span>' : '') +
                '</button>';
        });
        html += '</div>';
        bar.innerHTML = html;
    }

    function renderViewTabs() {
        if (typeof document === 'undefined') return;
        var bar = document.getElementById('shellViewTabs');
        if (!bar) return;
        var item = itemByTab[activeCanonicalId];
        if (!item || !item.views) {
            bar.hidden = true;
            bar.innerHTML = '';
            return;
        }
        var html = item.viewsLabel ? '<span class="shell-view-label">' + esc(item.viewsLabel) + '</span>' : '';
        item.views.forEach(function (view) {
            var isCurrent = view.id === activeTabId;
            html += '<button type="button" role="tab" aria-selected="' + (isCurrent ? 'true' : 'false') + '" class="shell-view-btn' + (isCurrent ? ' active' : '') + '" data-shell-view="' + esc(view.id) + '" onclick="ProBigAUiShell.navigate(\'' + esc(view.id) + '\')">' + esc(view.label) + '</button>';
        });
        bar.innerHTML = html;
        bar.hidden = false;
    }

    function filterCommandItems(rawQuery) {
        var q = String(rawQuery || '').trim().toLowerCase();
        var items = [];
        if (/^\d{6}$/.test(q)) {
            items.push({
                kind: 'stock',
                code: q,
                label: '查看个股详情：' + q,
                meta: '个股直达 · 回车打开'
            });
        }
        WORKSPACES.forEach(function (ws) {
            ws.items.forEach(function (it) {
                var entries = [it].concat((it.views || []).filter(function (view) { return view.id !== it.id; }));
                entries.forEach(function (entry) {
                    var hay = [entry.label, it.label, ws.label, entry.id, entry.keywords || '', it.keywords || ''].join(' ').toLowerCase();
                    if (!q || q.split(/\s+/).every(function (tok) { return hay.indexOf(tok) !== -1; })) {
                        items.push({
                            kind: 'tab',
                            id: entry.id,
                            label: entry === it ? it.label : it.label + ' · ' + entry.label,
                            meta: ws.label + (PRESERVED_TABS[entry.id] ? ' · 保留原页' : '')
                        });
                    }
                });
            });
        });
        return items.slice(0, 20);
    }

    function renderCommandResults() {
        if (typeof document === 'undefined') return;
        var listEl = document.getElementById('modernCmdList');
        var inputEl = document.getElementById('modernCmdInput');
        if (!listEl) return;
        var q = inputEl ? inputEl.value : '';
        cmdVisibleItems = filterCommandItems(q);
        if (cmdSelectedIndex >= cmdVisibleItems.length) cmdSelectedIndex = 0;
        if (!cmdVisibleItems.length) {
            listEl.innerHTML = '<div class="modern-cmd-empty">未找到匹配的股票代码或功能页面</div>';
            return;
        }
        listEl.innerHTML = cmdVisibleItems.map(function (entry, idx) {
            return '<button type="button" class="modern-cmd-item' + (idx === cmdSelectedIndex ? ' selected' : '') + '" data-cmd-idx="' + idx + '" onclick="ProBigAUiShell.runCommandItem(' + idx + ')">' +
                '<span>' + esc(entry.label) + '</span>' +
                '<span class="modern-cmd-meta">' + esc(entry.meta) + '</span>' +
                '</button>';
        }).join('');
    }

    function openCommandPalette() {
        if (typeof document === 'undefined') return;
        if (currentMode !== 'modern') setMode('modern');
        var backdrop = document.getElementById('modernCommandPalette');
        var input = document.getElementById('modernCmdInput');
        if (!backdrop) return;
        cmdSelectedIndex = 0;
        backdrop.classList.add('open');
        backdrop.setAttribute('aria-hidden', 'false');
        if (input) {
            input.value = '';
            renderCommandResults();
            setTimeout(function () { input.focus(); }, 10);
        }
    }

    function closeCommandPalette() {
        if (typeof document === 'undefined') return;
        var backdrop = document.getElementById('modernCommandPalette');
        if (!backdrop) return;
        backdrop.classList.remove('open');
        backdrop.setAttribute('aria-hidden', 'true');
    }

    function runCommandItem(index) {
        var entry = cmdVisibleItems[index];
        if (!entry) return;
        closeCommandPalette();
        if (entry.kind === 'stock' && typeof root.openStockDetail === 'function') {
            root.openStockDetail(entry.code);
            return;
        }
        if (entry.kind === 'tab') {
            activateTab(entry.id);
        }
    }

    function onCommandKeydown(event) {
        if (!event) return;
        if (event.key === 'Escape') {
            event.preventDefault();
            closeCommandPalette();
            return;
        }
        if (event.key === 'ArrowDown') {
            event.preventDefault();
            if (cmdVisibleItems.length) {
                cmdSelectedIndex = (cmdSelectedIndex + 1) % cmdVisibleItems.length;
                renderCommandResults();
            }
            return;
        }
        if (event.key === 'ArrowUp') {
            event.preventDefault();
            if (cmdVisibleItems.length) {
                cmdSelectedIndex = (cmdSelectedIndex - 1 + cmdVisibleItems.length) % cmdVisibleItems.length;
                renderCommandResults();
            }
            return;
        }
        if (event.key === 'Enter') {
            event.preventDefault();
            runCommandItem(cmdSelectedIndex);
        }
    }

    function applyModeDom() {
        if (typeof document === 'undefined') return;
        var isModern = currentMode === 'modern';
        if (document.documentElement) {
            document.documentElement.setAttribute('data-ui-shell', currentMode);
        }
        if (document.body) {
            document.body.classList.toggle('ui-shell-modern', isModern);
            document.body.setAttribute('data-ui-shell', currentMode);
        }
        updateToggleButton();
        if (isModern) {
            renderModernRail();
            renderModernSubTabs();
        }
        renderViewTabs();
        renderRecentTabs();
        refreshTitle(activeTabId);
        if (typeof window !== 'undefined' && typeof Event === 'function') {
            try { window.dispatchEvent(new Event('resize')); } catch (e) {}
        }
    }

    function setMode(mode, options) {
        var next = normalizeMode(mode) || 'modern';
        currentMode = next;
        if (!options || options.persist !== false) {
            writeStorageMode(next);
        }
        applyModeDom();
        return currentMode;
    }

    function toggleMode() {
        return setMode(currentMode === 'modern' ? 'classic' : 'modern');
    }

    var RECENT_TABS_KEY = 'probiga_recent_tabs_v1';
    var MAX_RECENT_TABS = 12;
    var recentTabs = loadRecentTabs();

    function loadRecentTabs() {
        try {
            var raw = typeof localStorage !== 'undefined' && localStorage ? localStorage.getItem(RECENT_TABS_KEY) : '';
            if (!raw) return [];
            var arr = JSON.parse(raw);
            return Array.isArray(arr) ? arr.filter(function (x) { return x && x.id && x.label; }).slice(-MAX_RECENT_TABS) : [];
        } catch (e) { return []; }
    }
    function saveRecentTabs() {
        try {
            if (typeof localStorage !== 'undefined' && localStorage) {
                localStorage.setItem(RECENT_TABS_KEY, JSON.stringify(recentTabs));
            }
        } catch (e) {}
    }
    function ensureRecentTabsStyle() {
        if (typeof document === 'undefined' || document.getElementById('recentTabsStyle')) return;
        var st = document.createElement('style');
        st.id = 'recentTabsStyle';
        st.textContent = [
            '.recent-tabs-bar{position:sticky;top:0;z-index:55;display:flex;align-items:center;gap:6px;padding:6px 16px;background:#f1f5f9;border-bottom:1px solid #e2e8f0;overflow-x:auto;scrollbar-width:none;min-height:38px;box-sizing:border-box}',
            '.recent-tabs-bar::-webkit-scrollbar{display:none}',
            'body.has-recent-tabs .main-content > .header{top:var(--recent-tabs-h,38px)}',
            'body.has-recent-tabs.ui-shell-modern .modern-subtabs{top:calc(var(--ms-header-h,56px) + var(--recent-tabs-h,38px))}',
            '.recent-tabs-label{font-size:11.5px;color:#64748b;font-weight:600;white-space:nowrap;margin-right:2px}',
            '.recent-tab{display:inline-flex;align-items:center;gap:6px;padding:4px 10px;border-radius:7px;font-size:12px;font-weight:600;color:#475569;background:#e2e8f0;border:1px solid transparent;cursor:pointer;white-space:nowrap;transition:all .12s}',
            '.recent-tab:hover{background:#fff;color:#0f172a;border-color:#cbd5e1}',
            '.recent-tab.active{background:#fff;color:#1d4ed8;border-color:#93c5fd;box-shadow:0 1px 2px rgba(37,99,235,.08)}',
            '.recent-tab-dot{width:6px;height:6px;border-radius:50%;background:#2563eb;display:inline-block}',
            '.recent-tab-x{border:none;background:none;color:#94a3b8;font-size:13px;line-height:1;padding:0 2px;cursor:pointer;border-radius:4px}',
            '.recent-tab-x:hover{color:#dc2626;background:#fee2e2}',
            '.recent-tabs-clear{margin-left:auto;border:1px solid #cbd5e1;background:#fff;color:#64748b;font-size:11.5px;padding:3px 9px;border-radius:6px;cursor:pointer;white-space:nowrap}',
            '.recent-tabs-clear:hover{color:#0f172a;border-color:#94a3b8}'
        ].join('\n');
        document.head.appendChild(st);
    }
    function resolveRecentLabel(tabId) {
        var id = String(tabId || '');
        var p = PINNED_ITEMS.find(function (x) { return x.id === id; });
        if (p && p.label) return cleanDisplayTitle(id, p.label);
        for (var i = 0; i < WORKSPACES.length; i++) {
            var items = WORKSPACES[i].items || [];
            for (var j = 0; j < items.length; j++) {
                if (items[j].id === id && items[j].label) return cleanDisplayTitle(id, items[j].label);
                var views = items[j].views || [];
                for (var k = 0; k < views.length; k++) {
                    if (views[k].id === id && views[k].label) return cleanDisplayTitle(id, views[k].label);
                }
            }
        }
        var raw = (typeof root !== 'undefined' && root.PAGE_TITLES && root.PAGE_TITLES[id]) || id;
        return cleanDisplayTitle(id, raw);
    }
    function recordRecentTab(tabId) {
        if (!tabId) return;
        var label = resolveRecentLabel(tabId);
        var idx = -1;
        for (var i = 0; i < recentTabs.length; i++) {
            if (recentTabs[i].id === tabId) { idx = i; break; }
        }
        if (idx >= 0) {
            recentTabs[idx].label = label;
        } else {
            recentTabs.push({ id: tabId, label: label });
            while (recentTabs.length > MAX_RECENT_TABS) recentTabs.shift();
        }
        saveRecentTabs();
    }
    function renderRecentTabs() {
        if (typeof document === 'undefined') return;
        var bar = document.getElementById('recentTabsBar');
        if (!bar) return;
        ensureRecentTabsStyle();
        if (currentMode === 'modern' || !recentTabs.length) {
            bar.style.display = 'none';
            if (document.body) document.body.classList.remove('has-recent-tabs');
            if (document.documentElement) document.documentElement.style.setProperty('--recent-tabs-h', '0px');
            return;
        }
        bar.style.display = 'flex';
        var html = '<span class="recent-tabs-label">最近打开</span>' + recentTabs.map(function (t) {
            var isAct = t.id === activeTabId;
            var safeId = esc(t.id);
            var closeHtml = recentTabs.length > 1
                ? '<button type="button" class="recent-tab-x" title="关闭此标签" onclick="event.stopPropagation();ProBigAUiShell.closeRecentTab(\'' + safeId + '\')">×</button>'
                : '';
            return '<div class="recent-tab' + (isAct ? ' active' : '') + '" role="tab" aria-selected="' + (isAct ? 'true' : 'false') + '" onclick="ProBigAUiShell.navigate(\'' + safeId + '\')">'
                + (isAct ? '<span class="recent-tab-dot"></span>' : '')
                + '<span>' + esc(t.label) + '</span>' + closeHtml + '</div>';
        }).join('');
        if (recentTabs.length > 1) {
            html += '<button type="button" class="recent-tabs-clear" onclick="ProBigAUiShell.closeOtherRecentTabs()">关闭其他</button>';
        }
        bar.innerHTML = html;
        if (document.body) document.body.classList.add('has-recent-tabs');
        if (document.documentElement) document.documentElement.style.setProperty('--recent-tabs-h', (bar.offsetHeight || 38) + 'px');
    }
    function closeRecentTab(tabId) {
        var idx = -1;
        for (var i = 0; i < recentTabs.length; i++) {
            if (recentTabs[i].id === tabId) { idx = i; break; }
        }
        if (idx < 0) return;
        recentTabs.splice(idx, 1);
        saveRecentTabs();
        if (tabId === activeTabId && recentTabs.length) {
            var next = recentTabs[Math.min(idx, recentTabs.length - 1)];
            activateTab(next.id);
        } else {
            renderRecentTabs();
        }
    }
    function closeOtherRecentTabs() {
        recentTabs = recentTabs.filter(function (t) { return t.id === activeTabId; });
        saveRecentTabs();
        renderRecentTabs();
    }

    function syncActiveTab(tabId, canonicalId) {
        activeTabId = String(tabId || activeTabId || 'workbench');
        activeCanonicalId = String(canonicalByTab[activeTabId] || canonicalId || tabId || activeCanonicalId || 'workbench');
        if (currentMode === 'modern') {
            renderModernRail();
            renderModernSubTabs();
        }
        renderViewTabs();
        refreshTitle(activeTabId);
        recordRecentTab(activeTabId);
        renderRecentTabs();
    }

    function toggleMoreWorkspaces() {
        var list = document.getElementById('modernMoreWsList');
        var btn = document.getElementById('modernMoreWsToggle');
        if (!list) return;
        var willOpen = list.style.display === 'none';
        list.style.display = willOpen ? '' : 'none';
        if (btn) btn.innerHTML = '<span>🔬 研究与系统后台</span><span>' + (willOpen ? '▾' : '▸') + '</span>';
        try {
            if (typeof localStorage !== 'undefined' && localStorage) {
                localStorage.setItem(MORE_WS_STORAGE_KEY, willOpen ? '1' : '0');
            }
        } catch (e) {}
    }

    function openWorkspace(wsId, fallbackTab) {
        var ws = WORKSPACES.find(function (w) { return w.id === wsId; }) || WORKSPACES[0];
        var nextTab = (ws && ws.items && ws.items[0] && ws.items[0].id) || fallbackTab || 'workbench';
        if (ws && ws.items.some(function (it) { return it.id === activeCanonicalId; })) {
            return;
        }
        activateTab(nextTab);
    }

    function bindGlobalShortcuts() {
        if (booted || typeof document === 'undefined') return;
        booted = true;
        document.addEventListener('keydown', function (event) {
            if ((event.metaKey || event.ctrlKey) && String(event.key || '').toLowerCase() === 'k') {
                if (currentMode === 'modern') {
                    event.preventDefault();
                    openCommandPalette();
                }
            } else if (event.key === 'Escape') {
                var backdrop = document.getElementById('modernCommandPalette');
                if (backdrop && backdrop.classList.contains('open')) {
                    closeCommandPalette();
                }
            }
        });
    }

    function init() {
        currentMode = resolveInitialMode();
        applyModeDom();
        bindGlobalShortcuts();
    }

    var api = {
        STORAGE_KEY: STORAGE_KEY,
        PINNED_ITEMS: PINNED_ITEMS,
        WORKSPACES: WORKSPACES,
        getMode: function () { return currentMode; },
        resolveInitialMode: resolveInitialMode,
        findWorkspaceForTab: findWorkspaceForTab,
        cleanDisplayTitle: cleanDisplayTitle,
        filterCommandItems: filterCommandItems,
        setMode: setMode,
        toggleMode: toggleMode,
        syncActiveTab: syncActiveTab,
        closeRecentTab: closeRecentTab,
        closeOtherRecentTabs: closeOtherRecentTabs,
        refreshTitle: refreshTitle,
        navigate: activateTab,
        openWorkspace: openWorkspace,
        toggleMoreWorkspaces: toggleMoreWorkspaces,
        openCommandPalette: openCommandPalette,
        closeCommandPalette: closeCommandPalette,
        renderCommandResults: renderCommandResults,
        runCommandItem: runCommandItem,
        onCommandKeydown: onCommandKeydown,
        init: init
    };

    if (typeof module !== 'undefined' && module.exports) {
        module.exports = api;
    }
    if (root) {
        root.ProBigAUiShell = api;
        root.toggleUiShellMode = toggleMode;
    }
    if (typeof document !== 'undefined') {
        if (document.readyState === 'loading') {
            document.addEventListener('DOMContentLoaded', init);
        } else {
            init();
        }
    }
})(typeof window !== 'undefined' ? window : globalThis);
