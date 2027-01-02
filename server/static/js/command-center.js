/* ProBigA Panoramic Command Center V3 Frontend Module
 * Powered by /api/command-center/overview, /events, /sessions, and /hosts/register.
 */
(function (root) {
    'use strict';

    var API_BASE = '/api/command-center';
    var state = {
        container: null,
        options: null,
        overview: null,
        selectedSessionId: null,
        sessionDetail: null,
        latestEventSeq: 0,
        usageFilter: 'all',
        desktopFilter: 'codex',
        desktopDrafts: {},
        flowFilter: 'all',
        aiSubView: 'unified',
        shareTab: 'deliverables',
        composerTarget: 'both',
        quoteMessage: null,
        pollTimer: null,
        eventTimer: null,
        busySend: false
    };

    function esc(v) {
        return String(v == null ? '' : v)
            .replace(/&/g, '&amp;')
            .replace(/</g, '&lt;')
            .replace(/>/g, '&gt;')
            .replace(/"/g, '&quot;')
            .replace(/'/g, '&#39;');
    }

    function humanizeTitle(raw) {
        var s = String(raw == null ? '' : raw).trim();
        if (!s) return '未命名任务';
        if (/qyapi\.weixin\.qq\.com\/cgi-bin\/webhook/i.test(s)) return '企微机器人推送任务';
        if (/^https?:\/\/\S+$/i.test(s)) return '外部接口调用任务';
        return s
            .replace(/^#+\s*/, '')
            .replace(/\*\*(.+?)\*\*/g, '$1')
            .replace(/`([^`]+)`/g, '$1')
            .replace(/\s+/g, ' ')
            .trim();
    }

    function cleanMarkdownPlain(raw) {
        var s = String(raw == null ? '' : raw).trim();
        if (!s) return '';
        if (/<heartbeat\b/i.test(s) || /<message\b/i.test(s)) {
            var msgM = s.match(/<message[^>]*>([\s\S]*?)<\/message>/i);
            var decM = s.match(/<decision[^>]*>([\s\S]*?)<\/decision>/i);
            if (msgM && msgM[1] && msgM[1].trim()) {
                var prefix = (decM && /DONT_NOTIFY/i.test(decM[1])) ? '巡检静默：' : '自动巡检：';
                s = prefix + msgM[1].trim();
            } else {
                s = s.replace(/<\/?(?:heartbeat|automation_id|decision|message)[^>]*>/gi, ' ').replace(/\s+/g, ' ').trim();
            }
        }
        s = s.replace(/\|(?:\s*:?-{2,}:?\s*\|)+/g, ' ');
        s = s.replace(/(?:^|\s)#{1,6}\s+([^\n|]{1,48}?)(?=\s{2,}|\n|\||$)/g, function (_m, h) {
            return '\n【' + h.trim().replace(/\*+/g, '') + '】';
        });
        s = s.replace(/\|\s*\|/g, ' · ').replace(/\s*\|\s*/g, ' · ');
        s = s.replace(/`([^`]+)`/g, '$1')
            .replace(/(?:\s*·\s*){2,}/g, ' · ')
            .replace(/^\s*·\s*|\s*·\s*$/g, '')
            .replace(/[ \t]{2,}/g, ' ')
            .replace(/\n{3,}/g, '\n\n')
            .trim();
        return s;
    }

    function renderHumanHtml(raw) {
        var plain = cleanMarkdownPlain(raw);
        if (!plain) return '';
        return esc(plain)
            .replace(/\*\*([^*]{1,120})\*\*/g, '<strong>$1</strong>')
            .replace(/\*\*/g, '')
            .replace(/\n+/g, '<br>');
    }

    function fmtTokens(n) {
        var v = Number(n || 0);
        if (!Number.isFinite(v) || v <= 0) return '0';
        if (v >= 1e9) return (v / 1e9).toFixed(2) + 'B';
        if (v >= 1e6) return (v / 1e6).toFixed(1) + 'M';
        if (v >= 1e3) return (v / 1e3).toFixed(1) + 'K';
        return String(Math.round(v));
    }

    function apiFetch(url, opts) {
        var init = Object.assign({
            headers: { 'Accept': 'application/json' },
            cache: 'no-store'
        }, opts || {});
        if (init.body && typeof init.body !== 'string') {
            init.body = JSON.stringify(init.body);
            init.headers = Object.assign({}, init.headers, { 'Content-Type': 'application/json' });
        }
        return fetch(url, init).then(function (resp) {
            return resp.json().catch(function () { return {}; }).then(function (data) {
                if (!resp.ok) {
                    var msg = (data && (data.detail || data.message)) || ('请求失败 (' + resp.status + ')');
                    throw new Error(typeof msg === 'string' ? msg : JSON.stringify(msg));
                }
                return data;
            });
        });
    }

    function makeIdemKey(prefix) {
        return (prefix || 'cc') + '-' + Date.now().toString(36) + '-' + Math.random().toString(36).slice(2, 8);
    }

    function setPageStatus(text, isErr) {
        if (state.options && typeof state.options.status === 'function') {
            state.options.status(text, Boolean(isErr));
        }
    }

    function hasActiveDeliveries() {
        var detail = state.sessionDetail;
        if (!detail || !Array.isArray(detail.messages)) return false;
        return detail.messages.some(function (m) {
            return (m.deliveries || []).some(function (d) {
                return d.status === 'QUEUED' || d.status === 'CLAIMED' || d.status === 'RUNNING';
            });
        });
    }

    function clearTimers() {
        if (state.pollTimer) { clearTimeout(state.pollTimer); state.pollTimer = null; }
        if (state.eventTimer) { clearTimeout(state.eventTimer); state.eventTimer = null; }
    }

    function scheduleOverviewPoll() {
        if (state.pollTimer) { clearTimeout(state.pollTimer); state.pollTimer = null; }
        if (!state.options || !state.options.isActive() || !state.container || !state.container.isConnected) return;
        var overviewInterval = document.hidden ? 30000 : 12000;
        state.pollTimer = setTimeout(function () {
            refreshOverview(false);
        }, overviewInterval);
    }

    function scheduleEventPoll() {
        if (state.eventTimer) { clearTimeout(state.eventTimer); state.eventTimer = null; }
        if (!state.options || !state.options.isActive() || !state.container || !state.container.isConnected) return;
        var eventInterval = document.hidden ? 15000 : (hasActiveDeliveries() ? 1500 : 8000);
        state.eventTimer = setTimeout(function () {
            pollEvents();
        }, eventInterval);
    }

    async function pollEvents() {
        if (!state.options || !state.options.isActive()) return;
        try {
            var res = await apiFetch(API_BASE + '/events?after=' + encodeURIComponent(state.latestEventSeq));
            if (typeof res.latest_seq === 'number' && res.latest_seq > state.latestEventSeq) {
                state.latestEventSeq = res.latest_seq;
                if (Array.isArray(res.events) && res.events.length > 0) {
                    await refreshOverview(true);
                    return;
                }
            }
        } catch (_err) {
            // Transient poll failure; next tick retries.
        }
        // Only reschedule event poll — never cancel the overview freshness timer!
        scheduleEventPoll();
    }

    async function refreshSessionDetail(sessionId) {
        if (!sessionId) {
            state.sessionDetail = null;
            return;
        }
        try {
            var res = await apiFetch(API_BASE + '/sessions/' + encodeURIComponent(sessionId));
            state.sessionDetail = res.session || null;
        } catch (_err) {
            state.sessionDetail = null;
        }
    }

    async function refreshOverview(fresh) {
        try {
            var data = await apiFetch(API_BASE + '/overview' + (fresh ? '?fresh=true' : ''));
            state.overview = data;
            if (typeof data.latest_event_seq === 'number') {
                state.latestEventSeq = Math.max(state.latestEventSeq, data.latest_event_seq);
            }
            var sessions = data.sessions || [];
            if (!state.selectedSessionId || !sessions.some(function (s) { return s.id === state.selectedSessionId; })) {
                state.selectedSessionId = sessions.length ? sessions[0].id : null;
            }
            if (state.selectedSessionId) {
                await refreshSessionDetail(state.selectedSessionId);
            } else {
                state.sessionDetail = null;
            }
            render();
            setPageStatus('全景指挥中心已同步 · ' + (data.generated_at || ''), false);
        } catch (err) {
            setPageStatus('全景指挥中心刷新失败：' + err.message, true);
            if (!state.overview && state.container) {
                state.container.innerHTML = '<div class="cc-wrap"><div class="cc-section"><div class="cc-empty">全景指挥中心加载失败：' + esc(err.message) + '</div></div></div>';
            }
        } finally {
            scheduleOverviewPoll();
            scheduleEventPoll();
        }
    }

    function ensureShell() {
        if (!state.container) return;
        if (state.container.querySelector('.cc-wrap')) return;
        state.container.innerHTML =
            '<div class="cc-wrap">' +
            '  <div id="ccTopBar" class="cc-topbar"></div>' +
            '  <section id="ccActionsSec" class="cc-section"></section>' +
            '  <section id="ccDesktopSec" class="cc-section"></section>' +
            '  <section id="ccHostsSec" class="cc-section"></section>' +
            '  <section id="ccUsageSec" class="cc-section"></section>' +
            '  <section id="ccPipelinesSec" class="cc-section"></section>' +
            '  <section id="ccAiSec" class="cc-section"></section>' +
            '</div>' +
            '<div id="ccDrawerOverlay" class="cc-overlay" hidden>' +
            '  <aside class="cc-drawer">' +
            '    <div class="cc-drawer-head"><div><div id="ccDrawerBadge" class="cc-sub"></div><strong id="ccDrawerTitle"></strong></div><button type="button" class="cc-btn" id="ccDrawerClose">关闭 ✕</button></div>' +
            '    <div id="ccDrawerBody" class="cc-drawer-body"></div>' +
            '  </aside>' +
            '</div>' +
            '<div id="ccNewModal" class="cc-overlay center" hidden></div>' +
            '<div id="ccHostModal" class="cc-overlay center" hidden></div>';

        var overlay = state.container.querySelector('#ccDrawerOverlay');
        overlay.addEventListener('click', function (e) { if (e.target === overlay) closeDrawer(); });
        state.container.querySelector('#ccDrawerClose').addEventListener('click', closeDrawer);
    }

    function render() {
        if (!state.container || !state.overview) return;
        ensureShell();
        renderTopBar();
        renderActions();
        renderDesktopSessions();
        renderHostsAndQmt();
        renderUsage();
        renderPipelines();
        renderAiWorkspace();
    }

    function renderTopBar() {
        var ov = state.overview;
        var sum = ov.summary || {};
        var allOnline = sum.hosts_online === sum.hosts_total && sum.hosts_total > 0;
        var el = state.container.querySelector('#ccTopBar');
        el.innerHTML =
            '<div class="cc-topbar-left">' +
            '  <div class="cc-topbar-title">' +
            '    <h2>🧭 全景指挥中心</h2>' +
            '    <span class="cc-badge ' + (allOnline ? 'ok' : 'warn') + '">' + (allOnline ? '● ' : '! ') + esc(sum.hosts_online || 0) + ' / ' + esc(sum.hosts_total || 0) + ' 主机在线</span>' +
            (ov.degraded_sources && ov.degraded_sources.length ? '<span class="cc-badge warn">单源降级：' + esc(ov.degraded_sources.join(', ')) + '</span>' : '') +
            '  </div>' +
            '  <div class="cc-sub">上次全景快照：' + esc(ov.generated_at || '—') + ' · 阿里云公网主服 + Windows 本机 + AI 用量 + 双AI协同 · 网页严禁自动实盘下单</div>' +
            '</div>' +
            '<div class="cc-topbar-right">' +
            '  <button type="button" class="cc-btn primary" id="ccBtnNewDlg">＋ 新建单 / 双AI对话</button>' +
            '  <button type="button" class="cc-btn" id="ccBtnForceRefresh">立即刷新</button>' +
            '  <span class="cc-kpi-pill">待处理 <strong class="' + ((sum.action_count || 0) > 0 ? 'is-err' : 'is-ok') + '">' + esc(sum.action_count || 0) + '</strong></span>' +
            '  <span class="cc-kpi-pill">活跃会话 <strong class="is-pri">' + esc(sum.active_sessions || 0) + '</strong></span>' +
            '</div>';
        el.querySelector('#ccBtnNewDlg').addEventListener('click', openNewSessionModal);
        el.querySelector('#ccBtnForceRefresh').addEventListener('click', function () { refreshOverview(true); });
    }

    var DISMISSED_KEY = 'probiga_cc_dismissed_actions_v1';

    function loadDismissedMap() {
        try {
            var raw = root.localStorage && root.localStorage.getItem(DISMISSED_KEY);
            var parsed = raw ? JSON.parse(raw) : {};
            return parsed && typeof parsed === 'object' ? parsed : {};
        } catch (_e) {
            return {};
        }
    }

    function saveDismissedMap(map) {
        try {
            if (root.localStorage) root.localStorage.setItem(DISMISSED_KEY, JSON.stringify(map || {}));
        } catch (_e) {}
    }

    function actionFingerprint(a) {
        return String(a.id || '') + '|' + String(a.title || '') + '|' + String(a.impact || '').slice(0, 120);
    }

    function kindLabel(kind, level) {
        if (kind === 'pipeline_issue') return '流水线异常';
        if (kind === 'host_offline') return level === 'warning' ? '主机心跳延迟' : '主机失联';
        if (kind === 'host_biz_alert') return '主机业务异常';
        return String(kind || '待处理');
    }

    function renderActions() {
        var allActions = (state.overview && state.overview.actions) || [];
        var dismissed = loadDismissedMap();
        var hiddenCount = 0;
        var actions = allActions.filter(function (a) {
            if (a.kind === 'continue_suggestion' || a.kind === 'decision_required') return true;
            if (dismissed[actionFingerprint(a)]) { hiddenCount += 1; return false; }
            return true;
        });
        var el = state.container.querySelector('#ccActionsSec');
        var body = '';
        if (!actions.length) {
            body = '<div class="cc-empty">' +
                (hiddenCount > 0
                    ? ('当前优先待办均已标记已知晓（已暂隐 ' + hiddenCount + ' 条，出现新异常时会自动重新提示）。')
                    : '当前没有阻塞项、失联主机或等待续推的 AI 任务，全系统运行平稳。') +
                '</div>';
        } else {
            body = actions.map(function (a, idx) {
                if (a.kind === 'continue_suggestion' || a.kind === 'decision_required') {
                    var who = a.provider === 'gpt' ? '◉ GPT (Codex)' : '◆ Gemini (Antigravity)';
                    var hasSug = Boolean(a.next_action_suggestion);
                    return '<div class="cc-action-card ' + (a.requires_decision ? 'err' : 'continue') + '">' +
                        '<div class="cc-sec-head">' +
                        '  <div class="cc-sec-title">' +
                        '    <span class="cc-badge ' + (a.requires_decision ? 'err' : 'warn') + '">' + (a.requires_decision ? '等你拍板' : '待续推（网页版 Tab + 发送）') + '</span>' +
                        '    <strong>' + esc(who) + ' · ' + esc(humanizeTitle(a.session_title)) + '</strong>' +
                        '  </div>' +
                        '  <span class="cc-sub">' + esc(a.created_at || '') + '</span>' +
                        '</div>' +
                        '<div class="cc-sub" style="color:#0f172a;line-height:1.55">' + renderHumanHtml(a.summary || '') + '</div>' +
                        (hasSug ? '<div class="cc-action-draft"><strong>建议下一步：</strong>' + renderHumanHtml(a.next_action_suggestion) + '</div>' : '') +
                        '<div style="display:flex;gap:8px;flex-wrap:wrap">' +
                        (hasSug ? '<button type="button" class="cc-btn primary" data-act-cont="' + idx + '">⚡ 一键采用并继续（Tab+发送）</button>' : '') +
                        (hasSug ? '<button type="button" class="cc-btn" data-act-edit="' + idx + '">✏️ 修改后发送</button>' : '') +
                        '<button type="button" class="cc-btn" data-act-jump="' + esc(a.session_id) + '">切到该对话</button>' +
                        '</div>' +
                        '</div>';
                }
                var btns = [];
                if (a.suggested_prompt || a.kind === 'pipeline_issue' || a.kind === 'host_biz_alert') {
                    btns.push('<button type="button" class="cc-btn primary" data-act-triage="' + idx + '">🤖 交给双AI排查</button>');
                }
                if (a.target_tab) {
                    btns.push('<button type="button" class="cc-btn" data-act-tab="' + esc(a.target_tab) + '">📊 去调度管理查看 →</button>');
                }
                if (a.host_id) {
                    btns.push('<button type="button" class="cc-btn" data-open-host="' + esc(a.host_id) + '">查看主机详情</button>');
                }
                if (a.pipeline_id) {
                    btns.push('<button type="button" class="cc-btn" data-open-pipe="' + esc(a.pipeline_id) + '">查看流程节点</button>');
                }
                btns.push('<button type="button" class="cc-btn" data-act-dismiss="' + idx + '">✓ 已知晓，暂隐本条</button>');
                var rawBlock = a.raw_detail
                    ? '<details style="margin-top:6px"><summary class="cc-sub" style="cursor:pointer;color:#475569">查看原始回执详情</summary><pre style="margin:6px 0 0;padding:8px;background:#f8fafc;border:1px solid #e2e8f0;border-radius:6px;white-space:pre-wrap;word-break:break-all;font-size:11px;max-height:180px;overflow:auto">' + esc(a.raw_detail) + '</pre></details>'
                    : '';
                return '<div class="cc-action-card ' + (a.level === 'error' ? 'err' : '') + '">' +
                    '<div class="cc-sec-head">' +
                    '  <div class="cc-sec-title"><span class="cc-badge ' + (a.level === 'error' ? 'err' : 'warn') + '">' + esc(kindLabel(a.kind, a.level)) + '</span><strong>' + esc(a.title) + '</strong></div>' +
                    '</div>' +
                    '<div class="cc-sub" style="color:#0f172a;line-height:1.55">' + esc(a.impact || '') + '</div>' +
                    rawBlock +
                    '<div style="display:flex;gap:8px;flex-wrap:wrap;margin-top:8px">' + btns.join('') + '</div>' +
                    '</div>';
            }).join('');
        }
        el.innerHTML =
            '<div class="cc-sec-head">' +
            '  <div class="cc-sec-title"><h3>一、需要你处理（优先待办与一键续推）</h3><span class="cc-sub">AI 跑完一轮等待继续时，直接在这里一键 Tab+发送；异常告警可一键交双AI排查</span></div>' +
            (hiddenCount > 0 ? '<button type="button" class="cc-btn" id="ccBtnRestoreDismissed">恢复已暂隐 (' + hiddenCount + ')</button>' : '') +
            '</div>' + body;

        var restoreBtn = el.querySelector('#ccBtnRestoreDismissed');
        if (restoreBtn) {
            restoreBtn.addEventListener('click', function () {
                saveDismissedMap({});
                renderActions();
            });
        }
        el.querySelectorAll('[data-act-cont]').forEach(function (btn) {
            btn.addEventListener('click', function () {
                var a = actions[Number(btn.dataset.actCont)];
                if (a) sendContinueAction(a.session_id, a.provider, a.next_action_suggestion, a.source_message_id);
            });
        });
        el.querySelectorAll('[data-act-edit]').forEach(function (btn) {
            btn.addEventListener('click', function () {
                var a = actions[Number(btn.dataset.actEdit)];
                if (!a) return;
                selectSession(a.session_id).then(function () {
                    state.composerTarget = a.provider;
                    renderAiWorkspace();
                    var ta = state.container.querySelector('#ccComposerInput');
                    if (ta) { ta.value = a.next_action_suggestion || ''; ta.focus(); ta.scrollIntoView({ behavior: 'smooth', block: 'center' }); }
                });
            });
        });
        el.querySelectorAll('[data-act-jump]').forEach(function (btn) {
            btn.addEventListener('click', function () { selectSession(btn.dataset.actJump); });
        });
        el.querySelectorAll('[data-open-host]').forEach(function (btn) {
            btn.addEventListener('click', function () { openHostDrawer(btn.dataset.openHost); });
        });
        el.querySelectorAll('[data-open-pipe]').forEach(function (btn) {
            btn.addEventListener('click', function () { openPipelineDrawer(btn.dataset.openPipe, 0); });
        });
        el.querySelectorAll('[data-act-tab]').forEach(function (btn) {
            btn.addEventListener('click', function () {
                if (typeof root.switchTab === 'function') {
                    root.switchTab(btn.dataset.actTab);
                } else {
                    setPageStatus('请点击左侧导航切换至「调度管理」', false);
                }
            });
        });
        el.querySelectorAll('[data-act-dismiss]').forEach(function (btn) {
            btn.addEventListener('click', function () {
                var a = actions[Number(btn.dataset.actDismiss)];
                if (!a) return;
                var map = loadDismissedMap();
                map[actionFingerprint(a)] = Date.now();
                saveDismissedMap(map);
                renderActions();
                setPageStatus('已暂隐该告警；如后续出现新异常会自动重新提示', false);
            });
        });
        el.querySelectorAll('[data-act-triage]').forEach(function (btn) {
            btn.addEventListener('click', async function () {
                var a = actions[Number(btn.dataset.actTriage)];
                if (!a || state.busySend) return;
                state.busySend = true;
                btn.disabled = true;
                btn.textContent = '正在创建双AI排查会话…';
                try {
                    var prompt = a.suggested_prompt || ('请只读排查以下异常并给出处理方案：\n' + a.title + '\n' + (a.impact || ''));
                    var res = await apiFetch(API_BASE + '/sessions', {
                        method: 'POST',
                        body: {
                            title: '排查：' + String(a.stage_name || a.title || '系统异常').slice(0, 48),
                            goal: String(a.impact || a.title || '').slice(0, 220),
                            mode: 'both',
                            known_total: true,
                            checklist: [
                                { title: '核查原始异常回执与根因', owner: 'joint', state: 'ACTIVE' },
                                { title: '评估对今日研究与数据的实际影响', owner: 'gemini', state: 'PENDING' },
                                { title: '给出可执行修复或合法无数据处置方案', owner: 'gpt', state: 'PENDING' }
                            ],
                            initial_prompt: prompt,
                            idempotency_key: makeIdemKey('triage')
                        }
                    });
                    state.selectedSessionId = res.session.id;
                    state.composerTarget = 'both';
                    await refreshOverview(true);
                    setPageStatus('已创建双AI只读排查会话并投递给 Gemini + GPT', false);
                    var aiSec = state.container.querySelector('#ccAiSec');
                    if (aiSec) aiSec.scrollIntoView({ behavior: 'smooth', block: 'start' });
                } catch (err) {
                    setPageStatus('创建双AI排查会话失败：' + err.message, true);
                } finally {
                    state.busySend = false;
                }
            });
        });
    }

    function renderDesktopSessions() {
        var ds = (state.overview && state.overview.desktop_sessions) || { sessions: [] };
        var all = ds.sessions || [];
        var codexList = all.filter(function (x) { return x.source === 'codex'; });
        var agyList = all.filter(function (x) { return x.source === 'antigravity'; });
        var list = state.desktopFilter === 'codex' ? codexList : (state.desktopFilter === 'antigravity' ? agyList : all);
        var el = state.container.querySelector('#ccDesktopSec');
        if (!el) return;

        var header =
            '<div class="cc-sec-head">' +
            '  <div class="cc-sec-title">' +
            '    <h3>🖥️ 电脑桌面正在跑的任务（Codex 双向续推 · Antigravity 实况）</h3>' +
            '    <span class="cc-badge ' + (ds.stale ? 'warn' : 'ok') + '">同步于 ' + esc(ds.collected_at || '等待首次上报') + '</span>' +
            '  </div>' +
            '  <div class="cc-tabs">' +
            '    <button type="button" class="cc-tab-btn ' + (state.desktopFilter === 'codex' ? 'active' : '') + '" data-df="codex">◉ Codex 桌面 (' + codexList.length + ')</button>' +
            '    <button type="button" class="cc-tab-btn ' + (state.desktopFilter === 'antigravity' ? 'active' : '') + '" data-df="antigravity">◆ Antigravity 桌面 (' + agyList.length + ')</button>' +
            '    <button type="button" class="cc-tab-btn ' + (state.desktopFilter === 'all' ? 'active' : '') + '" data-df="all">全部 (' + all.length + ')</button>' +
            '  </div>' +
            '</div>';

        if (!list.length) {
            el.innerHTML = header + '<div class="cc-empty">暂未同步到电脑桌面会话（等待本机桥接器 15 秒周期回报）。</div>';
        } else {
            var cards = list.map(function (item, idx) {
                var isCodex = item.source === 'codex';
                var isRunning = item.state === 'RUNNING' || Boolean(item.attached_running);
                var stCls = isRunning ? 'ok' : (item.state === 'WAITING_CONTINUE' ? 'warn' : '');
                var stLbl = isRunning
                    ? (item.attached_running ? '● 电脑正在续跑中' : '● 运行中')
                    : (item.attached_queued ? '排队中（即将开跑）' : (item.state === 'WAITING_CONTINUE' ? '待继续（可网页 Tab+发送）' : '空闲'));
                var draftVal = state.desktopDrafts[item.external_id] != null
                    ? state.desktopDrafts[item.external_id]
                    : (item.suggested_next || '');
                var metaBadges =
                    '<span class="cc-badge ' + stCls + '">' + esc(stLbl) + '</span>' +
                    (item.model ? '<span class="cc-badge">' + esc(item.model) + '</span>' : '') +
                    (item.tokens_used > 0 ? '<span class="cc-badge">' + esc(fmtTokens(item.tokens_used)) + ' tok</span>' : '') +
                    (item.subagent_count > 0 ? '<span class="cc-badge">' + esc(item.subagent_count) + ' 子代理</span>' : '') +
                    (item.has_dual_ai ? '<span class="cc-badge ok">双AI联审</span>' : '') +
                    (item.attached_session_id ? ('<span class="cc-badge ok">已接管' + (item.attached_auto_continue ? (' · 自动续跑 ' + esc(item.attached_auto_rounds || '')) : '') + '</span>') : '');
                var liveProgressBar = (isRunning && item.attached_progress)
                    ? '<div class="cc-sub" style="color:#1d4ed8;background:#eff6ff;border:1px solid #bfdbfe;border-radius:6px;padding:6px 8px;font-weight:500">⚡ 实时进展：' + esc(item.attached_progress) + '</div>'
                    : '';
                var replyPreview = item.last_reply
                    ? '<div class="cc-sub" style="color:#0f172a;background:#f8fafc;border:1px solid #e2e8f0;border-radius:6px;padding:8px;line-height:1.55;max-height:108px;overflow:auto">' + renderHumanHtml(item.last_reply) + '</div>'
                    : '<div class="cc-sub">暂无最新回复摘要</div>';
                var controls = isCodex
                    ? ('<textarea class="cc-textarea" style="min-height:54px;font-size:12px" data-desk-draft="' + esc(item.external_id) + '" placeholder="直接输入下一轮指令（留空或改写后点下方按钮，直接发进 Codex 桌面原线程继续跑）…">' + esc(draftVal) + '</textarea>' +
                       '<div style="display:flex;gap:8px;flex-wrap:wrap">' +
                       '  <button type="button" class="cc-btn primary" data-desk-send="' + idx + '"' + (isRunning ? ' disabled' : '') + '>' + (isRunning ? '⏳ 正在电脑上执行中…' : '⚡ 直接发给该 Codex 继续跑') + '</button>' +
                       '  <button type="button" class="cc-btn" data-desk-auto="' + idx + '"' + (isRunning ? ' disabled' : '') + '>🔁 接管并自动续跑 5 轮</button>' +
                       '  <button type="button" class="cc-btn" data-desk-open="' + idx + '">' + (item.attached_session_id ? '💬 查看实时进展' : '💬 接管并拉入双AI视图') + '</button>' +
                       '</div>')
                    : ('<div style="display:flex;gap:8px;flex-wrap:wrap">' +
                       '  <button type="button" class="cc-btn" data-desk-handoff="' + idx + '">📥 带最新结论转入托管双AI对话</button>' +
                       '</div>');
                return '<div class="cc-card" style="background:#ffffff;gap:8px">' +
                    '<div class="cc-sec-head">' +
                    '  <strong>' + (isCodex ? '◉ ' : '◆ ') + esc(humanizeTitle(item.title)) + '</strong>' +
                    '  <span class="cc-sub">' + esc(item.updated_at || '') + '</span>' +
                    '</div>' +
                    '<div style="display:flex;gap:6px;flex-wrap:wrap">' + metaBadges + '</div>' +
                    (item.cwd ? '<div class="cc-sub">目录：<code>' + esc(item.cwd) + '</code> · 线程 <code>' + esc(item.external_id.slice(0, 8)) + '</code></div>' : '<div class="cc-sub">会话 <code>' + esc(item.external_id.slice(0, 8)) + '</code>（桌面端只读观测）</div>') +
                    liveProgressBar +
                    replyPreview +
                    controls +
                    '</div>';
            }).join('');
            el.innerHTML = header + '<div class="cc-grid-2">' + cards + '</div>';
        }

        el.querySelectorAll('[data-df]').forEach(function (btn) {
            btn.addEventListener('click', function () {
                state.desktopFilter = btn.dataset.df;
                renderDesktopSessions();
            });
        });
        el.querySelectorAll('[data-desk-draft]').forEach(function (ta) {
            ta.addEventListener('input', function () {
                state.desktopDrafts[ta.dataset.deskDraft] = ta.value;
            });
        });

        async function attachAndRun(item, opts) {
            if (!item || state.busySend) return;
            state.busySend = true;
            try {
                var ta = el.querySelector('[data-desk-draft="' + item.external_id + '"]');
                var draft = (ta ? ta.value : (state.desktopDrafts[item.external_id] || item.suggested_next || '')).trim();
                var body = {
                    source: item.source,
                    external_id: item.external_id,
                    title: item.title,
                    cwd: item.cwd || null,
                    last_reply: item.last_reply || null,
                    suggested_next: draft || item.suggested_next || null,
                    mode: opts.mode || (item.source === 'codex' ? 'gpt' : 'both'),
                    initial_prompt: opts.sendNow ? (draft || item.suggested_next || '继续推进下一轮') : null,
                    auto_continue: Boolean(opts.autoContinue),
                    auto_max_rounds: 5,
                    auto_budget_minutes: 60,
                    idempotency_key: opts.sendNow ? makeIdemKey('desk') : null
                };
                var res = await apiFetch(API_BASE + '/desktop-sessions/attach', { method: 'POST', body: body });
                state.selectedSessionId = res.session.id;
                state.composerTarget = res.session.mode;
                await refreshOverview(true);
                setPageStatus(opts.statusText || ('已接管桌面会话：' + item.title), false);
                var aiSec = state.container.querySelector('#ccAiSec');
                if (aiSec) aiSec.scrollIntoView({ behavior: 'smooth', block: 'start' });
            } catch (err) {
                setPageStatus('接管/续推桌面会话失败：' + err.message, true);
            } finally {
                state.busySend = false;
            }
        }

        el.querySelectorAll('[data-desk-send]').forEach(function (btn) {
            btn.addEventListener('click', function () {
                var item = list[Number(btn.dataset.deskSend)];
                attachAndRun(item, { sendNow: true, autoContinue: false, mode: 'gpt', statusText: '已直接将指令发进 Codex 桌面原线程：' + item.title });
            });
        });
        el.querySelectorAll('[data-desk-auto]').forEach(function (btn) {
            btn.addEventListener('click', function () {
                var item = list[Number(btn.dataset.deskAuto)];
                attachAndRun(item, { sendNow: true, autoContinue: true, mode: 'gpt', statusText: '已立即发出本轮指令并开启有界自动续跑（最多 5 轮）：' + item.title });
            });
        });
        el.querySelectorAll('[data-desk-open]').forEach(function (btn) {
            btn.addEventListener('click', function () {
                var item = list[Number(btn.dataset.deskOpen)];
                if (item.attached_session_id) {
                    selectSession(item.attached_session_id);
                    var aiSec = state.container.querySelector('#ccAiSec');
                    if (aiSec) aiSec.scrollIntoView({ behavior: 'smooth', block: 'start' });
                } else {
                    attachAndRun(item, { sendNow: false, autoContinue: false, mode: 'both', statusText: '已接管至双AI协同视图：' + item.title });
                }
            });
        });
        el.querySelectorAll('[data-desk-handoff]').forEach(function (btn) {
            btn.addEventListener('click', function () {
                var item = list[Number(btn.dataset.deskHandoff)];
                attachAndRun(item, { sendNow: false, autoContinue: false, mode: 'both', statusText: '已带入 Antigravity 最新结论至托管双AI对话：' + item.title });
            });
        });
    }

    function renderHostsAndQmt() {
        var hosts = (state.overview && state.overview.hosts) || [];
        var qmt = (state.overview && state.overview.qmt) || { overall: 'UNKNOWN', checks: [] };
        var el = state.container.querySelector('#ccHostsSec');

        var hostCards = hosts.map(function (h) {
            var connCls = h.connection_state === 'ONLINE' ? 'ok' : (h.connection_state === 'STALE' ? 'warn' : (h.connection_state === 'NEVER_SEEN' ? '' : 'err'));
            var connLabel = h.connection_state === 'ONLINE'
                ? ('在线 · ' + (h.heartbeat_age_seconds != null ? h.heartbeat_age_seconds + 's前' : '本机'))
                : (h.connection_state === 'STALE' ? ('心跳延迟 · ' + (h.heartbeat_age_seconds || '?') + 's前') : (h.connection_state === 'NEVER_SEEN' ? '待首次心跳' : ('失联 · ' + (h.heartbeat_age_seconds || '?') + 's前')));
            var bizCls = h.biz_status === 'OK' ? 'ok' : (h.biz_status === 'WARN' ? 'warn' : (h.biz_status === 'ERROR' ? 'err' : ''));
            var cpuMem = (h.cpu_pct != null ? h.cpu_pct + '%' : '—') + ' / ' + (h.mem_pct != null ? h.mem_pct + '%' : '—');
            var disk = h.disk_free_gb != null ? ('余 ' + h.disk_free_gb + ' GB') : '—';
            return '<button type="button" class="cc-card clickable" data-host-card="' + esc(h.host_id) + '">' +
                '<div class="cc-sec-head"><strong>' + esc(h.display_name) + '</strong><span class="cc-badge ' + connCls + '">' + esc(connLabel) + '</span></div>' +
                '<div class="cc-sec-head"><span class="cc-sub">' + esc(h.role) + '</span><span class="cc-badge ' + bizCls + '">业务：' + esc(h.biz_status) + '</span></div>' +
                '<div class="cc-kv"><span>CPU / 内存</span><span>' + esc(cpuMem) + '</span></div>' +
                '<div class="cc-kv"><span>磁盘余量</span><span>' + esc(disk) + '</span></div>' +
                '<div class="cc-kv"><span>版本 / 摘要</span><span>' + esc(h.version_sha || h.biz_summary || '—') + '</span></div>' +
                '<div class="cc-sub" style="color:#2563eb;font-weight:600">点击展开主机详情抽屉 →</div>' +
                '</button>';
        }).join('');

        var qmtOverallCls = qmt.overall === 'OK' ? 'ok' : (qmt.overall === 'ERROR' ? 'err' : (qmt.overall === 'WARN' ? 'warn' : ''));
        var qmtOverallLabel = qmt.overall === 'IDLE' ? '休市待机' : qmt.overall;
        var qmtHtml =
            '<div class="cc-card" style="background:#ffffff">' +
            '  <div class="cc-sec-head"><strong>QMT 与实盘只读通道（五项分项核验，互不冒充）</strong><span class="cc-badge ' + qmtOverallCls + '">' + esc(qmtOverallLabel) + '</span></div>' +
            '  <div class="cc-grid-4" style="grid-template-columns:repeat(auto-fit,minmax(160px,1fr))">' +
            (qmt.checks || []).map(function (c) {
                var cls = c.state === 'PASS' ? 'ok' : (c.state === 'ERROR' ? 'err' : (c.state === 'WARN' ? 'warn' : ''));
                var lbl = c.state === 'IDLE' ? '待机' : c.state;
                return '<div class="cc-card"><div><span class="cc-badge ' + cls + '">' + esc(lbl) + '</span></div><strong>' + esc(c.label) + '</strong><span class="cc-sub">' + esc(c.detail) + '</span></div>';
            }).join('') +
            '  </div>' +
            '</div>';

        el.innerHTML =
            '<div class="cc-sec-head">' +
            '  <div class="cc-sec-title"><h3>二、主机与系统全景</h3><span class="cc-sub">主机在线 ≠ 业务正常 · 支持随时扩展更多云主机</span></div>' +
            '  <button type="button" class="cc-btn" id="ccBtnAddHost">+ 添加扩展主机节点</button>' +
            '</div>' +
            '<div class="cc-grid-2">' + hostCards + '</div>' +
            qmtHtml;

        el.querySelectorAll('[data-host-card]').forEach(function (card) {
            card.addEventListener('click', function () { openHostDrawer(card.dataset.hostCard); });
        });
        el.querySelector('#ccBtnAddHost').addEventListener('click', openAddHostModal);
    }

    function renderUsage() {
        var usage = state.overview && state.overview.usage;
        var el = state.container.querySelector('#ccUsageSec');
        var header =
            '<div class="cc-sec-head">' +
            '  <div class="cc-sec-title"><h3>三、AI 用量、缓存命中率与账号额度</h3>' +
            (usage ? '<span class="cc-badge ' + (usage.stale ? 'warn' : 'ok') + '">上次上报：' + esc(usage.collected_at || '—') + '</span>' : '<span class="cc-badge">等待 Windows 桥接首次上报</span>') +
            '  </div>' +
            '  <div class="cc-tabs">' +
            ['all:全部模型', 'gemini:Gemini', 'codex:Codex (GPT)', 'claude:Claude'].map(function (pair) {
                var p = pair.split(':');
                return '<button type="button" class="cc-tab-btn ' + (state.usageFilter === p[0] ? 'active' : '') + '" data-uf="' + p[0] + '">' + p[1] + '</button>';
            }).join('') +
            '  </div>' +
            '</div>';

        if (!usage) {
            el.innerHTML = header + '<div class="cc-empty">尚未收到本机 AI 用量上报。在 Windows 启动 <code>python tools/run_command_center_bridge.py</code> 后，将自动只读同步 CC Switch 汇总、Codex 近 7 日 token 计数与 <code>agy usage</code> 实时额度。</div>';
            bindUsageTabs(el);
            return;
        }

        var sum = usage.summary || {};
        var quotas = usage.quotas || [];
        var daily = usage.daily_tokens || [];
        var models = (usage.models || []).filter(function (m) {
            return state.usageFilter === 'all' || m.group === state.usageFilter;
        });

        var kpis =
            '<div class="cc-grid-4">' +
            '  <div class="cc-card"><span class="cc-sub">折算等效成本（CC Switch 代理）</span><strong style="font-size:18px;font-family:monospace">' + esc(sum.equivalent_cost_usd != null && Number.isFinite(Number(sum.equivalent_cost_usd)) ? ('$' + Number(sum.equivalent_cost_usd).toFixed(2)) : '—') + '</strong><span class="cc-sub">' + esc(sum.equivalent_cost_usd != null ? ('CC Switch 截至 ' + (sum.cc_switch_as_of || '—')) : ('官方直连不编造美元账单 · CC Switch ' + (sum.cc_switch_as_of || '未启用'))) + '</span></div>' +
            '  <div class="cc-card"><span class="cc-sub">近 7 日汇总请求数</span><strong style="font-size:18px;font-family:monospace">' + esc(sum.total_requests || 0) + '</strong><span class="cc-sub">Codex ' + esc(sum.codex_as_of || '—') + ' · AGY ' + esc(sum.antigravity_as_of || '—') + '</span></div>' +
            '  <div class="cc-card"><span class="cc-sub">近 7 日真实消耗 Tokens</span><strong style="font-size:18px;font-family:monospace">' + esc(fmtTokens(sum.total_tokens)) + '</strong><span class="cc-sub">Codex + Antigravity + 近7日代理</span></div>' +
            '  <div class="cc-card"><span class="cc-sub">加权缓存命中率</span><strong style="font-size:18px;font-family:monospace">' + esc(sum.avg_cache_hit_pct != null && Number.isFinite(Number(sum.avg_cache_hit_pct)) ? (Number(sum.avg_cache_hit_pct).toFixed(1) + '%') : '—') + '</strong><span class="cc-sub">高于 90% 属高效缓存</span></div>' +
            '</div>';

        var quotaHtml = '';
        if (quotas.length) {
            quotaHtml = '<div class="cc-grid-3">' + quotas.slice(0, 6).map(function (q) {
                var pct = q.remaining_pct != null ? Math.max(0, Math.min(100, Number(q.remaining_pct))) : 0;
                var cls = q.disabled ? '' : (pct > 30 ? 'ok' : 'warn');
                return '<div class="cc-card">' +
                    '<div class="cc-sec-head"><strong>' + esc(q.group) + ' · ' + esc(q.window) + '</strong><span class="cc-badge ' + cls + '">' + (q.disabled ? '禁用/达上限' : ('余 ' + pct + '%')) + '</span></div>' +
                    '<div class="cc-bar-track"><div class="' + (pct > 30 ? 'cc-seg-joint' : 'cc-seg-gemini') + '" style="width:' + pct + '%"></div></div>' +
                    '<span class="cc-sub">刷新：' + esc(q.reset_time || '—') + '</span>' +
                    '</div>';
            }).join('') + '</div>';
        }

        var maxBar = 1;
        daily.forEach(function (d) {
            var v = Number(d[state.usageFilter] != null ? d[state.usageFilter] : 0);
            if (v > maxBar) maxBar = v;
        });
        var barsHtml = daily.length
            ? '<div class="cc-card"><strong>近 7 日 Tokens 柱状图（本机 Codex / Antigravity + CC Switch）</strong><div class="cc-usage-bars">' +
              daily.map(function (d) {
                  var v = Number(d[state.usageFilter] != null ? d[state.usageFilter] : 0);
                  var h = v > 0 ? Math.max(6, Math.round((v / maxBar) * 100)) : 2;
                  return '<div class="cc-usage-col"><span class="cc-usage-lbl">' + esc(fmtTokens(v)) + '</span><div class="cc-usage-bar" style="height:' + h + '%"></div><span class="cc-usage-lbl">' + esc(d.day) + '</span></div>';
              }).join('') +
              '</div></div>'
            : '';

        var tableHtml =
            '<div class="cc-table-wrap"><table class="cc-table">' +
            '<thead><tr><th>模型</th><th>来源</th><th>请求数</th><th>折算成本</th><th>Tokens</th><th>缓存命中</th><th>速度 / 首字</th></tr></thead><tbody>' +
            (models.length ? models.map(function (m) {
                var sp = (m.avg_tps != null || m.avg_ttft_sec != null)
                    ? ((m.avg_tps != null && Number.isFinite(Number(m.avg_tps)) ? ('≈' + Number(m.avg_tps).toFixed(1) + ' tok/s') : '—') + ' / ' + (m.avg_ttft_sec != null && Number.isFinite(Number(m.avg_ttft_sec)) ? (Number(m.avg_ttft_sec).toFixed(2) + 's') : '—'))
                    : '—（非代理不编造）';
                var costText = m.equivalent_cost_usd != null && Number.isFinite(Number(m.equivalent_cost_usd)) ? ('$' + Number(m.equivalent_cost_usd).toFixed(2)) : '—';
                var hitText = m.cache_hit_pct != null && Number.isFinite(Number(m.cache_hit_pct)) ? (Number(m.cache_hit_pct).toFixed(1) + '%') : '—';
                return '<tr><td><strong>' + esc(m.model) + '</strong></td><td>' + esc(m.source) + '</td><td>' + esc(m.requests) + '</td><td>' + esc(costText) + '</td><td>' + esc(fmtTokens(m.tokens)) + '</td><td>' + esc(hitText) + '</td><td>' + esc(sp) + '</td></tr>';
            }).join('') : '<tr><td colspan="7" class="cc-sub">当前筛选分类下暂无记录</td></tr>') +
            '</tbody></table></div>';

        el.innerHTML = header + kpis + quotaHtml + '<div class="cc-grid-2">' + (barsHtml || '<div class="cc-empty">暂无按天柱状汇总数据</div>') + tableHtml + '</div>';
        bindUsageTabs(el);
    }

    function bindUsageTabs(el) {
        el.querySelectorAll('[data-uf]').forEach(function (btn) {
            btn.addEventListener('click', function () {
                state.usageFilter = btn.dataset.uf;
                renderUsage();
            });
        });
    }

    function renderPipelines() {
        var pipes = (state.overview && state.overview.pipelines) || [];
        var filtered = pipes.filter(function (p) {
            if (state.flowFilter === 'all') return true;
            if (state.flowFilter === 'issue') return Boolean(p.has_issue);
            return p.category === state.flowFilter;
        });
        var el = state.container.querySelector('#ccPipelinesSec');
        el.innerHTML =
            '<div class="cc-sec-head">' +
            '  <div class="cc-sec-title"><h3>四、全链路流程进度</h3><span class="cc-sub">按真实回执与检查点推进（点击节点查看详情）</span></div>' +
            '  <div class="cc-tabs">' +
            ['all:全部', 'biz:日常业务', 'eng:工程与AI', 'issue:仅看异常'].map(function (pair) {
                var p = pair.split(':');
                return '<button type="button" class="cc-tab-btn ' + (state.flowFilter === p[0] ? 'active' : '') + '" data-ff="' + p[0] + '">' + p[1] + '</button>';
            }).join('') +
            '  </div>' +
            '</div>' +
            (filtered.length ? filtered.map(function (p) {
                return '<div class="cc-card">' +
                    '<div class="cc-sec-head"><strong>' + esc(p.name) + '</strong><span class="cc-sub">归属：' + esc(p.owner) + '</span></div>' +
                    '<div class="cc-pipe-nodes">' +
                    (p.nodes || []).map(function (n, idx) {
                        var icon = n.state === 'ok' ? '✓' : (n.state === 'warn' ? '!' : (n.state === 'running' ? '●' : '○'));
                        return '<button type="button" class="cc-pipe-node ' + esc(n.state) + '" data-pipe="' + esc(p.id) + '" data-nidx="' + idx + '">' + icon + ' ' + esc(n.label) + '</button>' +
                            (idx < p.nodes.length - 1 ? '<span class="cc-sub">→</span>' : '');
                    }).join('') +
                    '</div></div>';
            }).join('') : '<div class="cc-empty">当前筛选下暂无流程记录</div>');

        el.querySelectorAll('[data-ff]').forEach(function (btn) {
            btn.addEventListener('click', function () { state.flowFilter = btn.dataset.ff; renderPipelines(); });
        });
        el.querySelectorAll('[data-pipe]').forEach(function (btn) {
            btn.addEventListener('click', function () { openPipelineDrawer(btn.dataset.pipe, Number(btn.dataset.nidx)); });
        });
    }

    function renderAiWorkspace() {
        var sessions = (state.overview && state.overview.sessions) || [];
        var detail = state.sessionDetail;
        var el = state.container.querySelector('#ccAiSec');

        var selectorHtml = sessions.length
            ? '<select id="ccSessionSelect" class="cc-select">' + sessions.map(function (s) {
                var tag = s.mode === 'both' ? '⚡双AI' : (s.mode === 'gemini' ? '◆Gemini' : '◉GPT');
                return '<option value="' + esc(s.id) + '" ' + (s.id === state.selectedSessionId ? 'selected' : '') + '>[' + tag + '] ' + esc(s.title) + '</option>';
            }).join('') + '</select>'
            : '<span class="cc-sub">暂无协作会话</span>';

        var topHead =
            '<div class="cc-sec-head">' +
            '  <div class="cc-sec-title"><h3>五、双 AI 协作与同框对话框</h3>' + selectorHtml + '<button type="button" class="cc-btn primary" id="ccBtnNewDlg2">＋ 新建对话</button></div>' +
            '  <div class="cc-tabs">' +
            '    <button type="button" class="cc-tab-btn ' + (state.aiSubView === 'unified' ? 'active' : '') + '" data-aisub="unified">💬 同框共聊（含占比）</button>' +
            '    <button type="button" class="cc-tab-btn ' + (state.aiSubView === 'split' ? 'active' : '') + '" data-aisub="split">双栏并排（各看进度）</button>' +
            '  </div>' +
            '</div>';

        if (!detail) {
            el.innerHTML = topHead + '<div class="cc-empty">还没有创建任何托管对话。点击上方「＋ 新建对话」即可单开 Gemini、单开 GPT 或开启双 AI 同框协同任务。</div>';
            bindAiChrome(el);
            return;
        }

        // 1. Sticky Dual-AI Share & Progress Board (zero double-counting!)
        var m = detail.metrics || {};
        var ds = m.deliverable_share || {};
        var act = m.activity_stats || { gpt: { turns: 0, elapsed_seconds: 0 }, gemini: { turns: 0, elapsed_seconds: 0 } };
        var tot = m.total_items || 0;
        var gptBar = tot ? (ds.gpt_done * 100 / tot) : 0;
        var gemBar = tot ? (ds.gemini_done * 100 / tot) : 0;
        var jntBar = tot ? (ds.joint_done * 100 / tot) : 0;
        var remBar = Math.max(0, 100 - gptBar - gemBar - jntBar);

        var shareHtml =
            '<div class="cc-card">' +
            '  <div class="cc-sec-head">' +
            '    <div><span class="cc-badge pri">' + esc(detail.stage_text) + '</span> <strong style="margin-left:6px">' + esc(detail.title) + '</strong><div class="cc-sub" style="margin-top:4px">目标：' + esc(detail.goal) + '</div></div>' +
            '    <div class="cc-tabs">' +
            '      <button type="button" class="cc-tab-btn ' + (state.shareTab === 'deliverables' ? 'active' : '') + '" data-sh="deliverables">交付归属占比（核心）</button>' +
            '      <button type="button" class="cc-tab-btn ' + (state.shareTab === 'activity' ? 'active' : '') + '" data-sh="activity">过程活动统计（参考）</button>' +
            '    </div>' +
            '  </div>' +
            (m.known_total
                ? '<div class="cc-sec-head"><strong>整体进度：已验收 ' + esc(m.done_items) + ' / ' + esc(tot) + ' 项 · 还差 ' + esc(m.remaining_items) + ' 项</strong>' +
                  '<span class="cc-sub">GPT独立 ' + esc(ds.gpt_done) + '项(' + esc(ds.gpt_pct) + '%) · Gemini独立 ' + esc(ds.gemini_done) + '项(' + esc(ds.gemini_pct) + '%) · 双AI共同 ' + esc(ds.joint_done) + '项(' + esc(ds.joint_pct) + '%)</span></div>' +
                  '<div class="cc-bar-track"><div class="cc-seg-gpt" style="width:' + gptBar + '%"></div><div class="cc-seg-gemini" style="width:' + gemBar + '%"></div><div class="cc-seg-joint" style="width:' + jntBar + '%"></div><div class="cc-seg-rem" style="width:' + remBar + '%"></div></div>'
                : '<div class="cc-sub">按阶段跟踪模式：未设固定总交付项，按红线不编造完成百分比；点击下方「+ 添加交付项」即可启用三色占比进度条。</div>') +
            (state.shareTab === 'activity'
                ? '<div class="cc-grid-2"><div class="cc-card" style="background:#fff"><strong>◉ GPT 过程活动</strong><span class="cc-sub">已完成轮次：' + esc(act.gpt.turns) + ' 轮 · 累计耗时：' + esc(act.gpt.elapsed_seconds) + ' 秒</span></div><div class="cc-card" style="background:#fff"><strong>◆ Gemini 过程活动</strong><span class="cc-sub">已完成轮次：' + esc(act.gemini.turns) + ' 轮 · 累计耗时：' + esc(act.gemini.elapsed_seconds) + ' 秒</span></div></div>'
                : '') +
            '  <div class="cc-sec-head"><strong style="font-size:12px">交付清单（点击切换验收状态）</strong><button type="button" class="cc-btn" id="ccBtnAddChk">+ 添加交付项</button></div>' +
            ((detail.checklist || []).length
                ? '<div class="cc-checklist-grid">' + detail.checklist.map(function (c) {
                    var done = c.state === 'DONE';
                    var ownTag = c.owner === 'gpt' ? '◉ GPT' : (c.owner === 'gemini' ? '◆ Gemini' : '🤝 共同');
                    return '<div class="cc-chk-item ' + (done ? 'done' : '') + '">' +
                        '<div><strong>' + (done ? '✓ ' : '○ ') + '</strong>' + esc(c.title) + '</div>' +
                        '<div class="cc-sec-head"><span class="cc-badge ' + (c.owner === 'gpt' ? 'gpt' : (c.owner === 'gemini' ? 'gemini' : 'ok')) + '">' + ownTag + '</span>' +
                        '<button type="button" class="cc-btn" data-toggle-chk="' + esc(c.id) + '" data-next-st="' + (done ? 'PENDING' : 'DONE') + '">' + (done ? '撤回' : '标记已验收') + '</button></div>' +
                        '</div>';
                }).join('') + '</div>'
                : '') +
            '</div>';

        // 2. Bounded Auto-Continue Control Bar
        var ac = detail.auto_continue || {};
        var autoHtml =
            '<div class="cc-card" style="background:#ffffff">' +
            '  <div class="cc-sec-head">' +
            '    <div><strong>🤖 策略研究连续推进控制（告别反复 Tab+发送）</strong> <span class="cc-badge ' + (ac.enabled ? 'ok' : '') + '">' + (ac.enabled ? '有界自动续跑中' : '手动确认模式') + '</span>' +
            '    <div class="cc-sub" style="margin-top:3px">' + esc(ac.stop_reason || '遇需人工拍板、执行报错、超过轮数/时间预算自动停下并置顶提醒') + '</div></div>' +
            '    <div style="display:flex;gap:8px;align-items:center;flex-wrap:wrap">' +
            '      <span class="cc-kpi-pill">自动额度 <strong>' + esc(ac.used_rounds || 0) + '/' + esc(ac.max_rounds || 5) + ' 轮</strong> · 预算 ' + esc(ac.budget_minutes || 30) + 'm</span>' +
            '      <button type="button" class="cc-btn ' + (ac.enabled ? 'danger' : 'primary') + '" id="ccBtnToggleAuto">' + (ac.enabled ? '🛑 立即急停' : '▶ 开启有界自动续推') + '</button>' +
            '    </div>' +
            '  </div>' +
            '</div>';

        // 3. Main AI View (Unified Dialog vs Split Lanes)
        var viewHtml = '';
        if (state.aiSubView === 'unified') {
            var msgs = detail.messages || [];
            viewHtml = '<div class="cc-chat-list">' + (msgs.length ? msgs.map(function (msg) {
                var isUser = msg.sender === 'user';
                var badgeCls = isUser ? 'pri' : (msg.sender === 'gemini' ? 'gemini' : 'gpt');
                var who = isUser ? ('你 → ' + (msg.target === 'both' ? 'GPT + Gemini' : String(msg.target || '').toUpperCase()))
                    : (msg.sender === 'gemini' ? '◆ Gemini (Antigravity)' : '◉ GPT (Codex)');
                var dlvs = msg.deliveries || [];
                var receiptsHtml = dlvs.length ? '<div class="cc-receipts">' + dlvs.map(function (d) {
                    var stCls = d.status === 'COMPLETED' ? 'ok' : (d.status === 'FAILED' ? 'err' : (d.status === 'CANCELED' ? '' : 'pri'));
                    var active = d.status === 'QUEUED' || d.status === 'CLAIMED' || d.status === 'RUNNING';
                    var cancelBtn = d.status === 'QUEUED'
                        ? '<button type="button" class="cc-btn" style="padding:2px 8px;font-size:11px" data-cancel-dlv="' + esc(d.id) + '">✕ 取消排队</button>'
                        : '';
                    var liveNote = (active && d.progress_text)
                        ? '<div class="cc-sub" style="color:#1d4ed8;font-weight:500">当前状态：' + esc(d.progress_text) + (d.updated_at ? (' · ' + esc(d.updated_at)) : '') + '</div>'
                        : '';
                    return '<div class="cc-receipt-box">' +
                        '<div class="cc-sec-head"><strong>' + (d.provider === 'gemini' ? '◆ Gemini 回执' : '◉ GPT 回执') + '</strong><div style="display:flex;gap:6px;align-items:center">' + cancelBtn + '<span class="cc-badge ' + stCls + '">' + esc(d.status) + '</span></div></div>' +
                        '<div class="cc-sub">' + esc((d.steps || []).join(' → ') || d.progress_text) + '</div>' +
                        liveNote +
                        (d.error_message ? '<div class="cc-sub" style="color:#b91c1c">' + esc(d.error_message) + '</div>' : '') +
                        '</div>';
                }).join('') + '</div>' : '';

                var quoteBtn = !isUser && detail.mode === 'both'
                    ? '<button type="button" class="cc-btn" data-quote-msg="' + esc(msg.id) + '">↗ 引用转给' + (msg.sender === 'gemini' ? 'GPT' : 'Gemini') + '</button>'
                    : '';
                var provBusy = (detail.messages || []).some(function (m2) {
                    return (m2.deliveries || []).some(function (d2) {
                        return d2.provider === msg.sender && (d2.status === 'QUEUED' || d2.status === 'CLAIMED' || d2.status === 'RUNNING');
                    });
                });
                var contBtn = !isUser && msg.next_action_suggestion
                    ? (provBusy
                        ? '<button type="button" class="cc-btn" disabled>⏳ 正在电脑上执行中…</button>'
                        : '<button type="button" class="cc-btn primary" data-msg-cont="' + esc(msg.id) + '">⚡ 一键采用并继续（Tab+发送）</button>')
                    : '';

                return '<div class="cc-msg ' + (isUser ? 'user' : '') + '">' +
                    '<div class="cc-msg-head">' +
                    '  <div style="display:flex;gap:6px;align-items:center;flex-wrap:wrap"><span class="cc-badge ' + badgeCls + '">' + esc(who) + '</span>' + (msg.tag ? '<span class="cc-badge">' + esc(msg.tag) + '</span>' : '') + '</div>' +
                    '  <span class="cc-sub">' + esc(msg.created_at || '') + '</span>' +
                    '</div>' +
                    (msg.quote_preview ? '<div class="cc-action-draft">引用证据：' + renderHumanHtml(msg.quote_preview) + '</div>' : '') +
                    '<div class="cc-msg-body">' + renderHumanHtml(msg.content) + '</div>' +
                    (msg.next_action_suggestion ? '<div class="cc-action-draft"><strong>建议下一步：</strong>' + renderHumanHtml(msg.next_action_suggestion) + '</div>' : '') +
                    (quoteBtn || contBtn ? '<div style="display:flex;gap:6px;flex-wrap:wrap">' + contBtn + quoteBtn + '</div>' : '') +
                    receiptsHtml +
                    '</div>';
            }).join('') : '<div class="cc-empty">会话已建好，在下方输入框发送第一条指令即可开始。</div>') + '</div>';
        } else {
            var ags = detail.agents || {};
            var cards = ['gemini', 'gpt'].filter(function (k) { return Boolean(ags[k]); }).map(function (k) {
                var a = ags[k];
                var title = k === 'gemini' ? '◆ Gemini (Antigravity)' : '◉ GPT (Codex)';
                var stCls = a.state === 'FAILED' ? 'err' : (a.state === 'WAITING_USER' || a.state === 'WAITING_CONTINUE' ? 'warn' : (a.state === 'RUNNING' ? 'pri' : 'ok'));
                return '<div class="cc-card" style="background:#ffffff">' +
                    '<div class="cc-sec-head"><strong>' + title + '</strong><span class="cc-badge ' + stCls + '">' + esc(a.state) + '</span></div>' +
                    '<div class="cc-kv"><span>本任务角色</span><span>' + esc(a.role) + '</span></div>' +
                    '<div class="cc-kv"><span>会话形态</span><span>' + esc(a.session_mode === 'desktop_attached' ? '桌面原生续跑 · 双向直控' : (a.session_mode === 'managed' ? '托管会话 · 双向直控' : '桌面只读镜像')) + '</span></div>' +
                    '<div class="cc-kv"><span>会话 ID</span><span>' + esc(a.provider_session_id || '首轮执行后绑定') + '</span></div>' +
                    '<div class="cc-kv"><span>写锁权限</span><span>' + (a.has_write_lock ? '独占写锁' : '只读/无写权') + '</span></div>' +
                    '<div class="cc-kv"><span>当前进展</span><span>' + esc(a.detail) + '</span></div>' +
                    (a.last_reply_preview ? '<div class="cc-action-draft">' + renderHumanHtml(a.last_reply_preview) + '</div>' : '') +
                    '</div>';
            }).join('');
            viewHtml = '<div class="cc-grid-2">' + cards + '</div>';
        }

        // 4. Unified Composer
        var effectiveTarget = detail.mode === 'both' ? state.composerTarget : detail.mode;
        var targetButtons = detail.mode === 'both'
            ? '<div class="cc-tabs">' +
              ['gemini:◆ 仅发 Gemini', 'gpt:◉ 仅发 GPT', 'both:⚡ 同框发给双方'].map(function (pair) {
                  var p = pair.split(':');
                  return '<button type="button" class="cc-tab-btn ' + (effectiveTarget === p[0] ? 'active' : '') + '" data-tgt="' + p[0] + '">' + p[1] + '</button>';
              }).join('') +
              '</div>'
            : '<span class="cc-badge ' + (detail.mode === 'gemini' ? 'gemini' : 'gpt') + '">当前为单AI对话：' + esc(detail.mode.toUpperCase()) + '</span>';

        var composerHtml =
            '<div class="cc-composer">' +
            '  <div class="cc-sec-head">' +
            '    <div style="display:flex;gap:8px;align-items:center;flex-wrap:wrap"><strong>统一指挥输入框</strong>' + targetButtons + '</div>' +
            (detail.mode === 'both' ? '<button type="button" class="cc-btn" id="ccBtnDualReview">🔁 发起一轮 Blind→Cross 互审</button>' : '') +
            '  </div>' +
            (state.quoteMessage
                ? '<div class="cc-action-draft" style="display:flex;justify-content:space-between;gap:8px;align-items:center"><span>已引用：' + esc(state.quoteMessage.preview) + '</span><button type="button" class="cc-btn" id="ccBtnClearQuote">取消引用</button></div>'
                : '') +
            '  <div class="cc-composer-row">' +
            '    <textarea id="ccComposerInput" class="cc-textarea" placeholder="直接输入指令，网站会通过幂等键投递给本机 Windows 桥接执行并同步回复…"></textarea>' +
            '    <button type="button" class="cc-btn primary" id="ccBtnSendMsg" ' + (state.busySend ? 'disabled' : '') + ' style="min-width:110px">发送指令 ➤</button>' +
            '  </div>' +
            '</div>';

        el.innerHTML = topHead + shareHtml + autoHtml + viewHtml + composerHtml;
        bindAiChrome(el);
    }

    function bindAiChrome(el) {
        var sel = el.querySelector('#ccSessionSelect');
        if (sel) sel.addEventListener('change', function () { selectSession(sel.value); });
        var btnNew = el.querySelector('#ccBtnNewDlg2');
        if (btnNew) btnNew.addEventListener('click', openNewSessionModal);
        el.querySelectorAll('[data-aisub]').forEach(function (b) {
            b.addEventListener('click', function () { state.aiSubView = b.dataset.aisub; renderAiWorkspace(); });
        });
        el.querySelectorAll('[data-sh]').forEach(function (b) {
            b.addEventListener('click', function () { state.shareTab = b.dataset.sh; renderAiWorkspace(); });
        });
        el.querySelectorAll('[data-tgt]').forEach(function (b) {
            b.addEventListener('click', function () { state.composerTarget = b.dataset.tgt; renderAiWorkspace(); });
        });
        var btnAuto = el.querySelector('#ccBtnToggleAuto');
        if (btnAuto && state.sessionDetail) {
            btnAuto.addEventListener('click', async function () {
                var cur = Boolean(state.sessionDetail.auto_continue && state.sessionDetail.auto_continue.enabled);
                try {
                    var res = await apiFetch(API_BASE + '/sessions/' + encodeURIComponent(state.sessionDetail.id) + '/auto-continue', {
                        method: 'POST',
                        body: { enabled: !cur }
                    });
                    state.sessionDetail = res.session;
                    await refreshOverview(true);
                } catch (err) { setPageStatus('切换自动续推失败：' + err.message, true); }
            });
        }
        var btnChk = el.querySelector('#ccBtnAddChk');
        if (btnChk && state.sessionDetail) {
            btnChk.addEventListener('click', async function () {
                var title = window.prompt('输入新增交付验收项名称：');
                if (!title || !title.trim()) return;
                var ownerRaw = window.prompt('归属谁？（输入 gpt / gemini / joint，默认 joint）：', 'joint') || 'joint';
                var owner = ['gpt', 'gemini', 'joint'].indexOf(ownerRaw.trim().toLowerCase()) >= 0 ? ownerRaw.trim().toLowerCase() : 'joint';
                try {
                    var res = await apiFetch(API_BASE + '/sessions/' + encodeURIComponent(state.sessionDetail.id) + '/checklist', {
                        method: 'PATCH',
                        body: { action: 'add', title: title.trim(), owner: owner }
                    });
                    state.sessionDetail = res.session;
                    await refreshOverview(true);
                } catch (err) { setPageStatus('新增交付项失败：' + err.message, true); }
            });
        }
        el.querySelectorAll('[data-toggle-chk]').forEach(function (b) {
            b.addEventListener('click', async function () {
                try {
                    var res = await apiFetch(API_BASE + '/sessions/' + encodeURIComponent(state.sessionDetail.id) + '/checklist', {
                        method: 'PATCH',
                        body: { action: 'update', item_id: b.dataset.toggleChk, state: b.dataset.nextSt }
                    });
                    state.sessionDetail = res.session;
                    await refreshOverview(true);
                } catch (err) { setPageStatus('更新交付状态失败：' + err.message, true); }
            });
        });
        el.querySelectorAll('[data-quote-msg]').forEach(function (b) {
            b.addEventListener('click', function () {
                var msg = (state.sessionDetail.messages || []).find(function (m) { return m.id === b.dataset.quoteMsg; });
                if (!msg) return;
                state.quoteMessage = { id: msg.id, preview: '[' + msg.sender + '] ' + String(msg.content || '').slice(0, 140) };
                state.composerTarget = msg.sender === 'gemini' ? 'gpt' : 'gemini';
                renderAiWorkspace();
                var ta = state.container.querySelector('#ccComposerInput');
                if (ta) { ta.value = '请基于上述引用结论做独立审查并给出你的反驳或可执行验证建议。'; ta.focus(); }
            });
        });
        el.querySelectorAll('[data-msg-cont]').forEach(function (b) {
            b.addEventListener('click', function () {
                var msg = (state.sessionDetail.messages || []).find(function (m) { return m.id === b.dataset.msgCont; });
                if (msg && msg.next_action_suggestion) {
                    sendContinueAction(state.sessionDetail.id, msg.sender, msg.next_action_suggestion, msg.id);
                }
            });
        });
        el.querySelectorAll('[data-cancel-dlv]').forEach(function (b) {
            b.addEventListener('click', async function () {
                var did = b.dataset.cancelDlv;
                if (!did) return;
                b.disabled = true;
                try {
                    var res = await apiFetch(API_BASE + '/deliveries/' + encodeURIComponent(did) + '/cancel', { method: 'POST' });
                    if (res && res.session) state.sessionDetail = res.session;
                    await refreshOverview(true);
                    setPageStatus('已取消该条排队任务', false);
                } catch (err) {
                    setPageStatus('取消排队失败：' + err.message, true);
                    b.disabled = false;
                }
            });
        });
        var btnClrQ = el.querySelector('#ccBtnClearQuote');
        if (btnClrQ) btnClrQ.addEventListener('click', function () { state.quoteMessage = null; renderAiWorkspace(); });
        var btnDual = el.querySelector('#ccBtnDualReview');
        if (btnDual) {
            btnDual.addEventListener('click', function () {
                state.composerTarget = 'both';
                renderAiWorkspace();
                var ta = state.container.querySelector('#ccComposerInput');
                if (ta) { ta.value = '【发起一轮有限次双AI互审：Blind → Cross】请先各自独立给出方案、最强反例和可复现验收办法，再由我决定是否进入下一轮互驳。'; ta.focus(); }
            });
        }
        var btnSend = el.querySelector('#ccBtnSendMsg');
        if (btnSend) btnSend.addEventListener('click', submitComposerMessage);
    }

    async function selectSession(sessionId) {
        state.selectedSessionId = sessionId;
        state.quoteMessage = null;
        await refreshSessionDetail(sessionId);
        renderAiWorkspace();
    }

    async function sendContinueAction(sessionId, provider, suggestion, sourceMessageId) {
        if (!suggestion || state.busySend) return;
        state.busySend = true;
        try {
            var stableKey = sourceMessageId
                ? ('cont-' + String(sourceMessageId).replace(/[^A-Za-z0-9_.:-]/g, '') + '-' + provider).slice(0, 96)
                : makeIdemKey('cont');
            await apiFetch(API_BASE + '/sessions/' + encodeURIComponent(sessionId) + '/messages', {
                method: 'POST',
                body: {
                    content: suggestion,
                    target: provider,
                    tag: '一键续推（Tab+发送）',
                    is_continue_suggestion: true,
                    idempotency_key: stableKey
                }
            });
            state.selectedSessionId = sessionId;
            await refreshOverview(true);
            setPageStatus('已通过一键续推投递至本机桥接队列', false);
        } catch (err) {
            setPageStatus('一键续推失败：' + err.message, true);
        } finally {
            state.busySend = false;
        }
    }

    async function submitComposerMessage() {
        var detail = state.sessionDetail;
        var ta = state.container && state.container.querySelector('#ccComposerInput');
        if (!detail || !ta || state.busySend) return;
        var text = ta.value.trim();
        if (!text) return;
        state.busySend = true;
        renderAiWorkspace();
        try {
            var target = detail.mode === 'both' ? state.composerTarget : detail.mode;
            await apiFetch(API_BASE + '/sessions/' + encodeURIComponent(detail.id) + '/messages', {
                method: 'POST',
                body: {
                    content: text,
                    target: target,
                    tag: state.quoteMessage ? '引用转发' : '网页直发',
                    quote_message_id: state.quoteMessage ? state.quoteMessage.id : null,
                    idempotency_key: makeIdemKey('msg')
                }
            });
            state.quoteMessage = null;
            await refreshOverview(true);
            setPageStatus('指令已入队，正在同步本机执行回执', false);
        } catch (err) {
            setPageStatus('发送失败：' + err.message, true);
        } finally {
            state.busySend = false;
            renderAiWorkspace();
        }
    }

    function openHostDrawer(hostId) {
        var hosts = (state.overview && state.overview.hosts) || [];
        var h = hosts.find(function (x) { return x.host_id === hostId; });
        if (!h) return;
        var procs = (h.processes || []).map(function (p) {
            return '<div class="cc-kv"><span>' + esc(p.name) + '</span><span>' + (p.running ? '✓ ' : '✕ ') + esc(p.detail || (p.running ? '运行中' : '未运行')) + '</span></div>';
        }).join('') || '<div class="cc-sub">暂无进程白名单回报</div>';
        var wts = (h.worktrees || []).map(function (w) {
            return '<div class="cc-kv"><span>' + esc(w.name) + '</span><span>' + esc(w.branch) + (w.dirty ? ' · 未提交' : '') + '</span></div>';
        }).join('');
        openDrawer(
            '主机详情 · ' + h.platform,
            h.display_name,
            '<div class="cc-card">' +
            '<div class="cc-kv"><span>连接状态</span><span>' + esc(h.connection_state) + '</span></div>' +
            '<div class="cc-kv"><span>最近心跳</span><span>' + esc(h.last_heartbeat_at || '—') + '</span></div>' +
            '<div class="cc-kv"><span>业务状态</span><span>' + esc(h.biz_status) + ' · ' + esc(h.biz_summary) + '</span></div>' +
            '<div class="cc-kv"><span>CPU / 内存</span><span>' + esc(h.cpu_pct != null ? h.cpu_pct + '%' : '—') + ' / ' + esc(h.mem_pct != null ? h.mem_pct + '%' : '—') + '</span></div>' +
            '<div class="cc-kv"><span>磁盘余量</span><span>' + esc(h.disk_free_gb != null ? h.disk_free_gb + ' GB' : '—') + '</span></div>' +
            '<div class="cc-kv"><span>代码版本</span><span>' + esc(h.version_sha || '—') + '</span></div>' +
            '</div>' +
            '<div class="cc-card"><strong>白名单核心程序</strong>' + procs + '</div>' +
            (wts ? '<div class="cc-card"><strong>本地 Git 工作树</strong>' + wts + '</div>' : '')
        );
    }

    function openPipelineDrawer(pipeId, nodeIdx) {
        var pipes = (state.overview && state.overview.pipelines) || [];
        var p = pipes.find(function (x) { return x.id === pipeId; });
        if (!p) return;
        openDrawer(
            '流程节点回执',
            p.name,
            '<div class="cc-sub">归属：' + esc(p.owner) + '</div>' +
            (p.nodes || []).map(function (n, idx) {
                return '<div class="cc-card" style="' + (idx === nodeIdx ? 'border-color:#2563eb;background:#eff6ff' : '') + '"><strong>' + (idx + 1) + '. ' + esc(n.label) + ' (' + esc(n.state) + ')</strong><div class="cc-sub" style="color:#334155">' + esc(n.detail) + '</div></div>';
            }).join('')
        );
    }

    function openDrawer(badge, title, html) {
        state.container.querySelector('#ccDrawerBadge').textContent = badge;
        state.container.querySelector('#ccDrawerTitle').textContent = title;
        state.container.querySelector('#ccDrawerBody').innerHTML = html;
        state.container.querySelector('#ccDrawerOverlay').hidden = false;
    }

    function closeDrawer() {
        var ov = state.container && state.container.querySelector('#ccDrawerOverlay');
        if (ov) ov.hidden = true;
    }

    function openNewSessionModal() {
        var modal = state.container.querySelector('#ccNewModal');
        modal.innerHTML =
            '<div class="cc-modal">' +
            '  <div class="cc-sec-head"><h3 style="margin:0;font-size:15px">＋ 新建托管对话 / 双AI协作任务</h3><button type="button" class="cc-btn" id="ccNewClose">✕</button></div>' +
            '  <div class="cc-sub">从网站直接创建受管会话：支持单问 Gemini、单问 GPT 或双AI同框协同，电脑/手机随时追问与一键续推。</div>' +
            '  <div><label style="font-weight:700;display:block;margin-bottom:4px">1. 参与 AI 模式</label>' +
            '    <select id="ccNewMode" class="cc-input"><option value="both">⚡ 双AI同框（同时开 Gemini + GPT）</option><option value="gemini">◆ 仅开 Gemini (Antigravity)</option><option value="gpt">◉ 仅开 GPT (Codex)</option></select></div>' +
            '  <div><label style="font-weight:700;display:block;margin-bottom:4px">2. 对话标题 / 任务名称</label><input id="ccNewTitle" class="cc-input" placeholder="例：多因子量价策略样本外研究"></div>' +
            '  <div><label style="font-weight:700;display:block;margin-bottom:4px">3. 明确目标（可选）</label><input id="ccNewGoal" class="cc-input" placeholder="例：核查时间泄漏并完成近60日分层回测"></div>' +
            '  <div><label style="font-weight:700;display:block;margin-bottom:4px">4. 初始交付清单（每行一项，可选；留空则按阶段跟踪不编造%）</label><textarea id="ccNewChecklist" class="cc-textarea" style="min-height:56px" placeholder="例：\n核查数据快照无未来函数\n运行样本外分层回测\n独立审计回测脚本"></textarea></div>' +
            '  <div><label style="font-weight:700;display:block;margin-bottom:4px">5. 首轮问题 / 指令（可选，填写后立即发送）</label><textarea id="ccNewPrompt" class="cc-textarea" placeholder="直接输入你想问两边或单边 AI 的第一句话…"></textarea></div>' +
            '  <div style="display:flex;justify-content:flex-end;gap:8px"><button type="button" class="cc-btn" id="ccNewCancel">取消</button><button type="button" class="cc-btn primary" id="ccNewSubmit">立即创建并发送 ➤</button></div>' +
            '</div>';
        modal.hidden = false;
        var close = function () { modal.hidden = true; };
        modal.querySelector('#ccNewClose').addEventListener('click', close);
        modal.querySelector('#ccNewCancel').addEventListener('click', close);
        modal.querySelector('#ccNewSubmit').addEventListener('click', async function () {
            var mode = modal.querySelector('#ccNewMode').value;
            var title = modal.querySelector('#ccNewTitle').value.trim();
            var goal = modal.querySelector('#ccNewGoal').value.trim();
            var prompt = modal.querySelector('#ccNewPrompt').value.trim();
            var rawLines = modal.querySelector('#ccNewChecklist').value.split('\n').map(function (s) { return s.trim(); }).filter(Boolean);
            if (!title) { window.alert('请填写对话标题'); return; }
            var checklist = rawLines.map(function (line, i) {
                return { title: line, owner: mode === 'both' ? 'joint' : mode, state: i === 0 ? 'ACTIVE' : 'PENDING' };
            });
            try {
                var res = await apiFetch(API_BASE + '/sessions', {
                    method: 'POST',
                    body: {
                        title: title,
                        goal: goal || title,
                        mode: mode,
                        known_total: checklist.length > 0,
                        checklist: checklist,
                        initial_prompt: prompt || null,
                        idempotency_key: makeIdemKey('new')
                    }
                });
                close();
                state.selectedSessionId = res.session.id;
                state.composerTarget = mode;
                await refreshOverview(true);
                setPageStatus('已创建新托管会话：' + title, false);
            } catch (err) {
                window.alert('创建失败：' + err.message);
            }
        });
    }

    function openAddHostModal() {
        var modal = state.container.querySelector('#ccHostModal');
        modal.innerHTML =
            '<div class="cc-modal">' +
            '  <div class="cc-sec-head"><h3 style="margin:0;font-size:15px">+ 登记扩展主机节点</h3><button type="button" class="cc-btn" id="ccHostClose">✕</button></div>' +
            '  <div class="cc-sub">登记后在目标主机运行心跳脚本即可主动出站上报，无需开放入站端口。</div>' +
            '  <div><label style="font-weight:700;display:block;margin-bottom:4px">节点 ID（英文/数字）</label><input id="ccHostId" class="cc-input" placeholder="例：aliyun-compute-2"></div>' +
            '  <div><label style="font-weight:700;display:block;margin-bottom:4px">显示名称</label><input id="ccHostName" class="cc-input" placeholder="例：阿里云算力节点 #2"></div>' +
            '  <div><label style="font-weight:700;display:block;margin-bottom:4px">职责角色</label><input id="ccHostRole" class="cc-input" placeholder="例：策略回测与热备"></div>' +
            '  <div><label style="font-weight:700;display:block;margin-bottom:4px">系统平台</label><select id="ccHostPlat" class="cc-input"><option value="linux">Linux</option><option value="windows">Windows</option></select></div>' +
            '  <div style="display:flex;justify-content:flex-end;gap:8px"><button type="button" class="cc-btn" id="ccHostCancel">取消</button><button type="button" class="cc-btn primary" id="ccHostSubmit">登记节点</button></div>' +
            '</div>';
        modal.hidden = false;
        var close = function () { modal.hidden = true; };
        modal.querySelector('#ccHostClose').addEventListener('click', close);
        modal.querySelector('#ccHostCancel').addEventListener('click', close);
        modal.querySelector('#ccHostSubmit').addEventListener('click', async function () {
            var hid = modal.querySelector('#ccHostId').value.trim();
            var name = modal.querySelector('#ccHostName').value.trim();
            var role = modal.querySelector('#ccHostRole').value.trim();
            var plat = modal.querySelector('#ccHostPlat').value;
            if (!hid || !name || !role) { window.alert('请填写完整节点信息'); return; }
            try {
                await apiFetch(API_BASE + '/hosts/register', {
                    method: 'POST',
                    body: { host_id: hid, display_name: name, role: role, platform: plat }
                });
                close();
                await refreshOverview(true);
            } catch (err) {
                window.alert('登记失败：' + err.message);
            }
        });
    }

    function load(container, options) {
        state.container = container;
        state.options = options || { isActive: function () { return true; }, status: function () {} };
        return refreshOverview(false);
    }

    function stop() {
        clearTimers();
    }

    var api = {
        load: load,
        stop: stop,
        humanizeTitle: humanizeTitle,
        cleanMarkdownPlain: cleanMarkdownPlain,
        renderHumanHtml: renderHumanHtml
    };
    if (typeof module !== 'undefined' && module.exports) {
        module.exports = api;
    }
    if (root) {
        root.ProBigACommandCenter = api;
    }
})(typeof window !== 'undefined' ? window : globalThis);
