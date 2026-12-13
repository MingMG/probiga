(function () {
  'use strict';

  var API = '/api/ai-bridge';
  var channel = document.body.dataset.channel === 'stock' ? 'stock' : 'general';
  var form = document.getElementById('questionForm');
  var input = document.getElementById('questionInput');
  var sendButton = document.getElementById('sendButton');
  var conversation = document.getElementById('conversation');
  var emptyState = document.getElementById('emptyState');
  var sourceLabel = document.getElementById('sourceLabel');
  var bridgeState = document.getElementById('bridgeState');
  var bridgeDiagnostics = document.getElementById('bridgeDiagnostics');
  var jobs = new Map();
  var pollTimer = null;
  var geminiMode = 'bridge';
  var geminiLastInteractionId = null;
  var localSeq = 0;

  function requestJson(url, options) {
    var init = Object.assign({
      headers: { 'Accept': 'application/json' },
      cache: 'no-store'
    }, options || {});
    if (init.body) {
      init.headers = Object.assign({}, init.headers, { 'Content-Type': 'application/json' });
    }
    return fetch(url, init).then(function (response) {
      return response.json().catch(function () { return {}; }).then(function (data) {
        if (!response.ok) {
          var detail = data.detail || data.message || ('请求失败（' + response.status + '）');
          throw new Error(typeof detail === 'string' ? detail : '请求失败');
        }
        return data;
      });
    });
  }

  function formatTime(value) {
    if (!value) return '';
    var date = new Date(value);
    if (Number.isNaN(date.getTime())) return '';
    return date.toLocaleString('zh-CN', { hour12: false });
  }

  function statusInfo(job) {
    if (job.status === 'completed') {
      return {
        code: job.source || 'waiting',
        label: job.source_label || ({antigravity_agy:'Antigravity',deepseek_web:'DeepSeek 网页',codex_gpt:'GPT（Codex）',gemini_api:'Gemini API'}[job.source]) || '来源未确认',
        state: '回答已完成，请结合系统行情和证据日期核对'
      };
    }
    if (job.status === 'failed') {
      return { code: 'failed', label: '未产生回答', state: '本次未取得答案，可重新提交；详细原因见诊断' };
    }
    if (job.provider_attempt === 'antigravity_agy') {
      return { code: 'antigravity_agy', label: '正在回答：Antigravity', state: 'Antigravity 正在结合系统行情与持仓推演预期' };
    }
    if (job.provider_attempt === 'gemini_api') {
      return { code: 'gemini_api', label: '正在回答：Gemini API', state: '正在通过 Gemini API 生成分析' };
    }
    if (job.provider_attempt === 'deepseek_web') {
      return { code: 'deepseek_web', label: '正在尝试：DeepSeek 网页', state: '正在等待回答' };
    }
    if (job.provider_attempt === 'codex_gpt') {
      return { code: 'codex_gpt', label: '正在尝试：GPT（Codex）', state: '正在分析问题' };
    }
    if (job.status === 'processing') {
      return { code: 'waiting', label: '正在处理', state: '正在确认可用的回答来源' };
    }
    return { code: 'waiting', label: '等待回答', state: '问题已提交，正在等待本机 Antigravity 桥接拉单' };
  }

  function diagnosticText(job) {
    return ['请求编号：'+(job.request_id||'尚未提交'),'状态：'+(job.status||'未知'),
      '实际来源：'+(job.source_label||job.source||'尚未返回'),'当前来源尝试：'+(job.provider_attempt||'尚未确认'),
      '创建时间：'+(job.created_at||'—'),'完成时间：'+(job.completed_at||'—'),
      '诊断：'+(job.error_message||'无错误记录')].join('\n');
  }

  function setHeadline(job) {
    var info = statusInfo(job);
    sourceLabel.className = 'source-value ' + info.code;
    sourceLabel.textContent = info.label;
    bridgeState.textContent = info.state;
    if (bridgeDiagnostics) bridgeDiagnostics.textContent = diagnosticText(job);
  }

  function pendingDots() {
    var dots = document.createElement('span');
    dots.className = 'dot-pulse';
    dots.setAttribute('aria-hidden', 'true');
    for (var i = 0; i < 3; i += 1) dots.appendChild(document.createElement('i'));
    return dots;
  }

  function createExchange(job) {
    var exchange = document.createElement('article');
    exchange.className = 'exchange';
    exchange.dataset.requestId = job.request_id;

    var questionRow = document.createElement('div');
    questionRow.className = 'question-row';
    var question = document.createElement('div');
    question.className = 'question-bubble';
    question.textContent = job.question;
    questionRow.appendChild(question);

    var answerCard = document.createElement('div');
    answerCard.className = 'answer-card';
    var meta = document.createElement('div');
    meta.className = 'answer-meta';
    var badge = document.createElement('span');
    badge.className = 'source-badge waiting';
    var time = document.createElement('span');
    time.className = 'answer-time';
    meta.appendChild(badge);
    meta.appendChild(time);
    var answer = document.createElement('div');
    answer.className = 'answer-text pending';
    answerCard.appendChild(meta);
    answerCard.appendChild(answer);
    var analysisNote = document.createElement('p');
    analysisNote.className = 'analysis-note';
    analysisNote.textContent = channel === 'stock'
      ? '模型研究观点。回答中的价格、公告与持仓事实需按原始来源和截止日期核对；不替代系统行情或买卖条件。'
      : '模型回答。重要事实请结合回答引用的原始来源核对。';
    answerCard.appendChild(analysisNote);
    var diagnostics = document.createElement('details');
    diagnostics.className = 'answer-diagnostics';
    var summary = document.createElement('summary');
    summary.textContent = '查看回答来源与诊断';
    var diagnosticBody = document.createElement('pre');
    diagnostics.appendChild(summary);
    diagnostics.appendChild(diagnosticBody);
    answerCard.appendChild(diagnostics);

    exchange.appendChild(questionRow);
    exchange.appendChild(answerCard);
    conversation.appendChild(exchange);
    updateExchange(job, exchange);
    return exchange;
  }

  function updateExchange(job, exchange) {
    var info = statusInfo(job);
    var badge = exchange.querySelector('.source-badge');
    var answer = exchange.querySelector('.answer-text');
    var time = exchange.querySelector('.answer-time');
    badge.className = 'source-badge ' + info.code;
    badge.textContent = info.label;
    time.textContent = formatTime(job.completed_at || job.created_at);
    exchange.querySelector('.answer-diagnostics pre').textContent = diagnosticText(job);
    exchange.querySelector('.analysis-note').hidden = job.status !== 'completed';
    answer.replaceChildren();

    if (job.status === 'completed') {
      answer.className = 'answer-text';
      // textContent preserves the provider's returned text and never executes it as HTML.
      answer.textContent = job.answer == null ? '' : String(job.answer);
    } else if (job.status === 'failed') {
      answer.className = 'answer-text error';
      answer.textContent = '本次没有取得答案，可重新提交问题。具体原因保留在下方诊断中。';
    } else {
      answer.className = 'answer-text pending';
      answer.appendChild(document.createTextNode(info.state));
      answer.appendChild(pendingDots());
    }
  }

  function upsertJob(job, prepend) {
    var existing = jobs.get(job.request_id);
    jobs.set(job.request_id, job);
    var exchange = conversation.querySelector('[data-request-id="' + CSS.escape(job.request_id) + '"]');
    if (!exchange) {
      if (emptyState) emptyState.remove();
      exchange = createExchange(job);
      if (prepend) conversation.prepend(exchange);
    } else {
      updateExchange(job, exchange);
    }
    if (!existing || existing.status !== job.status || existing.provider_attempt !== job.provider_attempt) {
      setHeadline(job);
    }
    return exchange;
  }

  function hasPendingJobs() {
    var pending = false;
    jobs.forEach(function (job) {
      if (job.status === 'queued' || job.status === 'processing') pending = true;
    });
    return pending;
  }

  function notifyParentStatus() {
    if (!window.parent || window.parent === window || typeof window.parent.postMessage !== 'function') return;
    try {
      window.parent.postMessage({ type: 'probiga:ai-status', pending: hasPendingJobs() }, window.location.origin);
    } catch (e) {}
  }

  function schedulePoll() {
    if (pollTimer) window.clearTimeout(pollTimer);
    notifyParentStatus();
    if (!hasPendingJobs()) return;
    pollTimer = window.setTimeout(pollPending, 2500);
  }

  function pollPending() {
    var pendingIds = [];
    jobs.forEach(function (job, id) {
      if (job.status === 'queued' || job.status === 'processing') pendingIds.push(id);
    });
    Promise.all(pendingIds.map(function (id) {
      return requestJson(API + '/questions/' + encodeURIComponent(id)).then(function (data) {
        upsertJob(data.job, false);
      }).catch(function (error) {
        bridgeState.textContent = '状态暂时无法刷新，稍后自动重试';
        if (bridgeDiagnostics) bridgeDiagnostics.textContent = '状态刷新失败：'+error.message;
      });
    })).finally(schedulePoll);
  }

  function loadHistory() {
    requestJson(API + '/questions?channel=' + encodeURIComponent(channel) + '&limit=20')
      .then(function (data) {
        var history = Array.isArray(data.jobs) ? data.jobs.slice().reverse() : [];
        history.forEach(function (job) { upsertJob(job, false); });
        if (history.length) {
          setHeadline(history[history.length - 1]);
          conversation.scrollTop = conversation.scrollHeight;
        }
        schedulePoll();
      })
      .catch(function (error) {
        bridgeState.textContent = '历史记录暂时不可用，仍可输入新问题';
        if (bridgeDiagnostics) bridgeDiagnostics.textContent = '历史记录加载失败：'+error.message;
      });
  }

  function resizeInput() {
    input.style.height = 'auto';
    input.style.height = Math.min(input.scrollHeight, 220) + 'px';
  }

  function prefillFromSearch(search, targetChannel) {
    var params = new URLSearchParams(search || '');
    var question = params.get('question') || '';
    var rawCode = String(params.get('stock_code') || '').trim().split('.')[0];
    var code = targetChannel === 'stock' && /^\d{6}$/.test(rawCode) ? rawCode : '';
    if (code && !question.trim()) question = '请结合系统最新行情、量价资金、公告和我的持仓，推演 ' + code + ' 接下来的预期情景（高开/平开/低开应对）、关键支撑压力位与失效条件，说明证据来源与截止日期，并列出支持与反方证据。';
    else if (code && question.indexOf(code) < 0) question = '研究对象：'+code+'\n'+question;
    return {stockCode:code, question:question.slice(0,8000)};
  }

  function applyPrefillDraft(prefill, focusInput) {
    if (!prefill) return;
    if (prefill.question) input.value = prefill.question;
    var quickStock = document.getElementById('quickStockInput');
    if (quickStock && prefill.stockCode) quickStock.value = prefill.stockCode;
    var context = document.getElementById('stockContext');
    var contextLink = document.getElementById('stockContextLink');
    if (context && contextLink && prefill.stockCode) {
      context.hidden = false;
      contextLink.textContent = prefill.stockCode+' · 查看系统个股事实';
      contextLink.href = '/?tab=workbench&stock_code='+encodeURIComponent(prefill.stockCode);
    }
    if (prefill.question) {
      var hint = document.getElementById('inputHint');
      if (hint) hint.textContent = '问题已预填，请核对后发送';
    }
    if (focusInput) {
      resizeInput();
      if (typeof input.focus === 'function') input.focus();
    }
  }

  function applyPrefill() {
    applyPrefillDraft(prefillFromSearch(window.location.search, channel), false);
  }

  function bindQuickTemplates() {
    if (typeof document.querySelectorAll !== 'function') return;
    var quickStock = document.getElementById('quickStockInput');
    var chips = document.querySelectorAll('.expect-chip[data-template]');
    if (!chips || !chips.length) return;
    chips.forEach(function (btn) {
      btn.addEventListener('click', function () {
        var target = (quickStock && quickStock.value ? quickStock.value.trim() : '');
        var label = target || '这只股票';
        var tpl = btn.dataset.template;
        if (tpl === 'outlook') {
          input.value = '请结合系统最新行情、近10日量价、资金流与公告，推演 ' + label + ' 明日/盘中的高开、平开、低开 3 种情景预期及应对节奏。';
        } else if (tpl === 'levels') {
          input.value = '请基于当前价格、分时黄线和近期高低点，梳理 ' + label + ' 的关键支撑位、压力位、低吸观察区与止损失效位。';
        } else if (tpl === 'holding') {
          input.value = '请结合我当前的持仓成本/仓位和最新盘面，评估 ' + label + ' 是继续格局、反抽减压还是破位止损，给出分档触发价。';
        } else if (tpl === 'reset') {
          input.value = '[新对话] ' + (target ? ('围绕 ' + target + ' 重新开始预期推演：') : '');
        }
        resizeInput();
        input.focus();
      });
    });
  }

  if (typeof window.addEventListener === 'function') {
    window.addEventListener('message', function (event) {
      if (window.location && window.location.origin && event.origin !== window.location.origin) return;
      var data = event.data;
      if (!data || data.type !== 'probiga:ai-prefill') return;
      var qs = new URLSearchParams();
      if (data.stockCode) qs.set('stock_code', String(data.stockCode));
      if (data.question) qs.set('question', String(data.question));
      applyPrefillDraft(prefillFromSearch('?' + qs.toString(), channel), true);
    });
  }

  function submitGeminiStream(question) {
    localSeq += 1;
    var reqId = 'gemini-stream-' + Date.now() + '-' + localSeq;
    var job = {
      request_id: reqId,
      channel: channel,
      question: question,
      status: 'processing',
      provider_attempt: 'gemini_api',
      source: 'gemini_api',
      source_label: 'Gemini API（流式追问）',
      answer: '',
      created_at: new Date().toISOString()
    };
    var exchange = upsertJob(job, false);
    var answerEl = exchange.querySelector('.answer-text');
    answerEl.className = 'answer-text';
    answerEl.textContent = '';
    input.value = '';
    resizeInput();
    exchange.scrollIntoView({ behavior: 'smooth', block: 'end' });
    bridgeState.textContent = 'Gemini 正在流式生成回答……';

    return fetch(API + '/gemini/stream', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', 'Accept': 'text/event-stream' },
      cache: 'no-store',
      body: JSON.stringify({
        channel: channel,
        question: question,
        previous_interaction_id: geminiLastInteractionId
      })
    }).then(function (response) {
      if (!response.ok) {
        return response.json().catch(function () { return {}; }).then(function (d) {
          throw new Error(d.detail || ('流式请求失败（' + response.status + '）'));
        });
      }
      if (!response.body || typeof response.body.getReader !== 'function') {
        throw new Error('当前浏览器不支持流式读取');
      }
      var reader = response.body.getReader();
      var decoder = new TextDecoder('utf-8');
      var buffer = '';

      function handleLine(line) {
        if (!line.startsWith('data:')) return;
        var raw = line.slice(5).trim();
        if (!raw) return;
        var evt = JSON.parse(raw);
        if (evt.type === 'start' && evt.interaction_id) {
          geminiLastInteractionId = evt.interaction_id;
        } else if (evt.type === 'delta' && evt.text) {
          job.answer += evt.text;
          answerEl.textContent = job.answer;
        } else if (evt.type === 'done') {
          if (evt.interaction_id) geminiLastInteractionId = evt.interaction_id;
          job.answer = evt.text || job.answer;
          job.status = 'completed';
          job.completed_at = new Date().toISOString();
          job.source_label = 'Gemini 流式 (' + (evt.model || 'gemini-4-hydrogen') + ')';
          updateExchange(job, exchange);
          setHeadline(job);
        } else if (evt.type === 'error') {
          throw new Error(evt.detail || 'Gemini 流式生成中断');
        }
      }

      function pump() {
        return reader.read().then(function (res) {
          if (res.done) {
            if (buffer.trim()) buffer.split('\n').forEach(handleLine);
            if (job.status !== 'completed') {
              job.status = job.answer ? 'completed' : 'failed';
              job.completed_at = new Date().toISOString();
              if (!job.answer) job.error_message = '未收到有效流式内容';
              updateExchange(job, exchange);
              setHeadline(job);
            }
            return;
          }
          buffer += decoder.decode(res.value, { stream: true });
          var parts = buffer.split('\n');
          buffer = parts.pop() || '';
          parts.forEach(handleLine);
          return pump();
        });
      }
      return pump();
    }).catch(function (error) {
      job.status = 'failed';
      job.error_message = error.message;
      updateExchange(job, exchange);
      setHeadline(job);
    });
  }

  function submitQuantAssistant(question) {
    localSeq += 1;
    var reqId = 'gemini-tools-' + Date.now() + '-' + localSeq;
    var job = {
      request_id: reqId,
      channel: channel,
      question: question,
      status: 'processing',
      provider_attempt: 'gemini_api',
      source: 'gemini_api',
      source_label: 'Gemini 量化工具助手',
      answer: '',
      created_at: new Date().toISOString()
    };
    var exchange = upsertJob(job, false);
    input.value = '';
    resizeInput();
    exchange.scrollIntoView({ behavior: 'smooth', block: 'end' });
    bridgeState.textContent = 'Gemini 正在调用 ProBigA 工具检索行情/知识库/日历……';

    return requestJson(API + '/quant-assistant', {
      method: 'POST',
      body: JSON.stringify({
        question: question,
        previous_interaction_id: geminiLastInteractionId
      })
    }).then(function (data) {
      var res = data.result || {};
      if (res.interaction_id) geminiLastInteractionId = res.interaction_id;
      var calls = Array.isArray(res.tool_calls) ? res.tool_calls : [];
      var toolSummary = calls.length
        ? ('【已调用工具】' + calls.map(function (c) { return c.name + (c.ok ? '✓' : '✗'); }).join('、') + '\n\n')
        : '';
      job.status = 'completed';
      job.completed_at = new Date().toISOString();
      job.source_label = 'Gemini 工具助手 (' + (res.model || 'gemini-4-hydrogen') + ')';
      job.answer = toolSummary + (res.answer || '');
      updateExchange(job, exchange);
      setHeadline(job);
    }).catch(function (error) {
      job.status = 'failed';
      job.error_message = error.message;
      updateExchange(job, exchange);
      setHeadline(job);
    });
  }

  form.addEventListener('submit', function (event) {
    event.preventDefault();
    var question = input.value;
    if (!question.trim() || sendButton.disabled) return;
    sendButton.disabled = true;

    if (geminiMode === 'gemini_stream') {
      submitGeminiStream(question).finally(function () {
        sendButton.disabled = false;
        input.focus();
      });
      return;
    }
    if (geminiMode === 'gemini_tools') {
      submitQuantAssistant(question).finally(function () {
        sendButton.disabled = false;
        input.focus();
      });
      return;
    }

    bridgeState.textContent = '正在提交问题……';
    requestJson(API + '/questions', {
      method: 'POST',
      body: JSON.stringify({ channel: channel, question: question })
    }).then(function (data) {
      var exchange = upsertJob(data.job, false);
      input.value = '';
      resizeInput();
      exchange.scrollIntoView({ behavior: 'smooth', block: 'end' });
      schedulePoll();
    }).catch(function (error) {
      bridgeState.textContent = '提交失败，问题仍保留，可重试';
      if (bridgeDiagnostics) bridgeDiagnostics.textContent = '提交失败：'+error.message;
      sourceLabel.className = 'source-value failed';
      sourceLabel.textContent = '提交失败';
    }).finally(function () {
      sendButton.disabled = false;
      input.focus();
    });
  });

  input.addEventListener('input', resizeInput);
  input.addEventListener('keydown', function (event) {
    if (event.key === 'Enter' && !event.shiftKey && !event.isComposing) {
      event.preventDefault();
      form.requestSubmit();
    }
  });

  function makeUsageRing(pct) {
    var val = Math.max(0, Math.min(100, Number(pct) || 0));
    var r = 8;
    var circ = 2 * Math.PI * r;
    var dash = (val / 100) * circ;
    var tone = val <= 15 ? 'low' : (val <= 40 ? 'mid' : 'ok');
    var ns = 'http://www.w3.org/2000/svg';
    var svg = document.createElementNS(ns, 'svg');
    svg.setAttribute('class', 'usage-ring ' + tone);
    svg.setAttribute('viewBox', '0 0 22 22');
    svg.setAttribute('aria-hidden', 'true');
    var bg = document.createElementNS(ns, 'circle');
    bg.setAttribute('class', 'usage-ring-bg');
    bg.setAttribute('cx', '11');
    bg.setAttribute('cy', '11');
    bg.setAttribute('r', String(r));
    var fg = document.createElementNS(ns, 'circle');
    fg.setAttribute('class', 'usage-ring-fg');
    fg.setAttribute('cx', '11');
    fg.setAttribute('cy', '11');
    fg.setAttribute('r', String(r));
    fg.setAttribute('stroke-dasharray', dash.toFixed(2) + ' ' + circ.toFixed(2));
    svg.appendChild(bg);
    svg.appendChild(fg);
    return svg;
  }

  function makeQuotaRow(title, subtitle, pct, detail) {
    var row = document.createElement('div');
    row.className = 'usage-quota-row';
    var left = document.createElement('div');
    left.className = 'usage-quota-left';
    var titleEl = document.createElement('div');
    titleEl.className = 'usage-quota-title';
    titleEl.textContent = title;
    var subEl = document.createElement('div');
    subEl.className = 'usage-quota-sub';
    subEl.textContent = subtitle + (detail ? ' · ' + detail : '');
    left.appendChild(titleEl);
    left.appendChild(subEl);

    var right = document.createElement('div');
    right.className = 'usage-quota-right';
    var pctEl = document.createElement('span');
    pctEl.className = 'usage-quota-pct' + (pct <= 15 ? ' low' : '');
    pctEl.textContent = '剩余 ' + pct + '%';
    right.appendChild(pctEl);
    right.appendChild(makeUsageRing(pct));

    row.appendChild(left);
    row.appendChild(right);
    return row;
  }

  function fmtTokens(n) {
    var num = Number(n) || 0;
    if (num >= 1000000) return (num / 1000000).toFixed(2) + 'M';
    if (num >= 1000) return (num / 1000).toFixed(1) + 'K';
    return String(num);
  }

  function mountGeminiUsageWidget() {
    var anchor = document.querySelector('.source-panel');
    if (!anchor || document.getElementById('geminiUsageToggle')) return;
    var wrap = document.createElement('div');
    wrap.className = 'gemini-usage-wrap';

    var btn = document.createElement('button');
    btn.type = 'button';
    btn.id = 'geminiUsageToggle';
    btn.className = 'gemini-usage-btn';
    btn.textContent = '查看用量';

    var card = document.createElement('div');
    card.id = 'geminiUsagePopover';
    card.className = 'gemini-usage-popover';
    card.hidden = true;

    var modeSelect = document.createElement('select');
    modeSelect.id = 'geminiChatMode';
    modeSelect.className = 'gemini-usage-btn';
    modeSelect.title = '切换回答模式';
    [
      ['bridge', '模式：默认桥接'],
      ['gemini_stream', '模式：Gemini 流式追问'],
      ['gemini_tools', '模式：Gemini 量化工具助手']
    ].forEach(function (pair) {
      var opt = document.createElement('option');
      opt.value = pair[0];
      opt.textContent = pair[1];
      modeSelect.appendChild(opt);
    });
    modeSelect.addEventListener('change', function () {
      geminiMode = modeSelect.value;
    });

    var resetBtn = document.createElement('button');
    resetBtn.type = 'button';
    resetBtn.id = 'geminiResetSessionBtn';
    resetBtn.className = 'gemini-usage-btn';
    resetBtn.textContent = '新对话';
    resetBtn.title = '清空 Gemini 多轮上下文记忆';
    resetBtn.addEventListener('click', function () {
      geminiLastInteractionId = null;
      bridgeState.textContent = '已重置 Gemini 多轮对话上下文';
    });

    wrap.appendChild(modeSelect);
    wrap.appendChild(resetBtn);
    wrap.appendChild(btn);
    wrap.appendChild(card);
    anchor.appendChild(wrap);

    function renderUsage(u) {
      card.textContent = '';
      var head = document.createElement('div');
      head.className = 'usage-head';
      var heading = document.createElement('span');
      heading.className = 'usage-heading';
      heading.textContent = 'Gemini API 用量';
      var badge = document.createElement('span');
      badge.className = 'usage-badge ' + (u.enabled ? 'on' : 'off');
      badge.textContent = u.enabled ? '已配置 Key' : '未配置 Key';
      head.appendChild(heading);
      head.appendChild(badge);
      card.appendChild(head);

      var sec = document.createElement('div');
      sec.className = 'usage-section-label';
      sec.textContent = 'Gemini 模型';
      card.appendChild(sec);

      var d = u.daily || {};
      var w = u.window_5h || {};
      card.appendChild(makeQuotaRow(
        '日限额（请求）',
        d.reset_label || '每日 00:00 重置',
        d.remaining_pct != null ? d.remaining_pct : 100,
        (d.used_requests || 0) + ' / ' + (d.limit_requests || 0) + ' 次'
      ));
      card.appendChild(makeQuotaRow(
        '5 小时限额',
        w.reset_label || '5 小时滚动重置',
        w.remaining_pct != null ? w.remaining_pct : 100,
        (w.used_requests || 0) + ' / ' + (w.limit_requests || 0) + ' 次'
      ));
      card.appendChild(makeQuotaRow(
        '日 Token 预算',
        d.reset_label || '每日 00:00 重置',
        d.token_remaining_pct != null ? d.token_remaining_pct : 100,
        fmtTokens(d.used_tokens) + ' / ' + fmtTokens(d.limit_tokens)
      ));

      var models = u.models || [];
      if (models.length) {
        var mHead = document.createElement('div');
        mHead.className = 'usage-section-label';
        mHead.textContent = '今日分模型明细';
        card.appendChild(mHead);
        models.forEach(function (m) {
          var mRow = document.createElement('div');
          mRow.className = 'usage-model-row';
          var nameEl = document.createElement('span');
          nameEl.className = 'usage-model-name';
          nameEl.textContent = m.label || m.model;
          var statEl = document.createElement('span');
          statEl.className = 'usage-model-stat';
          var rl = m.rate_limited_count ? (' · 限流 ' + m.rate_limited_count) : '';
          statEl.textContent = (m.today_requests || 0) + ' 次 · ' + fmtTokens(m.today_tokens) + ' tok' + rl;
          mRow.appendChild(nameEl);
          mRow.appendChild(statEl);
          card.appendChild(mRow);
        });
      }

      if (u.note) {
        var noteEl = document.createElement('div');
        noteEl.className = 'usage-note';
        noteEl.textContent = u.note;
        card.appendChild(noteEl);
      }
    }

    function loadUsage() {
      card.textContent = '';
      var loading = document.createElement('div');
      loading.className = 'usage-note';
      loading.textContent = '正在加载 Gemini 用量……';
      card.appendChild(loading);
      requestJson(API + '/gemini/usage')
        .then(function (data) { renderUsage(data.usage || {}); })
        .catch(function (err) {
          card.textContent = '';
          var errEl = document.createElement('div');
          errEl.className = 'usage-note';
          errEl.textContent = '用量读取失败：' + err.message;
          card.appendChild(errEl);
        });
    }

    btn.addEventListener('click', function (ev) {
      ev.stopPropagation();
      var opening = card.hidden;
      card.hidden = !opening;
      if (opening) loadUsage();
    });
    document.addEventListener('click', function (ev) {
      if (!card.hidden && !wrap.contains(ev.target)) card.hidden = true;
    });
    document.addEventListener('keydown', function (ev) {
      if (ev.key === 'Escape' && !card.hidden) card.hidden = true;
    });
  }

  applyPrefill();
  bindQuickTemplates();
  mountGeminiUsageWidget();
  resizeInput();
  loadHistory();
})();
