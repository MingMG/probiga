/* Floating, draggable & resizable Stock Expectation Dock (Antigravity) */
(function () {
  'use strict';

  var STORAGE_KEY = 'probiga_ai_float_v1';
  var MIN_W = 340;
  var MIN_H = 380;
  var EDGE_GAP = 12;
  var HEADER_H = 42;

  function clampNumber(val, min, max) {
    var n = Number(val);
    if (!Number.isFinite(n)) return min;
    return Math.max(min, Math.min(max, Math.round(n)));
  }

  function defaultRect(vw, vh) {
    var w = clampNumber(460, Math.min(MIN_W, vw - 16), Math.max(280, vw - 24));
    var h = clampNumber(620, Math.min(MIN_H, vh - 16), Math.max(320, vh - 36));
    return {
      left: Math.max(EDGE_GAP, vw - w - 22),
      top: Math.max(EDGE_GAP, vh - h - 22),
      width: w,
      height: h
    };
  }

  function clampRect(rect, vw, vh, collapsed) {
    var maxW = Math.max(280, vw - EDGE_GAP * 2);
    var maxH = Math.max(320, vh - EDGE_GAP * 2);
    var minW = Math.min(MIN_W, maxW);
    var minH = Math.min(MIN_H, maxH);
    var width = clampNumber(rect.width, minW, maxW);
    var height = clampNumber(rect.height, minH, maxH);
    var visH = collapsed ? HEADER_H : height;
    var left = clampNumber(rect.left, EDGE_GAP, Math.max(EDGE_GAP, vw - width - EDGE_GAP));
    var top = clampNumber(rect.top, EDGE_GAP, Math.max(EDGE_GAP, vh - visH - EDGE_GAP));
    return { left: left, top: top, width: width, height: height };
  }

  function computeResizedRect(startRect, dir, dx, dy, vw, vh) {
    var maxW = Math.max(280, vw - EDGE_GAP * 2);
    var maxH = Math.max(320, vh - EDGE_GAP * 2);
    var minW = Math.min(MIN_W, maxW);
    var minH = Math.min(MIN_H, maxH);
    var left = startRect.left;
    var top = startRect.top;
    var right = startRect.left + startRect.width;
    var bottom = startRect.top + startRect.height;

    if (dir.indexOf('e') >= 0) {
      right = clampNumber(right + dx, left + minW, vw - EDGE_GAP);
    }
    if (dir.indexOf('s') >= 0) {
      bottom = clampNumber(bottom + dy, top + minH, vh - EDGE_GAP);
    }
    if (dir.indexOf('w') >= 0) {
      left = clampNumber(left + dx, EDGE_GAP, right - minW);
    }
    if (dir.indexOf('n') >= 0) {
      top = clampNumber(top + dy, EDGE_GAP, bottom - minH);
    }
    return {
      left: left,
      top: top,
      width: Math.max(minW, right - left),
      height: Math.max(minH, bottom - top)
    };
  }

  function readState(vw, vh) {
    var fallback = Object.assign({ open: false, collapsed: false, expanded: false, savedRect: null }, defaultRect(vw, vh));
    try {
      var raw = window.localStorage && window.localStorage.getItem(STORAGE_KEY);
      if (!raw) return fallback;
      var parsed = JSON.parse(raw);
      if (!parsed || typeof parsed !== 'object') return fallback;
      var rect = clampRect({
        left: parsed.left != null ? parsed.left : fallback.left,
        top: parsed.top != null ? parsed.top : fallback.top,
        width: parsed.width != null ? parsed.width : fallback.width,
        height: parsed.height != null ? parsed.height : fallback.height
      }, vw, vh, !!parsed.collapsed);
      return {
        open: !!parsed.open,
        collapsed: !!parsed.collapsed,
        expanded: !!parsed.expanded,
        savedRect: parsed.savedRect && typeof parsed.savedRect === 'object' ? parsed.savedRect : null,
        left: rect.left,
        top: rect.top,
        width: rect.width,
        height: rect.height
      };
    } catch (e) {
      return fallback;
    }
  }

  function writeState(state) {
    try {
      if (window.localStorage) window.localStorage.setItem(STORAGE_KEY, JSON.stringify(state));
    } catch (e) {}
  }

  function buildFrameSrc(stockCode, question) {
    var route = '/ai-stock?embedded=1&float=1';
    if (stockCode) route += '&stock_code=' + encodeURIComponent(stockCode);
    if (question) route += '&question=' + encodeURIComponent(question);
    return route;
  }

  var api = {
    _clampRect: clampRect,
    _computeResizedRect: computeResizedRect,
    _defaultRect: defaultRect,
    _buildFrameSrc: buildFrameSrc
  };

  function init() {
    if (!document.body || document.getElementById('aiFloatWindow')) return;

    var vw = window.innerWidth || 1280;
    var vh = window.innerHeight || 800;
    var state = readState(vw, vh);
    var frameLoaded = false;
    var pendingPrefill = null;

    var launcher = document.createElement('button');
    launcher.type = 'button';
    launcher.id = 'aiFloatLauncher';
    launcher.className = 'ai-float-launcher';
    launcher.setAttribute('aria-label', '打开 AI 自由问答浮窗');
    launcher.title = '打开 AI 自由问答浮窗（可拖动、自由缩放，支持问任意股票/大盘）';
    launcher.innerHTML = '<span class="ai-float-dot" aria-hidden="true"></span><span>🧠 AI 自由问答</span>';

    var win = document.createElement('section');
    win.id = 'aiFloatWindow';
    win.className = 'ai-float-window';
    win.setAttribute('role', 'dialog');
    win.setAttribute('aria-label', '个股预期悬浮对话窗');
    win.hidden = true;

    var header = document.createElement('div');
    header.className = 'ai-float-header';
    header.title = '按住拖动位置，双击放大/还原';

    var titleGroup = document.createElement('div');
    titleGroup.className = 'ai-float-title-group';
    titleGroup.innerHTML =
      '<span class="ai-float-dot" aria-hidden="true"></span>' +
      '<span class="ai-float-title" id="aiFloatTitle">个股预期对话</span>' +
      '<span class="ai-float-badge">Antigravity</span>';

    var actions = document.createElement('div');
    actions.className = 'ai-float-actions';

    function makeBtn(cls, label, title, text) {
      var b = document.createElement('button');
      b.type = 'button';
      b.className = 'ai-float-btn' + (cls ? ' ' + cls : '');
      b.setAttribute('aria-label', label);
      b.title = title;
      b.textContent = text;
      return b;
    }

    var btnCollapse = makeBtn('', '收起或展开悬浮窗', '收起成标题栏 / 展开', '—');
    var btnExpand = makeBtn('', '放大或还原悬浮窗', '一键放大 / 还原尺寸', '□');
    var btnFullPage = makeBtn('', '切换到整页股票问答', '切到整页模式', '↗');
    var btnClose = makeBtn('close', '隐藏到右下角浮球', '隐藏到右下角浮球（保留当前对话）', '×');

    actions.appendChild(btnCollapse);
    actions.appendChild(btnExpand);
    actions.appendChild(btnFullPage);
    actions.appendChild(btnClose);
    header.appendChild(titleGroup);
    header.appendChild(actions);

    var body = document.createElement('div');
    body.className = 'ai-float-body';
    var frame = document.createElement('iframe');
    frame.id = 'aiFloatFrame';
    frame.className = 'ai-float-frame';
    frame.title = '个股预期对话（Antigravity）';
    body.appendChild(frame);

    var grip = document.createElement('div');
    grip.className = 'ai-float-grip';
    grip.setAttribute('aria-hidden', 'true');

    win.appendChild(header);
    win.appendChild(body);
    win.appendChild(grip);

    ['n', 's', 'e', 'w', 'ne', 'nw', 'se', 'sw'].forEach(function (dir) {
      var h = document.createElement('div');
      h.className = 'ai-float-resizer';
      h.dataset.dir = dir;
      h.setAttribute('aria-hidden', 'true');
      win.appendChild(h);
    });

    document.body.appendChild(launcher);
    document.body.appendChild(win);

    function applyGeometry() {
      var r = clampRect(state, window.innerWidth || 1280, window.innerHeight || 800, state.collapsed);
      state.left = r.left;
      state.top = r.top;
      state.width = r.width;
      state.height = r.height;
      win.style.left = r.left + 'px';
      win.style.top = r.top + 'px';
      win.style.width = r.width + 'px';
      win.style.height = state.collapsed ? 'auto' : (r.height + 'px');
      win.classList.toggle('is-collapsed', !!state.collapsed);
      btnCollapse.textContent = state.collapsed ? '+' : '—';
      btnCollapse.title = state.collapsed ? '展开悬浮窗' : '收起成标题栏';
      btnExpand.textContent = state.expanded ? '❐' : '□';
      btnExpand.title = state.expanded ? '还原上次尺寸' : '放大窗口';
    }

    function sendPrefillToFrame(payload) {
      if (!payload || !frame.contentWindow) return;
      try {
        frame.contentWindow.postMessage({
          type: 'probiga:ai-prefill',
          stockCode: payload.stockCode || '',
          question: payload.question || ''
        }, window.location.origin);
      } catch (e) {}
    }

    frame.addEventListener('load', function () {
      frameLoaded = true;
      if (pendingPrefill) {
        var next = pendingPrefill;
        pendingPrefill = null;
        sendPrefillToFrame(next);
      }
    });

    var currentStockCode = '';
    function ensureFrame(stockCode, question) {
      var switchingStock = !!(stockCode && currentStockCode && stockCode !== currentStockCode);
      if (!frame.getAttribute('src') || switchingStock) {
        currentStockCode = stockCode || currentStockCode;
        frameLoaded = false;
        pendingPrefill = null;
        frame.setAttribute('src', buildFrameSrc(stockCode, question));
        return;
      }
      if (stockCode) currentStockCode = stockCode;
      if (stockCode || question) {
        var payload = { stockCode: stockCode || '', question: question || '' };
        if (frameLoaded) sendPrefillToFrame(payload);
        else pendingPrefill = payload;
      }
    }

    function updateTitle(stockCode) {
      var titleEl = document.getElementById('aiFloatTitle');
      if (!titleEl) return;
      titleEl.textContent = stockCode ? ('个股预期 · ' + stockCode) : '个股预期对话';
    }

    function openFloat(opts) {
      opts = opts || {};
      var code = String(opts.stockCode || '').trim().split('.')[0];
      if (!/^\d{6}$/.test(code)) code = '';
      var question = typeof opts.question === 'string' ? opts.question : '';
      state.open = true;
      state.collapsed = false;
      win.hidden = false;
      launcher.hidden = true;
      applyGeometry();
      if (code) updateTitle(code);
      ensureFrame(code, question);
      writeState(state);
    }

    function closeFloat() {
      state.open = false;
      win.hidden = true;
      launcher.hidden = false;
      writeState(state);
    }

    function toggleCollapse() {
      var curVw = window.innerWidth || 1280;
      var curVh = window.innerHeight || 800;
      state.collapsed = !state.collapsed;
      if (state.collapsed) {
        // Dock collapsed bar to bottom-right so it never covers the top-left navigation sidebar
        state.left = Math.max(EDGE_GAP, curVw - (state.width || 420) - 22);
        state.top = Math.max(EDGE_GAP, curVh - HEADER_H - 22);
      }
      applyGeometry();
      writeState(state);
    }

    function toggleExpand() {
      var curVw = window.innerWidth || 1280;
      var curVh = window.innerHeight || 800;
      state.collapsed = false;
      if (!state.expanded) {
        state.savedRect = { left: state.left, top: state.top, width: state.width, height: state.height };
        var bigW = Math.min(860, curVw - 32);
        var bigH = Math.min(820, curVh - 32);
        state.width = bigW;
        state.height = bigH;
        state.left = Math.max(EDGE_GAP, Math.round((curVw - bigW) / 2));
        state.top = Math.max(EDGE_GAP, Math.round((curVh - bigH) / 2));
        state.expanded = true;
      } else {
        var restore = state.savedRect || defaultRect(curVw, curVh);
        state.left = restore.left;
        state.top = restore.top;
        state.width = restore.width;
        state.height = restore.height;
        state.expanded = false;
      }
      applyGeometry();
      writeState(state);
    }

    launcher.addEventListener('click', function () { openFloat(); });
    btnClose.addEventListener('click', function (e) { e.stopPropagation(); closeFloat(); });
    btnCollapse.addEventListener('click', function (e) { e.stopPropagation(); toggleCollapse(); });
    btnExpand.addEventListener('click', function (e) { e.stopPropagation(); toggleExpand(); });
    btnFullPage.addEventListener('click', function (e) {
      e.stopPropagation();
      closeFloat();
      if (typeof window.switchTab === 'function') window.switchTab('ai-stock');
      else window.location.href = '/ai-stock';
    });

    header.addEventListener('dblclick', function (e) {
      if (e.target && e.target.closest && e.target.closest('button')) return;
      toggleExpand();
    });

    // Drag to move
    header.addEventListener('pointerdown', function (e) {
      if (e.button !== 0 && e.pointerType === 'mouse') return;
      if (e.target && e.target.closest && e.target.closest('button')) return;
      e.preventDefault();
      var startX = e.clientX;
      var startY = e.clientY;
      var startLeft = state.left;
      var startTop = state.top;
      win.classList.add('is-interacting');
      if (header.setPointerCapture) {
        try { header.setPointerCapture(e.pointerId); } catch (err) {}
      }
      function onMove(ev) {
        var next = clampRect({
          left: startLeft + (ev.clientX - startX),
          top: startTop + (ev.clientY - startY),
          width: state.width,
          height: state.height
        }, window.innerWidth || 1280, window.innerHeight || 800, state.collapsed);
        state.left = next.left;
        state.top = next.top;
        win.style.left = next.left + 'px';
        win.style.top = next.top + 'px';
      }
      function onUp() {
        win.classList.remove('is-interacting');
        window.removeEventListener('pointermove', onMove);
        window.removeEventListener('pointerup', onUp);
        window.removeEventListener('pointercancel', onUp);
        writeState(state);
      }
      window.addEventListener('pointermove', onMove);
      window.addEventListener('pointerup', onUp);
      window.addEventListener('pointercancel', onUp);
    });

    // 8-direction drag to resize
    win.addEventListener('pointerdown', function (e) {
      var handle = e.target && e.target.closest ? e.target.closest('.ai-float-resizer') : null;
      if (!handle) return;
      if (e.button !== 0 && e.pointerType === 'mouse') return;
      e.preventDefault();
      e.stopPropagation();
      var dir = handle.dataset.dir || 'se';
      var startX = e.clientX;
      var startY = e.clientY;
      var startRect = { left: state.left, top: state.top, width: state.width, height: state.height };
      win.classList.add('is-interacting');
      state.expanded = false;
      if (handle.setPointerCapture) {
        try { handle.setPointerCapture(e.pointerId); } catch (err) {}
      }
      function onMove(ev) {
        var next = computeResizedRect(
          startRect, dir,
          ev.clientX - startX, ev.clientY - startY,
          window.innerWidth || 1280, window.innerHeight || 800
        );
        state.left = next.left;
        state.top = next.top;
        state.width = next.width;
        state.height = next.height;
        win.style.left = next.left + 'px';
        win.style.top = next.top + 'px';
        win.style.width = next.width + 'px';
        win.style.height = next.height + 'px';
      }
      function onUp() {
        win.classList.remove('is-interacting');
        window.removeEventListener('pointermove', onMove);
        window.removeEventListener('pointerup', onUp);
        window.removeEventListener('pointercancel', onUp);
        btnExpand.textContent = '□';
        writeState(state);
      }
      window.addEventListener('pointermove', onMove);
      window.addEventListener('pointerup', onUp);
      window.addEventListener('pointercancel', onUp);
    });

    // Keep inside viewport on browser resize
    window.addEventListener('resize', function () {
      if (state.open) {
        applyGeometry();
        writeState(state);
      }
    });

    // Sync pending status dot from iframe
    window.addEventListener('message', function (event) {
      if (event.origin !== window.location.origin) return;
      var data = event.data;
      if (!data || data.type !== 'probiga:ai-status') return;
      var pending = !!data.pending;
      launcher.classList.toggle('is-pending', pending);
      win.classList.toggle('is-pending', pending);
    });

    // Intercept any "问预期" / stock AI link marked data-ai-float="1"
    document.addEventListener('click', function (e) {
      if (e.defaultPrevented || e.button !== 0 || e.metaKey || e.ctrlKey || e.shiftKey || e.altKey) return;
      var link = e.target && e.target.closest ? e.target.closest('a[data-ai-float="1"]') : null;
      if (!link) return;
      e.preventDefault();
      try {
        var url = new URL(link.getAttribute('href') || '', window.location.origin);
        openFloat({
          stockCode: url.searchParams.get('stock_code') || '',
          question: url.searchParams.get('question') || ''
        });
      } catch (err) {
        openFloat();
      }
    });

    // Restore open state on page load (unless user navigated straight to full ai-stock tab)
    var initTab = '';
    try { initTab = new URLSearchParams(window.location.search || '').get('tab') || ''; } catch (e) {}
    if (state.open && initTab !== 'ai-stock' && initTab !== 'ai-general') {
      win.hidden = false;
      launcher.hidden = true;
      applyGeometry();
      ensureFrame('', '');
    } else {
      win.hidden = true;
      launcher.hidden = false;
    }

    api.open = openFloat;
    api.close = closeFloat;
    api.toggleCollapse = toggleCollapse;
    api.toggleExpand = toggleExpand;
    window.openAiStockFloat = openFloat;
  }

  window.ProBigAAiFloat = api;
  if (typeof document !== 'undefined') {
    if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', init);
    else init();
  }
})();
