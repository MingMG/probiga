"""Tests for the draggable, resizable stock expectation floating dock."""
from pathlib import Path
import shutil
import subprocess

import pytest

ROOT = Path(__file__).resolve().parents[1]
NODE = shutil.which("node")


def test_index_and_ai_stock_wire_floating_dock_assets():
    index_html = (ROOT / "server/static/index.html").read_text(encoding="utf-8")
    assert "/static/css/ai-float.css?v=1" in index_html
    assert "/static/js/ai-float.js?v=1" in index_html

    stock_html = (ROOT / "server/static/ai-stock.html").read_text(encoding="utf-8")
    assert "float" in stock_html
    assert "floating" in stock_html
    assert "/static/css/ai-chat.css?v=5" in stock_html
    assert "/static/js/ai-chat.js?v=4" in stock_html

    float_css = (ROOT / "server/static/css/ai-float.css").read_text(encoding="utf-8")
    assert "pointer-events: none;" in float_css
    assert "z-index: 10020;" in float_css


@pytest.mark.skipif(NODE is None, reason="Node.js unavailable")
def test_ai_float_geometry_clamping_and_8way_resize():
    script = r"""
const assert = require('assert');
const fs = require('fs');
const vm = require('vm');

const sandbox = { window: {}, URLSearchParams, Number, Math, Object, String, JSON, encodeURIComponent };
vm.runInNewContext(fs.readFileSync('server/static/js/ai-float.js', 'utf8'), sandbox);
const api = sandbox.window.ProBigAAiFloat;
assert(api && typeof api._clampRect === 'function');

// Default placement anchors cleanly inside bottom-right of 1440x900 viewport
const def = api._defaultRect(1440, 900);
assert.strictEqual(def.width, 460);
assert.strictEqual(def.height, 620);
assert(def.left >= 12 && def.left + def.width <= 1440 - 12);
assert(def.top >= 12 && def.top + def.height <= 900 - 12);

// Dragged off-screen clamps back inside viewport
const clamped = api._clampRect({ left: -200, top: 2000, width: 500, height: 600 }, 1280, 800, false);
assert.strictEqual(clamped.left, 12);
assert.strictEqual(clamped.top, 800 - 600 - 12);

// Collapsed mode allows parking near the bottom edge (header height = 42)
const collapsed = api._clampRect({ left: 100, top: 750, width: 460, height: 620 }, 1280, 800, true);
assert.strictEqual(collapsed.top, 800 - 42 - 12);

// Southeast grow respects viewport ceiling
const grownSe = api._computeResizedRect({ left: 500, top: 100, width: 460, height: 500 }, 'se', 900, 900, 1280, 800);
assert.strictEqual(grownSe.left, 500);
assert.strictEqual(grownSe.top, 100);
assert.strictEqual(grownSe.left + grownSe.width, 1280 - 12);
assert.strictEqual(grownSe.top + grownSe.height, 800 - 12);

// Northwest shrink enforces min width/height without drifting right/bottom edge
const shrunkNw = api._computeResizedRect({ left: 400, top: 200, width: 500, height: 500 }, 'nw', 400, 400, 1280, 800);
assert.strictEqual(shrunkNw.width, 340);
assert.strictEqual(shrunkNw.height, 380);
assert.strictEqual(shrunkNw.left + shrunkNw.width, 900);
assert.strictEqual(shrunkNw.top + shrunkNw.height, 700);

// Frame URL encodes float=1 + stock_code + question
const src = api._buildFrameSrc('300133', '明天怎么看？');
assert(src.startsWith('/ai-stock?embedded=1&float=1&stock_code=300133&question='));
"""
    res = subprocess.run([NODE, "-e", script], cwd=ROOT, capture_output=True, text=True, encoding="utf-8")
    assert res.returncode == 0, res.stdout + res.stderr


@pytest.mark.skipif(NODE is None, reason="Node.js unavailable")
def test_ai_chat_accepts_same_origin_postmessage_prefill_only():
    script = r"""
const assert = require('assert');
const fs = require('fs');
const vm = require('vm');

const nodes = {};
const listeners = {};
let focused = false;
function node(id) {
  return nodes[id] || (nodes[id] = {
    value: '',
    textContent: '',
    hidden: true,
    style: {},
    scrollHeight: 80,
    addEventListener() {},
    focus() { focused = true; },
  });
}
const document = { body: { dataset: { channel: 'stock' } }, getElementById: node, querySelectorAll() { return []; } };
const window = {
  location: { search: '?embedded=1&float=1', origin: 'http://47.113.123.190' },
  clearTimeout() {},
  setTimeout() {},
  addEventListener(type, fn) { (listeners[type] = listeners[type] || []).push(fn); },
};
const sandbox = {
  document, window, URLSearchParams, Map, Number, Object, String, Promise, Date, console,
  fetch() { return Promise.resolve({ ok: true, json() { return Promise.resolve({ jobs: [] }); } }); },
};
vm.runInNewContext(fs.readFileSync('server/static/js/ai-chat.js', 'utf8'), sandbox);
assert(listeners.message && listeners.message.length === 1);

// Cross-origin message must be ignored
listeners.message[0]({ origin: 'https://evil.example', data: { type: 'probiga:ai-prefill', stockCode: '300133', question: 'bad' } });
assert.strictEqual(node('questionInput').value, '');

// Same-origin message prefills draft and focuses without submitting
listeners.message[0]({ origin: 'http://47.113.123.190', data: { type: 'probiga:ai-prefill', stockCode: '300133', question: '华策明天怎么应对？' } });
assert(node('questionInput').value.includes('300133'));
assert(node('questionInput').value.includes('华策明天怎么应对'));
assert.strictEqual(node('quickStockInput').value, '300133');
assert.strictEqual(node('stockContext').hidden, false);
assert.strictEqual(focused, true);
"""
    res = subprocess.run([NODE, "-e", script], cwd=ROOT, capture_output=True, text=True, encoding="utf-8")
    assert res.returncode == 0, res.stdout + res.stderr
