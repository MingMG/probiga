"""Regression tests for the Modern/Classic UI shell switcher and preserved pages."""

from pathlib import Path
import shutil
import subprocess

import pytest


ROOT = Path(__file__).resolve().parents[1]
INDEX_HTML = ROOT / "server/static/index.html"
APP_JS = ROOT / "server/static/js/app.js"
UI_SHELL_JS = ROOT / "server/static/js/ui-shell.js"
UI_SHELL_CSS = ROOT / "server/static/css/ui-shell.css"


def test_index_wires_ui_shell_assets_toggle_and_preserves_target_pages():
    html = INDEX_HTML.read_text(encoding="utf-8")
    css = UI_SHELL_CSS.read_text(encoding="utf-8")

    assert '/static/css/ui-shell.css?v=' in html
    assert '/static/js/ui-shell.js?v=' in html
    assert 'id="uiShellToggleBtn"' in html
    assert 'id="modernRail"' in html
    assert 'id="modernSubTabs"' in html
    assert 'id="modernCommandPalette"' in html
    assert 'id="tab-my-cockpit" class="tab-content active"' in html
    assert 'id="tab-workbench" class="tab-content"' in html
    assert 'id="tab-intraday-flow" class="tab-content"' in html
    assert 'id="btnLayoutToggle"' not in html

    header = html.split('<header class="header">', 1)[1].split("</header>", 1)[0]
    assert 'id="uiShellToggleBtn"' in header
    assert header.rfind('id="uiShellToggleBtn"') > header.rfind('id="statusText"')
    assert "body.ui-shell-modern.market-home-active" in css
    assert "body.ui-shell-modern:not(.market-home-active) .trade-module-page" in css
    assert "body.ui-shell-modern:not(.market-home-active) .trade-full-frame" in css
    assert 'data-module-page="v2"' in css


@pytest.mark.skipif(shutil.which("node") is None, reason="Node.js unavailable")
def test_ui_shell_covers_all_app_nav_items_and_switches_modes_cleanly():
    app_src = APP_JS.read_text(encoding="utf-8")
    nav_block = "var APP_NAV = [" + app_src.split("var APP_NAV = [", 1)[1].split("var sidebarRouteByTab", 1)[0]

    harness = (
        "const assert = require('node:assert/strict');\n"
        + nav_block
        + "\nconst shell = require("
        + repr(str(UI_SHELL_JS))
        + ");\n"
        + r"""
const navIds = APP_NAV.flatMap(g => g.items.map(it => it.id));
const navAliases = APP_NAV.flatMap(g => g.items.flatMap(it => it.aliases || []));
const knownClassicIds = new Set([...navIds, ...navAliases]);
const wsDirectIds = shell.WORKSPACES.flatMap(w => w.items.map(it => it.id));
const wsAllIds = shell.WORKSPACES.flatMap(w => w.items.flatMap(it => [it.id, ...(it.views || []).map(v => v.id)]));
const wsAllSet = new Set(wsAllIds);
assert.equal(new Set(wsDirectIds).size, wsDirectIds.length, 'duplicate tab id in WORKSPACES');
assert.deepEqual(navIds.filter(id => !wsAllSet.has(id)), [], 'WORKSPACES must cover 100% of APP_NAV');
assert.deepEqual(wsAllIds.filter(id => !knownClassicIds.has(id)), [], 'WORKSPACES must not invent unknown tab ids');

assert.deepEqual(
  shell.PINNED_ITEMS.map(item => item.id),
  ['my-cockpit', 'portfolio', 'workbench', 'trading', 'command-center'],
  'V2 foreground shell must pin the 5 approved core tabs including command-center'
);
assert.equal(shell.WORKSPACES[0].items[0].id, 'my-cockpit');
assert.equal(shell.WORKSPACES[0].items[1].id, 'workbench');
assert.equal(shell.WORKSPACES[0].items[2].id, 'intraday-flow');
assert.equal(shell.WORKSPACES[0].items[1].keep, true);
assert.equal(shell.WORKSPACES[0].items[2].keep, true);

// Command palette search: 6-digit code + legacy Chinese feature names
const stockHits = shell.filterCommandItems('002371');
assert.equal(stockHits[0].kind, 'stock');
assert.equal(stockHits[0].code, '002371');

const flowHits = shell.filterCommandItems('盘中资金');
assert.ok(flowHits.some(x => x.id === 'intraday-flow'));

const boardHits = shell.filterCommandItems('大看板');
assert.ok(boardHits.some(x => x.id === 'workbench'));

const hunterHits = shell.filterCommandItems('狩猎场');
assert.ok(hunterHits.some(x => x.id === 'hunter'));

// Every visible shell view must be backed by either a classic alias or an APP_NAV item.
const navSet = new Set(navIds);
for (const item of APP_NAV.flatMap(g => g.items)) {
  const wsItem = shell.WORKSPACES.flatMap(w => w.items).find(it => it.id === item.id);
  if (!wsItem || !wsItem.views) continue;
  const viewIds = wsItem.views.map(v => v.id).filter(id => id !== item.id);
  const aliasSet = new Set(item.aliases || []);
  for (const vid of viewIds) {
    assert.ok(aliasSet.has(vid) || navSet.has(vid), item.id + ' view ' + vid + ' must be in classic aliases or APP_NAV');
  }
}
const strategyWs = shell.WORKSPACES.find(w => w.id === 'strategy');
assert.deepEqual(strategyWs.items.map(it => it.label), ['票池', '自己选股', '策略灵不灵']);
assert.equal(shell.findWorkspaceForTab('quant-workbench').id, 'ops');
assert.ok(shell.filterCommandItems('回测').some(x => x.id === 'strategy-backtest'), 'old page names stay searchable');

// DOM toggle roundtrip (modern <-> classic) + persistence + title normalization
const storage = new Map();
const classes = new Set();
const attrs = {};
const nodes = {
  uiShellToggleBtn: {
    innerHTML: '', attrs: {},
    setAttribute(k, v) { this.attrs[k] = v; },
    getAttribute(k) { return this.attrs[k]; },
  },
  modernRail: { innerHTML: '' },
  modernSubTabs: { innerHTML: '', style: {} },
  recentTabsBar: { innerHTML: '', style: {} },
  shellViewTabs: { innerHTML: '', hidden: true },
  pageTitle: { textContent: '' },
};
let resizeEvents = 0;
global.localStorage = {
  getItem: k => (storage.has(k) ? storage.get(k) : null),
  setItem: (k, v) => storage.set(k, String(v)),
};
global.document = {
  readyState: 'complete',
  head: { appendChild() {} },
  createElement: () => ({ id: '', textContent: '' }),
  documentElement: { setAttribute(k, v) { attrs['html:' + k] = v; }, style: { setProperty() {} } },
  body: {
    classList: {
      toggle(c, force) { if (force) classes.add(c); else classes.delete(c); },
      add(c) { classes.add(c); },
      remove(c) { classes.delete(c); },
      contains(c) { return classes.has(c); },
    },
    setAttribute(k, v) { attrs['body:' + k] = v; },
  },
  getElementById: id => nodes[id] || null,
  addEventListener() {},
};
global.PAGE_TITLES = {
  'my-cockpit': '🎯 今日交易',
  workbench: 'A股大看板',
  'intraday-flow': '🌊 盘中资金轮动',
};
global.window = {
  location: { search: '' },
  PAGE_TITLES: global.PAGE_TITLES,
  dispatchEvent() { resizeEvents++; },
};
global.Event = function (type) { this.type = type; };

// Reload module with mocked DOM/window
delete require.cache[require.resolve("""
        + repr(str(UI_SHELL_JS))
        + r""")]
const live = require("""
        + repr(str(UI_SHELL_JS))
        + r""");

assert.equal(live.getMode(), 'modern');
assert.equal(classes.has('ui-shell-modern'), true);
assert.match(nodes.uiShellToggleBtn.innerHTML, /切回旧版/);
assert.match(nodes.modernRail.innerHTML, /今日交易/);
assert.match(nodes.modernRail.innerHTML, /我的持仓/);
assert.match(nodes.modernRail.innerHTML, /大盘与资金/);
assert.match(nodes.modernRail.innerHTML, /复盘与验证/);
assert.match(nodes.modernRail.innerHTML, /全景指挥中心/);
assert.equal(nodes.modernSubTabs.style.display, 'none', 'my-cockpit hides sub-tabs cleanly');
assert.equal(nodes.recentTabsBar.style.display, 'none', 'modern mode suppresses redundant recentTabsBar');

live.syncActiveTab('command-center', 'command-center');
assert.equal(nodes.modernSubTabs.style.display, 'none', 'command-center hides sub-tabs cleanly');
assert.match(nodes.modernRail.innerHTML, /id="modernMoreWsList" style="margin-top:6px;display:none"/, 'command-center keeps research drawer collapsed');

live.syncActiveTab('intraday-flow', 'intraday-flow');
assert.equal(nodes.pageTitle.textContent, '盘中资金轮动', 'modern title strips emoji prefix');
assert.equal(nodes.shellViewTabs.hidden, true, 'pages without views hide the view bar');
assert.equal(nodes.modernSubTabs.style.display, '', 'workbench/intraday-flow displays 2-button sub-tab switcher');
assert.match(nodes.modernSubTabs.innerHTML, /A股大看板/);
assert.match(nodes.modernSubTabs.innerHTML, /盘中资金轮动/);

live.syncActiveTab('strategy-backtest', 'strategy-center');
assert.equal(nodes.pageTitle.textContent, '策略灵不灵 · 历史回测');
assert.equal(nodes.shellViewTabs.hidden, false);
assert.match(nodes.shellViewTabs.innerHTML, /哪个策略准/);

live.syncActiveTab('intraday-flow', 'intraday-flow');

live.toggleMode();
assert.equal(live.getMode(), 'classic');
assert.equal(storage.get(live.STORAGE_KEY), 'classic');
assert.equal(classes.has('ui-shell-modern'), false);
assert.match(nodes.uiShellToggleBtn.innerHTML, /体验新版/);
assert.equal(nodes.pageTitle.textContent, '🌊 盘中资金轮动', 'classic title stays exact');

live.toggleMode();
assert.equal(live.getMode(), 'modern');
assert.equal(storage.get(live.STORAGE_KEY), 'modern');
assert.equal(classes.has('ui-shell-modern'), true);
assert.ok(resizeEvents >= 2);

assert.equal(live.resolveInitialMode('?ui=classic'), 'classic');
assert.equal(live.resolveInitialMode('?ui=modern'), 'modern');
"""
    )

    result = subprocess.run(
        [shutil.which("node") or "node", "-"],
        input=harness,
        text=True,
        encoding="utf-8",
        capture_output=True,
        timeout=15,
    )
    assert result.returncode == 0, result.stdout + result.stderr
