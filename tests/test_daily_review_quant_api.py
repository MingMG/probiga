import json
import hashlib
import re
from datetime import date
from pathlib import Path
import shutil
import subprocess
from unittest.mock import patch

import pytest

from server.api.routers import hot_data


def _quant_row(*, review_date="2026-08-12", status="ready"):
    return {
        "review_date": date.fromisoformat(review_date),
        "adjust_type": 0,
        "publish_status": status,
        "compact_review": "大势分析\n真实量化正文" if status == "ready" else "",
        "quality_json": json.dumps(
            {
                "status": "pass" if status == "ready" else "blocked",
                "coverage": {"target": 0.995},
                "errors": [] if status == "ready" else ["目标日有效行情覆盖率不足"],
            },
            ensure_ascii=False,
        ),
        "market_structure_json": "{}",
        "industry_rotation_json": "{}",
        "factor_validation_json": "{}",
        "data_cutoff_at": "2026-08-12 20:57:06",
    }


def test_quant_review_exact_blocked_never_falls_back():
    blocked = _quant_row(status="blocked")
    with patch("server.api.routers.hot_data._read_sql", return_value=[blocked]) as read_sql:
        result = hot_data.quant_daily_review("2026-08-12", 0)

    assert result["date"] == "2026-08-12"
    assert result["fallback"] is False
    assert result["data"] == [blocked]
    assert read_sql.call_count == 1
    sql = read_sql.call_args.args[0]
    assert "review_date = :d" in sql
    assert "review_date < :d AND publish_status = 'ready'" in sql


def test_quant_review_missing_exact_uses_latest_earlier_ready():
    ready = _quant_row(review_date="2026-08-11")
    with patch("server.api.routers.hot_data._read_sql", return_value=[ready]) as read_sql:
        result = hot_data.quant_daily_review("2026-08-12", 0)

    assert result["date"] == "2026-08-11"
    assert result["requested_date"] == "2026-08-12"
    assert result["fallback"] is True
    assert result["data"] == [ready]
    assert "publish_status = 'ready'" in read_sql.call_args.args[0]
    assert read_sql.call_count == 1


def test_daily_review_dates_survives_either_table_missing():
    def read_rows(sql, params=None):
        if "st_quant_review_digest" in sql:
            raise RuntimeError("table does not exist")
        return [{"d": date(2026, 8, 11)}, {"d": "2026-08-10"}]

    with patch("server.api.routers.hot_data._read_sql", side_effect=read_rows):
        result = hot_data.daily_review_dates()

    assert result["dates"] == ["2026-08-11", "2026-08-10"]
    assert result["warnings"] == ["st_quant_review_digest: table does not exist"]


def test_daily_review_dates_merges_and_deduplicates_both_tables():
    with patch(
        "server.api.routers.hot_data._read_sql",
        side_effect=[
            [{"d": date(2026, 8, 12)}, {"d": date(2026, 8, 11)}],
            [{"d": "2026-08-11"}, {"d": "2026-08-05"}],
        ],
    ):
        result = hot_data.daily_review_dates()

    assert result == {"dates": ["2026-08-12", "2026-08-11", "2026-08-05"]}


def test_export_exact_blocked_returns_quality_without_legacy_lookup():
    blocked = _quant_row(status="blocked")
    with patch("server.api.routers.hot_data._read_sql", return_value=[blocked]) as read_sql:
        result = hot_data.export_daily_review("2026-08-12")

    assert result["publish_status"] == "blocked"
    assert result["fallback"] is False
    assert result["error"] == "量化复盘未通过质量门禁"
    assert result["quality"]["errors"] == ["目标日有效行情覆盖率不足"]
    assert "text" not in result
    assert read_sql.call_count == 1


def test_export_ready_quant_is_preferred_and_marks_fallback():
    ready = _quant_row(review_date="2026-08-11")
    with patch("server.api.routers.hot_data._read_sql", return_value=[ready]) as read_sql:
        result = hot_data.export_daily_review("2026-08-12")

    assert result["date"] == "2026-08-11"
    assert result["requested_date"] == "2026-08-12"
    assert result["fallback"] is True
    assert result["publish_status"] == "ready"
    assert result["text"] == "大势分析\n真实量化正文"
    assert read_sql.call_count == 1


def test_export_uses_legacy_only_when_quant_has_no_record():
    with patch(
        "server.api.routers.hot_data._read_sql",
        side_effect=[[], [{"pro_review": "旧版历史复盘"}]],
    ) as read_sql:
        result = hot_data.export_daily_review("2026-08-05")

    assert result == {"date": "2026-08-05", "text": "旧版历史复盘"}
    assert read_sql.call_count == 2


def test_export_does_not_hide_operational_quant_query_failure_with_legacy():
    with patch(
        "server.api.routers.hot_data._read_sql",
        side_effect=RuntimeError("database connection lost"),
    ) as read_sql:
        result = hot_data.export_daily_review("2026-08-12")

    assert result["publish_status"] == "error"
    assert "database connection lost" in result["error"]
    assert read_sql.call_count == 1


def test_export_allows_legacy_when_quant_table_is_not_deployed():
    with patch(
        "server.api.routers.hot_data._read_sql",
        side_effect=[
            RuntimeError("Table 'probiga.st_quant_review_digest' doesn't exist"),
            [{"pro_review": "旧版历史复盘"}],
        ],
    ) as read_sql:
        result = hot_data.export_daily_review("2026-08-05")

    assert result == {"date": "2026-08-05", "text": "旧版历史复盘"}
    assert read_sql.call_count == 2


def test_review_page_contract_requests_quant_and_exports_markdown():
    source = (
        Path(__file__).resolve().parents[1] / "server" / "static" / "js" / "app.js"
    ).read_text(encoding="utf-8")

    assert "apiGet('/daily-review/quant?review_date=' + d)" in source
    assert "统一研究报告为默认视图" in source
    assert "质量门禁未通过" in source
    assert "fetch('/api/hot-data/daily-review/export?review_date='" in source
    assert "text/markdown;charset=utf-8" in source


def test_review_page_renders_bound_early_briefing_without_replacing_review(tmp_path):
    node = shutil.which("node")
    if not node:
        pytest.skip("Node.js unavailable")
    source = (Path(__file__).resolve().parents[1] / "server/static/js/app.js").read_text(encoding="utf-8")
    renderer = source[source.index("    function _renderProReview(text) {"):source.index("    function portfolioCapitalInflowAlerts(")]
    escaping = source[source.index("    function escAttr(v) {"):source.index("    function safeText(v)")]
    start = source.index("        'early-briefing': function (d, c) {")
    review = source[start:source.index("        portfolio: function", start)].rstrip().rstrip(",")
    runner = tmp_path / "research-reports.cjs"
    runner.write_text(r"""
const assert = require('node:assert/strict');
const vm = require('node:vm');
let row;
const context = {
  syncDateFromResponse() {},
  _loadReviewSectorFlowChart() {},
  _renderUnifiedQuantReview(q) { return context._renderProReview ? context._renderProReview(q.compact_review || '') : String(q.compact_review || ''); },
  jsonF(value, fallback) { if (typeof value === 'object') return value; try { return JSON.parse(value); } catch (_) { return fallback; } },
  apiGet(url) { return Promise.resolve(url.includes('/quant?') ? {date:'2026-10-30',data:[row]} : {data:[]}); }
};
vm.runInNewContext(ESCAPING + RENDERER + '\nvar pages = {' + REVIEW + '};', context);
const morning = {status:'COMPLETE',report_kind:'briefing',review_date:'2026-10-30',next_trade_date:'2026-11-02',generated_at:'2026-11-02T08:30:00+08:00',content:'# 次日早报\n\n| 时间窗 | 验证 |\n|---|---|\n| 开盘 | <script>alert(1)</script> 或 A\\|B |'};
async function render(page, patch, asJsonString = true) {
  const early = Object.assign({}, morning, patch);
  const factors = {early_briefing:early};
  row = {review_date:'2026-10-30',publish_status:'ready',compact_review:'# 前日复盘\n\n原始收盘判断',quality_json:'{}',factor_validation_json:asJsonString ? JSON.stringify(factors) : factors};
  const container = {innerHTML:''};
  context.pages[page]('2026-10-30', container);
  await new Promise(resolve => setImmediate(resolve));
  return container.innerHTML;
}
(async () => {
  for (const asJsonString of [true, false]) {
    const reviewHtml = await render('review', {}, asJsonString);
    assert.match(reviewHtml, /原始收盘判断/);
    assert.doesNotMatch(reviewHtml, /class="review-early-briefing"/);
    assert.match(reviewHtml, /switchTab\('early-briefing'\)/);
    const html = await render('early-briefing', {}, asJsonString);
    assert.match(html, /class="review-early-briefing"/);
    assert.match(html, /盘前早报 \| 2026-11-02/);
    assert.match(html, /<h1[^>]*>次日早报<\/h1>/);
    assert.match(html, /<table class="data-table">/);
    assert.match(html, /&lt;script&gt;alert\(1\)&lt;\/script&gt; 或 A\|B/);
    assert.doesNotMatch(html, /<script>/);
    assert.equal(row.compact_review, '# 前日复盘\n\n原始收盘判断');
  }
  for (const patch of [{review_date:'2026-10-29'},{next_trade_date:'2026-10-30'},{next_trade_date:'bad'},{report_kind:'review'},{status:'BLOCKED'},{content:''}]) {
    const html = await render('early-briefing', patch);
    assert.doesNotMatch(html, /review-early-briefing/);
    assert.match(html, /盘前早报暂未发布/);
  }
  row.publish_status = 'blocked';
  const container = {innerHTML:''};
  context.pages['early-briefing']('2026-10-30', container);
  await new Promise(resolve => setImmediate(resolve));
  assert.doesNotMatch(container.innerHTML, /review-early-briefing/);
})().catch(error => { console.error(error); process.exit(1); });
""".replace("ESCAPING", json.dumps(escaping)).replace("RENDERER", json.dumps(renderer)).replace("REVIEW", json.dumps(review)), encoding="utf-8")
    result = subprocess.run([node, str(runner)], capture_output=True, text=True, encoding="utf-8", timeout=30)
    assert result.returncode == 0, result.stdout + result.stderr



def test_app_script_cache_identity_tracks_its_own_content():
    root = Path(__file__).resolve().parents[1]
    app = (root / "server/static/js/app.js").read_bytes().replace(b"\r\n", b"\n")
    index = (root / "server/static/index.html").read_text(encoding="utf-8")
    script = re.search(r'<script src="(/static/js/app\.js\?v=([0-9a-f]{16}))"></script>', index)
    assert script, "app.js must use its content identity, not the previously cached v=141 URL"
    assert script.group(2) == hashlib.sha256(app).hexdigest()[:16]
    assert script.group(1) != "/static/js/app.js?v=141"
    # The observed old browser cache remains keyed to v=141. A content update
    # must request a different URL even if that entry is still considered fresh.
    old_browser_cache = {"/static/js/app.js?v=141": "old Markdown renderer"}
    assert script.group(1) not in old_browser_cache


def test_report_markdown_preserves_semantics_and_decodes_text_without_allowing_html(tmp_path):
    node = shutil.which("node")
    if not node:
        pytest.skip("Node.js unavailable")
    source = (Path(__file__).resolve().parents[1] / "server/static/js/app.js").read_text(encoding="utf-8")
    renderer = source[source.index("    function _renderProReview(text) {"):source.index("    function portfolioCapitalInflowAlerts(")]
    escaping = source[source.index("    function escAttr(v) {"):source.index("    function safeText(v)")]
    runner = tmp_path / "readable-reports.cjs"
    runner.write_text(r"""
const assert = require('node:assert/strict');
const vm = require('node:vm');
const context = {};
vm.runInNewContext(ESCAPING + RENDERER, context);
const markdown = '# A股盘后复盘｜2026-10-30\n\n> 行情日：10月30日\n> 新闻截止：23:59\n\n## 主线与身份\n\n先观察**分歧承接**。\n\n- &#x6765;源：同花顺\n- &lt;script&gt;alert(1)&lt;/script&gt;\n\n1. 验证条件\n2. 放弃条件\n\n| 方向 | 证据 |\n|---|---|\n| CRO | A\\|B |\n\n&#x3c;img src=x onerror=alert(2)&#x3e;\n\n<script>alert(3)</script>';
const html = context._renderProReview(markdown);
assert.match(html, /<h1[^>]*>A股盘后复盘｜2026-10-30<\/h1>/);
assert.match(html, /<h2[^>]*>主线与身份<\/h2>/);
assert.match(html, /<blockquote[^>]*><p[^>]*>行情日：10月30日<\/p><p[^>]*>新闻截止：23:59<\/p><\/blockquote>/);
assert.match(html, /<ul[^>]*><li[^>]*>来源：同花顺<\/li>/);
assert.match(html, /<ol[^>]*><li[^>]*>验证条件<\/li><li[^>]*>放弃条件<\/li><\/ol>/);
assert.match(html, /<strong>分歧承接<\/strong>/);
assert.match(html, /<th scope="col">方向<\/th>/);
assert.match(html, /<td>A\|B<\/td>/);
assert.match(html, /&lt;script&gt;alert\(1\)&lt;\/script&gt;/);
assert.match(html, /&lt;img src=x onerror=alert\(2\)&gt;/);
assert.doesNotMatch(html, /<(script|img)\b/);
assert.doesNotMatch(html, /&#x6765;|&amp;#x6765;/);
const imported = String.raw`\# 次日早报
\> 目标：11月2日
\## 盘中验证
\| 时间 | 条件 |
\|---|---|
\| 开盘 | 等待确认 |`;
const importedHtml = context._renderProReview(imported);
assert.match(importedHtml, /<h1[^>]*>次日早报<\/h1>/);
assert.match(importedHtml, /<blockquote/);
assert.match(importedHtml, /<table class="data-table">/);
assert.match(importedHtml, /<td>开盘<\/td>/);
const literal = context._renderProReview('这是 \\# 字面符号，不是报告标题。');
assert.doesNotMatch(literal, /<h1/);
assert.match(literal, /\\# 字面符号/);
const disclosure = context._renderProReview('[查看同日龙虎榜席位](/?tab=alist&trade_date=2026-11-19&stock_code=002584&reason=%E6%97%A5)');
assert.match(disclosure, /<a href="\/\?tab=alist&amp;trade_date=2026-11-19&amp;stock_code=002584&amp;reason=%E6%97%A5"/);
assert.match(disclosure, />查看同日龙虎榜席位<\/a>/);
const unsafeLinks = context._renderProReview('[x](javascript:alert(1))\n[x](https://other.example/)\n[x](/?tab=alist&trade_date=bad&stock_code=002584)');
assert.doesNotMatch(unsafeLinks, /<a\b/);
""".replace("ESCAPING", json.dumps(escaping)).replace("RENDERER", json.dumps(renderer)), encoding="utf-8")
    result = subprocess.run([node, str(runner)], capture_output=True, text=True, encoding="utf-8", timeout=30)
    assert result.returncode == 0, result.stdout + result.stderr


def test_review_loader_renders_retry_card_on_quant_timeout_and_tolerates_legacy_failure(tmp_path):
    node = shutil.which("node")
    if not node:
        pytest.skip("Node.js unavailable")
    source = (Path(__file__).resolve().parents[1] / "server/static/js/app.js").read_text(encoding="utf-8")
    escaping = source[source.index("    function escAttr(v) {"):source.index("    function safeText(v)")]
    renderer = source[source.index("    function _renderUnifiedQuantReview("):source.index("    function portfolioCapitalInflowAlerts(")]
    review = source[source.index("        review: function (d, c) {"):source.index("        portfolio: function (d, c, options) {")]
    runner = tmp_path / "review-timeout-recovery.cjs"
    runner.write_text(r"""
const assert = require('node:assert/strict');
const vm = require('node:vm');

async function runCase(apiGet) {
  const statusCalls = [];
  const context = {
    apiGet,
    syncDateFromResponse() {},
    jsonF(raw, fallback) { try { return typeof raw === 'string' ? JSON.parse(raw) : (raw || fallback); } catch { return fallback; } },
    _loadReviewSectorFlowChart() {},
    setStatus(msg, isErr) { statusCalls.push({ msg, isErr }); },
  };
  vm.runInNewContext(ESCAPING + RENDERER + 'const loaders = {' + REVIEW + '}; this.loaders = loaders;', context);
  const container = { innerHTML: '<div class="loading">加载中...</div>' };
  await context.loaders.review('2026-11-30', container);
  return { html: container.innerHTML, statusCalls };
}

(async () => {
  const timedOut = await runCase(path => {
    if (path.startsWith('/daily-review/quant')) {
      const err = new Error('Timed out after 15000ms');
      err.isTimeout = true;
      return Promise.reject(err);
    }
    return Promise.resolve({ date: '2026-08-05', fallback: true, data: [{ review_date: '2026-08-05' }] });
  });
  assert.match(timedOut.html, /每日复盘加载失败/);
  assert.match(timedOut.html, /请求超时/);
  assert.match(timedOut.html, /switchTab\('review'\)/);
  assert.doesNotMatch(timedOut.html, /加载中\.\.\./);
  assert.equal(timedOut.statusCalls.length, 1);
  assert.equal(timedOut.statusCalls[0].isErr, true);

  const legacyFailed = await runCase(path => {
    if (path.startsWith('/daily-review/quant')) {
      return Promise.resolve({
        date: '2026-11-27',
        requested_date: '2026-11-30',
        fallback: true,
        data: [{
          review_date: '2026-11-27',
          publish_status: 'ready',
          data_cutoff_at: '2026-11-27T18:00:00',
          quality_json: JSON.stringify({ status: 'pass', coverage: { target: 0.99 } }),
          market_structure_json: '{}',
          industry_rotation_json: '{}',
          factor_validation_json: '{}',
          compact_review: '# 量化复盘正文',
        }],
      });
    }
    return Promise.reject(new Error('legacy table timeout'));
  });
  assert.match(legacyFailed.html, /盘后复盘与次日计划 \| 2026-11-27/);
  assert.match(legacyFailed.html, /量化复盘正文/);
  assert.equal(legacyFailed.statusCalls.length, 0);
})().catch(error => { console.error(error); process.exit(1); });
""".replace("ESCAPING", json.dumps(escaping)).replace("RENDERER", json.dumps(renderer)).replace("REVIEW", json.dumps(review)), encoding="utf-8")
    result = subprocess.run([node, str(runner)], capture_output=True, text=True, encoding="utf-8", timeout=30)
    assert result.returncode == 0, result.stdout + result.stderr


def test_quant_review_lookup_uses_deferred_pk_join_and_preserves_semantics():
    from sqlalchemy import create_engine, text

    engine = create_engine("sqlite+pysqlite:///:memory:")
    with engine.begin() as conn:
        conn.execute(text("""
            CREATE TABLE st_quant_review_digest (
                review_date TEXT NOT NULL,
                adjust_type INTEGER NOT NULL,
                publish_status TEXT NOT NULL,
                compact_review TEXT NOT NULL,
                PRIMARY KEY (review_date, adjust_type)
            )
        """))
        conn.execute(
            text("""
                INSERT INTO st_quant_review_digest (review_date, adjust_type, publish_status, compact_review)
                VALUES
                    ('2026-11-26', 0, 'ready', 'day26'),
                    ('2026-11-27', 0, 'ready', 'day27'),
                    ('2026-11-28', 0, 'blocked', 'day28_blocked'),
                    ('2026-11-29', 1, 'ready', 'day29_adj1')
            """)
        )

    executed_sql = []

    def fake_read_sql(sql, params=None):
        executed_sql.append(sql)
        with engine.connect() as conn:
            return [dict(r._mapping) for r in conn.execute(text(sql), params or {})]

    try:
        with patch("server.api.routers.hot_data._read_sql", side_effect=fake_read_sql):
            row, fallback = hot_data._quant_review_lookup("2026-11-30", 0)
            assert (row["review_date"], row["compact_review"], fallback) == ("2026-11-27", "day27", True)

            row, fallback = hot_data._quant_review_lookup("2026-11-28", 0)
            assert (row["review_date"], row["publish_status"], fallback) == ("2026-11-28", "blocked", False)

            row, fallback = hot_data._quant_review_lookup("2026-11-27", 0)
            assert (row["review_date"], row["compact_review"], fallback) == ("2026-11-27", "day27", False)

            row, fallback = hot_data._quant_review_lookup("2026-11-25", 0)
            assert (row, fallback) == (None, False)

        assert executed_sql
        assert all("INNER JOIN (" in sql and "SELECT review_date, adjust_type" in sql for sql in executed_sql)
    finally:
        engine.dispose()


def test_sector_flow_intraday_chunks_codes_and_returns_computing_until_cached(tmp_path):
    from sqlalchemy import create_engine, text
    from sqlalchemy.pool import StaticPool

    engine = create_engine(
        "sqlite+pysqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    codes = [f"0000{i:02d}" for i in range(1, 13)]  # 12 codes -> 2 chunks (10 + 2)
    with engine.begin() as conn:
        conn.execute(text("CREATE TABLE si_industry_sw (stock_code TEXT, industry_name TEXT, industry_type TEXT)"))
        conn.execute(text("CREATE TABLE sm_stock_capital_flow_daily (stock_code TEXT, trade_date TEXT, main_net_inflow REAL)"))
        conn.execute(text("CREATE TABLE sm_stock_capital_flow_min (stock_code TEXT, trade_time TEXT, main_net_inflow REAL)"))
        for code in codes:
            conn.execute(
                text("INSERT INTO si_industry_sw VALUES (:c, '半导体', '申万二级')"),
                {"c": code},
            )
            conn.execute(
                text("INSERT INTO sm_stock_capital_flow_daily VALUES (:c, '2026-11-27', 100000000.0)"),
                {"c": code},
            )
            conn.execute(
                text("INSERT INTO sm_stock_capital_flow_min VALUES (:c, '2026-11-27 09:35:00', 50000000.0)"),
                {"c": code},
            )
            conn.execute(
                text("INSERT INTO sm_stock_capital_flow_min VALUES (:c, '2026-11-27 09:37:00', 999999999.0)"),
                {"c": code},
            )
            conn.execute(
                text("INSERT INTO sm_stock_capital_flow_min VALUES (:c, '2026-11-27 15:00:00', 100000000.0)"),
                {"c": code},
            )

    progress_events = []
    try:
        hot_data._SW_INDUSTRY_MAP_CACHE.clear()
        payload = hot_data._compute_sector_flow_intraday(
            engine,
            "2026-11-27",
            "sw2",
            "申万二级",
            progress_cb=lambda done, total: progress_events.append((done, total)),
        )
        assert payload["status"] == "ok"
        assert payload["times"] == ["09:30", "09:35", "15:00"]
        assert len(payload["series"]) == 1
        assert payload["series"][0]["name"] == "半导体"
        assert payload["series"][0]["values"] == [0.0, 6.0, 12.0]
        assert payload["series"][0]["final_yi"] == 12.0
        assert progress_events == [(0, 1), (1, 1)]

        cache_file = tmp_path / "2026-11-27_sw2.json"
        hot_data._SECTOR_FLOW_INTRADAY_CACHE.clear()
        hot_data._SECTOR_FLOW_JOBS.clear()
        with patch.object(hot_data, "_sector_flow_disk_path", return_value=cache_file), \
             patch.object(hot_data, "_start_sector_flow_job", return_value={"state": "running", "done": 3, "total": 13}):
            computing = hot_data.daily_review_sector_flow_intraday("2026-11-27", "sw2", False)
            assert computing["status"] == "computing"
            assert computing["progress"] == {"done": 3, "total": 13}

            hot_data._store_sector_flow_cache("2026-11-27", "sw2", payload)
            assert cache_file.is_file()
            hot_data._SECTOR_FLOW_INTRADAY_CACHE.clear()
            served = hot_data.daily_review_sector_flow_intraday("2026-11-27", "sw2", False)
            assert served["status"] == "ok"
            assert served["series"][0]["final_yi"] == 12.0
    finally:
        hot_data._SECTOR_FLOW_INTRADAY_CACHE.clear()
        hot_data._SECTOR_FLOW_JOBS.clear()
        hot_data._SW_INDUSTRY_MAP_CACHE.clear()
        engine.dispose()
