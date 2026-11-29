"""Tests for the FastAPI SQL / Chatbot API (api/app.py).

These tests mock Trino and heavy LLM deps (langgraph/langchain) so they run
without containers.
"""

import os
import sys
from types import ModuleType
from unittest.mock import MagicMock, patch

import pytest

fastapi = pytest.importorskip("fastapi", reason="fastapi not installed")

API_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), os.pardir, "api"))


def _stub_module(name: str) -> ModuleType:
    mod = ModuleType(name)
    sys.modules[name] = mod
    return mod


def _ensure_stubs():
    stubs = [
        "langchain_openai", "langchain_core", "langchain_core.tools",
        "langchain_core.messages", "langgraph", "langgraph.prebuilt",
        "dotenv",
    ]
    for name in stubs:
        if name not in sys.modules:
            m = _stub_module(name)
            if name == "langchain_openai":
                m.ChatOpenAI = MagicMock
            elif name == "langchain_core.tools":
                m.tool = lambda *a, **kw: (lambda fn: fn) if not a else a[0]
            elif name == "langchain_core.messages":
                m.HumanMessage = type("HumanMessage", (), {"__init__": lambda self, **kw: None})
                m.AIMessage = type("AIMessage", (), {"__init__": lambda self, **kw: None})
                m.SystemMessage = type("SystemMessage", (), {"__init__": lambda self, **kw: None})
                m.ToolMessage = type("ToolMessage", (), {"__init__": lambda self, **kw: None})
            elif name == "langgraph.prebuilt":
                m.create_react_agent = MagicMock
            elif name == "dotenv":
                m.load_dotenv = lambda **kw: None


def _load_api_app(monkeypatch, *, api_key=""):
    monkeypatch.delenv("API_KEY", raising=False)
    if api_key:
        monkeypatch.setenv("API_KEY", api_key)
    monkeypatch.delenv("MIMO_API_KEY", raising=False)

    # Put API_DIR first on sys.path and clear conflicting modules
    sys.path[:] = [p for p in sys.path if p != API_DIR]
    sys.path.insert(0, API_DIR)

    _ensure_stubs()

    for mod_name in list(sys.modules):
        if mod_name in ("app", "config", "core") or mod_name.startswith("core.") or mod_name.startswith("config."):
            sys.modules.pop(mod_name, None)

    import app as app_mod  # noqa: E402

    return app_mod


@pytest.fixture()
def client(monkeypatch):
    app_mod = _load_api_app(monkeypatch)
    from fastapi.testclient import TestClient

    mock_conn = MagicMock()
    mock_cursor = MagicMock()
    mock_cursor.description = [("id",), ("name",)]
    mock_cursor.fetchall.return_value = [(1, "a"), (2, "b")]
    mock_conn.cursor.return_value = mock_cursor

    with patch("trino.dbapi.connect", return_value=mock_conn):
        yield TestClient(app_mod.app)


@pytest.fixture()
def authed_client(monkeypatch):
    app_mod = _load_api_app(monkeypatch, api_key="secret123")
    from fastapi.testclient import TestClient

    yield TestClient(app_mod.app)


class TestSqlExecute:
    def test_execute_returns_result(self, client):
        resp = client.post("/sql/execute", json={"sql": "SELECT 1", "limit": 10})
        assert resp.status_code == 200
        body = resp.json()
        assert body["data"] == [{"id": 1, "name": "a"}, {"id": 2, "name": "b"}]
        assert "execution_time_ms" in body

    def test_execute_rejects_empty_sql(self, client):
        resp = client.post("/sql/execute", json={"sql": "", "limit": 10})
        assert resp.status_code in (400, 422)


class TestDynamicApi:
    def test_missing_sql_file_returns_404(self, client):
        resp = client.get("/api/v1/does_not_exist")
        assert resp.status_code == 404

    def test_list_apis(self, client):
        resp = client.get("/apis")
        assert resp.status_code == 200
        body = resp.json()
        assert "sql_files" in body


class TestChat:
    def test_chat_suggestions(self, client):
        resp = client.get("/chat/suggestions")
        assert resp.status_code == 200
        body = resp.json()
        assert "suggestions" in body
        assert len(body["suggestions"]) > 0


class TestApiKeyAuth:
    def test_open_access_when_no_key_configured(self, client):
        resp = client.get("/apis")
        assert resp.status_code == 200

    def test_blocked_when_key_configured_but_missing(self, authed_client):
        assert authed_client.get("/health").status_code == 200
        resp = authed_client.get("/apis")
        assert resp.status_code == 401

    def test_accepted_when_correct_key_provided(self, authed_client):
        resp = authed_client.get("/apis", headers={"X-API-Key": "secret123"})
        assert resp.status_code == 200


class TestSqlSecurityGuardrails:
    def test_blocks_system_schema(self, client):
        resp = client.post("/sql/execute", json={"sql": "SELECT * FROM system.runtime.nodes", "limit": 10})
        assert resp.status_code == 400

    def test_wraps_limit_even_when_limit_in_string(self, monkeypatch):
        app_mod = _load_api_app(monkeypatch)
        from fastapi.testclient import TestClient

        executed = []
        mock_conn = MagicMock()
        mock_cursor = MagicMock()
        mock_cursor.description = [("v",)]
        mock_cursor.fetchall.return_value = [("limit",)]
        mock_cursor.execute.side_effect = lambda q: executed.append(q)
        mock_conn.cursor.return_value = mock_cursor

        with patch("trino.dbapi.connect", return_value=mock_conn):
            tc = TestClient(app_mod.app)
            resp = tc.post("/sql/execute", json={"sql": "SELECT 'limit' AS v", "limit": 25})

        assert resp.status_code == 200
        assert any(q.endswith("LIMIT 25") for q in executed)

    def test_describe_table_rejects_invalid_identifier(self, monkeypatch):
        _load_api_app(monkeypatch)
        from core.chatbot import describe_table

        fn = describe_table.func if hasattr(describe_table, "func") else describe_table
        res = fn("dim_customer; DROP TABLE x")
        assert "error" in res


class TestDynamicSqlFilters:
    def test_wraps_aggregated_template_as_subquery(self, monkeypatch):
        _load_api_app(monkeypatch)
        from core.sql_query import build_dynamic_filters

        base_sql = (
            "SELECT region, SUM(total) AS total_revenue "
            "FROM lakehouse.gold.fact_orders GROUP BY region ORDER BY total_revenue DESC LIMIT 5;"
        )
        filtered = build_dynamic_filters(
            base_sql,
            {"region": "Southeast", "total_revenue_gte": "1000.5", "order_date_from": "2024-01-01"},
        )
        assert filtered.startswith("SELECT * FROM (SELECT region,")
        assert ") AS _base WHERE " in filtered
        assert "region = 'Southeast'" in filtered
        assert "total_revenue >= 1000.5" in filtered
        assert "order_date >= DATE'2024-01-01'" in filtered
        assert "LIMIT 5;" not in filtered

    def test_handles_subquery_where_without_breaking_order_by(self, monkeypatch):
        _load_api_app(monkeypatch)
        from core.sql_query import build_dynamic_filters

        base_sql = (
            "SELECT event_type, COUNT(*) AS total_events FROM lakehouse.gold.fact_clickstream_events "
            "WHERE event_type IN (SELECT event_type FROM t WHERE active = true) "
            "GROUP BY event_type ORDER BY total_events DESC"
        )
        filtered = build_dynamic_filters(base_sql, {"event_type": "PURCHASE"})
        assert filtered.endswith(") AS _base WHERE event_type = 'PURCHASE'")
