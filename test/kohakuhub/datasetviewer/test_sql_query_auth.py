import pytest

from kohakuhub.datasetviewer import sql_query


class DummyDuckDBConnection:
    def __init__(self):
        self.statements: list[str] = []

    def execute(self, statement: str):
        self.statements.append(statement)
        return self


def test_configure_duckdb_http_auth_creates_scoped_bearer_secret(monkeypatch):
    monkeypatch.setattr(
        sql_query,
        "_internal_http_secret_scope",
        lambda: "http://hub-ui/",
    )
    conn = DummyDuckDBConnection()

    sql_query._configure_duckdb_http_auth(
        conn,
        {"Authorization": "Bearer token'value"},
    )

    assert len(conn.statements) == 1
    statement = conn.statements[0]
    assert "CREATE OR REPLACE SECRET kohaku_internal_bearer" in statement
    assert "SCOPE ['http://hub-ui/']" in statement
    assert "BEARER_TOKEN 'token''value'" in statement


def test_configure_duckdb_http_auth_creates_scoped_cookie_secret(monkeypatch):
    monkeypatch.setattr(
        sql_query,
        "_internal_http_secret_scope",
        lambda: "http://hub-ui/",
    )
    conn = DummyDuckDBConnection()

    sql_query._configure_duckdb_http_auth(
        conn,
        {"Cookie": "session_id=session'value"},
    )

    assert len(conn.statements) == 1
    statement = conn.statements[0]
    assert "CREATE OR REPLACE SECRET kohaku_internal_cookie" in statement
    assert "SCOPE ['http://hub-ui/']" in statement
    assert "'Cookie': 'session_id=session''value'" in statement


@pytest.mark.asyncio
async def test_execute_sql_query_passes_auth_headers_to_duckdb(monkeypatch):
    auth_headers = {"Authorization": "Bearer token"}
    captured = {}

    async def fake_resolve_url_redirects(url, headers):
        captured["resolve"] = (url, headers)
        return "https://example.com/file.parquet"

    async def fake_to_thread(func, *args):
        captured["thread"] = (func, args)
        return {"columns": [], "rows": [], "total_rows": 0, "truncated": False}

    monkeypatch.setattr(sql_query, "resolve_url_redirects", fake_resolve_url_redirects)
    monkeypatch.setattr(sql_query.asyncio, "to_thread", fake_to_thread)

    result = await sql_query.execute_sql_query(
        "http://hub-ui/datasets/o/r/resolve/main/file.parquet",
        "SELECT * FROM dataset",
        "parquet",
        10,
        auth_headers,
    )

    assert result["total_rows"] == 0
    assert captured["resolve"][1] is auth_headers
    assert captured["thread"][0] is sql_query._execute_query_sync
    assert captured["thread"][1] == (
        "https://example.com/file.parquet",
        "SELECT * FROM dataset",
        "parquet",
        10,
        auth_headers,
    )


@pytest.mark.asyncio
async def test_execute_sql_query_converts_permission_error(monkeypatch):
    async def fake_resolve_url_redirects(url, headers):
        raise PermissionError("Unauthorized access")

    monkeypatch.setattr(sql_query, "resolve_url_redirects", fake_resolve_url_redirects)

    with pytest.raises(sql_query.SQLQueryError, match="Access denied"):
        await sql_query.execute_sql_query(
            "http://hub-ui/datasets/o/r/resolve/main/file.parquet",
            "SELECT * FROM dataset",
            "parquet",
            10,
            {"Authorization": "Bearer token"},
        )
