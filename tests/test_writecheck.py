"""Statement checks for caller SQL (#388). No server import: safe to run anywhere."""
import duckdb
import pytest

import writecheck


@pytest.mark.parametrize("sql", [
    "SELECT 1",
    "SELECT 1;",
    "WITH a AS (SELECT 1 AS x) SELECT * FROM a",
    "DESCRIBE SELECT 1",
    "SUMMARIZE SELECT 1",
    "SELECT * FROM read_parquet('s3://b/*.parquet') WHERE ST_Area(geom) > 0",
])
def test_single_select_accepts_one_select(sql):
    assert writecheck.single_select_error(sql, "t") is None


@pytest.mark.parametrize("sql", [
    "SELECT 1; SELECT 2",
    "SELECT 1; COPY (SELECT 2) TO 's3://b/x.csv'",
    "COPY (SELECT 1) TO 's3://b/x.csv'",
    "CREATE TABLE t AS SELECT 1",
    # SQL that would close the statement it is placed in does not parse alone
    "SELECT 1) ; COPY (SELECT 2) TO 's3://b/x.csv'; SELECT * FROM (SELECT 1",
    "",
])
def test_single_select_refuses_everything_else(sql):
    err = writecheck.single_select_error(sql, "register_hex_tiles")
    assert err and err.startswith("SQL Error: register_hex_tiles")


@pytest.mark.parametrize("sql, expected", [
    ("SELECT 1 AS a;", "SELECT 1 AS a"),
    ("SELECT 1 AS a ;;\n", "SELECT 1 AS a"),
    ("SELECT 1 AS a; -- done;", "SELECT 1 AS a"),
    ("SELECT 1 AS a /* x */ ; /* y */ ;", "SELECT 1 AS a /* x */"),
    ("SELECT 'é;' AS é;", "SELECT 'é;' AS é"),
    ("SELECT $$;$$;", "SELECT $$;$$"),
    # Nothing to strip: unchanged, whitespace included
    ("SELECT ';'", "SELECT ';'"),
    ("SELECT 1 AS a -- b;", "SELECT 1 AS a -- b;"),
    ("SELECT 1 AS a \n", "SELECT 1 AS a \n"),
])
def test_strip_trailing_semicolon(sql, expected):
    out = writecheck.strip_trailing_semicolon(sql)
    assert out == expected
    con = duckdb.connect()
    assert con.sql(f"SELECT * FROM (\n{out}\n)").fetchall() == con.sql(sql).fetchall()


def test_writes_allowed_by_default(monkeypatch):
    monkeypatch.delenv("QUERY_WRITES", raising=False)
    assert writecheck.write_statement_error("COPY (SELECT 1) TO 's3://b/x.csv'") is None


@pytest.mark.parametrize("sql", [
    "COPY (SELECT 1) TO 's3://b/x.csv'",
    "/* note */ copy (SELECT 1) to 's3://b/x.csv' (FORMAT CSV)",
    "SELECT 1; COPY (SELECT 2) TO 's3://b/x.csv'",
    "EXPORT DATABASE 's3://b/db'",
    "ATTACH 's3://b/x.duckdb' AS d",
])
def test_writes_refused_when_set(monkeypatch, sql):
    monkeypatch.setenv("QUERY_WRITES", "refuse")
    assert writecheck.write_statement_error(sql) == writecheck.QUERY_WRITE_REFUSAL


@pytest.mark.parametrize("sql", [
    "SELECT 1",
    "WITH a AS (SELECT 1) SELECT * FROM a",
    "CREATE TEMP TABLE t AS SELECT 1; SELECT * FROM t",
    "SELECT * FROM 'not valid sql",  # left to DuckDB to report
])
def test_reads_pass_when_writes_refused(monkeypatch, sql):
    monkeypatch.setenv("QUERY_WRITES", "refuse")
    assert writecheck.write_statement_error(sql) is None


def test_private_caller_refused_whatever_query_writes_says(monkeypatch):
    monkeypatch.delenv("QUERY_WRITES", raising=False)
    err = writecheck.write_statement_error(
        "COPY (SELECT 1) TO 's3://public-output/x.csv'", private_caller=lambda: True)
    assert err == writecheck.PRIVATE_WRITE_REFUSAL


def test_private_lookup_only_for_sql_that_writes():
    def boom():
        raise AssertionError("looked up for a read")
    assert writecheck.write_statement_error("SELECT 1", private_caller=boom) is None
    assert writecheck.write_statement_error("not sql (", private_caller=boom) is None
