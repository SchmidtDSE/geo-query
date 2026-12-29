"""Statement checks for caller SQL, by DuckDB's own parser (#388).

`query` can be set to refuse statements that write files, so that exports go
through export_results, the one route that names files and knows where they
go. register_hex_tiles and export_results place caller SQL inside their own
statements, so they accept exactly one SELECT. These are cooperative rules
for clean design, not a security boundary: the parser classifies statements,
so comments and spacing do not change the answer.
"""
import os
import threading

import duckdb

# Statement types that write outside the connection: COPY ... TO (and COPY ...
# FROM, which models do not use), EXPORT DATABASE, and ATTACH.
WRITE_TYPES = ("COPY", "EXPORT", "ATTACH", "COPY_DATABASE")

# A bare connection used only to parse. Parsing binds nothing, so it needs no
# extensions, data or settings.
_parser = duckdb.connect(":memory:")
_parser_lock = threading.Lock()


def statement_types(sql: str) -> list[str]:
    """The type of each statement in `sql`, such as ["SELECT"] or
    ["SELECT", "COPY"]. Raises duckdb.ParserException when it does not parse."""
    with _parser_lock:
        stmts = _parser.extract_statements(sql)
    return [str(s.type).rsplit(".", 1)[-1] for s in stmts]


def query_writes_refused() -> bool:
    """QUERY_WRITES=refuse makes `query` refuse write statements. Read per call
    so tests and deployments can change it; default allow."""
    return os.environ.get("QUERY_WRITES", "allow").strip().lower() == "refuse"


QUERY_WRITE_REFUSAL = (
    "SQL Error: `query` does not write files on this server. To give the user a "
    "file, call export_results with the SELECT; it returns a download link.")


def write_statement_error(sql: str) -> str | None:
    """QUERY_WRITE_REFUSAL when writes are refused and `sql` writes, else None.
    SQL that does not parse is left to DuckDB, which reports the error."""
    if not query_writes_refused():
        return None
    try:
        types = statement_types(sql)
    except duckdb.Error:
        return None
    return QUERY_WRITE_REFUSAL if any(t in WRITE_TYPES for t in types) else None


def single_select_error(sql: str, tool: str) -> str | None:
    """A refusal unless `sql` is exactly one SELECT (a WITH ... SELECT,
    DESCRIBE or SUMMARIZE counts; a trailing semicolon is fine), else None."""
    try:
        types = statement_types(sql)
    except duckdb.Error as e:
        return f"SQL Error: {tool} could not parse `sql`: {e}"
    if types != ["SELECT"]:
        return (f"SQL Error: {tool} takes exactly one SELECT statement in `sql` "
                f"(got {', '.join(types) or 'none'}). Put setup steps in CTEs.")
    return None
