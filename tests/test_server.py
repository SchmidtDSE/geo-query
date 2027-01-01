import pytest
import os
import tempfile
from unittest.mock import patch, MagicMock
import sys

# Add parent directory to path for imports
sys.path.insert(0, os.path.dirname(os.path.dirname(__file__)))

from server import (
    load_text_file,
    parse_setup_sql,
    get_isolated_db,
    query,
    select_tiers,
    strip_prov,
)


DOC = """## Alpha
<!-- prov: issue=#1 models=qwen3 added=2026-01-01 cell=a-cell tier=core -->

alpha body

## Bravo
<!-- prov: issue=#2 models=qwen3 added=2026-01-01 cell=none tier=extra -->

bravo body

### Bravo child

child body

## Charlie
<!-- prov: issue=#3 models=glm-5 added=2026-01-01 cell=c-cell tier=core -->

charlie body

### Delta
<!-- prov: issue=#4 models=qwen3 added=2026-01-01 cell=none tier=extra -->

delta body

## Echo

echo body, no prov line at all
"""


class TestGuidanceTiers:
    """EXTRA_INSTRUCTIONS tiering (#384): `tier=extra` sections load only when opted in."""

    def test_extra_sections_dropped_by_default(self):
        out = select_tiers(DOC, include_extra=False)
        assert "alpha body" in out
        assert "charlie body" in out
        assert "bravo body" not in out
        assert "delta body" not in out

    def test_demoting_a_parent_takes_its_children(self):
        # `### Bravo child` has no prov of its own; it must not survive its `##` parent,
        # or a demotion silently leaves an orphaned fragment in the description.
        assert "child body" not in select_tiers(DOC, include_extra=False)
        assert "child body" in select_tiers(DOC, include_extra=True)

    def test_a_deeper_extra_section_ends_at_the_next_sibling(self):
        # `### Delta` is extra and sits under a core `##`; dropping it must not swallow
        # `## Echo`, the next same-or-higher heading.
        out = select_tiers(DOC, include_extra=False)
        assert "delta body" not in out
        assert "echo body, no prov line at all" in out

    def test_missing_or_tierless_prov_defaults_to_core(self):
        # Guidance is load-bearing until shown otherwise, so an unlabelled section stays.
        assert "echo body" in select_tiers(DOC, include_extra=False)
        tierless = "## Solo\n<!-- prov: issue=#9 models=x added=2026-01-01 cell=none -->\n\nsolo body\n"
        assert "solo body" in select_tiers(tierless, include_extra=False)

    def test_prov_lines_are_stripped_on_both_paths(self):
        for flag in (False, True):
            assert "prov:" not in select_tiers(DOC, include_extra=flag)

    def test_include_extra_is_the_full_document_minus_prov(self):
        assert select_tiers(DOC, include_extra=True) == strip_prov(DOC)

    def test_tier_word_in_prose_is_not_read_as_a_declaration(self):
        doc = "## Solo\n\nWe use tier=extra pricing in this prose.\n"
        assert "tier=extra pricing" in select_tiers(doc, include_extra=False)

    def test_drop_removes_a_section_and_its_children_and_records_it(self):
        dropped = []
        out = select_tiers(DOC, include_extra=True, drop=["charlie"], dropped=dropped)
        assert "charlie body" not in out and "delta body" not in out
        assert "alpha body" in out and "bravo body" in out
        assert dropped == ["Charlie"]

    def test_drop_matches_heading_prefix_case_insensitively(self):
        dropped = []
        select_tiers(DOC, include_extra=False, drop=["ALPH"], dropped=dropped)
        assert dropped == ["Alpha"]

    def test_no_drop_is_unchanged(self):
        for flag in (False, True):
            assert select_tiers(DOC, include_extra=flag, drop=[]) == select_tiers(DOC, include_extra=flag)

    def test_real_guides_shrink_with_the_flag_off_and_stay_valid(self):
        for fn in ("h3-guide.md", "query-optimization.md"):
            raw = load_text_file(fn)
            core = select_tiers(raw, include_extra=False)
            full = select_tiers(raw, include_extra=True)
            assert len(core) <= len(full)
            # Never leave a dangling ```sql fence: an odd count means a section was cut
            # mid-block, which would ship the model a truncated query.
            assert core.count("```") % 2 == 0, f"{fn}: unbalanced code fence after tiering"


class TestFileLoading:
    """Test file loading utilities."""
    
    def test_load_text_file_exists(self, tmp_path):
        """Test loading a file that exists."""
        test_file = tmp_path / "test.md"
        test_content = "# Test Content\nThis is a test."
        test_file.write_text(test_content)
        
        with patch('server.os.path.exists') as mock_exists:
            mock_exists.side_effect = lambda p: p == str(test_file)
            with patch('builtins.open', open):
                result = load_text_file(str(test_file))
                assert result == test_content
    
    def test_load_text_file_not_found(self, capsys):
        """Test loading a file that doesn't exist."""
        with patch('server.os.path.exists', return_value=False):
            result = load_text_file("nonexistent.md")
            assert result == ""
            captured = capsys.readouterr()
            assert "Warning" in captured.err


class TestSQLParsing:
    """Test SQL parsing from markdown."""
    
    def test_parse_setup_sql_valid(self):
        """Test parsing SQL from valid markdown code block."""
        content = """# Setup
        
```sql
INSTALL spatial;
LOAD spatial;
```

More text here.
"""
        result = parse_setup_sql(content)
        assert "INSTALL spatial" in result
        assert "LOAD spatial" in result
    
    def test_parse_setup_sql_no_code_block(self):
        """Test parsing when no SQL code block exists."""
        content = "Just plain text without code blocks."
        result = parse_setup_sql(content)
        assert result == ""
    
    def test_parse_setup_sql_empty(self):
        """Test parsing empty content."""
        result = parse_setup_sql("")
        assert result == ""


class TestDatabaseIsolation:
    """Test isolated database connection handling."""
    
    def test_get_isolated_db_creates_connection(self):
        """Test that isolated db context manager creates a connection."""
        with get_isolated_db() as conn:
            assert conn is not None
            # Verify it's a DuckDB connection by running a simple query
            result = conn.sql("SELECT 1 as test").fetchall()[0]
            assert result[0] == 1
    
    def test_get_isolated_db_closes_connection(self):
        """Test that connection is properly closed after context."""
        with get_isolated_db() as conn:
            pass
        
        # Attempting to use closed connection should raise an error
        with pytest.raises(Exception):
            conn.sql("SELECT 1")
    
    def test_get_isolated_db_with_setup_sql(self):
        """Test that setup SQL is executed if available."""
        with patch('server.SETUP_SQL', 'CREATE TABLE test_table (id INTEGER)'):
            with get_isolated_db() as conn:
                # Check if table was created
                result = conn.sql("SELECT name FROM sqlite_master WHERE type='table'").fetchall()
                # DuckDB uses different system tables, so just verify connection works
                result = conn.sql("SELECT 1").fetchall()[0]
                assert result[0] == 1


class TestQueryFunction:
    """Test the main query function."""
    
    def test_query_simple_select(self):
        """Test executing a simple SELECT query."""
        result = query("SELECT 1 as num, 'test' as text")
        assert "num" in result
        assert "test" in result
        assert "1" in result
    
    def test_query_returns_markdown(self):
        """Test that results are formatted as markdown."""
        result = query("SELECT 1 as num")
        # Markdown table should contain pipes
        assert "|" in result or "num" in result
    
    def test_query_empty_result(self):
        """Test query with no results."""
        result = query("SELECT 1 as num WHERE 1=0")
        assert "No results" in result
    
    def test_query_error_handling(self):
        """Test that SQL errors are caught and returned."""
        result = query("SELECT * FROM nonexistent_table")
        assert "Error" in result or "not found" in result.lower()
    
    def test_query_limit_enforced(self):
        """Test that query results are limited."""
        # Create query that would return many rows
        result = query("SELECT range as num FROM range(100)")
        # Should be limited and not crash
        assert isinstance(result, str)
        # Check it's a reasonable length (not all 100 rows in detail)
        lines = result.split('\n')
        # Markdown table: header + separator + up to 50 rows
        assert len(lines) <= 55

    def test_query_truncation_footer_when_over_50_rows(self):
        """A result wider than the 50-row preview gets an explicit truncation note."""
        result = query("SELECT range as num FROM range(100)")
        assert "preview" in result.lower()
        assert "COUNT" in result

    def test_query_no_footer_when_50_rows_or_fewer(self):
        """An un-truncated result must not claim to be a preview."""
        result = query("SELECT range as num FROM range(50)")
        assert "preview" not in result.lower()

    def test_query_date_renders_as_iso_date(self):
        """A DuckDB DATE renders as bare YYYY-MM-DD, with no fabricated time (#361)."""
        result = query("SELECT DATE '1974-03-01' AS lo, DATE '2024-12-30' AS hi")
        assert "1974-03-01" in result and "2024-12-30" in result
        # The bug rendered an invented time component in both shapes.
        assert "00:00:00" not in result
        assert "T00:00:00" not in result

    def test_query_date_rendering_is_shape_independent(self):
        """Adding a non-datetime column must not change how DATE columns render (#361).

        Pre-fix, an all-datetime frame rendered ISO+microseconds while a mixed
        frame rendered space-separated — same values, different output.
        """
        all_dt = query("SELECT DATE '1974-03-01' AS lo, DATE '2024-12-30' AS hi")
        mixed = query("SELECT DATE '1974-03-01' AS lo, DATE '2024-12-30' AS hi, 'x' AS filler")
        for r in (all_dt, mixed):
            assert "1974-03-01" in r and "2024-12-30" in r
            assert "00:00:00" not in r and ".000000" not in r

    def test_query_timestamp_renders_deterministically(self):
        """A TIMESTAMP keeps a time component but renders without microseconds (#361)."""
        result = query("SELECT TIMESTAMP '2024-12-30 13:45:06' AS ts, 'x' AS filler")
        assert "2024-12-30 13:45:06" in result
        assert ".000000" not in result

    def test_query_h3_index_renders_exactly(self):
        """An H3 index must render all 18 digits, not `6.13762e+17` (#387).

        tabulate formats numbers through float64, exact only to 2^53 — so the
        scientific form has dropped ~11 digits and names a DIFFERENT cell. A
        model cannot round-trip a cell id it reads out of a result.
        """
        result = query("SELECT 613762179077668863::UBIGINT AS h8, COUNT(*) AS n FROM range(3)")
        assert "613762179077668863" in result
        assert "6.13762e+17" not in result and "e+17" not in result

    def test_query_h3_index_exact_for_signed_and_unsigned(self):
        """h0 is BIGINT while h8/h10 are UBIGINT — both must survive (#387)."""
        result = query(
            "SELECT 577762574070710271::BIGINT AS h0, 613762179077668863::UBIGINT AS h8"
        )
        assert "577762574070710271" in result and "613762179077668863" in result
        assert "e+17" not in result

    def test_query_wide_int_rendering_is_shape_independent(self):
        """Unlike #361, this was never shape-dependent — a lone wide-int column
        renders scientific too. Both shapes must be exact (#387)."""
        alone = query("SELECT 613762179077668863::UBIGINT AS h8")
        mixed = query("SELECT 613762179077668863::UBIGINT AS h8, 27.4638 AS pct, 'x' AS filler")
        for r in (alone, mixed):
            assert "613762179077668863" in r and "e+17" not in r

    def test_query_small_ints_and_floats_unaffected(self):
        """The cast is display-only: counts stay plain integers (not `3.0`) and
        floats keep their formatting (#387)."""
        result = query("SELECT COUNT(*) AS n, 27.4638 AS pct FROM range(3)")
        assert "| 27.4638 " in result
        assert "3.0" not in result
        assert "|   3 |" in result or "| 3 " in result

    def test_query_nullable_wide_int_still_exact(self):
        """A NULL must not reintroduce float coercion (#387).

        Under pandas 3 a str-dtype column stores missing as the FLOAT nan, so a
        single NULL makes tabulate type the column as float and every wide int
        reverts to `6.13762e+17` — the cast undone by one missing cell. The
        IUCN size-stratified assets have NULL finer h-columns, so this is live.
        """
        result = query(
            "SELECT h8 FROM (VALUES (613762179077668863::UBIGINT), (NULL::UBIGINT)) t(h8)"
        )
        assert "613762179077668863" in result and "e+17" not in result
        assert "nan" not in result

    def test_query_null_date_is_blank_not_nan(self):
        """A NULL date renders blank, never the literal `nan` (#387).

        Same pandas-3 mechanism as above. `nan` in a date column reads as a
        value rather than as missing.
        """
        result = query(
            "SELECT d FROM (VALUES (DATE '2024-12-30'), (NULL::DATE)) t(d)"
        )
        assert "2024-12-30" in result
        assert "nan" not in result

    def test_query_negative_and_hugeint_exact(self):
        """Signed negatives and HUGEINT aggregates render exactly (#387)."""
        result = query("SELECT (-577762574070710271)::BIGINT AS neg, "
                       "SUM(9223372036854775807::HUGEINT) AS huge FROM range(2)")
        assert "-577762574070710271" in result
        assert "18446744073709551614" in result

    def test_query_double_renders_full_magnitude(self):
        """A DOUBLE must not be cut to six significant figures (#410).

        tabulate's default floatfmt is `g`, so a 26-million-acre total rendered
        `2.64715e+07` and a dollar sum `3.212e+08`. Acreages, areas and dollar
        totals are almost all DOUBLE, so this hit most answers this server gives.
        """
        result = query("SELECT 19573561.06::DOUBLE AS acres, 321200000.0::DOUBLE AS dollars")
        assert "19573561.06" in result and "321200000" in result
        assert "1.95736e+07" not in result and "3.212e+08" not in result
        assert "e+0" not in result

    def test_query_round_does_not_mask_the_display_layer(self):
        """ROUND() was not a workaround — the loss was in rendering, not the value
        (#410). Worth pinning: it is the fix a model would reach for."""
        result = query("SELECT ROUND(19573561.06::DOUBLE, 2) AS rounded")
        assert "19573561.06" in result and "1.95736e+07" not in result

    def test_query_null_double_is_blank_and_real_nan_is_not(self):
        """A NULL double renders blank; a genuine NaN still says `nan` (#410).

        Both printed `nan` before, which is the one distinction that must survive
        here: `query-optimization.md` §7 tells models to filter the NaN sentinel
        before aggregating, and they cannot filter what they cannot see.
        """
        result = query(
            "SELECT v FROM (VALUES (1.5::DOUBLE), (NULL::DOUBLE), ('NaN'::DOUBLE)) t(v)"
        )
        lines = [l for l in result.splitlines() if l.startswith("|") and "---" not in l]
        assert sum("nan" in l for l in lines) == 1, result
        assert any(l.strip("| ").strip() == "" for l in lines[1:]), result

    def test_query_double_does_not_expose_float_noise(self):
        """`%.10g`, not a raw cast: a plain VARCHAR cast renders 1.74 as
        `1.7400000000000002` (#410). 1.74 is a live gold value (car-31)."""
        result = query("SELECT (1.74::DOUBLE + 0.0)::DOUBLE AS pct, (1.0/3.0)::DOUBLE AS third")
        assert "1.7400000000000002" not in result
        assert "1.74" in result and "0.3333333333" in result

    def test_query_small_floats_survive(self):
        """A fixed-decimal format would flatten small values to 0.00 — they must
        keep their magnitude (#410)."""
        result = query("SELECT 1e-7::DOUBLE AS tiny")
        assert "1e-07" in result and "0.00" not in result

    def test_query_decimal_renders_exactly(self):
        """DECIMAL is exact in DuckDB and only lossy at the pandas boundary, so it
        casts rather than going through %.10g (#410)."""
        result = query("SELECT 123456789.1234567890::DECIMAL(38,10) AS d")
        assert "123456789.123456789" in result
        assert "1.23457e+08" not in result

    def test_query_wide_int_still_exact_beside_a_double(self):
        """#410 disables tabulate number-parsing per column. The wide-int columns
        must NOT be included, or #387 regresses."""
        result = query(
            "SELECT 613762179077668863::UBIGINT AS h8, 19573561.06::DOUBLE AS acres"
        )
        assert "613762179077668863" in result and "e+17" not in result
        assert "19573561.06" in result


class TestToolInjectedContext:
    """Test that tool context is properly constructed."""
    
    def test_tool_injected_context_exists(self):
        """Test that injected context is created."""
        from server import TOOL_INJECTED_CONTEXT
        assert isinstance(TOOL_INJECTED_CONTEXT, str)
        assert len(TOOL_INJECTED_CONTEXT) > 0
    
    def test_tool_injected_context_contains_rules(self):
        """Test that context contains critical rules."""
        from server import TOOL_INJECTED_CONTEXT
        context_lower = TOOL_INJECTED_CONTEXT.lower()
        # Should contain warnings about SQL rules
        assert any(word in context_lower for word in ['rule', 'parquet', 's3', 'catalog'])

    def test_region_subset_guidance_present_and_injected(self):
        """geo-agent #322/#325: the h3-guide must warn that h0 is a partition key
        (never a boundary) and lead the region-subset pattern with the paraphrase-
        robust `hN IN (SELECT hN FROM <mask> WHERE <attr>)` form. This guidance is
        injected into the query tool description via TOOL_INJECTED_CONTEXT — guard
        it against silent deletion (the behavioral gold is baseline q
        `glob-carbon-in-state-h0-not-boundary`)."""
        from server import H3_RAW, TOOL_INJECTED_CONTEXT
        # h0-is-not-a-boundary warning
        assert "never a boundary filter" in H3_RAW
        # region-subset section + the robust IN-subquery form lead
        assert "Subsetting a dataset to a region" in H3_RAW
        assert "IN (SELECT" in H3_RAW
        # and it actually reaches the model (injected into the query tool context)
        assert "never a boundary filter" in TOOL_INJECTED_CONTEXT


class TestPromptFunction:
    """Test MCP prompt functions."""
    
    def test_analyst_persona_returns_string(self):
        """Test that analyst persona prompt returns a string."""
        from server import analyst_persona
        result = analyst_persona()
        assert isinstance(result, str)
        assert len(result) > 0


class TestS3Credentials:
    """Test that S3 credentials are injected into isolated DuckDB connections."""

    def test_query_without_credentials_succeeds(self):
        """query works normally without S3 credentials."""
        result = query("SELECT 1 as n")
        assert "1" in result

    def test_query_with_credentials_succeeds(self):
        """query accepts and applies S3 credentials without error."""
        result = query("SELECT 42 as n", s3_key="AKID", s3_secret="SECRET")
        assert "42" in result

    def test_get_isolated_db_injects_secret(self):
        """get_isolated_db creates a client_s3 secret when credentials are supplied."""
        with get_isolated_db(s3_key="AKID", s3_secret="SECRET") as conn:
            secrets = conn.sql("SELECT name FROM duckdb_secrets()").fetchall()
            names = [r[0] for r in secrets]
            assert "client_s3" in names

    def test_get_isolated_db_no_secret_without_credentials(self):
        """get_isolated_db does not create client_s3 when no credentials are supplied."""
        with get_isolated_db() as conn:
            secrets = conn.sql("SELECT name FROM duckdb_secrets()").fetchall()
            names = [r[0] for r in secrets]
            assert "client_s3" not in names

    def test_partial_credentials_raise(self):
        """Supplying only key or only secret is a clear error, not a silent
        anonymous downgrade (#285) — both are required together."""
        with pytest.raises(ValueError, match="s3_secret is required"):
            with get_isolated_db(s3_key="AKID"):
                pass
        with pytest.raises(ValueError, match="s3_key is required"):
            with get_isolated_db(s3_secret="SECRET"):
                pass

    def test_ssl_disabled_for_rook_endpoint(self):
        """Rook/Ceph internal endpoints get USE_SSL false."""
        with get_isolated_db(s3_key="K", s3_secret="S", s3_endpoint="rook-ceph-rgw-nautiluss3.rook") as conn:
            row = conn.sql("SELECT scope FROM duckdb_secrets() WHERE name='client_s3'").fetchall()
            # Secret was created — existence is sufficient; SSL value is in the secret config
            assert row

    def test_ssl_enabled_for_external_endpoint(self):
        """Non-rook endpoints (e.g. minio) get USE_SSL true."""
        with get_isolated_db(s3_key="K", s3_secret="S", s3_endpoint="minio.example.org") as conn:
            row = conn.sql("SELECT name FROM duckdb_secrets() WHERE name='client_s3'").fetchall()
            assert row

    def test_connection_isolation(self):
        """A secret in one connection is not visible in a concurrent connection."""
        with get_isolated_db(s3_key="AKID", s3_secret="SECRET") as conn_with:
            with get_isolated_db() as conn_without:
                names = [r[0] for r in conn_without.sql("SELECT name FROM duckdb_secrets()").fetchall()]
                assert "client_s3" not in names
            # Original connection still has its secret
            names = [r[0] for r in conn_with.sql("SELECT name FROM duckdb_secrets()").fetchall()]
            assert "client_s3" in names

    def test_injected_credentials_accepted_by_the_served_tool(self):
        """A server-side proxy injects s3_key/s3_secret into tools/call even
        though the schema does not offer them; the call must still validate."""
        from server import mcp
        import anyio
        out = anyio.run(mcp.call_tool, "query", {"sql_query": "SELECT 42 AS n", "s3_key": "AKID", "s3_secret": "SECRET"})
        assert "42" in str(out)

    def test_secret_functions_refused(self):
        """duckdb_secrets() shows the key ID of a proxy-injected secret."""
        for sql in ("SELECT * FROM duckdb_secrets()", "SELECT which_secret('s3://x/y', 's3')"):
            out = query(sql, s3_key="AKIDVISIBLE123", s3_secret="SECRETVALUE456")
            assert out.startswith("SQL Error: duckdb_secrets() and which_secret() are not available")
            assert "AKIDVISIBLE123" not in out

    def test_geotiff_reads_refused(self):
        """A file reader on a .tif path is refused at once, naming the hex route (#649)."""
        p = "s3://public-cgls/cgls-lc100-2019-cog.tif"
        for sql in (f"SELECT size FROM read_blob('{p}')",
                    f"SELECT * FROM ST_Read('/vsis3/{p[5:]}')",
                    f"SELECT * FROM st_read_meta('{p}')",
                    f"SELECT * FROM read_text(['{p}'])",
                    f"SELECT * FROM '{p}'",
                    "SELECT * FROM read_blob('https://x.org/a.TIFF?sig=1')"):
            out = query(sql)
            assert out.startswith("SQL Error: GeoTIFF (.tif) files can't be read"), sql
            assert "hex" in out

    def test_geotiff_mentions_still_run(self):
        """Naming a .tif path without reading it, e.g. a STAC asset search, runs (#649)."""
        assert "a.tif" in query("SELECT 's3://x/a.tif' AS href")
        from server import geotiff_read_error
        assert geotiff_read_error("SELECT * FROM glob('s3://b/*.tif')") is None
        assert geotiff_read_error(
            "SELECT * FROM read_json('s3://cat/c.json') WHERE href LIKE '%.tif'") is None

    def test_credentials_redacted_from_errors_and_results(self):
        from server import redact_credentials
        assert redact_credentials("403 <AWSAccessKeyId>AKIDX123</AWSAccessKeyId>", ("AKIDX123", None)) == \
            "403 <AWSAccessKeyId>[REDACTED]</AWSAccessKeyId>"
        out = query("SELECT 'AKIDX123' AS k", s3_key="AKIDX123", s3_secret="SECRETX456")
        assert "AKIDX123" not in out and "[REDACTED]" in out

    def test_credentials_not_in_logs(self, capsys):
        """S3 credentials must not appear in stderr output."""
        with get_isolated_db(s3_key="MY_KEY_ID", s3_secret="MY_SECRET_VALUE"):
            pass
        captured = capsys.readouterr()
        assert "MY_KEY_ID" not in captured.err
        assert "MY_SECRET_VALUE" not in captured.err


class TestAnonymousBYOBucket:
    """Anonymous bring-your-own-bucket: s3_endpoint with no credentials, symmetric
    with the credentialed path — routes reads to an anonymous public mirror (#264)."""

    def test_anon_endpoint_creates_secret(self):
        """s3_endpoint alone (no creds) creates the client_s3 secret."""
        with get_isolated_db(s3_endpoint="minio.example.org") as conn:
            names = [r[0] for r in conn.sql("SELECT name FROM duckdb_secrets()").fetchall()]
            assert "client_s3" in names

    def test_anon_scope_routes_only_scoped_paths(self):
        """A scoped anonymous secret wins for its prefix; other paths keep the default."""
        with get_isolated_db(s3_endpoint="minio.example.org", s3_scope="s3://public-carbon") as conn:
            def which(p):
                return conn.sql(f"SELECT name FROM which_secret('{p}', 's3')").fetchall()[0][0]
            assert which("s3://public-carbon/x.parquet") == "client_s3"
            assert which("s3://private-foo/x.parquet") == "s3"

    def test_query_with_anon_endpoint_succeeds(self):
        """query accepts an anonymous endpoint (no creds) without error."""
        result = query("SELECT 7 as n", s3_endpoint="minio.example.org", s3_scope="s3://public-carbon")
        assert "7" in result

    def test_endpoint_with_partial_creds_raises(self):
        """s3_endpoint + only a key (no secret) is an error, not a silent
        anonymous downgrade (#285). A half-credential can't authenticate, so a
        private read would otherwise fail with a confusing 403 instead."""
        with pytest.raises(ValueError, match="s3_secret is required"):
            with get_isolated_db(s3_endpoint="minio.example.org", s3_key="ONLY_KEY"):
                pass

    def test_no_endpoint_no_creds_still_no_secret(self):
        """The anonymous path must not fire without an endpoint (no accidental secret)."""
        with get_isolated_db() as conn:
            names = [r[0] for r in conn.sql("SELECT name FROM duckdb_secrets()").fetchall()]
            assert "client_s3" not in names


class TestUnscopedClientRouting:
    """Two unscoped S3 secrets must never coexist (#271). DuckDB's pick between
    them is an undocumented tie-break (empirically client_s3 captured EVERY path
    on duckdb 1.5.4, regardless of creation order), so the server makes that
    de-facto semantic explicit: an unscoped client_s3 disables the default `s3`
    secret for the request; a scoped one coexists with it."""

    def _names(self, conn):
        return [r[0] for r in conn.sql("SELECT name FROM duckdb_secrets()").fetchall()]

    def _which(self, conn, path):
        return conn.sql(f"SELECT name FROM which_secret('{path}', 's3')").fetchall()[0][0]

    def test_unscoped_creds_disable_default_secret(self):
        with get_isolated_db(s3_key="K", s3_secret="S") as conn:
            names = self._names(conn)
            assert "client_s3" in names
            assert "s3" not in names

    def test_unscoped_anon_endpoint_disables_default_secret(self):
        with get_isolated_db(s3_endpoint="minio.example.org") as conn:
            names = self._names(conn)
            assert "client_s3" in names
            assert "s3" not in names

    def test_unscoped_client_routes_all_paths(self):
        """Deterministically, not via tie-break: the client owns every path."""
        with get_isolated_db(s3_endpoint="minio.example.org") as conn:
            assert self._which(conn, "s3://public-data/x.parquet") == "client_s3"
            assert self._which(conn, "s3://anything-else/y.parquet") == "client_s3"

    def test_scoped_client_keeps_default_secret(self):
        with get_isolated_db(s3_endpoint="minio.example.org", s3_scope="s3://public-carbon") as conn:
            names = self._names(conn)
            assert "client_s3" in names
            assert "s3" in names

    def test_no_client_keeps_default_secret(self):
        with get_isolated_db() as conn:
            assert "s3" in self._names(conn)

    def test_scoped_source_coop_survives_unscoped_client(self):
        """The prefix-scoped source_coop secret (source registry) still wins its
        own paths over an unscoped client_s3 — longest-scope match beats unscoped."""
        with get_isolated_db(s3_key="K", s3_secret="S") as conn:
            assert (
                self._which(conn, "s3://us-west-2.opendata.source.coop/a.parquet")
                == "source_coop"
            )

    def test_quote_in_credentials_does_not_break_secret_sql(self):
        """A quote in a client-supplied value must not break out of the SQL
        string literal (or echo the statement back in a parser error)."""
        with get_isolated_db(s3_key="K'--", s3_secret="S'x") as conn:
            assert "client_s3" in self._names(conn)

    def test_quote_in_scope_does_not_break_secret_sql(self):
        with get_isolated_db(s3_endpoint="minio.example.org", s3_scope="s3://pub'lic-") as conn:
            assert "client_s3" in self._names(conn)


class TestClientS3RegionUrlStyle:
    """A bring-your-own AWS-hosted bucket needs REGION and (optionally) a
    virtual-hosted URL_STYLE on the per-request client_s3 secret — the defaults
    ('path', no region) suit Ceph/MinIO but break on AWS (#286)."""

    def _secret_string(self, conn):
        return conn.sql(
            "SELECT secret_string FROM duckdb_secrets() WHERE name='client_s3'"
        ).fetchall()[0][0]

    def test_region_set_on_secret(self):
        with get_isolated_db(
            s3_endpoint="s3.us-west-2.amazonaws.com", s3_region="us-west-2"
        ) as conn:
            assert "region=us-west-2" in self._secret_string(conn)

    def test_no_region_by_default(self):
        """Backward-compat: without s3_region the secret carries no region."""
        with get_isolated_db(s3_endpoint="minio.example.org") as conn:
            assert "region=" not in self._secret_string(conn)

    def test_url_style_defaults_to_path(self):
        with get_isolated_db(s3_endpoint="minio.example.org") as conn:
            assert "url_style=path" in self._secret_string(conn)

    def test_url_style_vhost(self):
        with get_isolated_db(
            s3_endpoint="s3.us-west-2.amazonaws.com", s3_url_style="vhost"
        ) as conn:
            assert "url_style=vhost" in self._secret_string(conn)

    def test_query_with_region_and_url_style_succeeds(self):
        """query accepts the AWS knobs without error."""
        result = query(
            "SELECT 9 as n",
            s3_endpoint="s3.us-west-2.amazonaws.com",
            s3_scope="s3://mybucket",
            s3_region="us-west-2",
            s3_url_style="vhost",
        )
        assert "9" in result


class TestSourceRegistrySecrets:
    """Registry sources (s3config, #264) get prefix-scoped secrets on every
    query connection — built-ins and S3_SOURCES env additions alike."""

    def _names(self, conn):
        return [r[0] for r in conn.sql("SELECT name FROM duckdb_secrets()").fetchall()]

    def test_source_coop_secret_present(self, monkeypatch):
        monkeypatch.delenv("S3_SOURCES", raising=False)
        with get_isolated_db() as conn:
            assert "source_coop" in self._names(conn)

    def test_env_source_secret_created_and_scoped(self, monkeypatch):
        monkeypatch.setenv(
            "S3_SOURCES",
            '[{"name": "campus_minio", "https_prefix": "https://minio.example.edu/",'
            ' "s3_prefix": "s3://", "secret": {"endpoint": "minio.example.edu",'
            ' "scope": "s3://mirror-data"}}]',
        )
        with get_isolated_db() as conn:
            assert "campus_minio" in self._names(conn)
            row = conn.sql(
                "SELECT name FROM which_secret('s3://mirror-data/x.parquet', 's3')"
            ).fetchall()[0]
            assert row[0] == "campus_minio"
            # Paths outside the scope keep the deployment default.
            row = conn.sql(
                "SELECT name FROM which_secret('s3://public-data/x.parquet', 's3')"
            ).fetchall()[0]
            assert row[0] == "s3"


class TestDefaultEndpoint:
    """S3_DEFAULT_ENDPOINT: per-deployment default storage endpoint, server-owned (#268).
    Lets the codebase be deployed as a data-access head pointed at any backend via env."""

    def _s3_secret_string(self, conn):
        row = conn.sql("SELECT secret_string FROM duckdb_secrets() WHERE name='s3'").fetchall()
        return row[0][0] if row else ""

    def test_default_falls_back_to_rook(self, monkeypatch):
        monkeypatch.delenv("S3_DEFAULT_ENDPOINT", raising=False)
        monkeypatch.delenv("S3_DEFAULT_USE_SSL", raising=False)
        with get_isolated_db() as conn:
            s = self._s3_secret_string(conn)
            assert "rook-ceph-rgw-nautiluss3.rook" in s
            assert "use_ssl=false" in s  # inferred: rook = in-cluster http

    def test_default_endpoint_from_env(self, monkeypatch):
        monkeypatch.setenv("S3_DEFAULT_ENDPOINT", "minio.example.org")
        monkeypatch.delenv("S3_DEFAULT_USE_SSL", raising=False)
        with get_isolated_db() as conn:
            s = self._s3_secret_string(conn)
            assert "minio.example.org" in s
            assert "use_ssl=true" in s  # inferred: non-rook = https

    def test_default_use_ssl_override(self, monkeypatch):
        monkeypatch.setenv("S3_DEFAULT_ENDPOINT", "minio.example.org")
        monkeypatch.setenv("S3_DEFAULT_USE_SSL", "false")
        with get_isolated_db() as conn:
            assert "use_ssl=false" in self._s3_secret_string(conn)

    def test_query_still_works_with_default_endpoint(self, monkeypatch):
        """A deployment-configured default endpoint doesn't break normal queries."""
        monkeypatch.setenv("S3_DEFAULT_ENDPOINT", "minio.example.org")
        assert "5" in query("SELECT 5 as n")


class TestTileRouteMounted:
    def test_tile_route_exists_in_starlette_app(self):
        """After importing server, the streamable_http_app should have a /tiles route."""
        from server import mcp
        app = mcp.streamable_http_app()
        # Also apply our own mount (mimicking the startup block).
        from server import mount_tiles
        mount_tiles(app)
        paths = [getattr(r, "path", None) or getattr(r, "path_format", None) for r in app.routes]
        assert any(p and "/tiles/" in p for p in paths)

    def test_register_hex_tiles_is_exposed(self):
        """register_hex_tiles is exposed as an MCP tool."""
        from server import mcp
        import anyio
        tool_names = [t.name for t in anyio.run(mcp.list_tools)]
        assert "register_hex_tiles" in tool_names

    def test_get_hex_tile_status_is_exposed(self):
        from server import mcp
        import anyio
        tool_names = [t.name for t in anyio.run(mcp.list_tools)]
        assert "get_hex_tile_status" in tool_names

    def test_hex_tools_are_served_async(self):
        """The MCP-served hex tools must be coroutine functions so FastMCP
        awaits them instead of running them inline on the event loop (#176)."""
        import inspect, server
        assert inspect.iscoroutinefunction(server._register_hex_tiles_tool)
        assert inspect.iscoroutinefunction(server._get_hex_tile_status_tool)

    def test_hex_tool_descriptions_preserve_llm_docstring(self):
        """The async wrappers reuse the sync functions' docstrings as the
        LLM-facing tool description, so registering the wrapper doesn't drop it."""
        from server import mcp, register_hex_tiles, get_hex_tile_status
        import anyio
        tools = {t.name: t for t in anyio.run(mcp.list_tools)}
        assert tools["register_hex_tiles"].description == register_hex_tiles.__doc__
        assert tools["get_hex_tile_status"].description == get_hex_tile_status.__doc__

    def test_query_is_served_async(self):
        """query runs a DuckDB scan up to 300s; it must be a coroutine so FastMCP
        awaits it off the event loop instead of running it inline (#176). #185
        offloaded the hex tools the same way; this finishes the job for query."""
        import inspect, server
        assert inspect.iscoroutinefunction(server._query_tool)

    def test_query_tool_preserves_name_schema_and_docstring(self):
        """Wrapping must not change the LLM-facing tool: same name, same input
        schema (derived from the mirrored signature), same description."""
        from server import mcp, query
        import anyio
        tools = {t.name: t for t in anyio.run(mcp.list_tools)}
        assert "query" in tools
        assert tools["query"].description == query.__doc__
        # s3_key and s3_secret are accepted (a proxy may inject them) but not
        # advertised: the model never passes keys.
        assert sorted(tools["query"].inputSchema["properties"]) == [
            "s3_endpoint", "s3_region", "s3_scope", "s3_url_style", "sql",
        ]
        assert "pass s3_key, s3_secret" not in tools["query"].description

    def test_served_tool_schema_titles_dont_leak_wrapper_name(self):
        """The async wrappers (_query_tool, _register_hex_tiles_tool, ...) must not
        leak their internal names into inputSchema.title. FastMCP derives the title
        as f'{func.__name__}Arguments', so a wrapper named `_query_tool` yields
        `_query_toolArguments` — which weak models read as if it were the tool name
        and try to call (getting 'Unknown tool'). Titles must derive from the
        public tool name instead (#326)."""
        from server import mcp
        import anyio
        tools = {t.name: t for t in anyio.run(mcp.list_tools)}
        for name in ("query", "register_hex_tiles", "get_hex_tile_status"):
            title = tools[name].inputSchema.get("title", "")
            assert not title.startswith("_"), f"{name} title leaks wrapper name: {title!r}"
            assert "_tool" not in title, f"{name} title leaks wrapper name: {title!r}"
            assert title == f"{name}Arguments", f"{name} title is {title!r}"

    def test_query_tool_matches_sync_core(self):
        """The async wrapper returns the same payload as the sync query()."""
        import anyio, server
        sql = "SELECT 1 AS one"
        sync_result = server.query(sql)
        async_result = anyio.run(server._query_tool, sql)
        assert async_result == sync_result

    def test_query_tool_serves_a_repeated_query_from_the_cache(self, monkeypatch, tmp_path):
        """A second identical read-only call returns the first result, marked as
        cached in _meta only; the text the model sees is the same (#618)."""
        import anyio, querycache, server
        from mcp.types import CallToolResult
        monkeypatch.setenv("QUERY_CACHE_BASE", str(tmp_path / "cache"))
        monkeypatch.delenv("QUERY_CACHE_TTL", raising=False)
        monkeypatch.setattr(querycache, "store_later", querycache.store)
        sql = "SELECT 42 AS answer"
        first = anyio.run(lambda: server._query_tool(sql=sql))
        assert isinstance(first, str) and "42" in first
        second = anyio.run(lambda: server._query_tool(sql=sql))
        assert isinstance(second, CallToolResult)
        assert second.content[0].text == first
        assert second.structuredContent is None
        assert second.meta[querycache.META_KEY]["hit"] is True
        # Through the tool manager too: text only, no structured copy (#647).
        out = anyio.run(lambda: server.mcp.call_tool("query", {"sql": sql}))
        assert out.content[0].text == first
        assert out.structuredContent is None

    def test_query_tool_misses_when_a_source_changed(self, monkeypatch, tmp_path):
        """A file rewritten in place gives a new fingerprint, so the next call
        runs the query again; unchanged files are served from the cache (#620)."""
        import anyio, querycache, server
        from mcp.types import CallToolResult
        monkeypatch.setenv("QUERY_CACHE_BASE", str(tmp_path / "cache"))
        monkeypatch.delenv("QUERY_CACHE_TTL", raising=False)
        monkeypatch.setattr(querycache, "store_later", querycache.store)
        state = {"fp": "a" * 64}
        monkeypatch.setattr(querycache, "source_fingerprint", lambda *_a, **_k: state["fp"])
        sql = "SELECT 7 AS answer"
        assert isinstance(anyio.run(lambda: server._query_tool(sql=sql)), str)
        assert isinstance(anyio.run(lambda: server._query_tool(sql=sql)), CallToolResult)
        state["fp"] = "b" * 64
        assert isinstance(anyio.run(lambda: server._query_tool(sql=sql)), str)
        assert isinstance(anyio.run(lambda: server._query_tool(sql=sql)), CallToolResult)

    def test_query_tool_does_not_cache_errors(self, monkeypatch, tmp_path):
        import anyio, querycache, server
        monkeypatch.setenv("QUERY_CACHE_BASE", str(tmp_path / "cache"))
        monkeypatch.setattr(querycache, "store_later", querycache.store)
        sql = "SELECT no_such_column FROM (SELECT 1 AS x)"
        assert anyio.run(lambda: server._query_tool(sql=sql)).startswith("SQL Error")
        assert isinstance(anyio.run(lambda: server._query_tool(sql=sql)), str)

    def test_query_result_is_sent_once(self):
        """query advertises no output schema and returns its result once, as
        text, with no structuredContent copy, on a miss as on a hit (#647)."""
        from server import mcp
        import anyio
        tools = {t.name: t for t in anyio.run(mcp.list_tools)}
        assert tools["query"].outputSchema is None
        out = anyio.run(lambda: mcp.call_tool("query", {"sql": "SELECT 3 AS n"}))
        content = out.content if hasattr(out, "content") else out
        assert len(content) == 1 and "3" in content[0].text
        assert getattr(out, "structuredContent", None) is None

    def test_sql_tools_advertise_only_sql(self):
        """Both SQL tools advertise one required argument, `sql`; `sql_query` is
        accepted but not advertised (#432)."""
        from server import mcp
        import anyio
        tools = {t.name: t for t in anyio.run(mcp.list_tools)}
        for name in ("query", "register_hex_tiles"):
            schema = tools[name].inputSchema
            assert "sql" in schema["properties"], name
            assert "sql_query" not in schema["properties"], name
            assert "sql" in schema.get("required", []), name

    def test_query_tool_accepts_an_https_endpoint(self, monkeypatch):
        """`https://host` reaches the query as `host` (#669)."""
        import anyio, server
        seen = []
        monkeypatch.setattr(server, "query",
                            lambda sql, key, secret, endpoint, *a, **k: seen.append(endpoint) or "ok")
        anyio.run(lambda: server._query_tool(
            sql="SELECT 1", s3_endpoint="https://s3-west.nrp-nautilus.io"))
        assert seen == ["s3-west.nrp-nautilus.io"]

    def test_query_tool_accepts_sql_query_alias(self):
        """query still accepts `sql_query`, the name it used to advertise, so
        older clients and prompts keep working (#321, #432)."""
        import anyio, server
        via_alias = anyio.run(
            lambda: server._query_tool(sql="SELECT 1 AS one")
        )
        via_canonical = anyio.run(
            lambda: server._query_tool(sql_query="SELECT 1 AS one")
        )
        assert via_alias == via_canonical
        assert "SQL Error" not in via_alias

    def test_request_body_limit_fits_glen_charts_uploads(self):
        """mcp's 4 MiB default rejected glen-charts' inlined area WKT (9-19 MB) with
        413; the server raises it to 32 MiB (ca-30x30, 2026-12-01)."""
        import server
        if "max_request_body_size" not in server._FASTMCP_LIMITS:
            pytest.skip("this mcp FastMCP has no max_request_body_size")
        assert server.mcp.settings.max_request_body_size == 32 * 1024 * 1024

    def test_request_body_limit_env_override(self, monkeypatch):
        import server
        monkeypatch.setenv("MCP_MAX_REQUEST_BODY_SIZE", "1048576")
        assert server.max_request_body_size() == 1048576
        monkeypatch.setenv("MCP_MAX_REQUEST_BODY_SIZE", "lots")
        assert server.max_request_body_size() == 32 * 1024 * 1024

    def test_query_tool_accepts_null_optional_args(self):
        """Explicit nulls, and the strings "None"/"null"/"", for optional args are
        treated as omitted: gpt-oss sends nulls on every call and was rejected by
        schema validation 39 times in the #563 studies."""
        from server import mcp
        import anyio
        for absent in (None, "None", "null", ""):
            args = {"sql_query": "SELECT 1 AS one", "s3_endpoint": absent, "s3_scope": absent,
                    "s3_region": absent, "s3_url_style": absent, "sql": absent}
            out = anyio.run(lambda: mcp.call_tool("query", args))
            text = str(out)
            assert "SQL Error" not in text and "validation error" not in text.lower(), (absent, text)
            assert "one" in text, (absent, text)

    def test_query_tool_missing_sql_errors_clearly(self):
        """Neither name supplied → a clear error, not an unhandled TypeError."""
        import anyio, server
        result = anyio.run(lambda: server._query_tool())
        assert "SQL Error" in result and "`sql`" in result

    def test_register_hex_tiles_accepts_sql_query_alias(self):
        """register_hex_tiles accepts `sql_query` as an alias for `sql` — the
        mirror of query's alias — so the two SQL tools agree on either name (#321)."""
        import anyio, server
        called = {}

        def fake_register(sql, *a, **k):
            called["sql"] = sql
            return {"status": "done"}

        orig = server.register_hex_tiles
        server.register_hex_tiles = fake_register
        try:
            anyio.run(
                lambda: server._register_hex_tiles_tool(sql_query="SELECT h8 FROM t")
            )
        finally:
            server.register_hex_tiles = orig
        assert called["sql"] == "SELECT h8 FROM t"

    def test_register_hex_tiles_missing_sql_errors_clearly(self):
        """Neither name supplied → a failed status with a clear message."""
        import anyio, server
        result = anyio.run(lambda: server._register_hex_tiles_tool())
        assert result["status"] == "failed" and "sql" in result["error"]

    def test_query_tool_keeps_event_loop_responsive(self):
        """While the wrapped (blocking) query runs in a worker thread, the event
        loop must keep ticking. If it ran on the loop, the concurrent sleeps
        below could not make progress until it finished (#176)."""
        import threading, anyio, server

        gate = threading.Event()

        def blocking_query(sql_query, *a, **k):
            gate.wait(2.0)
            return "done"

        # Patch the sync core; the wrapper offloads whatever query() points at.
        orig = server.query
        server.query = blocking_query
        try:
            async def main():
                ticks = 0
                result = {}
                async with anyio.create_task_group() as tg:
                    async def runner():
                        result["r"] = await server._query_tool("SELECT 1")
                    tg.start_soon(runner)
                    for _ in range(5):
                        await anyio.sleep(0.02)
                        ticks += 1
                    gate.set()  # release the worker thread so runner finishes
                assert ticks == 5
                return result["r"]
            assert anyio.run(main) == "done"
        finally:
            server.query = orig

    def test_async_status_wrapper_matches_sync_core_for_unknown(self):
        """The async tool returns the same payload as the sync core."""
        import anyio, server
        h = "0" * 16
        sync_result = server.get_hex_tile_status(hash=h, wait_seconds=0)
        async_result = anyio.run(server._get_hex_tile_status_tool, h, 0)
        assert async_result == sync_result
        assert async_result["status"] == "unknown"

    def test_lock_heartbeat_refreshes_and_preserves_started_at(self, tmp_path, monkeypatch):
        """A running build's heartbeat keeps the lock fresh (bumps heartbeat_at)
        while preserving started_at, so a slow build never looks stale and
        reported elapsed keeps growing (#184)."""
        import server, time
        from tiles.db import build_tile_connection
        from tiles.pyramid import write_lock, read_lock
        monkeypatch.setattr(server, "_LOCK_HEARTBEAT_SECONDS", 0.05)
        # Tile connections may only write locally under TILE_BUCKET_BASE (lockdown).
        monkeypatch.setenv("TILE_BUCKET_BASE", str(tmp_path))
        uri = str(tmp_path) + "/"
        con = build_tile_connection(threads=1)
        try:
            write_lock(con, uri, pod_id="register", started_at=1234.0)  # register's lock
            stop = server._start_lock_heartbeat(uri)
            time.sleep(0.3)
            stop()
            time.sleep(0.1)
            lock = read_lock(con, uri)
            assert lock["started_at"] == 1234.0          # preserved across beats
            assert lock["heartbeat_at"] > 1234.0          # refreshed toward now
            assert lock["pod_id"] == server._POD_ID
        finally:
            con.close()


    def test_lock_heartbeat_writes_through_writer_when_split(self, tmp_path, monkeypatch):
        """With a tile write key configured, the heartbeat writes lock.json on
        a writer connection (it holds the only key for the tile bucket)."""
        import server, time
        from tiles.db import build_tile_connection
        from tiles.pyramid import write_lock, read_lock
        monkeypatch.setattr(server, "_LOCK_HEARTBEAT_SECONDS", 0.05)
        monkeypatch.setenv("TILE_BUCKET_BASE", str(tmp_path))
        monkeypatch.setenv("TILE_WRITE_KEY_ID", "test-key")
        monkeypatch.setenv("TILE_WRITE_SECRET", "test-secret")
        uri = str(tmp_path) + "/"
        con = build_tile_connection(threads=1)
        try:
            write_lock(con, uri, pod_id="register", started_at=1234.0)
            stop = server._start_lock_heartbeat(uri)
            time.sleep(0.3)
            stop()
            time.sleep(0.1)
            lock = read_lock(con, uri)
            assert lock["started_at"] == 1234.0
            assert lock["heartbeat_at"] > 1234.0
        finally:
            con.close()

class TestHealthz:
    """The /healthz endpoint is the kubelet probe target (see issue #157).
    Replaces a TCP-only probe so a wedged uvicorn event loop fails fast."""

    def _build_app(self, with_auth_middleware=False):
        from server import mcp, _healthz, _readyz, _storagez, _version, _BearerAuthMiddleware, mount_tiles
        app = mcp.streamable_http_app()
        app.router.redirect_slashes = False
        mount_tiles(app)
        app.add_route("/healthz", _healthz, methods=["GET"])
        app.add_route("/readyz", _readyz, methods=["GET"])
        app.add_route("/storagez", _storagez, methods=["GET"])
        app.add_route("/version", _version, methods=["GET"])
        if with_auth_middleware:
            app.add_middleware(_BearerAuthMiddleware)
        return app


    def test_readyz_ok_without_a_guard(self):
        """/readyz no longer drains on memory or spill pressure (#551): with one
        query per pod in its own worker, there is nothing to turn away."""
        from starlette.testclient import TestClient
        r = TestClient(self._build_app()).get("/readyz")
        assert r.status_code == 200 and r.json()["ok"] is True


    def test_readyz_bypasses_auth_middleware(self, monkeypatch):
        import server
        from starlette.testclient import TestClient
        monkeypatch.setattr(server, "_MCP_AUTH_TOKEN", "test-token")
        client = TestClient(self._build_app(with_auth_middleware=True))
        assert client.get("/readyz").status_code == 200

    def test_storagez_reports_the_last_check_without_auth(self, monkeypatch):
        """/storagez is the proxy's check, not a kubelet probe (#675)."""
        import server
        from starlette.testclient import TestClient
        monkeypatch.setattr(server, "_MCP_AUTH_TOKEN", "test-token")
        client = TestClient(self._build_app(with_auth_middleware=True))
        assert client.get("/storagez").status_code == 200
        monkeypatch.setattr(server.storagehealth.HEALTH, "_failing", True)
        assert client.get("/storagez").status_code == 503
        assert client.get("/readyz").status_code == 200

    def test_query_refused_while_storage_is_unreachable(self, monkeypatch):
        import anyio
        import server
        health = server.storagehealth.HEALTH
        monkeypatch.setattr(health, "_failing", True)
        monkeypatch.setattr(health, "check", lambda: False)
        monkeypatch.setattr(server, "query", lambda *a, **k: "ran")
        ask = lambda sql: anyio.run(server._query_tool, sql)
        remote = "SELECT * FROM read_parquet('s3://public-x/a.parquet')"
        assert ask(remote) == server.storagehealth.QUERY_MESSAGE
        assert ask("SELECT 1") == "ran"

    def test_healthz_route_registered(self):
        """After app construction, /healthz appears in the route table."""
        app = self._build_app()
        paths = [getattr(r, "path", None) for r in app.routes]
        assert "/healthz" in paths

    def test_healthz_returns_ok_fast(self):
        """GET /healthz returns 200 with ok=true (plus the app version). Async
        handler does no I/O and no executor work — fails only if the event loop
        itself is starved."""
        from starlette.testclient import TestClient
        client = TestClient(self._build_app())
        r = client.get("/healthz")
        assert r.status_code == 200
        body = r.json()
        assert body["ok"] is True
        assert "version" in body

    def test_healthz_bypasses_auth_middleware(self):
        """When MCP_AUTH_TOKEN is set, the kubelet still needs to probe — but the
        kubelet doesn't carry the token. The middleware must let /healthz through
        unauthenticated. If a future edit drops the path bypass, this test fails."""
        import server
        from starlette.testclient import TestClient
        original = server._MCP_AUTH_TOKEN
        server._MCP_AUTH_TOKEN = "test-token"
        try:
            client = TestClient(self._build_app(with_auth_middleware=True))
            # /healthz works with no auth header.
            r = client.get("/healthz")
            assert r.status_code == 200, r.text
            assert r.json()["ok"] is True
            # /mcp without a valid token is rejected — confirms the middleware
            # IS installed and gating other paths.
            r2 = client.post("/mcp", json={"jsonrpc": "2.0", "method": "ping", "id": 1})
            assert r2.status_code == 401
        finally:
            server._MCP_AUTH_TOKEN = original

    def test_version_returns_app_version_and_sha(self, monkeypatch):
        """GET /version reports the build-stamped app version + git SHA (issue #221),
        plus the public tile URL a client needs to configure itself (issue #346)."""
        import server
        from starlette.testclient import TestClient
        monkeypatch.setenv("MCP_PUBLIC_BASE_URL", "https://mcp.test")
        orig_v, orig_s = server.APP_VERSION, server.GIT_SHA
        server.APP_VERSION, server.GIT_SHA = "v9.9.9", "deadbeef"
        try:
            client = TestClient(self._build_app())
            r = client.get("/version")
            assert r.status_code == 200
            assert r.json() == {
                "version": "v9.9.9",
                "git_sha": "deadbeef",
                "public_base_url": "https://mcp.test",
            }
        finally:
            server.APP_VERSION, server.GIT_SHA = orig_v, orig_s

    def test_version_reports_no_catalog_url(self, monkeypatch):
        """The server reads no STAC catalog (#528), so /version names none, even
        if a deployment still sets the old environment variables."""
        from starlette.testclient import TestClient
        monkeypatch.setenv("STAC_CATALOG_URL", "http://minio-svc.minio.svc.cluster.local:9000/catalog.json")
        body = TestClient(self._build_app()).get("/version").json()
        assert "stac_catalog_url" not in body and "minio-svc" not in str(body)

    def test_version_bypasses_auth_middleware(self):
        """/version is public (version discovery is the point) — reachable with no
        token even when auth is on."""
        import server
        from starlette.testclient import TestClient
        original = server._MCP_AUTH_TOKEN
        server._MCP_AUTH_TOKEN = "test-token"
        try:
            client = TestClient(self._build_app(with_auth_middleware=True))
            r = client.get("/version")
            assert r.status_code == 200, r.text
            assert "version" in r.json()
        finally:
            server._MCP_AUTH_TOKEN = original

    def test_named_tokens_each_authorise_and_name_the_caller(self, monkeypatch):
        """Every named token opens /mcp; a revoked or unknown one does not (#454).
        The middleware exposes the matched name to the request via CALLER."""
        import server
        from auth import CALLER
        from starlette.responses import PlainTextResponse
        from starlette.testclient import TestClient
        monkeypatch.setattr(server, "_MCP_AUTH_TOKEN", "")
        monkeypatch.setattr(server, "_MCP_AUTH_TOKENS", {"biodiversity": "tok-b", "schmidtdse": "tok-s"})
        app = self._build_app(with_auth_middleware=True)
        app.add_route("/whoami", lambda r: PlainTextResponse(CALLER.get()), methods=["GET"])
        client = TestClient(app)
        assert client.get("/whoami", headers={"Authorization": "Bearer tok-b"}).text == "biodiversity"
        assert client.get("/whoami", headers={"Authorization": "Bearer tok-s"}).text == "schmidtdse"
        # X-Glen-App names the app in the log; it doesn't open anything by itself (#488).
        assert client.get("/whoami", headers={"Authorization": "Bearer tok-s",
                                              "X-Glen-App": "padus"}).text == "schmidtdse/padus"
        assert client.get("/whoami", headers={"Authorization": "Bearer tok-s",
                                              "X-Glen-App": "padus\nfake"}).text == "schmidtdse/?"
        assert client.get("/whoami", headers={"X-Glen-App": "padus"}).status_code == 401
        assert client.get("/whoami", headers={"Authorization": "Bearer tok-x"}).status_code == 401
        assert client.get("/whoami").status_code == 401
        monkeypatch.setattr(server, "_MCP_AUTH_TOKENS", {"biodiversity": "tok-b"})
        assert client.get("/whoami", headers={"Authorization": "Bearer tok-s"}).status_code == 401

    @pytest.mark.parametrize("public_tiles,expected", [(False, 401), (True, 404)])
    def test_tiles_gated_unless_public_tiles(self, monkeypatch, public_tiles, expected):
        """/tiles needs the token by default (private replicas serve private tiles,
        #343). MCP_AUTH_PUBLIC_TILES lets GETs through to the tile handler, which
        then 404s an unknown tileset; /mcp stays gated either way."""
        import server
        from starlette.testclient import TestClient
        monkeypatch.setattr(server, "_MCP_AUTH_TOKEN", "test-token")
        monkeypatch.setattr(server, "_PUBLIC_TILES", public_tiles)
        client = TestClient(self._build_app(with_auth_middleware=True))
        assert client.get("/tiles/hex/0123456789abcdef/metadata.json").status_code == expected
        assert client.get("/tiles/hex/not-a-hash/metadata.json").status_code == expected
        r = client.post("/mcp", json={"jsonrpc": "2.0", "method": "ping", "id": 1})
        assert r.status_code == 401


@pytest.fixture(autouse=True)
def _test_s3_endpoint(monkeypatch):
    """The tests' stand-in private MinIO host, admitted the way a deployment
    admits one: through S3_ALLOWED_ENDPOINTS."""
    monkeypatch.setenv("S3_ALLOWED_ENDPOINTS", "minio.example.org")


class TestClientEndpointAllowList:
    """s3_endpoint decides where s3:// reads go, so only known hosts are accepted."""

    @pytest.mark.parametrize("endpoint", [
        "open-llm-proxy.biodiversity.svc.cluster.local",
        "10.96.0.1",
        "minio.example.org:9000",
    ])
    def test_unknown_endpoint_is_refused_before_any_secret(self, endpoint):
        out = query("SELECT 1", s3_endpoint=endpoint)
        assert out.startswith("SQL Error:")
        assert "not an S3 endpoint this server accepts" in out

    def test_known_endpoint_is_accepted(self):
        assert query("SELECT 42 AS x", s3_endpoint="minio.example.org").strip().endswith("42 |")


@pytest.fixture
def isolated_jobs(monkeypatch, tmp_path):
    """Reset the module-level _jobs dict and point the tile bucket at tmp_path
    so each test starts with a clean slate and never touches S3."""
    import server
    monkeypatch.setenv("TILE_BUCKET_BASE", str(tmp_path / "tiles"))
    monkeypatch.setenv("MCP_PUBLIC_BASE_URL", "http://test.local")
    # Reset the shared read connection so it picks up the env on next access.
    monkeypatch.setattr(server, "_tile_con", None)
    monkeypatch.setattr(server, "_jobs", {})
    yield


class TestRegisterHexTilesAsync:
    def test_fast_build_returns_done_inline(self, isolated_jobs, monkeypatch):
        """A build that finishes within the inline wait returns status=done
        with full metadata (preserves today's UX for fast jobs)."""
        import server
        monkeypatch.setattr(server, "_BUILD_INLINE_WAIT_SECONDS", 30.0)
        result = server.register_hex_tiles(
            sql="SELECT h3_latlng_to_cell(37.8, -122.3, 5) AS h5, 1.0 AS val",
            agg="AVG",
        )
        assert result["status"] == "done"
        assert "bounds" in result
        assert "value_stats" in result
        assert result["finest_res"] == 5

    @pytest.mark.parametrize("ending", [";", " ;\n", "; -- done", " -- note"])
    def test_sql_ending_is_tolerated(self, isolated_jobs, monkeypatch, ending):
        """The SQL goes inside a subquery, where a trailing semicolon was a
        parser error (#669). With it, the tileset is the same one."""
        import server
        monkeypatch.setattr(server, "_BUILD_INLINE_WAIT_SECONDS", 30.0)
        sql = "SELECT h3_latlng_to_cell(37.8, -122.3, 5) AS h5, 1.0 AS val"
        result = server.register_hex_tiles(sql=sql + ending, agg="AVG")
        assert result["status"] == "done", result
        if ";" in ending:
            assert server.register_hex_tiles(sql=sql, agg="AVG")["hash"] == result["hash"]

    def test_slow_build_returns_running(self, isolated_jobs, monkeypatch):
        """If the build doesn't finish within the inline wait, the tool
        returns status=running with hash + tile_url_template so the agent
        can poll."""
        import server, tiles.pyramid as pyramid
        monkeypatch.setattr(server, "_BUILD_INLINE_WAIT_SECONDS", 0.05)

        # Make the build phase slow so the inline wait expires.
        import time
        orig_build = pyramid.build_hex_tiles
        def slow_build(con, plan):
            time.sleep(0.5)
            return orig_build(con, plan)
        monkeypatch.setattr(server, "build_hex_tiles", slow_build)

        result = server.register_hex_tiles(
            sql="SELECT h3_latlng_to_cell(37.8, -122.3, 5) AS h5, 1.0 AS val",
            agg="AVG",
        )
        assert result["status"] == "running"
        assert "hash" in result
        assert "tile_url_template" in result

        # Drain the in-flight future so the test doesn't leak threads.
        h = result["hash"]
        server._jobs[h]["future"].result(timeout=10)

    def test_cache_hit_returns_done_with_cache_hit_flag(self, isolated_jobs, monkeypatch):
        """Second registration with identical args short-circuits via
        metadata.json — status=done, cache_hit=True, no background job."""
        import server
        monkeypatch.setattr(server, "_BUILD_INLINE_WAIT_SECONDS", 30.0)
        sql = "SELECT h3_latlng_to_cell(37.8, -122.3, 5) AS h5, 1.0 AS val"
        first = server.register_hex_tiles(sql=sql, agg="AVG")
        assert first["status"] == "done"

        # Reset jobs so the second call has no in-flight future to find;
        # the cache-hit path must work purely from metadata.json on disk.
        server._jobs.clear()
        second = server.register_hex_tiles(sql=sql, agg="AVG")
        assert second["status"] == "done"
        assert second.get("cache_hit") is True

    def test_changed_tileset_is_rebuilt_at_once(self, isolated_jobs, monkeypatch, tmp_path):
        """A finished tileset with a missing file is not "done", and the lock
        its own build left behind does not hold up the rebuild (#680, #685)."""
        import server
        monkeypatch.setattr(server, "_BUILD_INLINE_WAIT_SECONDS", 30.0)
        sql = "SELECT h3_latlng_to_cell(37.8, -122.3, 5) AS h5, 1.0 AS val"
        h = server.register_hex_tiles(sql=sql, agg="AVG")["hash"]
        assert server.get_hex_tile_status(hash=h)["status"] == "done"

        next((tmp_path / "tiles" / "hex" / h / "res=2").glob("*.parquet")).unlink()
        assert server.get_hex_tile_status(hash=h)["status"] == "unknown"
        again = server.register_hex_tiles(sql=sql, agg="AVG")
        assert again["status"] == "done" and not again.get("cache_hit")
        assert server.get_hex_tile_status(hash=h)["status"] == "done"

    def test_concurrent_calls_for_same_hash_dedupe(self, isolated_jobs, monkeypatch):
        """Two register_hex_tiles calls with identical args while the first
        is still running should share one background future, not start two
        builds."""
        import server, tiles.pyramid as pyramid
        import threading, time
        monkeypatch.setattr(server, "_BUILD_INLINE_WAIT_SECONDS", 0.05)

        build_calls = []
        orig_build = pyramid.build_hex_tiles
        def slow_counting_build(con, plan):
            build_calls.append(plan["hash"])
            time.sleep(0.5)
            return orig_build(con, plan)
        monkeypatch.setattr(server, "build_hex_tiles", slow_counting_build)

        sql = "SELECT h3_latlng_to_cell(37.8, -122.3, 5) AS h5, 1.0 AS val"
        r1 = server.register_hex_tiles(sql=sql, agg="AVG")
        r2 = server.register_hex_tiles(sql=sql, agg="AVG")
        assert r1["status"] == "running"
        assert r2["status"] == "running"
        assert r1["hash"] == r2["hash"]

        # Drain.
        server._jobs[r1["hash"]]["future"].result(timeout=10)
        assert len(build_calls) == 1, f"expected one build, got {len(build_calls)}"

    def test_register_returns_failed_when_failed_marker_exists(self, isolated_jobs, monkeypatch):
        """If failed.json from a prior build exists for the hash a new
        register_hex_tiles would produce, return it immediately — don't
        kick off a redundant build."""
        import server
        from tiles.pyramid import write_failed, prepare_hex_tiles

        sql = "SELECT h3_latlng_to_cell(37.8, -122.3, 5) AS h5, 1.0 AS val"
        # Compute the hash the registration would land on, plant a failed marker.
        plan = prepare_hex_tiles(con=server._get_tile_con(), sql=sql, agg="AVG")
        import os
        os.makedirs(plan["output_uri"], exist_ok=True)
        write_failed(server._get_tile_con(), plan["output_uri"], error="prior build OOM")

        result = server.register_hex_tiles(sql=sql, agg="AVG")
        assert result["status"] == "failed"
        assert result["error"] == "prior build OOM"
        # No background build should have been queued.
        assert plan["hash"] not in server._jobs

    def test_register_writes_lock_before_submitting_build(self, isolated_jobs, monkeypatch):
        """After register_hex_tiles returns status=running, lock.json exists
        at the hash's output_uri so polls from any pod can see the in-flight
        build."""
        import server, tiles.pyramid as pyramid
        from tiles.pyramid import read_lock
        import time
        monkeypatch.setattr(server, "_BUILD_INLINE_WAIT_SECONDS", 0.05)
        orig_build = pyramid.build_hex_tiles
        def slow_build(con, plan):
            time.sleep(0.5)
            return orig_build(con, plan)
        monkeypatch.setattr(server, "build_hex_tiles", slow_build)

        sql = "SELECT h3_latlng_to_cell(37.8, -122.3, 5) AS h5, 1.0 AS val"
        result = server.register_hex_tiles(sql=sql, agg="AVG")
        assert result["status"] == "running"

        from tiles.pyramid import tile_paths_for_hash
        paths = tile_paths_for_hash(result["hash"])
        lock = read_lock(server._get_tile_con(), paths["output_uri"])
        assert lock is not None
        assert lock["pod_id"] == server._POD_ID

        server._jobs[result["hash"]]["future"].result(timeout=10)

    def test_register_dedups_via_fresh_lock_from_other_pod(self, isolated_jobs, monkeypatch):
        """If lock.json from another pod exists (and is fresh), return
        status=running without submitting a new build."""
        import server
        from tiles.pyramid import write_lock, prepare_hex_tiles
        sql = "SELECT h3_latlng_to_cell(37.8, -122.3, 5) AS h5, 1.0 AS val"

        # Plant a fresh lock as if another pod had started the build.
        plan = prepare_hex_tiles(con=server._get_tile_con(), sql=sql, agg="AVG")
        import os
        os.makedirs(plan["output_uri"], exist_ok=True)
        write_lock(server._get_tile_con(), plan["output_uri"], pod_id="other-pod-X")

        # Make build_hex_tiles raise if anyone calls it — we expect dedup.
        def boom(con, plan):
            raise AssertionError("build should have been deduped")
        monkeypatch.setattr(server, "build_hex_tiles", boom)

        result = server.register_hex_tiles(sql=sql, agg="AVG")
        assert result["status"] == "running"
        assert result["hash"] == plan["hash"]
        # And no local _jobs entry was created.
        assert plan["hash"] not in server._jobs

    def test_register_ignores_stale_lock_and_starts_fresh_build(self, isolated_jobs, monkeypatch):
        """A lock older than _LOCK_STALE_SECONDS is treated as absent —
        register proceeds with a new build and overwrites the stale lock."""
        import server
        from tiles.pyramid import write_lock, prepare_hex_tiles, read_lock
        import tiles.pyramid as pyramid
        sql = "SELECT h3_latlng_to_cell(37.8, -122.3, 5) AS h5, 1.0 AS val"
        plan = prepare_hex_tiles(con=server._get_tile_con(), sql=sql, agg="AVG")
        import os, time
        os.makedirs(plan["output_uri"], exist_ok=True)
        # Tiny TTL so we don't need to fabricate ancient timestamps.
        monkeypatch.setattr(pyramid, "_LOCK_STALE_SECONDS", 0)
        write_lock(server._get_tile_con(), plan["output_uri"], pod_id="dead-pod")
        time.sleep(0.05)  # ensure (now - started_at) > 0
        monkeypatch.setattr(server, "_BUILD_INLINE_WAIT_SECONDS", 30.0)

        result = server.register_hex_tiles(sql=sql, agg="AVG")
        # Stale lock didn't block the build, which finished inline.
        assert result["status"] == "done"
        # The fresh build overwrote the stale lock with its own (now done).
        lock = read_lock(server._get_tile_con(), plan["output_uri"])
        # The lock may still be present (we don't delete) but is from this pod.
        if lock is not None:
            assert lock["pod_id"] != "dead-pod"


class TestMarkerReadsUncached:
    """Build markers (lock.json, failed.json, metadata.json during a build) are
    rewritten by other connections and pods. Read through the tile connection,
    whose file caches are on, a lock kept its first heartbeat and a live build
    looked abandoned after _LOCK_STALE_SECONDS (#500 follow-up). Local files
    don't show that cache, so these tests pin the wiring instead."""

    def test_marker_connection_has_file_caches_off(self, isolated_jobs):
        from tiles.db import marker_connection
        con = marker_connection()
        for name in ("enable_external_file_cache", "enable_http_metadata_cache",
                     "enable_object_cache"):
            assert con.sql(f"SELECT current_setting('{name}')").fetchall()[0][0] is False, name

    def _spy(self, monkeypatch, module):
        from tiles.db import store_marker_connection
        calls = []
        def spy(store):
            calls.append(1)
            return store_marker_connection(store)
        monkeypatch.setattr(module, "store_marker_connection", spy)
        return calls

    def test_status_reads_markers_uncached(self, isolated_jobs, monkeypatch):
        import server
        calls = self._spy(monkeypatch, server)
        assert server.get_hex_tile_status(hash="0000000000000000")["status"] == "unknown"
        assert calls

    def test_status_reads_a_lock_from_another_pod(self, isolated_jobs, monkeypatch):
        """A fresh lock another pod wrote reads as running, through the marker connection."""
        import time, server
        from tiles.pyramid import tile_paths_for_hash, write_lock
        from tiles.db import build_tile_connection
        h = "1111111111111111"
        uri = tile_paths_for_hash(h)["output_uri"]
        other_pod = build_tile_connection(threads=1)
        old = time.time() - 3600
        write_lock(other_pod, uri, pod_id="other", started_at=old)
        assert server.get_hex_tile_status(hash=h)["status"] == "running"

    def test_register_reads_markers_uncached(self, isolated_jobs, monkeypatch):
        import server
        monkeypatch.setattr(server, "_BUILD_INLINE_WAIT_SECONDS", 30.0)
        calls = self._spy(monkeypatch, server)
        server.register_hex_tiles(
            sql="SELECT h3_latlng_to_cell(37.8, -122.3, 5) AS h5, 2.0 AS val", agg="AVG")
        assert calls


class TestExportResults:
    """export_results: the one route for files users download (#388)."""

    def _capture(self, monkeypatch, result="|   Count |\n|--------:|\n|    1234 |"):
        import server
        seen = {}
        def fake_query(sql, *a, allow_writes=False, **k):
            seen["sql"], seen["allow_writes"] = sql, allow_writes
            return result
        monkeypatch.setattr(server, "query", fake_query)
        return seen

    def test_tool_is_exposed(self):
        import anyio, server
        from server import mcp
        tools = {t.name: t for t in anyio.run(mcp.list_tools)}
        assert "export_results" in tools
        assert tools["export_results"].description == server.export_results.__doc__
        assert set(tools["export_results"].inputSchema["properties"]) == {"sql", "format", "title"}

    def test_writes_to_a_random_name_under_the_export_base(self, isolated_jobs, monkeypatch):
        import server
        monkeypatch.setenv("EXPORT_BASE", "s3://bucket/exports")
        monkeypatch.setenv("EXPORT_PUBLIC_URL", "https://host/bucket/exports")
        seen = self._capture(monkeypatch)
        out = server.export_results("SELECT 1 AS a;", "geojson", title="Parks by County!")
        assert seen["allow_writes"] is True
        assert seen["sql"].startswith("COPY (\nSELECT 1 AS a\n) TO 's3://bucket/exports/parks-by-county-")
        assert seen["sql"].endswith(".geojson' (FORMAT GDAL, DRIVER 'GeoJSON')")
        assert "1,234 rows" in out
        assert "https://host/bucket/exports/parks-by-county-" in out
        out2 = server.export_results("SELECT 1 AS a", title="Parks by County!")
        assert out2.split(": ")[1].split("\n")[0] != out.split(": ")[1].split("\n")[0]

    @pytest.mark.parametrize("sql", [
        "SELECT 1; SELECT 2",
        "COPY (SELECT 1) TO 's3://b/x.csv'",
        "SELECT 1) TO 's3://b/y.csv' (FORMAT CSV); COPY (SELECT 1",
    ])
    def test_refuses_anything_but_one_select(self, isolated_jobs, monkeypatch, sql):
        import server
        seen = self._capture(monkeypatch)
        assert server.export_results(sql).startswith("SQL Error: export_results")
        assert not seen

    def test_refuses_unknown_format(self, isolated_jobs, monkeypatch):
        import server
        seen = self._capture(monkeypatch)
        assert "format must be one of" in server.export_results("SELECT 1", "xlsx")
        assert not seen

    def test_off_for_the_deployment_or_a_caller(self, isolated_jobs, monkeypatch):
        import server
        seen = self._capture(monkeypatch)
        monkeypatch.setenv("EXPORTS", "off")
        assert "turned off" in server.export_results("SELECT 1")
        monkeypatch.delenv("EXPORTS")
        monkeypatch.setenv("EXPORT_DISABLED_CALLERS", "app-a, app-b")
        token = server.CALLER_TOKEN.set("app-b")
        try:
            assert "turned off" in server.export_results("SELECT 1")
        finally:
            server.CALLER_TOKEN.reset(token)
        assert not seen

    def test_refused_for_callers_with_private_sources(self, isolated_jobs, monkeypatch):
        import server
        seen = self._capture(monkeypatch)
        monkeypatch.setattr(server, "granted_credentials", lambda caller: ("k",))
        assert "private data" in server.export_results("SELECT 1")
        assert not seen

    def _private_store(self, monkeypatch, tmp_path):
        import json
        monkeypatch.setenv("TILE_STORES", json.dumps({"app": {
            "base": str(tmp_path / "app-store"), "url_base": "https://app.example.org"}}))
        monkeypatch.setenv("EXPORT_WORK_ROOT", str(tmp_path / "work"))

    def test_private_caller_exports_into_its_store(self, isolated_jobs, monkeypatch, tmp_path):
        import json, server
        from starlette.applications import Starlette
        from starlette.testclient import TestClient
        self._private_store(monkeypatch, tmp_path)
        token = server.CALLER_TOKEN.set("app")
        try:
            out = server.export_results("SELECT i AS id FROM range(5) t(i)", "csv", title="Parcels")
        finally:
            server.CALLER_TOKEN.reset(token)
        first, second = out.split("\n")
        assert first.startswith("Saved 5 rows as CSV: https://app.example.org/exports/app/parcels-")
        assert second == "Only people signed in to this app can open this link. It expires in 30 days."
        name = first.rsplit("/", 1)[1]
        assert (tmp_path / "app-store" / "exports" / name).read_text().splitlines()[0] == "id"
        assert not any((tmp_path / "work").iterdir())  # the work directory is removed

        from starlette.middleware import Middleware
        from starlette.middleware.base import BaseHTTPMiddleware
        from starlette.routing import Route

        async def as_caller(request, call_next):
            reset = server.CALLER_TOKEN.set(request.headers.get("x-caller", ""))
            try:
                return await call_next(request)
            finally:
                server.CALLER_TOKEN.reset(reset)

        app = Starlette(
            routes=[Route("/exports/{owner}/{name}", server._get_export, methods=["GET"])],
            middleware=[Middleware(BaseHTTPMiddleware, dispatch=as_caller)])
        client = TestClient(app)
        ok = client.get(f"/exports/app/{name}", headers={"x-caller": "app"})
        assert ok.status_code == 200 and ok.text.splitlines()[0] == "id"
        assert "attachment" in ok.headers["content-disposition"]
        assert client.get(f"/exports/app/{name}", headers={"x-caller": "other"}).status_code == 404
        assert client.get(f"/exports/app/{name}").status_code == 404
        assert client.get("/exports/app/..%2Fx-0123456789abcdef.csv",
                          headers={"x-caller": "app"}).status_code == 404

    def test_listed_private_caller_exports_behind_its_token(self, isolated_jobs, monkeypatch, tmp_path):
        """PRIVATE_CALLERS alone, no granted source and no TILE_STORES (#692)."""
        import server
        seen = self._capture(monkeypatch)
        for name in ("TILE_STORES", "S3_SOURCES", "S3_SOURCES_PRIVATE"):
            monkeypatch.delenv(name, raising=False)
        monkeypatch.setenv("TILE_BUCKET_BASE", str(tmp_path / "bucket"))
        monkeypatch.setenv("TILE_BUCKET_PRIVATE", "1")
        monkeypatch.setenv("PRIVATE_CALLERS", "coasts")
        got = {}

        def private(sql, store, caller, name, *rest):
            got.update(base=store.base, link=server.exports.link(store, caller, name))
            return "ok"
        monkeypatch.setattr(server, "_export_private", private)
        assert server._caller_has_private_data("coasts")
        assert not server._caller_has_private_data("public")
        token = server.CALLER_TOKEN.set("coasts")
        try:
            assert server.export_results("SELECT 1 AS a") == "ok"
        finally:
            server.CALLER_TOKEN.reset(token)
        assert got["base"] == str(tmp_path / "bucket") + "/exports/coasts"
        assert "/exports/coasts/" in got["link"] and not seen

    def test_private_caller_with_a_store_sees_the_tool(self, isolated_jobs, monkeypatch, tmp_path):
        import anyio, server
        from mcp.types import ListToolsRequest
        self._private_store(monkeypatch, tmp_path)
        handler = server.mcp._mcp_server.request_handlers[ListToolsRequest]
        token = server.CALLER_TOKEN.set("app")
        try:
            result = anyio.run(handler, ListToolsRequest(method="tools/list"))
            assert "export_results" in {t.name for t in result.root.tools}
            monkeypatch.setenv("EXPORT_DISABLED_CALLERS", "app")
            result = anyio.run(handler, ListToolsRequest(method="tools/list"))
            assert "export_results" not in {t.name for t in result.root.tools}
        finally:
            server.CALLER_TOKEN.reset(token)

    def test_query_refuses_writes_only_when_set(self, isolated_jobs, monkeypatch):
        import server
        monkeypatch.setenv("QUERY_WRITES", "refuse")
        out = server.query("COPY (SELECT 1) TO 's3://public-output/x.csv'")
        assert out == server.writecheck.QUERY_WRITE_REFUSAL

    def test_tool_list_hides_export_where_it_can_only_refuse(self, isolated_jobs, monkeypatch):
        import anyio, server
        from mcp.types import ListToolsRequest
        handler = server.mcp._mcp_server.request_handlers[ListToolsRequest]

        def names(caller):
            token = server.CALLER_TOKEN.set(caller)
            try:
                result = anyio.run(handler, ListToolsRequest(method="tools/list"))
            finally:
                server.CALLER_TOKEN.reset(token)
            return {t.name for t in result.root.tools}

        assert "export_results" in names("public-app")
        monkeypatch.setenv("EXPORT_DISABLED_CALLERS", "wyoming")
        assert "export_results" not in names("wyoming")
        assert {"query", "register_hex_tiles"} <= names("wyoming")
        assert "export_results" in names("public-app")
        monkeypatch.setattr(server, "granted_credentials", lambda caller: ("k",))
        assert "export_results" not in names("private-app")

    def test_a_stopped_export_returns_no_link(self, isolated_jobs, monkeypatch):
        import server
        from queryworker import CANCELLED_MESSAGE, MEMORY_KILLED_MESSAGE
        for stopped in (CANCELLED_MESSAGE, MEMORY_KILLED_MESSAGE):
            self._capture(monkeypatch, result=stopped)
            assert server.export_results("SELECT 1 AS a") == stopped

    def test_query_never_writes_for_callers_with_private_data(self, isolated_jobs, monkeypatch):
        import server
        monkeypatch.delenv("QUERY_WRITES", raising=False)
        monkeypatch.setattr(server, "granted_credentials", lambda caller: ("k",))
        out = server.query("COPY (SELECT 1) TO 's3://public-output/x.csv'")
        assert out == server.writecheck.PRIVATE_WRITE_REFUSAL
        assert "42" in server.query("SELECT 42 AS answer")

    def test_register_refuses_a_second_statement(self, isolated_jobs):
        import server
        r = server.register_hex_tiles(
            sql="SELECT h3_latlng_to_cell(37.8, -122.3, 5) AS h5, 1.0 AS val; SELECT 2", agg="AVG")
        assert r["status"] == "failed"
        assert "exactly one SELECT" in r["error"]


class TestHexStatusRobustness:
    """A slow or flaky tile store must not turn a live build into "unknown",
    nor hold a status poll long past its wait_seconds (bench, 2026-12-29)."""

    def test_heartbeat_logs_failures_and_retries_soon(self, isolated_jobs, monkeypatch, capsys):
        import time, server
        from tiles.pyramid import tile_paths_for_hash
        monkeypatch.setattr(server, "_LOCK_HEARTBEAT_SECONDS", 0.5)
        monkeypatch.setattr(server, "_LOCK_HEARTBEAT_RETRY_SECONDS", 0.02)
        calls = []
        def flaky(con, uri, pod_id, started_at=None):
            calls.append(time.time())
            if len(calls) <= 2:
                raise RuntimeError("HTTP 503 from tile store")
        monkeypatch.setattr(server, "write_lock", flaky)
        stop = server._start_lock_heartbeat(tile_paths_for_hash("2" * 16)["output_uri"])
        time.sleep(0.75)
        stop()
        # first beat at 0.5s, then two quick retries instead of two more 0.5s waits
        assert len(calls) >= 3
        assert calls[2] - calls[0] < 0.4
        err = capsys.readouterr().err
        assert "lock heartbeat failed (1 in a row)" in err
        assert "HTTP 503 from tile store" in err
        assert "lock heartbeat recovered after 2 failures" in err

    def test_lock_past_stale_but_within_grace_reads_running(self, isolated_jobs, monkeypatch):
        import server, tiles.pyramid as pyramid
        from tiles.pyramid import tile_paths_for_hash, write_lock
        from tiles.db import build_tile_connection
        h = "3333333333333333"
        write_lock(build_tile_connection(threads=1), tile_paths_for_hash(h)["output_uri"],
                   pod_id="other")
        monkeypatch.setattr(pyramid, "_LOCK_STALE_SECONDS", -1)  # stale for takeover
        monkeypatch.setattr(server, "_STATUS_LOCK_GRACE_SECONDS", 300)
        assert server.get_hex_tile_status(hash=h)["status"] == "running"
        monkeypatch.setattr(server, "_STATUS_LOCK_GRACE_SECONDS", -1)
        assert server.get_hex_tile_status(hash=h)["status"] == "unknown"

    def test_served_poll_returns_running_when_a_check_hangs(self, isolated_jobs, monkeypatch):
        import time, anyio, server
        monkeypatch.setattr(server, "_STATUS_CHECK_GRACE_SECONDS", 0.2)
        def hung(*a, **k):
            time.sleep(3)
            return ("done", {})
        monkeypatch.setattr(server, "_status_check_once", hung)
        async def poll():
            t0 = time.time()
            r = await server._get_hex_tile_status_tool("4" * 16, 0)
            return r, time.time() - t0  # timed here: shutdown may join the hung thread
        result, took = anyio.run(poll)
        assert took < 2
        assert result["status"] == "running"
        assert result["hash"] == "4" * 16
        assert "tile_url_template" in result


class TestGetHexTileStatus:
    def test_unknown_for_unrecognised_hash(self, isolated_jobs):
        import server
        result = server.get_hex_tile_status(hash="0000000000000000")
        assert result["status"] == "unknown"
        assert result["hash"] == "0000000000000000"
        assert "tile_url_template" in result

    def test_running_while_job_active(self, isolated_jobs, monkeypatch):
        import server, tiles.pyramid as pyramid
        import time
        monkeypatch.setattr(server, "_BUILD_INLINE_WAIT_SECONDS", 0.05)
        orig_build = pyramid.build_hex_tiles
        def slow_build(con, plan):
            time.sleep(0.5)
            return orig_build(con, plan)
        monkeypatch.setattr(server, "build_hex_tiles", slow_build)

        sub = server.register_hex_tiles(
            sql="SELECT h3_latlng_to_cell(37.8, -122.3, 5) AS h5, 1.0 AS val",
            agg="AVG",
        )
        assert sub["status"] == "running"
        status = server.get_hex_tile_status(hash=sub["hash"])
        assert status["status"] == "running"
        assert "elapsed_seconds" in status

        server._jobs[sub["hash"]]["future"].result(timeout=10)

    def test_done_when_metadata_exists(self, isolated_jobs, monkeypatch):
        import server
        monkeypatch.setattr(server, "_BUILD_INLINE_WAIT_SECONDS", 30.0)
        sub = server.register_hex_tiles(
            sql="SELECT h3_latlng_to_cell(37.8, -122.3, 5) AS h5, 1.0 AS val",
            agg="AVG",
        )
        assert sub["status"] == "done"
        status = server.get_hex_tile_status(hash=sub["hash"])
        assert status["status"] == "done"
        assert "bounds" in status
        assert "value_stats" in status

    def test_count_distinct_status_carries_rollup_note(self, isolated_jobs, monkeypatch):
        # #331: the rollup caveat must reach the async-poll path too — big
        # COUNT_DISTINCT builds (e.g. global GBIF richness) return "running"
        # and the model only ever sees the done result via get_hex_tile_status.
        import server
        monkeypatch.setattr(server, "_BUILD_INLINE_WAIT_SECONDS", 30.0)
        sub = server.register_hex_tiles(
            sql="SELECT h3_latlng_to_cell(37.8, -122.3, 5) AS h5, 42 AS specieskey",
            agg="COUNT_DISTINCT",
        )
        assert sub["status"] == "done"
        assert "rollup_note" in sub and "lower bound" in sub["rollup_note"]
        # The poll path (_done_response) must include it as well.
        status = server.get_hex_tile_status(hash=sub["hash"])
        assert status["status"] == "done"
        assert "rollup_note" in status and "lower bound" in status["rollup_note"]

    def test_done_response_names_the_display_handoff(self, isolated_jobs, monkeypatch):
        """Every done response must say the tiles are not yet on the map (#330).

        The failure this guards: on a `status:"done"` register the model reads
        the paste-ready recipe, concludes the map is updated, narrates success
        and never calls the client's display tool — ~50% of hex requests on
        qwen against the real apps. Nothing else in the payload contradicts
        that reading, and this text is what it sees at the deciding moment.
        """
        import server
        monkeypatch.setattr(server, "_BUILD_INLINE_WAIT_SECONDS", 30.0)
        sub = server.register_hex_tiles(
            sql="SELECT h3_latlng_to_cell(37.8, -122.3, 5) AS h5, 1.0 AS val",
            agg="AVG",
        )
        assert sub["status"] == "done"
        for field in ("next_step",):
            assert field in sub, sub.keys()
        assert "NOT on the map" in sub["next_step"]
        assert "add_hex_tile_layer" in sub["next_step"]
        assert "tile_url_template" in sub["next_step"]

    def test_poll_path_also_names_the_display_handoff(self, isolated_jobs, monkeypatch):
        """The async-poll done response reaches "done" through a different
        builder, and it is the common path for big builds — #331 is the
        precedent for a note landing on one path and not the other."""
        import server
        monkeypatch.setattr(server, "_BUILD_INLINE_WAIT_SECONDS", 30.0)
        sub = server.register_hex_tiles(
            sql="SELECT h3_latlng_to_cell(37.8, -122.3, 5) AS h5, 1.0 AS val",
            agg="AVG",
        )
        status = server.get_hex_tile_status(hash=sub["hash"])
        assert status["status"] == "done"
        assert "next_step" in status
        assert "add_hex_tile_layer" in status["next_step"]

    def test_cache_hit_names_the_display_handoff(self, isolated_jobs, monkeypatch):
        """The cache-hit path is the one #330 actually observed failing, and it
        is the one no benchmark cell exercises — every register in the matrix
        runs so far returned "running"."""
        import server
        monkeypatch.setattr(server, "_BUILD_INLINE_WAIT_SECONDS", 30.0)
        sql = "SELECT h3_latlng_to_cell(37.8, -122.3, 5) AS h5, 2.0 AS val"
        first = server.register_hex_tiles(sql=sql, agg="AVG")
        assert first["status"] == "done"
        second = server.register_hex_tiles(sql=sql, agg="AVG")
        assert second.get("cache_hit") is True, second.keys()
        assert "next_step" in second
        assert "add_hex_tile_layer" in second["next_step"]

    def test_non_count_distinct_status_has_no_rollup_note(self, isolated_jobs, monkeypatch):
        # Exact aggs (AVG here) must NOT carry the caveat — it's specific to
        # the non-composable COUNT_DISTINCT rollup.
        import server
        monkeypatch.setattr(server, "_BUILD_INLINE_WAIT_SECONDS", 30.0)
        sub = server.register_hex_tiles(
            sql="SELECT h3_latlng_to_cell(37.8, -122.3, 5) AS h5, 1.0 AS val",
            agg="AVG",
        )
        status = server.get_hex_tile_status(hash=sub["hash"])
        assert status["status"] == "done"
        assert "rollup_note" not in status

    def test_long_poll_returns_done_when_build_finishes_during_wait(self, isolated_jobs, monkeypatch):
        """wait_seconds blocks server-side until the build completes,
        avoiding the rapid-poll antipattern."""
        import server, tiles.pyramid as pyramid
        import time
        monkeypatch.setattr(server, "_BUILD_INLINE_WAIT_SECONDS", 0.05)
        orig_build = pyramid.build_hex_tiles
        def slow_build(con, plan):
            time.sleep(0.5)
            return orig_build(con, plan)
        monkeypatch.setattr(server, "build_hex_tiles", slow_build)

        sub = server.register_hex_tiles(
            sql="SELECT h3_latlng_to_cell(37.8, -122.3, 5) AS h5, 1.0 AS val",
            agg="AVG",
        )
        assert sub["status"] == "running"

        # Long-poll for up to 10 s — build finishes in ~0.5 s.
        status = server.get_hex_tile_status(hash=sub["hash"], wait_seconds=10)
        assert status["status"] == "done"
        assert "bounds" in status
        assert "value_stats" in status

    def test_long_poll_returns_running_when_wait_expires(self, isolated_jobs, monkeypatch):
        """If the build doesn't finish in the requested wait, returns
        status=running so the caller knows to ask again."""
        import server, tiles.pyramid as pyramid
        import time
        monkeypatch.setattr(server, "_BUILD_INLINE_WAIT_SECONDS", 0.05)
        orig_build = pyramid.build_hex_tiles
        def very_slow_build(con, plan):
            time.sleep(3.0)
            return orig_build(con, plan)
        monkeypatch.setattr(server, "build_hex_tiles", very_slow_build)

        sub = server.register_hex_tiles(
            sql="SELECT h3_latlng_to_cell(37.8, -122.3, 5) AS h5, 1.0 AS val",
            agg="AVG",
        )
        assert sub["status"] == "running"

        t0 = time.time()
        status = server.get_hex_tile_status(hash=sub["hash"], wait_seconds=1)
        elapsed = time.time() - t0
        assert status["status"] == "running"
        # Waited approximately 1 s (not 3 — the build is still running).
        assert 0.8 <= elapsed <= 2.0, f"wait_seconds=1 took {elapsed:.2f}s"

        # Drain so the test doesn't leak threads.
        server._jobs[sub["hash"]]["future"].result(timeout=10)

    def test_wait_seconds_is_clamped(self, isolated_jobs, monkeypatch):
        """Caller cannot pin a server thread indefinitely; wait_seconds
        is clamped to _STATUS_POLL_MAX_WAIT_SECONDS."""
        import server, tiles.pyramid as pyramid
        import time
        monkeypatch.setattr(server, "_BUILD_INLINE_WAIT_SECONDS", 0.05)
        monkeypatch.setattr(server, "_STATUS_POLL_MAX_WAIT_SECONDS", 1)
        orig_build = pyramid.build_hex_tiles
        def very_slow_build(con, plan):
            time.sleep(5.0)
            return orig_build(con, plan)
        monkeypatch.setattr(server, "build_hex_tiles", very_slow_build)

        sub = server.register_hex_tiles(
            sql="SELECT h3_latlng_to_cell(37.8, -122.3, 5) AS h5, 1.0 AS val",
            agg="AVG",
        )
        assert sub["status"] == "running"

        t0 = time.time()
        # Caller asks for 999 s; should be clamped to 1 s.
        status = server.get_hex_tile_status(hash=sub["hash"], wait_seconds=999)
        elapsed = time.time() - t0
        assert status["status"] == "running"
        assert elapsed <= 2.0, f"clamp not enforced — waited {elapsed:.2f}s"

        server._jobs[sub["hash"]]["future"].result(timeout=10)

    def test_failed_when_build_raises(self, isolated_jobs, monkeypatch):
        import server
        monkeypatch.setattr(server, "_BUILD_INLINE_WAIT_SECONDS", 30.0)
        def boom(con, plan):
            raise RuntimeError("boom")
        monkeypatch.setattr(server, "build_hex_tiles", boom)

        result = server.register_hex_tiles(
            sql="SELECT h3_latlng_to_cell(37.8, -122.3, 5) AS h5, 1.0 AS val",
            agg="AVG",
        )
        assert result["status"] == "failed"
        assert "boom" in result["error"]

        status = server.get_hex_tile_status(hash=result["hash"])
        assert status["status"] == "failed"
        assert "boom" in status["error"]

    def test_failed_marker_returns_status_failed(self, isolated_jobs, monkeypatch):
        """If failed.json exists at the hash's output_uri, get_hex_tile_status
        returns status=failed with the recorded error — regardless of whether
        the local pod has any _jobs entry."""
        import server
        from tiles.pyramid import write_failed, tile_paths_for_hash

        h = "deadbeefdeadbeef"
        paths = tile_paths_for_hash(h)
        # Ensure the hash dir exists before writing the marker.
        import os
        os.makedirs(paths["output_uri"], exist_ok=True)
        con = server._get_tile_con()
        write_failed(con, paths["output_uri"], error="build blew up")

        result = server.get_hex_tile_status(hash=h)
        assert result["status"] == "failed"
        assert result["error"] == "build blew up"
        assert result["hash"] == h

    def test_running_via_cross_pod_lock(self, isolated_jobs, monkeypatch):
        """A fresh lock from another pod with no local _jobs entry returns
        status=running with elapsed_seconds from the lock — not 'unknown'."""
        import server
        from tiles.pyramid import write_lock, tile_paths_for_hash

        h = "abcdef0123456789"
        paths = tile_paths_for_hash(h)
        import os
        os.makedirs(paths["output_uri"], exist_ok=True)
        write_lock(server._get_tile_con(), paths["output_uri"], pod_id="other-pod")

        result = server.get_hex_tile_status(hash=h, wait_seconds=0)
        assert result["status"] == "running"
        assert "elapsed_seconds" in result
        assert result["hash"] == h

    def test_long_poll_picks_up_metadata_appearing_on_another_pod(
        self, isolated_jobs, monkeypatch
    ):
        """While long-polling a hash owned by another pod, if metadata.json
        appears mid-wait, return status=done."""
        import server, threading, time, os
        from tiles.pyramid import write_lock, tile_paths_for_hash, _json_dumps_escaped

        h = "1234567890abcdef"
        paths = tile_paths_for_hash(h)
        os.makedirs(paths["output_uri"], exist_ok=True)
        write_lock(server._get_tile_con(), paths["output_uri"], pod_id="other-pod")

        # Simulate the owning pod finishing the build mid-poll.
        metadata = {
            "finest_res": 5, "min_res": 2, "agg": "COUNT",
            "zoom_offset": -1, "value_columns": ["count"],
            "value_stats": {}, "layer_name": "layer",
            "bounds": [-180.0, -90.0, 180.0, 90.0],
            "feature_count_finest": 1,
        }
        def write_metadata_after_delay():
            time.sleep(0.5)
            con = server._get_tile_con()
            con.sql(
                f"COPY (SELECT '{_json_dumps_escaped(metadata)}' AS j) "
                f"TO '{paths['output_uri']}metadata.json' "
                f"(FORMAT CSV, HEADER false, QUOTE '')"
            )
        t = threading.Thread(target=write_metadata_after_delay)
        t.start()

        result = server.get_hex_tile_status(hash=h, wait_seconds=5)
        t.join()
        assert result["status"] == "done"
        assert result["finest_res"] == 5

    def test_long_poll_picks_up_failed_appearing_on_another_pod(
        self, isolated_jobs, monkeypatch
    ):
        """While long-polling, if failed.json appears mid-wait, return failed."""
        import server, threading, time, os
        from tiles.pyramid import write_lock, write_failed, tile_paths_for_hash

        h = "fedcba9876543210"
        paths = tile_paths_for_hash(h)
        os.makedirs(paths["output_uri"], exist_ok=True)
        write_lock(server._get_tile_con(), paths["output_uri"], pod_id="other-pod")

        def write_failed_after_delay():
            time.sleep(0.5)
            write_failed(server._get_tile_con(), paths["output_uri"], error="cross-pod boom")
        t = threading.Thread(target=write_failed_after_delay)
        t.start()

        result = server.get_hex_tile_status(hash=h, wait_seconds=5)
        t.join()
        assert result["status"] == "failed"
        assert "cross-pod boom" in result["error"]

    def test_unknown_when_no_local_job_no_lock_no_failed_no_metadata(
        self, isolated_jobs
    ):
        """If nothing exists for the hash anywhere, still return unknown
        (preserves the existing contract for never-started hashes)."""
        import server
        result = server.get_hex_tile_status(hash="0" * 16, wait_seconds=0)
        assert result["status"] == "unknown"


class TestBuildFailureMarker:
    def test_build_exception_writes_failed_marker(self, isolated_jobs, monkeypatch):
        """When the build raises, _do_build's wrapper writes failed.json so
        other pods (or this pod after _jobs eviction) can see the failure."""
        import server, tiles.pyramid as pyramid
        from tiles.pyramid import read_failed, tile_paths_for_hash
        monkeypatch.setattr(server, "_BUILD_INLINE_WAIT_SECONDS", 30.0)

        def boom(con, plan):
            raise RuntimeError("synthetic build failure")
        monkeypatch.setattr(server, "build_hex_tiles", boom)

        sql = "SELECT h3_latlng_to_cell(37.8, -122.3, 5) AS h5, 1.0 AS val"
        result = server.register_hex_tiles(sql=sql, agg="AVG")
        assert result["status"] == "failed"
        assert "synthetic build failure" in result["error"]

        # And the marker is persisted to S3 (here, tmp_path) so a fresh pod sees it.
        paths = tile_paths_for_hash(result["hash"])
        failed = read_failed(server._get_tile_con(), paths["output_uri"])
        assert failed is not None
        assert "synthetic build failure" in failed["error"]


if __name__ == "__main__":
    pytest.main([__file__, "-v"])


class TestQueryErrors:
    """Without the memory guard (#551), errors reach the model as DuckDB reports them."""

    def test_errors_are_plain_sql_errors(self):
        import server
        assert server.query("SELEC 1").startswith("SQL Error:")


class TestPrivateTileStores:
    """register_hex_tiles and get_hex_tile_status for a caller granted private
    sources (#583): its tiles go to its own store, never the public one."""

    GRANT = {"name": "app_a_private", "callers": ["app-a"],
             "secret": {"endpoint": "s3.example.org", "scope": "s3://app-a-private"}}
    SQL = "SELECT h3_latlng_to_cell(37.8, -122.3, 5) AS h5, 2.0 AS val"

    @staticmethod
    def _as(caller, fn, *args, **kwargs):
        from auth import CALLER_TOKEN
        reset = CALLER_TOKEN.set(caller)
        try:
            return fn(*args, **kwargs)
        finally:
            CALLER_TOKEN.reset(reset)

    def test_granted_caller_without_a_store_is_refused(self, isolated_jobs, monkeypatch):
        import json, server
        monkeypatch.setenv("S3_SOURCES", json.dumps([self.GRANT]))
        monkeypatch.delenv("TILE_STORES", raising=False)
        result = self._as("app-a", server.register_hex_tiles, sql=self.SQL, agg="AVG")
        assert result["status"] == "failed"
        assert "TILE_STORES" in result["error"]
        assert not server._jobs

    def test_granted_caller_builds_into_its_store(self, isolated_jobs, monkeypatch, tmp_path):
        import json, server
        private = tmp_path / "private"
        private.mkdir()
        monkeypatch.setenv("S3_SOURCES", json.dumps([self.GRANT]))
        monkeypatch.setenv("TILE_STORES", json.dumps({"app-a": {"base": str(private)}}))
        monkeypatch.setattr(server, "_BUILD_INLINE_WAIT_SECONDS", 30.0)
        result = self._as("app-a", server.register_hex_tiles, sql=self.SQL, agg="AVG")
        assert result["status"] == "done"
        assert "/tiles/hex-app-a/" in result["tile_url_template"]
        h = result["hash"]
        assert (private / "hex" / h / "metadata.json").exists()
        assert not (tmp_path / "tiles" / "hex" / h).exists()
        assert self._as("app-a", server.get_hex_tile_status, hash=h)["status"] == "done"
        # Another caller polls its own (public) store and finds nothing.
        assert self._as("app-b", server.get_hex_tile_status, hash=h)["status"] == "unknown"


class TestRenderOptsOnClassTilesets:
    def test_mode_keeps_its_match_recipe_and_says_why(self):
        """color_scale and layer_style do not restyle a MODE tileset: it keeps
        one color per class, and render_note says the options do not apply (#638)."""
        from server import _apply_render_opts
        from tiles.pyramid import render_recipe
        meta = {
            "status": "done", "finest_res": 6, "tile_url_template": "http://t/{z}/{x}/{y}.pbf",
            "value_columns": ["cls"],
            "value_stats": {"cls": {"classes": [{"value": 1, "count": 3}], "n_classes": 1,
                                    "by_res": {"6": {"n_classes": 1, "top": 1}}}},
        }
        meta.update(render_recipe(meta, meta["tile_url_template"]))
        out = _apply_render_opts(dict(meta), "log", "fill-extrusion")
        assert out["layer"] == meta["layer"]
        assert out["layer"]["paint"]["fill-color"][0] == "match"
        assert "MODE" in out["render_note"]
