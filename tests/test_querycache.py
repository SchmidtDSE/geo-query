"""Results of recent identical read-only queries (#618).

Entries go to a local QUERY_CACHE_BASE, so none of this needs S3.
"""
import pytest

import querycache

SQL = "SELECT count(*) FROM read_parquet('s3://public-ca30x30/hex/**') WHERE h0 = 1"


@pytest.fixture
def local_cache(monkeypatch, tmp_path):
    monkeypatch.setenv("QUERY_CACHE_BASE", str(tmp_path / "cache"))
    for var in ("QUERY_CACHE_TTL", "QUERY_CACHE_MAX_BYTES", "QUERY_CACHE_EPOCH", "S3_SOURCES", "UPLOAD_BASE"):
        monkeypatch.delenv(var, raising=False)
    monkeypatch.setenv("GIT_SHA", "abc123")
    return tmp_path / "cache"


class TestWhatIsCached:
    @pytest.mark.parametrize("sql", [
        SQL,
        "  -- the opening query\nWITH a AS (SELECT 1 AS x) SELECT * FROM a;",
        "FROM read_parquet('s3://public-x/y.parquet') LIMIT 5",
        "(SELECT 1) UNION ALL (SELECT 2)",
        "SELECT land_use, sum(area) FROM t GROUP BY land_use",
        # Semicolons and keywords inside literals, identifiers and comments.
        "-- wetland types; each feature's acres\nSELECT 'FEMA; set aside' AS label, \"load\" FROM t",
        "SELECT '-- not a comment; really' AS s /* now(); drop */",
    ])
    def test_reads(self, sql):
        assert querycache.is_read_only(sql)

    @pytest.mark.parametrize("sql", [
        "COPY (SELECT 1) TO 's3://public-output/x.parquet'",
        "CREATE TABLE t AS SELECT 1",
        "SELECT 1; SELECT 2",
        "SET threads=1",
        "SELECT random()",
        "SELECT now()",
        "SELECT * FROM t USING SAMPLE 10",  # sampling: not the same answer each run
        "DESCRIBE SELECT 1",
        "SELECT 'a;b'; DROP TABLE t",
        "SELECT 1 -- trailing'\n; SELECT 2",
        "",
    ])
    def test_not_reads(self, sql):
        assert not querycache.is_read_only(sql)

    def test_off_without_a_private_bucket(self, monkeypatch):
        for var in ("QUERY_CACHE_BASE", "TILE_BUCKET_PRIVATE", "QUERY_CACHE_TTL"):
            monkeypatch.delenv(var, raising=False)
        monkeypatch.setenv("TILE_BUCKET_BASE", "s3://public-output")
        assert querycache.base() == ""
        assert querycache.key_for(SQL) is None

    def test_on_in_a_private_bucket(self, monkeypatch):
        monkeypatch.delenv("QUERY_CACHE_BASE", raising=False)
        monkeypatch.delenv("QUERY_CACHE_TTL", raising=False)
        monkeypatch.setenv("TILE_BUCKET_BASE", "s3://private-tiles-x/dev")
        monkeypatch.setenv("TILE_BUCKET_PRIVATE", "1")
        monkeypatch.setenv("TILE_WRITE_KEY_ID", "WRITE-ID")
        monkeypatch.setenv("TILE_WRITE_SECRET", "write-secret")
        assert querycache.base() == "s3://private-tiles-x/dev/query-cache"

    def test_ttl_zero_turns_it_off(self, local_cache, monkeypatch):
        monkeypatch.setenv("QUERY_CACHE_TTL", "0")
        assert querycache.key_for(SQL) is None

    def test_caller_keys_are_not_cached(self, local_cache):
        assert querycache.key_for(SQL, s3_key="K", s3_secret="S") is None

    def test_public_output_is_not_cached(self, local_cache):
        # Agents rewrite files there in place (#571).
        assert querycache.key_for("SELECT * FROM read_parquet('s3://public-output/m.parquet')") is None


class TestKey:
    def test_same_call_same_key(self, local_cache):
        assert querycache.key_for(SQL) == querycache.key_for(SQL)

    @pytest.mark.parametrize("arg", ["s3_endpoint", "s3_scope", "s3_region", "s3_url_style"])
    def test_read_arguments_change_the_key(self, local_cache, arg):
        assert querycache.key_for(SQL) != querycache.key_for(SQL, **{arg: "x"})

    def test_build_changes_the_key(self, local_cache, monkeypatch):
        before = querycache.key_for(SQL)
        monkeypatch.setenv("GIT_SHA", "def456")
        assert querycache.key_for(SQL) != before

    def test_epoch_changes_the_key(self, local_cache, monkeypatch):
        before = querycache.key_for(SQL)
        monkeypatch.setenv("QUERY_CACHE_EPOCH", "2")
        assert querycache.key_for(SQL) != before

    def test_callers_without_grants_share(self, local_cache):
        assert querycache.key_for(SQL, caller="app-a") == querycache.key_for(SQL, caller="app-b")

    def test_listed_private_caller_gets_its_own_key(self, local_cache, monkeypatch):
        monkeypatch.setenv("PRIVATE_CALLERS", "app-a")
        assert querycache.key_for(SQL, caller="app-a") != querycache.key_for(SQL, caller="app-b")
        assert querycache.key_for(SQL, caller="app-b") == querycache.key_for(SQL, caller="app-c")

    def test_granted_caller_gets_its_own_key(self, local_cache, monkeypatch):
        monkeypatch.setenv("S3_SOURCES", '[{"name": "wy", "endpoint": "s3.example.org", '
                                         '"scope": "s3://private-wy", "key_id": "K", '
                                         '"secret": "S", "callers": ["app-a"]}]')
        a = querycache.key_for(SQL, caller="app-a")
        assert a != querycache.key_for(SQL, caller="app-b")
        assert querycache.key_for(SQL, caller="app-b") == querycache.key_for(SQL, caller="app-c")

    def test_upload_reader_gets_its_own_key(self, local_cache, monkeypatch, tmp_path):
        monkeypatch.setenv("UPLOAD_BASE", str(tmp_path / "uploads"))
        sql = f"SELECT * FROM read_parquet('{tmp_path}/uploads/app-a/f.parquet')"
        assert querycache.key_for(sql, caller="app-a") != querycache.key_for(sql, caller="app-b")


class TestEntries:
    def test_round_trip(self, local_cache):
        key = querycache.key_for(SQL)
        assert querycache.lookup(key) is None
        text = "| n |\n|---|\n| 42 |\n\nIt's 'quoted'."
        querycache.store(key, text)
        got, age = querycache.lookup(key)
        assert got == text
        assert 0 <= age < 5

    def test_expired_entry_is_a_miss(self, local_cache, monkeypatch):
        key = querycache.key_for(SQL)
        querycache.store(key, "result")
        monkeypatch.setenv("QUERY_CACHE_TTL", "0.000001")
        assert querycache.lookup(key) is None

    @pytest.mark.parametrize("text", [
        "SQL Error: no such column",
        "Query stopped: it used too much memory",
        "Query cancelled: the client stopped waiting for it.",
        "",
    ])
    def test_failures_are_not_kept(self, local_cache, text):
        key = querycache.key_for(SQL)
        querycache.store(key, text)
        assert querycache.lookup(key) is None

    def test_size_cap(self, local_cache, monkeypatch):
        monkeypatch.setenv("QUERY_CACHE_MAX_BYTES", "10")
        key = querycache.key_for(SQL)
        querycache.store(key, "x" * 11)
        assert querycache.lookup(key) is None
        querycache.store(key, "x" * 10)
        assert querycache.lookup(key)[0] == "x" * 10


class TestFailOpen:
    """A store in trouble turns the cache off for a while; it never holds up
    queries (glen-ops, v0.15.1 review)."""

    @pytest.fixture(autouse=True)
    def reset(self, monkeypatch):
        monkeypatch.setattr(querycache, "_off_until", {})

    def _failing_connection(self, monkeypatch, message):
        class Boom:
            def cursor(self):
                return self

            def sql(self, *_):
                raise RuntimeError(message)

            execute = sql
        monkeypatch.setattr(querycache, "_connection", lambda where: Boom())

    def test_outage_turns_the_cache_off(self, local_cache, monkeypatch):
        key = querycache.key_for(SQL)
        querycache.store(key, "result")
        self._failing_connection(monkeypatch, "HTTP Error: Could not establish connection")
        assert querycache.lookup(key) is None
        # Off: no key, so the tool neither reads nor writes the store.
        assert querycache.key_for(SQL) is None

    def test_a_404_is_only_a_miss(self, local_cache, monkeypatch):
        monkeypatch.setenv("QUERY_CACHE_BASE", "s3://private-x/query-cache")
        self._failing_connection(monkeypatch, "HTTP Error: HTTP HEAD error checking "
                                 "'s3://private-x/query-cache/k.parquet' (HTTP 404 Not Found)")
        assert querycache.lookup("s3://private-x/query-cache/k.parquet") is None
        assert querycache.key_for(SQL) is not None

    def test_failed_store_turns_the_cache_off(self, local_cache, monkeypatch):
        self._failing_connection(monkeypatch, "HTTP Error: 503 Slow Down")
        querycache.store(querycache.key_for(SQL), "result")
        assert querycache.key_for(SQL) is None

    def test_back_on_after_the_backoff(self, local_cache, monkeypatch):
        monkeypatch.setenv("QUERY_CACHE_BACKOFF", "0")
        self._failing_connection(monkeypatch, "HTTP Error: timeout")
        querycache.lookup(querycache.key_for(SQL))
        assert querycache.key_for(SQL) is not None

    def test_connection_fails_fast(self, local_cache, monkeypatch):
        monkeypatch.setattr(querycache, "_cons", {})
        monkeypatch.setenv("QUERY_CACHE_TIMEOUT", "2")
        # On a cursor, which is what every call uses: a plain SET reached only
        # the parent connection, and cursors kept 30 s and three retries.
        cur = querycache._connection(str(local_cache)).cursor()
        settings = dict(cur.sql("SELECT name, value FROM duckdb_settings() "
                                "WHERE name IN ('http_timeout', 'http_retries')").fetchall())
        assert settings == {"http_timeout": "2", "http_retries": "0"}


class TestPublicBase:
    """Public callers' entries in a bucket anyone can write (#689)."""

    @pytest.fixture
    def public(self, local_cache, monkeypatch, tmp_path):
        monkeypatch.setenv("PUBLIC_QUERY_CACHE_BASE", str(tmp_path / "public"))
        monkeypatch.setenv("TILE_NAME_KEY", "test-key")
        monkeypatch.setenv("PRIVATE_CALLERS", "app-p")
        monkeypatch.delenv("TILE_STORES", raising=False)
        monkeypatch.setattr(querycache, "_off_until", {})
        monkeypatch.setattr(querycache, "_cons", {})
        return tmp_path / "public"

    def _forge(self, path, select):
        import duckdb
        duckdb.connect().sql(f"COPY ({select}) TO '{path}' (FORMAT parquet)")

    def test_only_public_callers_use_it(self, public, local_cache, monkeypatch):
        assert querycache.key_for(SQL, caller="app-a").startswith(f"{public}/")
        assert querycache.key_for(SQL, caller="app-p").startswith(f"{local_cache}/")
        # A private store of its own counts as private, even an unreadable one.
        monkeypatch.setenv("TILE_STORES", '{"app-s": {"base": "s3://own/t", "key_id_file": "/no"}}')
        assert querycache.key_for(SQL, caller="app-s").startswith(f"{local_cache}/")

    def test_round_trip(self, public):
        path = querycache.key_for(SQL, caller="app-a")
        assert querycache.lookup(path) is None
        querycache.store(path, "| n |\n| 42 |")
        assert querycache.lookup(path)[0] == "| n |\n| 42 |"

    def test_name_needs_the_key(self, public, monkeypatch):
        first = querycache.key_for(SQL)
        monkeypatch.setenv("TILE_NAME_KEY", "another")
        assert querycache.key_for(SQL) != first

    @pytest.mark.parametrize("select", [
        "SELECT 'forged' AS result, epoch(now())::DOUBLE AS created_at, 'abc' AS sig",
        "SELECT 'forged' AS result, epoch(now())::DOUBLE AS created_at",
        "SELECT 'forged' AS result, epoch(now())::DOUBLE AS created_at, NULL::VARCHAR AS sig",
        "SELECT 1 AS x",
    ])
    def test_forged_entry_is_a_miss(self, public, select):
        path = querycache.key_for(SQL)
        querycache.store(path, "real")
        self._forge(path, select)
        assert querycache.lookup(path) is None
        assert querycache.key_for(SQL) == path  # the cache stays on

    def test_changed_or_copied_entry_is_a_miss(self, public):
        import shutil
        path, other = querycache.key_for(SQL), querycache.key_for("SELECT 1")
        querycache.store(path, "real")
        shutil.copy(path, other)
        assert querycache.lookup(other) is None
        self._forge(f"{path}.new", f"SELECT 'forged' AS result, created_at, sig FROM read_parquet('{path}')")
        shutil.move(f"{path}.new", path)
        assert querycache.lookup(path) is None

    def test_not_parquet_is_a_miss(self, public):
        path = querycache.key_for(SQL)
        querycache.store(path, "real")
        with open(path, "wb") as f:
            f.write(b"overwritten")
        assert querycache.lookup(path) is None
        assert querycache.key_for(SQL) == path

    def test_no_cache_without_a_signing_key(self, public, monkeypatch):
        assert querycache.public_problem() is None
        monkeypatch.delenv("TILE_NAME_KEY")
        assert querycache.key_for(SQL) is None
        assert "TILE_NAME_KEY" in querycache.public_problem()
        assert querycache.key_for(SQL, caller="app-p")

    def test_off_is_for_public_callers_only(self, public, monkeypatch):
        monkeypatch.setenv("PUBLIC_QUERY_CACHE_BASE", "off")
        assert querycache.key_for(SQL) is None and querycache.public_problem() is None
        assert querycache.key_for(SQL, caller="app-p")

    def test_missing_object_answers_403(self, public, monkeypatch):
        import duckdb
        monkeypatch.setenv("PUBLIC_QUERY_CACHE_BASE", "s3://public-output/query-cache")

        class Con:
            def cursor(self):
                return self

            def sql(self, *_):
                raise duckdb.HTTPException("HTTP GET error reading 'x' (HTTP 403 Forbidden)")
        monkeypatch.setattr(querycache, "_connection", lambda where: Con())
        path = querycache.key_for(SQL)
        assert querycache.lookup(path) is None and querycache.key_for(SQL) == path

    def test_refusal_stays_a_failure_in_the_private_store(self, local_cache, monkeypatch):
        import duckdb
        assert not querycache._absent_object(duckdb.HTTPException("HTTP 403 Forbidden"))

    def test_trouble_in_one_store_leaves_the_other_on(self, public):
        querycache._trip(str(public), "store", RuntimeError("x"))
        assert querycache.key_for(SQL) is None
        assert querycache.key_for(SQL, caller="app-p")

    def test_public_connection_holds_no_tile_key(self, public, monkeypatch):
        monkeypatch.setenv("PUBLIC_QUERY_CACHE_BASE", "s3://public-output/query-cache")
        monkeypatch.setenv("TILE_WRITE_KEY_ID", "TK")
        con = querycache._connection("s3://public-output/query-cache")
        secrets = con.sql("SELECT name, secret_string FROM duckdb_secrets()").fetchall()
        assert [s[0] for s in secrets] == ["s3"] and "TK" not in secrets[0][1]

    def test_public_uploads_are_cached_per_caller(self, public, monkeypatch):
        monkeypatch.setenv("PUBLIC_UPLOAD_BASE", "s3://public-output/uploads")
        sql = "SELECT * FROM read_parquet('s3://public-output/uploads/app-a/f.parquet')"
        a = querycache.key_for(sql, caller="app-a")
        assert a and a != querycache.key_for(sql, caller="app-b")
        both = sql + " UNION ALL FROM read_parquet('s3://public-output/x.parquet')"
        assert querycache.key_for(both, caller="app-a") is None


LANDFIRE = "s3://public-landfire/landfire-2016-evt/hex/h0=*/data_0.parquet"
LEGEND = "s3://public-landfire/landfire-2016-evt/legend.parquet"


class TestSourcePaths:
    """Which files a query's fingerprint covers (#620)."""

    def test_literals_are_collected_sorted_and_once(self):
        sql = (f"SELECT * FROM read_parquet('{LANDFIRE}') l JOIN read_parquet('{LEGEND}') g "
               f"USING (evt) JOIN read_parquet('{LEGEND}') h USING (evt)")
        assert querycache.source_paths(sql) == sorted([LANDFIRE, LEGEND])

    def test_published_https_paths_are_rewritten(self):
        sql = ("SELECT * FROM read_parquet('https://s3-west.nrp-nautilus.io/"
               "public-landfire/landfire-2016-evt/legend.parquet')")
        assert querycache.source_paths(sql) == [LEGEND]

    def test_comments_do_not_count(self):
        sql = f"-- was 's3://public-x/old.parquet'\nSELECT * FROM read_parquet('{LEGEND}') /* 's3://y' */"
        assert querycache.source_paths(sql) == [LEGEND]

    def test_other_text_literals_do_not_count(self):
        sql = f"SELECT * FROM read_parquet('{LEGEND}') WHERE name = 'Sagebrush'"
        assert querycache.source_paths(sql) == [LEGEND]

    @pytest.mark.parametrize("sql", [
        "SELECT 42",
        "SELECT * FROM read_parquet('gs://bucket/x.parquet')",
        f"SELECT * FROM read_parquet(['{LEGEND}', 'r2://bucket/x.parquet'])",
    ])
    def test_none_when_nothing_listable(self, sql):
        assert querycache.source_paths(sql) is None


class FakeListing:
    """A listing cursor: path -> rows, or an exception to raise."""

    def __init__(self, files):
        self.files = files
        self.closed = False

    def sql(self, statement):
        for path, rows in self.files.items():
            if f"'{path}'" in statement:
                if isinstance(rows, Exception):
                    raise rows
                return type("Rel", (), {"fetchall": lambda _self, r=rows: r})()
        return type("Rel", (), {"fetchall": lambda _self: []})()

    def interrupt(self):
        pass

    def close(self):
        self.closed = True


class TestSourceFingerprint:
    SQL = f"SELECT * FROM read_parquet('{LANDFIRE}') JOIN read_parquet('{LEGEND}') USING (evt)"

    @pytest.fixture
    def files(self, local_cache, monkeypatch):
        monkeypatch.delenv("QUERY_CACHE_SOURCE_TTL", raising=False)
        files = {
            LANDFIRE: [("s3://public-landfire/landfire-2016-evt/hex/h0=1/data_0.parquet", 100,
                        "2026-12-11 18:48:00+00"),
                       ("s3://public-landfire/landfire-2016-evt/hex/h0=2/data_0.parquet", 200,
                        "2026-12-11 18:48:01+00")],
            LEGEND: [(LEGEND, 26133, "2026-12-21 18:00:00+00")],
        }
        monkeypatch.setattr(querycache, "_listing_cursor", lambda *_: FakeListing(files))
        return files

    def test_unchanged_files_same_fingerprint(self, files):
        a = querycache.source_fingerprint(self.SQL)
        assert a and a == querycache.source_fingerprint(self.SQL)

    def test_rewritten_file_new_fingerprint(self, files):
        before = querycache.source_fingerprint(self.SQL)
        files[LEGEND] = [(LEGEND, 26133, "2026-12-21 19:30:00+00")]
        assert querycache.source_fingerprint(self.SQL) not in ("", before)

    def test_resized_file_new_fingerprint(self, files):
        before = querycache.source_fingerprint(self.SQL)
        files[LEGEND] = [(LEGEND, 27000, "2026-12-21 18:00:00+00")]
        assert querycache.source_fingerprint(self.SQL) not in ("", before)

    def test_new_partition_new_fingerprint(self, files):
        before = querycache.source_fingerprint(self.SQL)
        files[LANDFIRE] = files[LANDFIRE] + [
            ("s3://public-landfire/landfire-2016-evt/hex/h0=3/data_0.parquet", 5, "2026-12-21 18:00:00+00")]
        assert querycache.source_fingerprint(self.SQL) not in ("", before)

    def test_path_matching_nothing_falls_back(self, files):
        # Also what a path built with || leaves behind.
        files[LEGEND] = []
        assert querycache.source_fingerprint(self.SQL) == ""

    def test_missing_last_modified_falls_back(self, files):
        files[LEGEND] = [(LEGEND, 26133, None)]
        assert querycache.source_fingerprint(self.SQL) == ""

    def test_listing_error_falls_back(self, files):
        files[LEGEND] = RuntimeError("HTTP Error: 403 Forbidden")
        assert querycache.source_fingerprint(self.SQL) == ""

    def test_listing_connection_error_falls_back(self, local_cache, monkeypatch):
        def boom(*_):
            raise RuntimeError("could not build")
        monkeypatch.setattr(querycache, "_listing_cursor", boom)
        assert querycache.source_fingerprint(self.SQL) == ""

    def test_no_paths_no_listing(self, local_cache, monkeypatch):
        def boom(*_):
            raise AssertionError("listed")
        monkeypatch.setattr(querycache, "_listing_cursor", boom)
        assert querycache.source_fingerprint("SELECT 42") == ""

    def test_source_ttl_zero_turns_it_off(self, files, monkeypatch):
        monkeypatch.setenv("QUERY_CACHE_SOURCE_TTL", "0")
        assert querycache.source_fingerprint(self.SQL) == ""

    def test_fingerprint_changes_the_key(self, files):
        fp = querycache.source_fingerprint(self.SQL)
        assert querycache.key_for(self.SQL, sources=fp) != querycache.key_for(self.SQL)


class TestSourceLifetime:
    def test_default_is_a_week(self, monkeypatch):
        monkeypatch.delenv("QUERY_CACHE_SOURCE_TTL", raising=False)
        assert querycache.source_ttl() == 7 * 86400

    def test_fingerprinted_entry_outlives_the_plain_ttl(self, local_cache, monkeypatch):
        key = querycache.key_for(SQL, sources="f" * 64)
        querycache.store(key, "result")
        monkeypatch.setenv("QUERY_CACHE_TTL", "0.000001")
        assert querycache.lookup(key) is None
        assert querycache.lookup(key, querycache.source_ttl())[0] == "result"


class TestListingConnection:
    def test_locked_down_with_fast_failure_on_cursors(self, monkeypatch):
        monkeypatch.setenv("QUERY_CACHE_TIMEOUT", "2")
        monkeypatch.setattr(querycache, "_listing", {})
        cur = querycache._listing_cursor(None, None, None, None, "")
        settings = dict(cur.sql("SELECT name, value FROM duckdb_settings() WHERE name IN "
                                "('http_timeout', 'http_retries', 'enable_http_metadata_cache', "
                                "'lock_configuration', 'enable_external_access')").fetchall())
        assert settings == {"http_timeout": "2", "http_retries": "0",
                            "enable_http_metadata_cache": "false",
                            "lock_configuration": "true", "enable_external_access": "false"}
        with pytest.raises(Exception):
            cur.sql("SELECT * FROM read_blob('/etc/hostname')").fetchall()

    def test_kept_per_set_of_secrets(self, monkeypatch):
        monkeypatch.setattr(querycache, "_listing", {})
        built = []
        monkeypatch.setattr(querycache, "_listing_connection",
                            lambda *a: built.append(a) or type("C", (), {"cursor": lambda self: self})())
        querycache._listing_cursor(None, None, None, None, "")
        querycache._listing_cursor(None, None, None, None, "")
        querycache._listing_cursor(None, None, None, None, "app-a")
        assert len(built) == 2
