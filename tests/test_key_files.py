"""Key pairs read from mounted Secret files (#639): S3_SOURCES_PRIVATE and
TILE_STORES entries may name key_id_file/secret_file in place of inline values.
The files are read on every use, so a rotation takes effect with no restart,
and an unreadable file refuses the source rather than reading it anonymously."""
import json
import os
import sys

import duckdb
import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(__file__)))

import s3config
from s3config import (KeyFileError, granted_credentials, granted_secret_sql, read_key_file,
                      unavailable_source_error)
from tiles.db import _store_cons, _store_cons_lock, store_marker_connection
from tiles.store import TileStoreError, private_store, store_for_caller


@pytest.fixture
def keydir(tmp_path, monkeypatch):
    root = tmp_path / "mcp-sources"
    d = root / "app-a-s3-read"
    d.mkdir(parents=True)
    (d / "s3-key").write_text("KEYID1\n")
    (d / "s3-secret").write_text("SECRET1\n")
    monkeypatch.setenv("KEY_FILE_ROOT", str(root))
    monkeypatch.delenv("S3_SOURCES", raising=False)
    monkeypatch.setenv("S3_SOURCES_PRIVATE", json.dumps([{
        "name": "app_a_private", "callers": ["app-a"],
        "secret": {"endpoint": "s3.example.org", "scope": "s3://app-a-private",
                   "key_id_file": str(d / "s3-key"), "secret_file": str(d / "s3-secret")}}]))
    return d


def _which(stmts, path="s3://app-a-private/x.parquet"):
    con = duckdb.connect(":memory:")
    try:
        con.sql("LOAD httpfs")
        con.sql(s3config.default_s3_secret_sql())
        for stmt in stmts:
            con.sql(stmt)
        name = con.sql(f"SELECT name FROM which_secret('{path}', 's3')").fetchall()[0][0]
        endpoint = con.sql(
            f"SELECT secret_string FROM duckdb_secrets() WHERE name = '{name}'").fetchall()[0][0]
        return name, endpoint
    finally:
        con.close()


class TestReadKeyFile:
    def test_strips_trailing_newline(self, keydir):
        assert read_key_file(str(keydir / "s3-key")) == "KEYID1"

    def test_refuses_a_path_outside_the_root(self, keydir, tmp_path):
        outside = tmp_path / "token"
        outside.write_text("SA-TOKEN")
        with pytest.raises(KeyFileError) as e:
            read_key_file(str(outside))
        assert "SA-TOKEN" not in str(e.value)

    def test_refuses_dotdot_and_symlink_escapes(self, keydir, tmp_path):
        (tmp_path / "token").write_text("SA-TOKEN")
        with pytest.raises(KeyFileError):
            read_key_file(str(keydir / ".." / ".." / "token"))
        (keydir / "link").symlink_to(tmp_path / "token")
        with pytest.raises(KeyFileError):
            read_key_file(str(keydir / "link"))

    def test_follows_kubelet_data_symlinks_inside_the_root(self, keydir):
        # A mounted Secret: <dir>/s3-key -> ..data/s3-key -> ..2026_x/s3-key
        real = keydir / "..2026_x"
        real.mkdir()
        (real / "k").write_text("ROTATED")
        (keydir / "..data").symlink_to(real.name)
        (keydir / "k").symlink_to("..data/k")
        assert read_key_file(str(keydir / "k")) == "ROTATED"

    def test_missing_and_empty_files_are_errors(self, keydir):
        with pytest.raises(KeyFileError):
            read_key_file(str(keydir / "nope"))
        (keydir / "empty").write_text("\n")
        with pytest.raises(KeyFileError):
            read_key_file(str(keydir / "empty"))


class TestGrantedSources:
    def test_secret_holds_the_file_values(self, keydir):
        [stmt] = granted_secret_sql("app-a")
        assert "KEY_ID 'KEYID1'" in stmt and "SECRET 'SECRET1'" in stmt
        assert "key_id_file" not in stmt
        assert granted_credentials("app-a") == ("KEYID1", "SECRET1")

    def test_a_rotation_is_read_on_the_next_use(self, keydir):
        granted_secret_sql("app-a")
        (keydir / "s3-key").write_text("KEYID2")
        (keydir / "s3-secret").write_text("SECRET2")
        [stmt] = granted_secret_sql("app-a")
        assert "KEY_ID 'KEYID2'" in stmt and "SECRET 'SECRET2'" in stmt
        assert granted_credentials("app-a") == ("KEYID2", "SECRET2")

    def test_other_callers_get_nothing(self, keydir):
        assert granted_secret_sql("app-b") == []
        assert granted_credentials("app-b") == ()
        assert unavailable_source_error("app-b", "SELECT 's3://app-a-private/x'") is None

    def test_unreadable_file_never_falls_to_the_anonymous_default(self, keydir, capsys):
        (keydir / "s3-secret").unlink()
        stmts = granted_secret_sql("app-a")
        name, secret_string = _which(stmts)
        assert name == "app_a_private"
        assert s3config.UNAVAILABLE_ENDPOINT in secret_string
        assert granted_credentials("app-a") == ()
        err = capsys.readouterr().err
        assert "app_a_private" in err and str(keydir) not in err

    def test_unreadable_file_gives_a_plain_refusal(self, keydir):
        sql = "SELECT * FROM read_parquet('s3://app-a-private/x.parquet')"
        assert unavailable_source_error("app-a", sql) is None
        (keydir / "s3-key").unlink()
        msg = unavailable_source_error("app-a", sql)
        assert "app_a_private" in msg and "unavailable" in msg
        assert str(keydir) not in msg
        # A query that does not name the source still runs.
        assert unavailable_source_error("app-a", "SELECT 's3://public-x/y'") is None

    def test_inline_values_still_work(self, monkeypatch):
        monkeypatch.setenv("S3_SOURCES_PRIVATE", json.dumps([{
            "name": "p", "callers": ["app-a"],
            "secret": {"endpoint": "s3.example.org", "scope": "s3://p",
                       "key_id": "K", "secret": "S"}}]))
        [stmt] = granted_secret_sql("app-a")
        assert "KEY_ID 'K'" in stmt
        assert granted_credentials("app-a") == ("K", "S")

    def test_shared_source_with_unreadable_file_is_skipped(self, keydir, monkeypatch):
        monkeypatch.setenv("S3_SOURCES", json.dumps([{
            "name": "shared", "secret": {"endpoint": "s3.example.org", "scope": "s3://shared",
                                         "key_id_file": str(keydir / "nope"),
                                         "secret_file": str(keydir / "nope")}}]))
        assert not any("shared" in s for s in s3config.source_secret_sql())


class TestTileStoreKeyFiles:
    @pytest.fixture
    def store_cfg(self, keydir, monkeypatch):
        (keydir / "tile-key").write_text("TK1\n")
        (keydir / "tile-secret").write_text("TS1\n")
        monkeypatch.setenv("TILE_STORES", json.dumps({"app-a": {
            "base": "s3://app-a-tiles", "endpoint": "s3.example.org",
            "key_id_file": str(keydir / "tile-key"),
            "secret_file": str(keydir / "tile-secret")}}))
        return keydir

    def test_store_key_comes_from_the_files(self, store_cfg):
        store = private_store("app-a")
        assert store.credentials() == ("TK1", "TS1")
        assert "KEY_ID 'TK1'" in store.secret_sql()

    def test_unreadable_store_key_is_refused_not_public(self, store_cfg, capsys):
        (store_cfg / "tile-secret").unlink()
        assert private_store("app-a") is None
        with pytest.raises(TileStoreError) as e:
            store_for_caller("app-a")
        assert "could not be read" in str(e.value)
        assert str(store_cfg) not in capsys.readouterr().err

    def test_rotation_replaces_the_cached_connection(self, store_cfg):
        old = private_store("app-a")
        store_marker_connection(old)
        (store_cfg / "tile-key").write_text("TK2")
        new = private_store("app-a")
        assert new != old and new.credentials()[0] == "TK2"
        store_marker_connection(new)
        with _store_cons_lock:
            held = [k[1] for k in _store_cons if k[0] == "marker" and k[1].namespace == new.namespace]
        assert held == [new]
