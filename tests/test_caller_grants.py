"""Registry sources granted to named callers (#583).

A source with `callers` reaches only query connections for those token names.
Shared connections (tiles, markers) never hold it, so a granted bucket cannot
reach the public tile bucket. `which_secret()` shows which secret a path routes
to, so none of this needs S3.
"""
import json

import pytest

import s3config
from queryworker import WarmWorker, isolated_db

GRANTED = {
    "name": "app_a_private",
    "callers": ["app-a"],
    "secret": {"endpoint": "s3.example.org", "scope": "s3://app-a-private",
               "key_id": "AKIA-APP-A", "secret": "app-a-secret"},
}
PATH = "s3://app-a-private/data.parquet"
WHICH = f"SELECT name FROM which_secret('{PATH}', 's3')"


@pytest.fixture
def granted_env(monkeypatch):
    monkeypatch.setenv("S3_SOURCES", json.dumps([GRANTED]))


def _names(stmts):
    return [s.split("SECRET ", 1)[1].split(" ", 1)[0] for s in stmts]


class TestRegistry:
    def test_granted_entry_is_not_shared(self, granted_env):
        assert "app_a_private" not in _names(s3config.source_secret_sql())
        assert "source_coop" in _names(s3config.source_secret_sql())

    def test_granted_entry_reaches_only_its_callers(self, granted_env):
        assert _names(s3config.granted_secret_sql("app-a")) == ["app_a_private"]
        assert s3config.granted_secret_sql("app-b") == []
        assert s3config.granted_secret_sql("") == []

    def test_callers_as_a_string_grants_nobody(self, monkeypatch, capsys):
        # A bare string would otherwise match "app" by substring.
        monkeypatch.setenv("S3_SOURCES", json.dumps([{**GRANTED, "callers": "app-a"}]))
        assert s3config.granted_secret_sql("app") == []
        assert s3config.granted_secret_sql("app-a") == []
        assert "app_a_private" not in _names(s3config.source_secret_sql())
        assert "granted to nobody" in capsys.readouterr().err

    def test_empty_callers_grants_nobody(self, monkeypatch):
        monkeypatch.setenv("S3_SOURCES", json.dumps([{**GRANTED, "callers": []}]))
        assert s3config.granted_secret_sql("app-a") == []
        assert "app_a_private" not in _names(s3config.source_secret_sql())

    def test_unscoped_grant_is_refused(self, monkeypatch, capsys):
        entry = {**GRANTED, "secret": {k: v for k, v in GRANTED["secret"].items() if k != "scope"}}
        monkeypatch.setenv("S3_SOURCES", json.dumps([entry]))
        assert s3config.granted_secret_sql("app-a") == []
        assert "no secret.scope" in capsys.readouterr().err

    def test_builtin_can_be_granted_by_name(self, monkeypatch):
        monkeypatch.setenv("S3_SOURCES", json.dumps([{"name": "source_coop", "callers": ["app-a"]}]))
        assert "source_coop" not in _names(s3config.source_secret_sql())
        assert _names(s3config.granted_secret_sql("app-a")) == ["source_coop"]


class TestQueryConnection:
    def test_grantee_routes_to_its_secret(self, granted_env):
        with isolated_db("", grantee="app-a") as conn:
            assert conn.sql(WHICH).fetchall() == [("app_a_private",)]

    def test_other_callers_fall_back_to_the_default(self, granted_env):
        for grantee in ("app-b", ""):
            with isolated_db("", grantee=grantee) as conn:
                assert conn.sql(WHICH).fetchall() == [("s3",)]

    def test_worker_applies_the_grant_per_query(self, granted_env):
        # Started after the env is set: workers inherit the server's environment.
        pool = WarmWorker(setup_sql="")
        pool.start()
        try:
            assert "app_a_private" in pool.run(WHICH, grantee="app-a")
            other = pool.run(WHICH, grantee="app-b")
            assert "app_a_private" not in other and "s3" in other
        finally:
            pool.close()


class TestSharedConnections:
    def test_tile_connection_never_holds_a_grant(self, granted_env):
        from tiles.db import build_tile_connection
        con = build_tile_connection()
        try:
            assert con.sql(WHICH).fetchall() == [("s3",)]
        finally:
            con.close()


class TestRedaction:
    def test_granted_credentials_only_for_the_grantee(self, granted_env):
        assert s3config.granted_credentials("app-a") == ("AKIA-APP-A", "app-a-secret")
        assert s3config.granted_credentials("app-b") == ()
        assert s3config.granted_credentials("") == ()

    def test_worker_redacts_a_granted_key_echoed_in_results(self, granted_env):
        pool = WarmWorker(setup_sql="")
        pool.start()
        try:
            text = pool.run("SELECT 'AKIA-APP-A' AS k", grantee="app-a")
            assert "AKIA-APP-A" not in text and "[REDACTED]" in text
        finally:
            pool.close()
