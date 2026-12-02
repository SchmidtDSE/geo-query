"""Private tile stores for callers with granted sources (#583).

Builds a real pyramid into a local private store and serves it through the
tile routes, so none of this needs S3 or the server module.
"""
import json

import pytest
from starlette.applications import Starlette
from starlette.middleware.base import BaseHTTPMiddleware
from starlette.routing import Route
from starlette.testclient import TestClient

from auth import CALLER_TOKEN
from tiles.db import build_tile_connection, store_marker_connection, store_writer_connection
from tiles.endpoint import serve_metadata, serve_tile
from tiles.pyramid import build_hex_tiles, prepare_hex_tiles
from tiles.store import TileStoreError, private_store, public_store, store_for_caller, store_for_namespace

GRANT = {
    "name": "app_a_private",
    "callers": ["app-a"],
    "secret": {"endpoint": "s3.example.org", "scope": "s3://app-a-private",
               "key_id": "AKIA-APP-A", "secret": "app-a-secret"},
}
SQL = """
    SELECT h3_latlng_to_cell(lat, lng, 5) AS h5, 1.0 AS val
    FROM (SELECT 36 + (i % 30) / 10.0 AS lat, -121 - (i % 25) / 10.0 AS lng FROM range(500) t(i))
"""


@pytest.fixture
def stores(tmp_path, monkeypatch):
    public, private = tmp_path / "public", tmp_path / "private"
    public.mkdir()
    private.mkdir()
    monkeypatch.setenv("TILE_BUCKET_BASE", str(public))
    monkeypatch.setenv("MCP_PUBLIC_BASE_URL", "http://mcp.test")
    monkeypatch.setenv("S3_SOURCES", json.dumps([GRANT]))
    monkeypatch.setenv("TILE_STORES", json.dumps(
        {"app-a": {"base": str(private), "url_base": "http://app-a.test/mcp"}}))
    return public, private


class TestStoreChoice:
    def test_ungranted_caller_uses_the_public_store(self, stores):
        assert store_for_caller("app-b") == public_store()
        assert store_for_caller("") == public_store()

    def test_granted_caller_uses_its_private_store(self, stores):
        store = store_for_caller("app-a")
        assert store.private and store.owner == "app-a"
        assert store.namespace == "hex-app-a"
        assert store.tile_url_template("abc").startswith("http://app-a.test/mcp/tiles/hex-app-a/abc/")

    def test_granted_caller_without_a_store_is_refused(self, stores, monkeypatch):
        monkeypatch.delenv("TILE_STORES")
        with pytest.raises(TileStoreError):
            store_for_caller("app-a")

    def test_malformed_config_gives_no_private_store(self, stores, monkeypatch, capsys):
        monkeypatch.setenv("TILE_STORES", "[not json")
        assert private_store("app-a") is None
        with pytest.raises(TileStoreError):
            store_for_caller("app-a")
        assert "TILE_STORES" in capsys.readouterr().err

    def test_namespaces(self, stores):
        assert store_for_namespace("hex") == public_store()
        assert store_for_namespace("hex-app-a").owner == "app-a"
        assert store_for_namespace("hex-app-b") is None
        assert store_for_namespace("hex-../x") is None
        assert store_for_namespace("other") is None

    def test_store_secret_is_scoped_to_its_base(self, monkeypatch):
        monkeypatch.setenv("TILE_STORES", json.dumps({"app-a": {
            "base": "s3://app-a-private/tiles/", "endpoint": "s3.example.org",
            "key_id": "K", "secret": "S"}}))
        store = private_store("app-a")
        assert store.base == "s3://app-a-private/tiles"
        assert "SCOPE 's3://app-a-private/tiles'" in store.secret_sql()
        assert store.credentials() == ("K", "S")


class TestConnections:
    WHICH = "SELECT name FROM which_secret('s3://app-a-private/data.parquet', 's3')"

    def test_build_source_holds_grants_only_for_the_grantee(self, stores):
        for grantee, expected in (("app-a", "app_a_private"), ("", "s3")):
            con = build_tile_connection(threads=1, grantee=grantee)
            try:
                assert con.sql(self.WHICH).fetchall() == [(expected,)]
            finally:
                con.close()

    def test_private_writer_holds_the_store_key_and_no_grants(self, monkeypatch):
        monkeypatch.setenv("S3_SOURCES", json.dumps([GRANT]))
        monkeypatch.setenv("TILE_STORES", json.dumps({"app-a": {
            "base": "s3://app-a-tiles", "endpoint": "s3.example.org", "key_id": "K", "secret": "S"}}))
        con = store_writer_connection(private_store("app-a"), threads=1)
        try:
            names = {r[0] for r in con.sql("SELECT name FROM duckdb_secrets()").fetchall()}
            assert names == {"tile_store"}
        finally:
            con.close()


def _build(store, grantee):
    con = build_tile_connection(threads=2, grantee=grantee)
    writer = store_writer_connection(store, threads=2) if store.private else None
    try:
        plan = prepare_hex_tiles(con=con, sql=SQL, agg="AVG", finest_res=5, min_res=2,
                                 store=store,
                                 meta_con=store_marker_connection(store).cursor() if store.private else None)
        build_hex_tiles(con, plan, writer_con=writer)
        return plan
    finally:
        con.close()
        if writer is not None:
            writer.close()


class _TestToken(BaseHTTPMiddleware):
    """Stands in for the bearer middleware: the X-Test-Token header names the caller."""
    async def dispatch(self, request, call_next):
        reset = CALLER_TOKEN.set(request.headers.get("X-Test-Token", ""))
        try:
            return await call_next(request)
        finally:
            CALLER_TOKEN.reset(reset)


@pytest.fixture
def client(stores):
    con = build_tile_connection()
    app = Starlette(routes=[
        Route("/tiles/{namespace}/{name}/{z:int}/{x:int}/{y:int}.pbf", serve_tile),
        Route("/tiles/{namespace}/{name}/metadata.json", serve_metadata, methods=["GET"]),
    ])
    app.add_middleware(_TestToken)
    app.state.tile_con = con
    yield TestClient(app)
    con.close()


class TestPrivateTiles:
    def test_pyramid_goes_to_the_private_store_under_its_own_hash(self, stores):
        public, private = stores
        priv = _build(store_for_caller("app-a"), "app-a")
        pub = _build(public_store(), "")
        assert priv["hash"] != pub["hash"]  # the owner is part of the key
        assert (private / "hex" / priv["hash"] / "metadata.json").exists()
        assert not (public / "hex" / priv["hash"]).exists()
        assert "/tiles/hex-app-a/" in priv["tile_url_template"]

    def test_served_only_to_the_owner(self, stores, client):
        h = _build(store_for_caller("app-a"), "app-a")["hash"]
        meta = f"/tiles/hex-app-a/{h}/metadata.json"
        tile = f"/tiles/hex-app-a/{h}/5/5/12.pbf"
        r = client.get(meta, headers={"X-Test-Token": "app-a"})
        assert r.status_code == 200
        assert r.headers["cache-control"].startswith("private")
        assert client.get(tile, headers={"X-Test-Token": "app-a"}).status_code in (200, 204)
        for who in ("app-b", ""):
            assert client.get(meta, headers={"X-Test-Token": who}).status_code == 404
            assert client.get(tile, headers={"X-Test-Token": who}).status_code == 404
        # Nor through the public namespace.
        assert client.get(f"/tiles/hex/{h}/metadata.json").status_code == 404

    def test_public_tiles_stay_public(self, stores, client):
        h = _build(public_store(), "")["hash"]
        r = client.get(f"/tiles/hex/{h}/metadata.json")
        assert r.status_code == 200
        assert r.headers["cache-control"].startswith("public")
