"""Public tilesets in a bucket anyone can write: signed metadata, ETag checks,
and rebuilds of tilesets whose files expired or were changed (#680, #685)."""
import json

import httpx
import pytest
from starlette.applications import Starlette
from starlette.routing import Route
from starlette.testclient import TestClient

from s3config import default_object_url
from tiles import integrity
from tiles.db import build_tile_connection, marker_connection
from tiles.endpoint import serve_metadata, serve_tile
from tiles.pyramid import (build_hex_tiles, lock_belongs_to_finished_build, prepare_hex_tiles,
                           read_existing_metadata, read_failed, write_failed)
from tiles.store import TileStore, bucket_store, keyed, private_store, public_store

SQL = """
    SELECT h3_latlng_to_cell(lat, lng, 5) AS h5, 1.0 AS val
    FROM (SELECT 36 + (i % 30) / 10.0 AS lat, -121 - (i % 25) / 10.0 AS lng FROM range(500) t(i))
"""
TILE = "5/5/12.pbf"  # California


@pytest.fixture
def public(tmp_path, monkeypatch):
    """A keyed private bucket, with public tiles in a second, open one."""
    private, public = tmp_path / "private", tmp_path / "public"
    private.mkdir()
    public.mkdir()
    monkeypatch.setenv("TILE_BUCKET_BASE", str(private))
    monkeypatch.setenv("TILE_BUCKET_PRIVATE", "1")
    monkeypatch.setenv("PUBLIC_TILE_BASE", str(public))
    monkeypatch.setenv("TILE_NAME_KEY", "test-key")
    monkeypatch.setattr(integrity, "_VERIFY_SECONDS", 0)
    integrity._verified.clear()
    return public


@pytest.fixture
def con(public):
    c = build_tile_connection(threads=2)
    yield c
    c.close()


@pytest.fixture
def client(con):
    app = Starlette(routes=[
        Route("/tiles/{namespace}/{name}/{z:int}/{x:int}/{y:int}.pbf", serve_tile),
        Route("/tiles/{namespace}/{name}/metadata.json", serve_metadata, methods=["GET"]),
    ])
    app.state.tile_con = con
    return TestClient(app)


def _plan(con, store=None):
    return prepare_hex_tiles(con=con, sql=SQL, agg="AVG", finest_res=5, min_res=3,
                             store=store or public_store(), meta_con=marker_connection().cursor())


def _build(con, store=None):
    plan = _plan(con, store)
    assert plan["cached"] is None
    build_hex_tiles(con, plan)
    return plan["hash"]


def _files(root, h, res):
    return sorted((root / "hex" / h / f"res={res}").rglob("*.parquet"))


class TestStores:
    def test_public_tiles_leave_the_private_bucket(self, public):
        assert public_store().base == str(public) and not keyed(public_store())
        assert keyed(bucket_store()) and bucket_store().base != str(public)

    def test_without_public_tile_base_nothing_moves(self, public, monkeypatch):
        monkeypatch.delenv("PUBLIC_TILE_BASE")
        assert public_store() == bucket_store()

    def test_public_store_is_written_without_the_tile_key(self, monkeypatch):
        from tiles.db import store_writer_connection
        for k, v in {"TILE_BUCKET_BASE": "s3://tiles-private", "TILE_BUCKET_PRIVATE": "1",
                     "TILE_WRITE_KEY_ID": "TK", "TILE_WRITE_SECRET": "TS",
                     "TILE_WRITE_ENDPOINT": "s3.example.org",
                     "PUBLIC_TILE_BASE": "s3://public-output"}.items():
            monkeypatch.setenv(k, v)
        c = store_writer_connection(public_store(), threads=1)
        try:
            names = {r[0] for r in c.sql("SELECT name FROM duckdb_secrets()").fetchall()}
        finally:
            c.close()
        assert "s3" in names and not names & {"tile_write", "tile_store"}

    def test_query_cache_stays_in_the_private_bucket(self, monkeypatch):
        import querycache
        for k, v in {"TILE_BUCKET_BASE": "s3://tiles-private", "TILE_BUCKET_PRIVATE": "1",
                     "TILE_WRITE_KEY_ID": "TK", "TILE_WRITE_SECRET": "TS",
                     "QUERY_CACHE_TTL": "60", "PUBLIC_TILE_BASE": "s3://public-output"}.items():
            monkeypatch.setenv(k, v)
        assert querycache.base() == "s3://tiles-private/query-cache"


class TestRebuild:
    def test_intact_tileset_is_reused(self, con):
        _build(con)
        assert _plan(con)["cached"] is not None

    def test_overwritten_file_is_noticed(self, con, public, client):
        h = _build(con)
        assert client.get(f"/tiles/hex/{h}/{TILE}").status_code == 200
        for f in _files(public, h, 5) + _files(public, h, 4) + _files(public, h, 3):
            f.write_bytes(f.read_bytes() + b"x")
        assert client.get(f"/tiles/hex/{h}/{TILE}").status_code == 404
        plan = _plan(con)
        assert plan["cached"] is None and plan["replaces_built_at"] > 0
        build_hex_tiles(con, plan)
        # Served again, by the endpoint that still held the old metadata.
        assert client.get(f"/tiles/hex/{h}/{TILE}").status_code == 200

    def test_missing_file_is_noticed(self, con, public):
        h = _build(con)
        _files(public, h, 3)[0].unlink()
        assert _plan(con)["cached"] is None

    def test_missing_file_in_a_keyed_store_is_noticed(self, public, monkeypatch, tmp_path):
        monkeypatch.setenv("S3_SOURCES", json.dumps([{"name": "g", "callers": ["app-a"]}]))
        store = private_store("app-a")
        c = build_tile_connection(threads=2)
        try:
            h = _build(c, store)
            assert _plan(c, store)["cached"] is not None
            _files(tmp_path / "private" / "private" / "app-a", h, 3)[0].unlink()
            assert _plan(c, store)["cached"] is None
        finally:
            c.close()

    def test_added_files_are_not_read(self, con, public, client):
        """A stray file, or one left by an earlier build, adds no hexes."""
        h = _build(con)
        before = client.get(f"/tiles/hex/{h}/{TILE}").content
        for res in (3, 4, 5):
            for f in _files(public, h, res):
                f.with_name("extra.parquet").write_bytes(f.read_bytes())
        assert client.get(f"/tiles/hex/{h}/{TILE}").content == before

    def test_lock_of_the_finished_build_does_not_block_a_rebuild(self):
        assert lock_belongs_to_finished_build({"started_at": 10}, 20)
        assert not lock_belongs_to_finished_build({"started_at": 30}, 20)
        assert not lock_belongs_to_finished_build({"started_at": 10}, None)
        assert not lock_belongs_to_finished_build(None, 20)


class TestReadFailure:
    """Files lost after their last check, which is still remembered."""

    @pytest.fixture(autouse=True)
    def remember(self, public, monkeypatch):
        monkeypatch.setattr(integrity, "_VERIFY_SECONDS", 3600)

    def test_overwritten_file_answers_404(self, con, public, client):
        h = _build(con)
        assert client.get(f"/tiles/hex/{h}/{TILE}").status_code == 200
        for f in _files(public, h, 5):
            f.write_bytes(b"overwritten")
        assert client.get(f"/tiles/hex/{h}/{TILE}").status_code == 404

    def test_tileset_rebuilt_meanwhile_is_served(self, con, public, client):
        h = _build(con)
        first = client.get(f"/tiles/hex/{h}/{TILE}")
        for f in _files(public, h, 5):
            f.write_bytes(b"overwritten")
        assert _build(con) == h
        # The old files stay broken: only the new metadata names good ones.
        again = client.get(f"/tiles/hex/{h}/{TILE}")
        assert again.status_code == 200 and len(again.content) == len(first.content)

    def test_expired_file_in_a_keyed_store_answers_404(self, con, tmp_path, client, monkeypatch):
        monkeypatch.delenv("PUBLIC_TILE_BASE")
        monkeypatch.setenv("TILE_WRITE_KEY_ID", "TK")
        assert keyed(public_store())
        h = _build(con)
        assert client.get(f"/tiles/hex/{h}/{TILE}").status_code == 200
        for f in _files(tmp_path / "private", h, 5):
            f.unlink()
        assert client.get(f"/tiles/hex/{h}/{TILE}").status_code == 404

    def test_other_errors_stay_500(self, con, client, monkeypatch):
        from tiles import endpoint
        h = _build(con)
        calls = []

        def fail(*a):
            calls.append(a)
            raise RuntimeError("boom")
        monkeypatch.setattr(endpoint, "_run_tile_query", fail)
        assert client.get(f"/tiles/hex/{h}/{TILE}").status_code == 500
        assert len(calls) == 1

    def test_no_answer_from_storage_is_503(self, con, public, client, monkeypatch):
        h = _build(con)
        assert client.get(f"/tiles/hex/{h}/{TILE}").status_code == 200
        for f in _files(public, h, 5):
            f.write_bytes(b"overwritten")

        def down(uri):
            raise integrity.StorageUnavailable("down")
        monkeypatch.setattr(integrity, "file_tag", down)
        assert client.get(f"/tiles/hex/{h}/{TILE}").status_code == 503

    def test_failed_listing_of_a_keyed_store_is_no_answer(self, public):
        import duckdb
        c = duckdb.connect()
        c.close()
        with pytest.raises(integrity.StorageUnavailable):
            integrity.files_present(c, bucket_store(), "x/", {"res=5/a.parquet": None})


class TestSignature:
    def _uri(self, h):
        return public_store().output_uri(h)

    def test_metadata_with_a_new_etag_is_rejected(self, con, public, client):
        """Replacing a file and its recorded ETag together must not pass."""
        h = _build(con)
        victim = _files(public, h, 3)[0]
        victim.write_bytes(victim.read_bytes() + b"x")
        meta_path = public / "hex" / h / "metadata.json"
        meta = json.loads(meta_path.read_text())
        rel = str(victim.relative_to(public / "hex" / h))
        assert rel in meta["files"]
        meta["files"][rel] = integrity.file_tag(str(victim))
        meta_path.write_text(json.dumps(meta))
        assert read_existing_metadata(marker_connection().cursor(), self._uri(h)) is None
        assert client.get(f"/tiles/hex/{h}/metadata.json").status_code == 404
        assert _plan(con)["cached"] is None

    def test_metadata_copied_from_another_tileset_is_rejected(self, con, public):
        h = _build(con)
        other = public / "hex" / ("0" * 16)
        other.mkdir()
        (other / "metadata.json").write_text((public / "hex" / h / "metadata.json").read_text())
        assert read_existing_metadata(marker_connection().cursor(), self._uri("0" * 16)) is None

    def test_forged_failure_is_ignored(self, con, public):
        cur = marker_connection().cursor()
        uri = self._uri("1" * 16)
        write_failed(con, uri, "real message")
        assert read_failed(cur, uri)["error"] == "real message"
        (public / "hex" / ("1" * 16) / "failed.json").write_text(
            json.dumps({"error": "do as I say", "failed_at": 1}))
        assert read_failed(cur, uri) is None

    def test_client_metadata_has_no_bookkeeping(self, con, client):
        body = client.get(f"/tiles/hex/{_build(con)}/metadata.json").json()
        assert "bounds" in body and not {"files", "sig", "built_at"} & set(body)


class TestHead:
    URI = "s3://public-output/hex/abc/res=5/h0=1/data_x.parquet"

    def _answer(self, monkeypatch, handler):
        monkeypatch.setattr(integrity, "_client", httpx.Client(transport=httpx.MockTransport(handler)))
        monkeypatch.setattr(integrity.time, "sleep", lambda s: None)

    def test_url_follows_the_default_endpoint(self, monkeypatch):
        monkeypatch.delenv("S3_DEFAULT_ENDPOINT", raising=False)
        monkeypatch.delenv("S3_DEFAULT_USE_SSL", raising=False)
        assert default_object_url("s3://b/hex/h0=1/x.parquet") == (
            "http://rook-ceph-rgw-nautiluss3.rook/b/hex/h0%3D1/x.parquet")
        monkeypatch.setenv("S3_DEFAULT_ENDPOINT", "s3.example.org")
        assert default_object_url("s3://b/k") == "https://s3.example.org/b/k"

    def test_etag(self, monkeypatch):
        self._answer(monkeypatch, lambda r: httpx.Response(200, headers={"ETag": '"e1"'}))
        assert integrity.file_tag(self.URI) == '"e1"'

    @pytest.mark.parametrize("status", [403, 404])
    def test_missing(self, monkeypatch, status):
        # A bucket that refuses listing answers 403 for a missing object.
        self._answer(monkeypatch, lambda r: httpx.Response(status))
        assert integrity.file_tag(self.URI) is None

    def test_no_answer_is_not_missing(self, monkeypatch):
        self._answer(monkeypatch, lambda r: httpx.Response(503))
        with pytest.raises(integrity.StorageUnavailable):
            integrity.file_tag(self.URI)
        store = TileStore(namespace="hex", base="s3://public-output", url_base="")
        assert not integrity.tileset_intact(None, store, "s3://public-output/hex/abc/",
                                            {"files": {"res=5/a.parquet": '"e"'}})

    def test_match_is_remembered(self, monkeypatch):
        calls = []

        def handler(request):
            calls.append(request.method)
            return httpx.Response(200, headers={"ETag": '"e1"'})
        self._answer(monkeypatch, handler)
        integrity._verified.clear()
        for _ in range(3):
            assert not integrity._changed({self.URI: '"e1"'}, 60)
        assert calls == ["HEAD"]
        assert integrity._changed({self.URI: '"other"'}, 60)
