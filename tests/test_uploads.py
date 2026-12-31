"""The private upload store (#586).

Conversion and storage run against a local UPLOAD_BASE. Key scoping is checked
with which_secret(), so none of this needs S3.
"""
import json

import duckdb
import pytest

import uploads
from queryworker import WarmWorker, isolated_db

BOX = {"type": "Polygon", "coordinates": [[[-122.3, 37.8], [-122.2, 37.8], [-122.2, 37.9],
                                           [-122.3, 37.9], [-122.3, 37.8]]]}
# Two parts: a ~0.9 km2 square and one too small to hold a res-10 cell centre.
MULTI = {"type": "MultiPolygon", "coordinates": [
    [[[-120, 38], [-119.99, 38], [-119.99, 38.01], [-120, 38.01], [-120, 38]]],
    [[[-121, 38], [-120.9999, 38], [-120.9999, 38.0001], [-121, 38]]]]}
POINT = {"type": "Point", "coordinates": [-122.26, 37.87]}
# A V-shaped sliver about 1 cm wide with arms about 1 km long. It holds no
# res-10 cell centre, and its centroid lies in the open V, far from both arms.
SLIVER = {"type": "Polygon", "coordinates": [[
    [-121.5, 38], [-121.49, 38.005], [-121.49, 38.0049999], [-121.4999998, 38],
    [-121.49, 37.9950001], [-121.49, 37.995], [-121.5, 38]]]}


def geojson(*geoms):
    return json.dumps({"type": "FeatureCollection", "features": [
        {"type": "Feature", "properties": {"name": f"f{i}", "n": i}, "geometry": g}
        for i, g in enumerate(geoms, 1)]}).encode()


@pytest.fixture
def local_base(monkeypatch, tmp_path):
    monkeypatch.setenv("UPLOAD_BASE", str(tmp_path / "uploads"))
    for var in ("UPLOAD_READ_KEY_ID", "UPLOAD_READ_SECRET", "TILE_BUCKET_PRIVATE", "TILE_BUCKET_BASE"):
        monkeypatch.delenv(var, raising=False)
    return tmp_path / "uploads"


@pytest.fixture
def bucket_env(monkeypatch):
    monkeypatch.delenv("UPLOAD_BASE", raising=False)
    monkeypatch.setenv("TILE_BUCKET_BASE", "s3://private-tiles-x/dev")
    monkeypatch.setenv("TILE_BUCKET_PRIVATE", "1")
    monkeypatch.setenv("TILE_WRITE_ENDPOINT", "rustfs.example.org")
    monkeypatch.setenv("TILE_WRITE_KEY_ID", "WRITE-ID")
    monkeypatch.setenv("TILE_WRITE_SECRET", "write-secret")
    monkeypatch.setenv("UPLOAD_READ_KEY_ID", "READ-ID")
    monkeypatch.setenv("UPLOAD_READ_SECRET", "read-secret")


def rows(path, sql="SELECT * FROM t"):
    con = duckdb.connect()
    con.sql(f"CREATE VIEW t AS SELECT * FROM read_parquet('{path}')")
    return con.sql(sql).fetchall()


class TestConfig:
    def test_off_unless_asked_for(self, monkeypatch):
        for var in ("UPLOAD_BASE", "UPLOAD_READ_KEY_ID"):
            monkeypatch.delenv(var, raising=False)
        monkeypatch.setenv("TILE_BUCKET_BASE", "s3://private-tiles-x/dev")
        monkeypatch.setenv("TILE_BUCKET_PRIVATE", "1")
        assert not uploads.enabled()
        assert uploads.problem() is None

    def test_base_is_the_bucket_root(self, bucket_env):
        # The 30-day lifecycle rule matches uploads/ at the bucket root.
        assert uploads.upload_base() == "s3://private-tiles-x/uploads"
        assert uploads.enabled()

    def test_refused_without_a_private_bucket(self, bucket_env, monkeypatch):
        monkeypatch.delenv("TILE_BUCKET_PRIVATE")
        assert "no private tile bucket" in uploads.problem()

    def test_refused_in_a_public_bucket(self, bucket_env, monkeypatch):
        monkeypatch.setenv("UPLOAD_BASE", "s3://public-output/uploads")
        assert "public-*" in uploads.problem()

    def test_refused_without_the_write_key(self, bucket_env, monkeypatch):
        monkeypatch.delenv("TILE_WRITE_KEY_ID")
        assert "tile key" in uploads.problem()


class TestReadScope:
    WHICH = "SELECT name FROM which_secret('{}', 's3')"

    def test_caller_reads_only_its_own_prefix(self, bucket_env):
        own = "s3://private-tiles-x/uploads/app-a/abc.parquet"
        with isolated_db("", grantee="app-a") as conn:
            assert conn.sql(self.WHICH.format(own)).fetchall() == [("upload_read",)]
            for other in ("s3://private-tiles-x/uploads/app-b/abc.parquet",
                          "s3://private-tiles-x/uploads/app-ab/abc.parquet",
                          "s3://private-tiles-x/dev/hex/abc/x.parquet"):
                assert conn.sql(self.WHICH.format(other)).fetchall() == [("s3",)]

    def test_no_read_key_without_a_caller(self, bucket_env):
        assert uploads.read_secret_sql("") is None
        assert uploads.read_secret_sql("../x") is None
        with isolated_db("", grantee="") as conn:
            names = [r[0] for r in conn.sql("SELECT name FROM duckdb_secrets()").fetchall()]
            assert "upload_read" not in names

    def test_worker_redacts_the_read_key(self, bucket_env):
        pool = WarmWorker(setup_sql="")
        pool.start()
        try:
            text = pool.run("SELECT 'READ-ID' AS k", grantee="app-a")
            assert "READ-ID" not in text
        finally:
            pool.close()


class TestStore:
    def test_small_concave_part_gets_a_cell_it_touches(self, local_base):
        r = uploads.store_upload("app-a", geojson(SLIVER))
        assert r["rows"] == 1
        con = duckdb.connect()
        con.sql("LOAD spatial; LOAD h3")
        touches = con.sql(
            f"SELECT ST_Intersects(ST_GeomFromText(h3_cell_to_boundary_wkt(h10)), "
            f"ST_GeomFromGeoJSON('{json.dumps(SLIVER)}')) "
            f"FROM read_parquet('{r['path']}')").fetchall()[0][0]
        assert touches

    def test_polygons_points_and_parts(self, local_base):
        r = uploads.store_upload("app-a", geojson(BOX, MULTI, POINT))
        assert r["path"].startswith(f"{local_base}/app-a/") and r["path"].endswith(".parquet")
        assert not r["existed"]
        names = [c["name"] for c in r["columns"]]
        assert names[:3] == ["feature", "name", "n"]
        assert {"part", "geometry", "h0", "h8", "h10"} <= set(names)
        got = rows(r["path"], "SELECT feature, part, geometry IS NOT NULL, count(*) "
                              "FROM t GROUP BY ALL ORDER BY 1, 2")
        assert got[0][:3] == (1, 1, False) and got[0][3] > 1000
        assert got[1][:3] == (2, 1, False) and got[1][3] > 10
        assert got[2] == (2, 2, False, 1)  # one cell under a point inside the part
        assert got[3] == (3, None, True, 1)
        # The point's cells, and rows sorted by h0.
        point = rows(r["path"], "SELECT h0, h8 FROM t WHERE feature = 3")[0]
        assert point == (577199624117288959, 613196572481552383)
        h0s = [x[0] for x in rows(r["path"], "SELECT h0 FROM t")]
        assert h0s == sorted(h0s)

    def test_same_file_is_not_written_again(self, local_base):
        first = uploads.store_upload("app-a", geojson(POINT))
        again = uploads.store_upload("app-a", geojson(POINT))
        assert again["path"] == first["path"] and again["existed"]
        other = uploads.store_upload("app-b", geojson(POINT))
        assert other["path"] != first["path"] and not other["existed"]

    def test_feature_id_property(self, local_base):
        # GDAL takes a feature `id` as its FID, and adds no OGC_FID column.
        body = json.dumps({"type": "FeatureCollection", "features": [
            {"type": "Feature", "id": 7, "properties": {"id": 7}, "geometry": POINT}]}).encode()
        r = uploads.store_upload("app-a", body)
        assert "OGC_FID" not in [c["name"] for c in r["columns"]]

    def test_parquet_without_geometry_is_kept_as_is(self, local_base, tmp_path):
        src = tmp_path / "plain.parquet"
        duckdb.sql(f"COPY (SELECT range AS i, 'x' AS s FROM range(5)) TO '{src}'")
        r = uploads.store_upload("app-a", src.read_bytes())
        assert r["rows"] == 5 and [c["name"] for c in r["columns"]] == ["i", "s"]

    @pytest.mark.parametrize("body,status", [(b"", 400), (b"hello", 415), (b"PAR1 not parquet", 415)])
    def test_refused_bodies(self, local_base, body, status):
        with pytest.raises(uploads.UploadError) as e:
            uploads.store_upload("app-a", body)
        assert e.value.status == status

    def test_size_cap(self, local_base, monkeypatch):
        monkeypatch.setenv("UPLOAD_MAX_BYTES", "10")
        with pytest.raises(uploads.UploadError) as e:
            uploads.store_upload("app-a", geojson(POINT))
        assert e.value.status == 413

    @pytest.mark.parametrize("caller", ["", "../x", "a/b"])
    def test_needs_a_named_token(self, local_base, caller):
        with pytest.raises(uploads.UploadError) as e:
            uploads.store_upload(caller, geojson(POINT))
        assert e.value.status == 403

    def test_off_answers_404(self, monkeypatch):
        for var in ("UPLOAD_BASE", "UPLOAD_READ_KEY_ID"):
            monkeypatch.delenv(var, raising=False)
        with pytest.raises(uploads.UploadError) as e:
            uploads.store_upload("app-a", geojson(POINT))
        assert e.value.status == 404

    def test_bad_geojson_is_a_400(self, local_base):
        with pytest.raises(uploads.UploadError) as e:
            uploads.store_upload("app-a", b'{"type": "FeatureCollection", "features": [}')
        assert e.value.status == 400

    def test_parser_reads_only_its_directory(self, tmp_path):
        con = uploads._parse_connection(str(tmp_path / "work"))
        try:
            with pytest.raises(duckdb.Error):
                con.sql("SELECT * FROM read_text('/etc/passwd')").fetchall()
        finally:
            con.close()


class TestPublicBase:
    """Public callers' uploads outside the private bucket (#689)."""

    @pytest.fixture
    def public(self, local_base, monkeypatch, tmp_path):
        monkeypatch.setenv("PUBLIC_UPLOAD_BASE", str(tmp_path / "public"))
        monkeypatch.setenv("PRIVATE_CALLERS", "app-p")
        for var in ("TILE_STORES", "S3_SOURCES", "S3_SOURCES_PRIVATE"):
            monkeypatch.delenv(var, raising=False)
        return tmp_path / "public"

    def test_public_upload_has_a_random_name(self, public):
        import hashlib
        body = geojson(POINT)
        first, again = (uploads.store_upload("app-a", body) for _ in range(2))
        assert first["path"].startswith(f"{public}/app-a/") and first["rows"] == 1
        assert first["path"] != again["path"] and not again["existed"]
        assert hashlib.sha256(body).hexdigest() not in first["path"]
        assert rows(first["path"], "SELECT count(*) FROM t") == [(1,)]

    def test_private_upload_stays(self, public, local_base):
        r = uploads.store_upload("app-p", geojson(POINT))
        assert r["path"].startswith(f"{local_base}/app-p/")
        assert uploads.store_upload("app-p", geojson(POINT))["existed"]

    def test_private_caller_needs_the_private_store(self, public, monkeypatch):
        monkeypatch.delenv("UPLOAD_BASE")
        assert uploads.enabled_for("app-a") and not uploads.enabled_for("app-p")
        with pytest.raises(uploads.UploadError) as e:
            uploads.store_upload("app-p", geojson(POINT))
        assert e.value.status == 404 and uploads.problem() is None

    def test_writer_holds_no_server_key(self, bucket_env, monkeypatch, tmp_path):
        monkeypatch.setenv("PUBLIC_UPLOAD_BASE", "s3://public-output/uploads")
        con = uploads._public_writer_connection(str(tmp_path))
        got = con.sql("SELECT name, secret_string FROM duckdb_secrets()").fetchall()
        assert [g[0] for g in got] == ["s3"] and "WRITE-ID" not in got[0][1]
        con.close()

    def test_base_must_be_s3(self, bucket_env, monkeypatch):
        monkeypatch.setenv("PUBLIC_UPLOAD_BASE", "https://example.org/x")
        assert "PUBLIC_UPLOAD_BASE" in uploads.problem()


class TestRoute:
    """PUT /uploads behind the bearer middleware, as server.py mounts it."""

    @pytest.fixture
    def client(self, local_base, monkeypatch):
        from starlette.applications import Starlette
        from starlette.routing import Route
        from starlette.testclient import TestClient
        import server
        monkeypatch.setattr(server, "_MCP_AUTH_TOKENS", {"app-a": "tok-a"})
        monkeypatch.setattr(server, "_MCP_AUTH_TOKEN", "")
        app = Starlette(routes=[Route("/uploads", server._put_upload, methods=["PUT"])])
        app.add_middleware(server._BearerAuthMiddleware)
        return TestClient(app)

    def test_stores_for_the_token(self, client, local_base):
        r = client.put("/uploads", content=geojson(POINT), headers={"Authorization": "Bearer tok-a"})
        assert r.status_code == 200
        assert r.json()["path"].startswith(f"{local_base}/app-a/")

    def test_needs_a_token(self, client):
        assert client.put("/uploads", content=geojson(POINT)).status_code == 401

    def test_size_cap(self, client, monkeypatch):
        monkeypatch.setenv("UPLOAD_MAX_BYTES", "10")
        r = client.put("/uploads", content=geojson(POINT), headers={"Authorization": "Bearer tok-a"})
        assert r.status_code == 413

    def test_a_stalled_store_ends_in_503(self, client, monkeypatch):
        import threading
        import time
        release = threading.Event()
        monkeypatch.setenv("UPLOAD_TIME_LIMIT", "0.2")
        monkeypatch.setattr(uploads, "store_upload", lambda *a: release.wait(5))
        t = time.monotonic()
        r = client.put("/uploads", content=geojson(POINT), headers={"Authorization": "Bearer tok-a"})
        waited = time.monotonic() - t
        release.set()
        assert r.status_code == 503 and "Try it again" in r.json()["error"]
        assert waited < 3

    def test_refused_while_storage_is_unreachable(self, client, monkeypatch):
        import server
        health = server.storagehealth.HEALTH
        monkeypatch.setattr(health, "_failing", True)
        monkeypatch.setattr(health, "check", lambda: False)
        r = client.put("/uploads", content=geojson(POINT), headers={"Authorization": "Bearer tok-a"})
        assert r.status_code == 503


class TestExists:
    """On S3, glob() of an exact path returns it even when it does not exist
    (seen on dev, #586), so the check lists with a trailing wildcard."""

    class _Con:
        def __init__(self, files):
            self.files, self.seen = files, []

        def sql(self, q):
            self.seen.append(q)
            files = self.files

            class _Rel:
                def fetchall(self):
                    return [(f,) for f in files]
            return _Rel()

    def test_lists_with_a_wildcard(self):
        con = self._Con([])
        assert uploads._exists(con, "s3://b/u/x.parquet") is False
        assert "glob('s3://b/u/x.parquet*')" in con.seen[0]

    def test_needs_an_exact_match(self):
        assert uploads._exists(self._Con(["s3://b/u/x.parquet"]), "s3://b/u/x.parquet")
        assert not uploads._exists(self._Con(["s3://b/u/x.parquet.tmp"]), "s3://b/u/x.parquet")
