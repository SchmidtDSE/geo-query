"""Private exports (#388). No server import: safe to run anywhere."""
import json
import os

import duckdb
import pytest

import exports
import tiles.store as store_mod
from queryworker import isolated_db


@pytest.fixture
def local_store(tmp_path, monkeypatch):
    """`app` with a TILE_STORES entry on a local directory (no key)."""
    base = tmp_path / "app-store"
    monkeypatch.setenv("TILE_STORES", json.dumps({"app": {"base": str(base),
                                                           "url_base": "https://app.example.org"}}))
    monkeypatch.setenv("EXPORT_WORK_ROOT", str(tmp_path / "work"))
    return base


def _parquet(path, rows=3):
    con = duckdb.connect()
    con.sql("LOAD spatial")
    con.sql(f"COPY (SELECT i AS id, 'n' || i AS name, ST_Point(i, i) AS geom "
            f"FROM range({rows}) t(i)) TO '{path}' (FORMAT PARQUET)")
    con.close()


def test_store_for_own_store(local_store):
    store = exports.store_for("app")
    assert store.base == f"{local_store}/exports"
    assert store.owner == "app"
    assert exports.link(store, "app", "x-0123456789abcdef.csv") == \
        "https://app.example.org/exports/app/x-0123456789abcdef.csv"


def test_store_for_bucket_prefix(monkeypatch):
    monkeypatch.delenv("TILE_STORES", raising=False)
    monkeypatch.setenv("TILE_BUCKET_PRIVATE", "1")
    monkeypatch.setenv("TILE_BUCKET_BASE", "s3://private-tiles-x/prod")
    monkeypatch.setenv("TILE_WRITE_KEY_ID", "k")
    monkeypatch.setenv("TILE_WRITE_SECRET", "s")
    monkeypatch.setattr(store_mod, "has_grants", lambda owner: True)
    store = exports.store_for("app")
    # At the bucket root, beside uploads/, so one expiry rule covers every app.
    assert store.base == "s3://private-tiles-x/exports/app"
    assert "SCOPE 's3://private-tiles-x/exports/app'" in store.secret_sql()


def test_store_for_listed_caller_without_a_grant(monkeypatch):
    for name in ("TILE_STORES", "S3_SOURCES", "S3_SOURCES_PRIVATE"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("TILE_BUCKET_PRIVATE", "1")
    monkeypatch.setenv("TILE_BUCKET_BASE", "s3://private-tiles-x/prod")
    monkeypatch.setenv("TILE_WRITE_KEY_ID", "k")
    monkeypatch.setenv("TILE_WRITE_SECRET", "s")
    monkeypatch.setenv("PRIVATE_CALLERS", "app")
    assert exports.store_for("app").base == "s3://private-tiles-x/exports/app"
    assert exports.store_for("other") is None


def test_no_store_for_public_caller(monkeypatch):
    monkeypatch.delenv("TILE_STORES", raising=False)
    monkeypatch.delenv("TILE_BUCKET_PRIVATE", raising=False)
    assert exports.store_for("someone") is None


@pytest.mark.parametrize("fmt,options", [
    ("csv", "FORMAT CSV, HEADER"),
    ("parquet", "FORMAT PARQUET"),
    ("geojson", "FORMAT GDAL, DRIVER 'GeoJSON'"),
])
def test_write_and_read_round_trip(local_store, fmt, options):
    store = exports.store_for("app")
    work = exports.work_dir()
    src = os.path.join(work, "data.parquet")
    _parquet(src)
    name = f"t-0123456789abcdef.{fmt}"
    size = exports.write_object(store, src, name, options)
    body = exports.read_object(store, name)
    assert body is not None and len(body) == size > 0
    if fmt == "csv":
        assert body.decode().splitlines()[0].startswith("id,name")
    if fmt == "geojson":
        doc = json.loads(body)
        assert doc["type"] == "FeatureCollection" and len(doc["features"]) == 3
    exports.remove_work_dir(work)
    assert not os.path.exists(work)


def test_read_refuses_missing_and_oversized(local_store, monkeypatch):
    store = exports.store_for("app")
    work = exports.work_dir()
    src = os.path.join(work, "data.parquet")
    _parquet(src, rows=1000)
    exports.write_object(store, src, "t-0123456789abcdef.csv", "FORMAT CSV, HEADER")
    assert exports.read_object(store, "nope-0123456789abcdef.csv") is None
    monkeypatch.setenv("EXPORT_MAX_BYTES", "10")
    assert exports.read_object(store, "t-0123456789abcdef.csv") is None


def test_names():
    assert exports.NAME.fullmatch("parcels-0123456789abcdef.geojson")
    for bad in ("../x-0123456789abcdef.csv", "x-0123456789abcdef.html", "x.csv", "X-0123456789abcdef.csv"):
        assert not exports.NAME.fullmatch(bad)


def test_admitted_work_dir(local_store, tmp_path):
    work = exports.work_dir()
    assert exports.admitted_work_dir(work) == os.path.realpath(work)
    assert exports.admitted_work_dir(str(tmp_path)) == ""
    assert exports.admitted_work_dir("/etc") == ""
    assert exports.admitted_work_dir(os.path.join(work, "..")) == ""
    assert exports.admitted_work_dir("") == ""


def test_worker_writes_only_its_work_dir(local_store, tmp_path):
    work = exports.work_dir()
    target = os.path.join(work, "data.parquet")
    with isolated_db("", write_dir=work) as conn:
        conn.sql(f"COPY (SELECT 1 AS a) TO '{target}' (FORMAT PARQUET)")
    assert os.path.exists(target)
    with isolated_db("", write_dir=work) as conn, pytest.raises(duckdb.Error):
        conn.sql(f"COPY (SELECT 1 AS a) TO '{tmp_path}/elsewhere.parquet' (FORMAT PARQUET)")
    # A directory outside the work root is not admitted.
    with isolated_db("", write_dir=str(tmp_path)) as conn, pytest.raises(duckdb.Error):
        conn.sql(f"COPY (SELECT 1 AS a) TO '{tmp_path}/x.parquet' (FORMAT PARQUET)")
