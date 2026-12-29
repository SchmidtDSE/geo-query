"""Download terms (#388). No server import and no network: safe to run anywhere."""
import pytest

import dataterms

H = "https://s3-west.nrp-nautilus.io/public-kba/kba-2026-03"
K = "s3://public-kba/kba-2026-03"
KBA = {
    "id": "kba/kba-2026-03/sites", "title": "Key Biodiversity Areas", "license": "proprietary",
    "glen:download": False,
    "assets": {
        "data": {"href": f"{H}/sites.parquet"},
        "pmtiles": {"href": f"{H}/sites.pmtiles"},
        "hex": {"href": f"{H}/sites/hex/h0=*/data_0.parquet"},
        "species": {"href": f"{H}/trigger-species.parquet"},
    },
}


@pytest.fixture(autouse=True)
def kba(monkeypatch):
    monkeypatch.setenv("DOWNLOAD_TERMS_COLLECTIONS", f"{H}/sites/collection.json")
    monkeypatch.setattr(dataterms, "_cache", {})
    monkeypatch.setattr(dataterms, "_fetch", lambda url: KBA)


BLOCKED = {
    "rows": f"SELECT * FROM read_parquet('{K}/sites.parquet') WHERE country = 'Peru'",
    "rows by https path": f"SELECT name FROM '{H}/sites.parquet'",
    "cte rows": f"WITH k AS (SELECT * FROM '{K}/sites.parquet') SELECT * FROM k",
    "hex partition": f"SELECT h8 FROM read_parquet('{K}/sites/hex/h0=577199624117288959/data_0.parquet')",
    "hex glob": f"SELECT * FROM read_parquet('{K}/sites/hex/**/*.parquet')",
    "bucket glob": "SELECT * FROM read_parquet('s3://public-kba/**/*.parquet')",
    "join rows": f"SELECT k.* FROM '{K}/sites.parquet' k JOIN 's3://public-padus/x.parquet' p ON true",
    "window": f"SELECT name, row_number() OVER () FROM '{K}/sites.parquet'",
    "distinct": f"SELECT DISTINCT name FROM '{K}/sites.parquet'",
    "union": f"SELECT name FROM 's3://other/a.parquet' UNION ALL SELECT name FROM '{K}/sites.parquet'",
    "path built with ||": f"SELECT * FROM read_parquet('{K}/' || 'sites.parquet')",
    "trigger species": f"SELECT * FROM '{K}/trigger-species.parquet'",
    "does not parse": f"SELECT * FROM '{K}/sites.parquet' WHERE (",
}

ALLOWED = {
    "count": f"SELECT count(*) FROM '{K}/sites.parquet'",
    "by country": f"SELECT country, sum(area) FROM read_parquet('{K}/sites.parquet') GROUP BY country",
    "cte then aggregate": f"WITH k AS (SELECT * FROM '{K}/sites.parquet') SELECT country, count(*) FROM k GROUP BY 1",
    "aggregate then outer rows": f"SELECT * FROM (SELECT country, count(*) AS n FROM '{K}/sites.parquet' GROUP BY 1) ORDER BY n",
    "join then aggregate": f"SELECT p.state, count(*) FROM '{K}/sites.parquet' k JOIN 's3://public-padus/x.parquet' p ON true GROUP BY 1",
    "kba only filters": f"SELECT * FROM 's3://public-padus/x.parquet' WHERE h8 IN (SELECT h8 FROM '{K}/sites/hex/h0=1/data_0.parquet')",
    "unrelated": "SELECT * FROM 's3://public-padus/x.parquet'",
    "path only in a comment": f"SELECT 1 -- {K}/sites.parquet",
    "other kba version": "SELECT * FROM 's3://public-kba/kba-2025-01/sites.parquet'",
}


@pytest.mark.parametrize("name", BLOCKED)
def test_blocked(name):
    r = dataterms.check(BLOCKED[name])
    assert r["allowed"] is False
    assert r["dataset"] == "kba/kba-2026-03/sites"
    assert "Key Biodiversity Areas" in r["terms"] and "Summaries" in r["terms"]


@pytest.mark.parametrize("name", ALLOWED)
def test_allowed(name):
    assert dataterms.check(ALLOWED[name]) == {"allowed": True, "dataset": None, "terms": None}


def test_flag_absent_or_true_allows(monkeypatch):
    rec = {**KBA}
    rec.pop("glen:download")
    monkeypatch.setattr(dataterms, "_fetch", lambda url: rec)
    assert dataterms.check(BLOCKED["rows"])["allowed"] is True


def test_unreachable_record_refuses_only_its_bucket(monkeypatch):
    def down(url):
        raise OSError("timeout")
    monkeypatch.setattr(dataterms, "_fetch", down)
    r = dataterms.check(BLOCKED["rows"])
    assert r["allowed"] is False and "could not be checked" in r["terms"]
    assert dataterms.check(ALLOWED["unrelated"])["allowed"] is True


def test_keeps_last_good_record_when_a_refetch_fails(monkeypatch):
    assert dataterms.check(BLOCKED["rows"])["allowed"] is False
    monkeypatch.setenv("DOWNLOAD_TERMS_TTL", "0")
    def down(url):
        raise OSError("timeout")
    monkeypatch.setattr(dataterms, "_fetch", down)
    r = dataterms.check(BLOCKED["rows"])
    assert r["allowed"] is False and "Key Biodiversity Areas" in r["terms"]
