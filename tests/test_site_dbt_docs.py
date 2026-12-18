from pathlib import Path

from flag_drop.site_dbt_docs import forbidden, leaks, scrub

PROJECT = Path("/home/someone/repo/etl/dbt")
HOME = Path("/home/someone")


def test_scrub_makes_seed_root_paths_relative():
    html = '"root_path": "/home/someone/repo/etl/dbt", "original_file_path": "seeds/zones.csv"'
    assert scrub(html, PROJECT) == '"root_path": ".", "original_file_path": "seeds/zones.csv"'


def test_forbidden_names_secrets_home_and_endpoint():
    env = {
        "MINIO_SECRET_KEY": "s3cr3t-value",
        "DAGSTER_PG_PASSWORD": "pg-pass",
        "MINIO_ENDPOINT": "http://localhost:9000",
        "MINIO_ACCESS_KEY": "flag-drop",
    }
    assert forbidden(env, HOME) == {
        "MINIO_SECRET_KEY": "s3cr3t-value",
        "DAGSTER_PG_PASSWORD": "pg-pass",
        "home directory": "/home/someone",
        "MinIO endpoint": "localhost:9000",
    }


def test_a_bare_localhost_in_the_docs_javascript_is_not_a_leak():
    values = forbidden({"MINIO_ENDPOINT": "http://localhost:9000"}, HOME)
    assert leaks('this._host="localhost",this._port=80', values) == []


def test_leaks_reports_every_forbidden_value_left_in_the_file():
    values = forbidden({"MINIO_SECRET_KEY": "s3cr3t-value", "MINIO_ENDPOINT": "http://localhost:9000"}, HOME)
    html = 'key s3cr3t-value at localhost:9000 from "/home/someone/repo/etl/dbt"'
    assert leaks(html, values) == ["MINIO_SECRET_KEY", "MinIO endpoint", "home directory"]
    assert leaks(scrub(html, PROJECT), values) == ["MINIO_SECRET_KEY", "MinIO endpoint"]
