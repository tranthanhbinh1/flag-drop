"""DuckDB connection for ad-hoc exploration (notebooks/explore.ipynb): Silver and Gold on MinIO as views.

    from flag_drop.utils.explore import connect
    con = connect()
    con.sql("select * from gold.fct_trips_daily_zone limit 5").pl()

One view per table, found on MinIO when `connect()` runs (call it again to pick up new tables):
  silver.<dataset>  delta_scan of <SILVER_ROOT_URI>/silver/<dataset>; filter on ds_partition_date to prune files
  gold.<model>      single-file and monthly-partitioned Parquet marts (hive columns typed as DATE)
  ref.taxi_zones    TLC's zone lookup (the dbt seed), for joining pickup/dropoff_location_id to names

Reads the repo .env when the variables aren't already set (a notebook kernel doesn't get them from make).
The S3 secret is temporary (memory only), so credentials never land in ~/.duckdb. Read-only by intent:
Gold files belong to dbt, so don't COPY ... TO s3:// from here.
"""

import os
import re
from pathlib import Path

import duckdb
from dotenv import find_dotenv, load_dotenv

DBT_DIR = Path(__file__).resolve().parents[2] / "dbt"
TAXI_ZONES_CSV = DBT_DIR / "seeds" / "taxi_zone_lookup.csv"


def _sql_str(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _create_secret(con: duckdb.DuckDBPyConnection) -> None:
    con.install_extension("httpfs")
    con.load_extension("httpfs")
    endpoint = os.environ["MINIO_ENDPOINT"]
    con.execute(f"""
        create temporary secret minio (
            type s3,
            key_id {_sql_str(os.environ["MINIO_ACCESS_KEY"])},
            secret {_sql_str(os.environ["MINIO_SECRET_KEY"])},
            endpoint {_sql_str(re.sub(r"^https?://", "", endpoint))},
            use_ssl {str(endpoint.startswith("https://")).lower()},
            url_style 'path',
            region 'us-east-1'
        )
    """)


def _tables_under(con: duckdb.DuckDBPyConnection, root: str, pattern: str) -> list[str]:
    files = [f for (f,) in con.execute("select file from glob(?)", [f"{root}/{pattern}"]).fetchall()]
    return sorted({f[len(root) + 1 :].split("/")[0] for f in files})


def connect(verbose: bool = True) -> duckdb.DuckDBPyConnection:
    load_dotenv(find_dotenv(usecwd=True))
    con = duckdb.connect()
    _create_secret(con)
    con.install_extension("delta")
    con.load_extension("delta")

    silver_root = os.environ["SILVER_ROOT_URI"].rstrip("/") + "/silver"
    gold_root = os.environ["GOLD_ROOT_URI"].rstrip("/")
    con.execute("create schema silver; create schema gold; create schema ref")
    con.execute(
        "create view ref.taxi_zones as select LocationID as location_id, Borough as borough, Zone as zone, "
        f"service_zone from read_csv({_sql_str(str(TAXI_ZONES_CSV))})"
    )
    views = ["ref.taxi_zones"]
    for name in _tables_under(con, silver_root, "*/_delta_log/*.json"):
        con.execute(f"create view silver.{name} as select * from delta_scan({_sql_str(f'{silver_root}/{name}')})")
        views.append(f"silver.{name}")
    views.extend(_gold_views(con, gold_root))
    if verbose:
        print("Views:", ", ".join(views))
    return con


def _gold_views(con: duckdb.DuckDBPyConnection, gold_root: str) -> list[str]:
    views = []
    for filename in _tables_under(con, gold_root, "*.parquet"):
        name = filename.removesuffix(".parquet")
        file = _sql_str(f"{gold_root}/{filename}")
        con.execute(f"create view gold.{name} as select * from read_parquet({file})")
        views.append(f"gold.{name}")
    for name in _tables_under(con, gold_root, "*/*/*.parquet"):
        files = _sql_str(f"{gold_root}/{name}/*/*.parquet")
        con.execute(
            f"create view gold.{name} as select * from read_parquet({files}, hive_partitioning = true, "
            f"hive_types_autocast = true)"
        )
        views.append(f"gold.{name}")
    return views
