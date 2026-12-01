"""Open the DuckDB browser UI on the lakehouse: `make sql`, then http://localhost:4213.

In-memory database with one view per table, found on MinIO at start-up (re-run to pick up new ones):
  silver.<dataset>  delta_scan of s3://.../silver/<dataset>
  gold.<model>      the monthly-partitioned Parquet of each dbt mart (hive columns typed as DATE)

The S3 secret is temporary (memory only), so credentials never land in ~/.duckdb. Notebooks you write in the
UI are kept by DuckDB itself (~/.duckdb/extension_data/ui), not here. Nothing is written to MinIO by this
script; avoid COPY ... TO s3:// from the UI, Gold files belong to dbt.
"""

import contextlib
import os
import re
import signal

import duckdb

UI_PORT = 4213  # DuckDB UI default


def sql_str(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def connect() -> duckdb.DuckDBPyConnection:
    endpoint = os.environ["MINIO_ENDPOINT"]
    con = duckdb.connect()
    for ext in ("httpfs", "delta", "ui"):
        con.install_extension(ext)
        con.load_extension(ext)
    con.execute(f"""
        create temporary secret minio (
            type s3,
            key_id {sql_str(os.environ["MINIO_ACCESS_KEY"])},
            secret {sql_str(os.environ["MINIO_SECRET_KEY"])},
            endpoint {sql_str(re.sub(r"^https?://", "", endpoint))},
            use_ssl {str(endpoint.startswith("https://")).lower()},
            url_style 'path',
            region 'us-east-1'
        )
    """)
    return con


def tables_under(con: duckdb.DuckDBPyConnection, pattern: str, depth: int) -> list[str]:
    """Distinct path segment `depth` levels below the root of every file matching `pattern`."""
    root = pattern.split("*", 1)[0]
    files = [f for (f,) in con.execute("select file from glob(?)", [pattern]).fetchall()]
    return sorted({f[len(root) :].split("/")[depth] for f in files})


def create_views(con: duckdb.DuckDBPyConnection) -> None:
    silver_root = os.environ["SILVER_ROOT_URI"].rstrip("/") + "/silver"
    gold_root = os.environ["GOLD_ROOT_URI"].rstrip("/")
    con.execute("create schema silver; create schema gold")

    for name in tables_under(con, f"{silver_root}/*/_delta_log/*.json", 0):
        con.execute(f"create view silver.{name} as select * from delta_scan({sql_str(f'{silver_root}/{name}')})")
        print(f"  silver.{name}")

    for name in tables_under(con, f"{gold_root}/*/*/*.parquet", 0):
        files = sql_str(f"{gold_root}/{name}/*/*.parquet")
        con.execute(
            f"create view gold.{name} as select * from read_parquet({files}, hive_partitioning = true, "
            f"hive_types_autocast = true)"
        )
        print(f"  gold.{name}")


def main() -> None:
    con = connect()
    print("Views:")
    create_views(con)
    con.execute(f"set ui_local_port = {UI_PORT}")
    con.execute("call start_ui()")  # opens the browser when it can; the URL works either way
    print(f"\nDuckDB UI on http://localhost:{UI_PORT}  (Ctrl-C to stop)")
    with contextlib.suppress(KeyboardInterrupt):
        signal.pause()  # the UI server lives as long as this process


if __name__ == "__main__":
    main()
