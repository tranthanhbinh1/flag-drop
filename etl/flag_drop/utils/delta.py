"""
Silver writes go through Dagster's `DeltaLakePolarsIOManager`, which replaces one partition per run
(`mode="overwrite"` + a `ds_partition_date = '<month start>'` predicate). It only adds that predicate when it
can open an *existing* table; otherwise (`except Exception: pass` in dagster-deltalake 0.29.31) it does a
plain overwrite, which on a table another run just created would replace every month.

So each Silver asset calls `ensure_table` before returning its frame to enure correctness when writing, then
`add_missing_columns`: a partition overwrite must match the table's schema, so a column added to the contract
(e.g. a new flag) is added to the table first. Months not yet rerun read it as null.

Every replaced partition leaves its old files in storage until VACUUM (`vacuum_table`, run weekly by the
`silver_vacuum` job). The retention is a table property, set at creation and on older tables by the job.
"""

import polars as pl
from deltalake import DeltaTable, Schema, write_deltalake
from deltalake.exceptions import CommitFailedError, DeltaError

# How long a replaced file stays readable: the window to roll back a bad rerun. Nothing else reads old versions.
RETENTION_PROPERTY = "delta.deletedFileRetentionDuration"
TABLE_PROPERTIES = {RETENTION_PROPERTY: "interval 7 days"}


def ensure_table(
    uri: str, schema: pl.Schema, partition_by: list[str], storage_options: dict[str, str] | None = None
) -> bool:
    """Create an empty Delta table with `schema` if none exists. Returns True if this call created it."""
    if DeltaTable.is_deltatable(uri, storage_options=storage_options):
        return False
    try:
        write_deltalake(
            uri,
            pl.DataFrame(schema=schema),
            mode="ignore",
            partition_by=partition_by,
            configuration=TABLE_PROPERTIES,
            storage_options=storage_options,
        )
    except CommitFailedError:
        if DeltaTable.is_deltatable(uri, storage_options=storage_options):  # another writer created it first
            return False
        raise
    return True


def add_missing_columns(uri: str, schema: pl.Schema, storage_options: dict[str, str] | None = None) -> list[str]:
    """Add the columns of `schema` the table lacks, as nullable; return their names. Never drops or retypes.

    Returns [] when a concurrent run (a backfill writes several months at once) added them first.
    """

    def lacking() -> pl.Schema:
        existing = {f.name for f in DeltaTable(uri, storage_options=storage_options).schema().fields}
        return pl.Schema({name: dtype for name, dtype in schema.items() if name not in existing})

    missing = lacking()
    if not missing:
        return []
    fields = Schema.from_arrow(pl.DataFrame(schema=missing).to_arrow().schema).fields
    try:
        DeltaTable(uri, storage_options=storage_options).alter.add_columns(list(fields))
    except DeltaError:
        if lacking():
            raise
        return []
    return missing.names()


def partition_values(uri: str, column: str, storage_options: dict[str, str] | None = None) -> set[str]:
    """Distinct values of partition column `column` as delta-rs reports them ('2024-01-01' for a Date).
    Reads only the transaction log. Empty if the table doesn't exist yet."""
    if not DeltaTable.is_deltatable(uri, storage_options=storage_options):
        return set()
    return {p[column] for p in DeltaTable(uri, storage_options=storage_options).partitions()}


def vacuum_table(
    uri: str, storage_options: dict[str, str] | None = None, properties: dict[str, str] = TABLE_PROPERTIES
) -> list[str]:
    """Delete files no version within the table's retention needs; return their paths.

    Sets `properties` first if the table lacks them (tables created before the retention was explicit).
    `full=True`: delta-rs's default "lite" mode only sees files removed since the last checkpoint (every 100
    commits), and full also removes orphans of crashed writes. The retention comes from the table property;
    files still being written by a concurrent run are new, so they are never old enough to delete.
    """
    dt = DeltaTable(uri, storage_options=storage_options)
    config = dt.metadata().configuration
    missing = {k: v for k, v in properties.items() if config.get(k) != v}
    if missing:
        dt.alter.set_table_properties(missing)
    deleted = dt.vacuum(dry_run=False, full=True)
    dt.cleanup_metadata()  # expired _delta_log entries (delta.logRetentionDuration, 30 days by default)
    return deleted


def partition_row_counts(uri: str, column: str, storage_options: dict[str, str] | None = None) -> dict[str, int]:
    """Rows per value of partition column `column` ('2024-01-01' for a Date), from the file stats in the
    transaction log: no data is read. Empty if the table doesn't exist yet."""
    if not DeltaTable.is_deltatable(uri, storage_options=storage_options):
        return {}
    actions = pl.from_arrow(DeltaTable(uri, storage_options=storage_options).get_add_actions(flatten=True))
    files = actions.struct.unnest() if isinstance(actions, pl.Series) else actions
    if files.is_empty():
        return {}
    counts = files.group_by(pl.col(f"partition.{column}").cast(pl.String)).agg(pl.col("num_records").sum())
    return dict(counts.iter_rows())
