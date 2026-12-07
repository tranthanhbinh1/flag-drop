import warnings
from collections.abc import Callable, Iterable, Iterator
from datetime import UTC, date, datetime

import dagster as dg
import polars as pl

from flag_drop.partitions import DATASETS, monthly_partitions, partition_month
from flag_drop.resources import RawObjectStore, SilverTables
from flag_drop.transformation.silver import checks, fhv, fhvhv, green, yellow
from flag_drop.transformation.silver.schemas import (
    PARTITION_COLUMN,
    SILVER_FHV,
    SILVER_FHVHV,
    SILVER_GREEN,
    SILVER_YELLOW,
    SilverTable,
    flag_rates,
    validate_silver,
)
from flag_drop.utils.delta import add_missing_columns, ensure_table, partition_row_counts, partition_values
from flag_drop.utils.tlc import raw_relpath, tlc_filename

Standardize = Callable[[pl.DataFrame, str, str], pl.DataFrame]  # (raw, 'YYYY-MM', source_file) -> Silver
RenameFor = Callable[[str], dict[str, str]]  # 'YYYY-MM' -> the raw -> Silver renames standardize applies
IO_MANAGER_KEY = "silver_io_manager"

# Checks run with every materialization, on the frame in memory; thresholds in transformation/silver/checks.py.
# They warn, never block: the asset itself already fails on a broken contract or a changed row count.
PARTITION_CHECKS = {
    "raw_columns_carried": "Every raw column lands in a Silver column (a new TLC column would vanish silently).",
    "invalid_share": f"At most {checks.INVALID_SHARE_MAX:.0%} of the month's trips are invalid.",
    "rows_vs_previous_month": (
        f"Row count within x{checks.ROW_RATIO_MIN}-x{checks.ROW_RATIO_MAX} of the previous month's "
        "(from the Delta log). Known breaks: COVID 2020-03..05, fhv 2019-02."
    ),
}


def _partition_check_specs(key: dg.AssetKey, partitions_def: dg.PartitionsDefinition) -> list[dg.AssetCheckSpec]:
    # Partitioned checks are a Dagster preview feature (1.12.14+); its warning would repeat on every code load.
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", dg.PreviewWarning)
        return [
            dg.AssetCheckSpec(name, asset=key, partitions_def=partitions_def, description=description)
            for name, description in PARTITION_CHECKS.items()
        ]


def _previous_month_key(month: str) -> str:
    year, mon = int(month[:4]), int(month[5:])
    return f"{year - (mon == 1)}-{12 if mon == 1 else mon - 1:02d}-01"


def build_silver_asset(
    dataset: str,
    table: SilverTable,
    standardize: Standardize,
    rename_for: RenameFor,
    pool: str = "silver",
    ignored_raw_columns: Iterable[str] = (),
) -> dg.AssetsDefinition:
    key = dg.AssetKey(["silver", dataset])
    partitions_def = monthly_partitions(dataset)

    @dg.asset(
        key=key,
        group_name="silver",
        partitions_def=partitions_def,
        deps=[dg.AssetKey(f"raw_{dataset}")],
        io_manager_key=IO_MANAGER_KEY,
        metadata={"partition_expr": PARTITION_COLUMN},
        pool=pool,
        kinds={"polars", "delta"},
        description=(
            f"Standardized {dataset} trips: one Delta partition per raw file (`{PARTITION_COLUMN}`), "
            "every raw row kept and flagged. Rerunning a month replaces it atomically."
        ),
        check_specs=_partition_check_specs(key, partitions_def),
    )
    def _silver(
        context: dg.AssetExecutionContext, raw_store: RawObjectStore, silver_tables: SilverTables
    ) -> Iterator[dg.Output[pl.DataFrame] | dg.AssetCheckResult]:
        month = partition_month(context.partition_key)
        raw_key = raw_store.key(raw_relpath(dataset, month))
        try:
            # raw_<dataset> validated the file before uploading it, so the bucket copy is the source of truth.
            raw = raw_store.read_parquet(raw_key)
        except FileNotFoundError:
            raise dg.Failure(
                description=f"{raw_store.uri(raw_key)} not found; materialize raw_{dataset} for {month} first.",
                allow_retries=False,
            ) from None

        df = standardize(raw, month, tlc_filename(dataset, month))
        validate_silver(df, table, month)
        if df.height != raw.height:  # flag, don't filter
            raise dg.Failure(f"standardize changed the row count: {raw.height} raw -> {df.height} Silver")

        # Guard for the IO manager's first write; see utils/delta.py.
        uri = silver_tables.uri(dataset)
        if ensure_table(uri, table.schema, [PARTITION_COLUMN], silver_tables.storage_options()):
            context.log.info(f"Created Delta table {uri}")
        elif added := add_missing_columns(uri, table.schema, silver_tables.storage_options()):
            context.log.info(f"Added columns {added} to {uri}; months not yet rerun read them as null")
        # Before this month is written, so a rerun compares with the month before, not with itself.
        previous_rows = partition_row_counts(uri, PARTITION_COLUMN, silver_tables.storage_options()).get(
            _previous_month_key(month)
        )

        # The IO manager adds table_uri and table_columns (its num_rows/size_bytes stats fail on deltalake 1.x).
        yield dg.Output(
            df,
            metadata={
                "raw_uri": dg.MetadataValue.url(raw_store.uri(raw_key)),
                "schema_version": table.schema_version_for(month),
                "dagster/row_count": df.height,
                # One numeric entry per flag so Dagster can plot each rate across partitions.
                **{f"rate_{name}": rate for name, rate in flag_rates(df, table).items()},
            },
        )
        yield from _partition_check_results(raw, df, previous_rows, rename_for(month), table, ignored_raw_columns)

    return _silver


def _partition_check_results(
    raw: pl.DataFrame,
    df: pl.DataFrame,
    previous_rows: int | None,
    rename: dict[str, str],
    table: SilverTable,
    ignored_raw_columns: Iterable[str],
) -> Iterator[dg.AssetCheckResult]:
    warn = dg.AssetCheckSeverity.WARN
    dropped = checks.dropped_raw_columns(raw.columns, rename, table, ignored_raw_columns)
    yield dg.AssetCheckResult(
        check_name="raw_columns_carried",
        passed=not dropped,
        severity=warn,
        metadata={"dropped_raw_columns": dg.MetadataValue.json(dropped)},
    )
    share = checks.invalid_share(df)
    yield dg.AssetCheckResult(
        check_name="invalid_share",
        passed=share <= checks.INVALID_SHARE_MAX,
        severity=warn,
        metadata={"invalid_share": share, "invalid_trips": int((~df["is_valid_trip"]).sum())},
    )
    if not previous_rows:  # first month, a gap, or a table created by this run
        yield dg.AssetCheckResult(
            check_name="rows_vs_previous_month",
            passed=True,
            severity=warn,
            metadata={"rows": df.height, "previous_month_rows": None},
            description="No previous month to compare with.",
        )
        return
    ratio = df.height / previous_rows
    yield dg.AssetCheckResult(
        check_name="rows_vs_previous_month",
        passed=checks.row_ratio_in_band(ratio),
        severity=warn,
        metadata={"rows": df.height, "previous_month_rows": previous_rows, "ratio": ratio},
    )


def build_latest_month_check(dataset: str) -> dg.AssetChecksDefinition:
    @dg.asset_check(
        asset=dg.AssetKey(["silver", dataset]),
        name="latest_month_recent",
        description=(
            f"The newest Silver month is at most {checks.MONTHS_BEHIND_MAX} months behind last month "
            "(TLC publishes ~2 months late). Runs weekly (`silver_freshness`)."
        ),
    )
    def _latest_month_recent(silver_tables: SilverTables) -> dg.AssetCheckResult:
        months = partition_values(silver_tables.uri(dataset), PARTITION_COLUMN, silver_tables.storage_options())
        if not months:
            return dg.AssetCheckResult(passed=False, severity=dg.AssetCheckSeverity.WARN, description="Table is empty.")
        latest = date.fromisoformat(max(months))
        behind = checks.months_behind(latest, datetime.now(UTC).date())
        return dg.AssetCheckResult(
            passed=behind <= checks.MONTHS_BEHIND_MAX,
            severity=dg.AssetCheckSeverity.WARN,
            metadata={"latest_month": latest.strftime("%Y-%m"), "months_behind": behind},
        )

    return _latest_month_recent


silver_assets: list[dg.AssetsDefinition] = [
    build_silver_asset(
        "yellow",
        SILVER_YELLOW,
        yellow.standardize,
        yellow.rename_for,
        ignored_raw_columns=yellow.IGNORED_RAW_COLUMNS,
    ),
    build_silver_asset("green", SILVER_GREEN, green.standardize, lambda _: green.RENAME),
    # Biggest months (2018, ~24M rows) are narrow: seven raw columns, so the regular pool.
    build_silver_asset("fhv", SILVER_FHV, fhv.standardize, lambda _: fhv.RENAME),
    # One fhvhv month peaks at ~15 GB RSS (yellow ~4 GB), so it gets its own, smaller pool; limits in `make pools`.
    build_silver_asset("fhvhv", SILVER_FHVHV, fhvhv.standardize, lambda _: fhvhv.RENAME, pool="silver_fhvhv"),
]

silver_freshness_checks = [build_latest_month_check(dataset) for dataset in DATASETS]
silver_freshness = dg.define_asset_job(
    "silver_freshness",
    selection=dg.AssetSelection.checks(*silver_freshness_checks),
    description="Weekly: is each Silver table's newest month recent? (`latest_month_recent`)",
)
silver_freshness_schedule = dg.ScheduleDefinition(
    job=silver_freshness,
    cron_schedule="0 6 * * 1",  # Mondays 06:00 UTC
    default_status=dg.DefaultScheduleStatus.RUNNING,
)
