"""Silver table maintenance: the weekly `silver_vacuum` job.

Each Silver write replaces a whole month in one commit, so partitions stay at a few ~100 MB files and need no
OPTIMIZE. What does pile up are the files replaced months leave behind (22.4 GB of 114 GB on 2026-12-07);
open-source Delta only deletes them on VACUUM. See docs/flag_drop_plan.md §14, 2026-12-07.
"""

import dagster as dg
from deltalake import DeltaTable

from flag_drop.partitions import DATASETS
from flag_drop.resources import SilverTables
from flag_drop.utils.delta import vacuum_table


@dg.op(
    description=(
        "VACUUM every Silver Delta table: delete files that no version within the table's retention "
        "(`delta.deletedFileRetentionDuration`, 7 days) needs, then expired log entries."
    ),
)
def vacuum_silver_tables(context: dg.OpExecutionContext, silver_tables: SilverTables) -> None:
    options = silver_tables.storage_options()
    for dataset in DATASETS:
        uri = silver_tables.uri(dataset)
        if not DeltaTable.is_deltatable(uri, storage_options=options):
            context.log.info(f"{uri} doesn't exist yet; skipping")
            continue
        deleted = vacuum_table(uri, options)
        context.log.info(f"{uri}: deleted {len(deleted)} files")
        context.log_event(
            dg.AssetObservation(
                asset_key=dg.AssetKey(["silver", dataset]),
                metadata={"vacuum_files_deleted": len(deleted)},
            )
        )


@dg.job(description="Weekly VACUUM of the Silver tables; also run it by hand after a backfill.")
def silver_vacuum() -> None:
    vacuum_silver_tables()


silver_vacuum_schedule = dg.ScheduleDefinition(
    job=silver_vacuum,
    cron_schedule="0 5 * * 0",  # Sundays 05:00 UTC, outside the hours backfills usually run
    default_status=dg.DefaultScheduleStatus.RUNNING,
)
