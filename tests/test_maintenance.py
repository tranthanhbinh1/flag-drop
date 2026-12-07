"""silver_vacuum end to end on local Delta tables: every existing Silver table is vacuumed, missing ones skipped."""

from pathlib import Path

import dagster as dg
import polars as pl
from deltalake import DeltaTable, write_deltalake

from flag_drop.definitions import defs
from flag_drop.maintenance import silver_vacuum
from flag_drop.resources import SilverTables
from flag_drop.utils.delta import RETENTION_PROPERTY


def test_job_vacuums_existing_tables_and_skips_missing_ones(tmp_path: Path):
    tables = SilverTables(root_uri=str(tmp_path))
    # An older table without the retention property: the job sets it.
    write_deltalake(tables.uri("green"), pl.DataFrame({"x": [1]}))

    result = silver_vacuum.execute_in_process(resources={"silver_tables": tables})

    assert result.success
    observed = {
        e.asset_observation_data.asset_observation.asset_key: e.asset_observation_data.asset_observation.metadata
        for e in result.all_events
        if e.event_type == dg.DagsterEventType.ASSET_OBSERVATION
    }
    assert observed == {dg.AssetKey(["silver", "green"]): {"vacuum_files_deleted": dg.IntMetadataValue(0)}}
    assert DeltaTable(tables.uri("green")).metadata().configuration[RETENTION_PROPERTY] == "interval 7 days"


def test_job_is_scheduled_weekly():
    schedule = defs.resolve_schedule_def("silver_vacuum_schedule")
    assert schedule.job_name == "silver_vacuum"
    assert schedule.cron_schedule == "0 5 * * 0"
    assert schedule.default_status == dg.DefaultScheduleStatus.RUNNING
