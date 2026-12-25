from pathlib import Path

import duckdb

out = Path("api/src/test/resources/snapshots/fixture-1")
out.mkdir(parents=True, exist_ok=True)
duckdb.sql(f"""
copy (
    select * from (values
        (date '2018-12-01',   4, 'yellow',       500),
        (date '2018-12-01',  74, 'green',        100),
        (date '2018-12-01',   4, 'ride_hail',    300),
        (date '2018-12-01',   4, 'unknown_base', 100),
        (date '2019-02-01',   4, 'yellow',       500),
        (date '2019-02-01',  74, 'green',        100),
        (date '2019-02-01',   4, 'ride_hail',    380),
        (date '2019-02-01', 265, 'ride_hail',     20),
        (date '2019-02-01',   4, 'car_service',   50),
        (date '2019-03-01',   4, 'yellow',       500),
        (date '2019-03-01',  74, 'green',        100),
        (date '2019-03-01',   4, 'ride_hail',    370),
        (date '2019-03-01', 265, 'ride_hail',     30),
        (date '2019-04-01',   4, 'yellow',       500),
        (date '2019-04-01',   4, 'ride_hail',    400),
        (date '2019-05-01',   4, 'yellow',       500),
        (date '2019-05-01',  74, 'green',        100),
        (date '2019-05-01',   4, 'ride_hail',    400),
        (date '2019-06-01',   4, 'yellow',       500),
        (date '2019-06-01',  74, 'green',        100),
        (date '2019-06-01',   4, 'ride_hail',    400)
    ) as t(pickup_month, pickup_location_id, series, trips)
) to '{out}/zone_month.parquet' (format parquet, compression zstd)
""")
