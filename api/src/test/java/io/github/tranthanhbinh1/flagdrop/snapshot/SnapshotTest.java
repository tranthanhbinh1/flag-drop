package io.github.tranthanhbinh1.flagdrop.snapshot;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Path;
import java.sql.SQLException;
import java.time.YearMonth;
import java.util.Map;

import org.junit.jupiter.api.Test;

class SnapshotTest {
    private static final Path FIXTURE = Path.of("src/test/resources/snapshots/fixture-1");

    @Test
    void loadsTripsFromTheFixture() throws SQLException {
        var sql = """
                select sum(trips)::bigint
                from zone_month
                where pickup_month = date '2018-12-01'
                  and series <> 'unknown_base'
                """;

        try (var snapshot = Snapshot.load("fixture-1", FIXTURE);
                var connection = snapshot.connect();
                var statement = connection.prepareStatement(sql);
                var rows = statement.executeQuery()) {
            assertTrue(rows.next());
            assertEquals(900, rows.getLong(1));
        }
    }

    @Test
    void sumsAMissingMonthToNullNotZero() throws SQLException {
        var sql = """
                select sum(trips)::bigint
                from zone_month
                where pickup_month = date '2019-01-01'
                """;

        try (var snapshot = Snapshot.load("fixture-1", FIXTURE);
                var connection = snapshot.connect();
                var statement = connection.prepareStatement(sql);
                var rows = statement.executeQuery()) {
            assertTrue(rows.next());
            assertEquals(0, rows.getLong(1));
            assertTrue(rows.wasNull());
        }
    }

    @Test
    void reportsTheLatestMonthPerService() throws SQLException {
        try (var snapshot = Snapshot.load("fixture-1", FIXTURE)) {
            assertEquals(
                    Map.of(
                            "yellow", YearMonth.of(2019, 6),
                            "green", YearMonth.of(2019, 6),
                            "ride_hail", YearMonth.of(2019, 6),
                            "car_service", YearMonth.of(2019, 2)),
                    snapshot.latestMonths());
        }
    }
}
