package io.github.tranthanhbinh1.flagdrop.snapshot;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.SQLException;
import java.time.YearMonth;
import java.util.Map;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import tools.jackson.core.JacksonException;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.PropertyNamingStrategies;
import tools.jackson.databind.json.JsonMapper;

class SnapshotTest {
    private static final Path FIXTURE = Path.of("src/test/resources/snapshots/fixture-1");
    private static final ObjectMapper MAPPER = JsonMapper.builder()
            .propertyNamingStrategy(PropertyNamingStrategies.SNAKE_CASE)
            .build();

    @Test
    void loadsTripsFromTheFixture() throws SQLException {
        var sql = """
                select sum(trips)::bigint
                from zone_month
                where pickup_month = date '2018-12-01'
                  and series <> 'unknown_base'
                """;

        try (var snapshot = Snapshot.load("fixture-1", FIXTURE, MAPPER);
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

        try (var snapshot = Snapshot.load("fixture-1", FIXTURE, MAPPER);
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
        try (var snapshot = Snapshot.load("fixture-1", FIXTURE, MAPPER)) {
            assertEquals(
                    Map.of(
                            "yellow", YearMonth.of(2019, 6),
                            "green", YearMonth.of(2019, 6),
                            "ride_hail", YearMonth.of(2019, 6),
                            "car_service", YearMonth.of(2019, 2)),
                    snapshot.latestMonths());
        }
    }

    @Test
    void rejectsACatalogWithoutConstants(@TempDir Path folder) throws IOException {
        Files.writeString(folder.resolve("catalog.json"), """
                {"metrics": [], "zones": []}
                """);

        var error = assertThrows(JacksonException.class, () -> Snapshot.load("broken", folder, MAPPER));

        assertTrue(error.getMessage().contains("constants is missing"));
    }

    @Test
    void rejectsConstantsWithoutASplitMonth(@TempDir Path folder) throws IOException {
        Files.writeString(folder.resolve("catalog.json"), """
                {
                  "constants": {"yellow_series_break": "2026-06", "gate_threshold": 0.95, "min_baseline_trips": 1000, "baseline_year": 2019},
                  "metrics": [],
                  "zones": []
                }
                """);

        var error = assertThrows(JacksonException.class, () -> Snapshot.load("broken", folder, MAPPER));

        assertTrue(error.getMessage().contains("constants.split_month is missing"));
    }

    @Test
    void rejectsConstantsWithoutAYellowSeriesBreak(@TempDir Path folder) throws IOException {
        Files.writeString(folder.resolve("catalog.json"), """
                {
                  "constants": {"split_month": "2019-02", "gate_threshold": 0.95, "min_baseline_trips": 1000, "baseline_year": 2019},
                  "metrics": [],
                  "zones": []
                }
                """);

        var error = assertThrows(JacksonException.class, () -> Snapshot.load("broken", folder, MAPPER));

        assertTrue(error.getMessage().contains("constants.yellow_series_break is missing"));
    }
}
