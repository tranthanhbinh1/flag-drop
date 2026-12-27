package io.github.tranthanhbinh1.flagdrop.catalog;

import java.time.YearMonth;
import java.util.List;
import java.util.Objects;

public record Catalog(Constants constants, List<Metric> metrics, List<Zone> zones) {
    public Catalog {
        Objects.requireNonNull(constants, "catalog.json: constants is missing");
        Objects.requireNonNull(metrics, "catalog.json: metrics is missing");
        Objects.requireNonNull(zones, "catalog.json: zones is missing");
    }

    public record Constants(
            YearMonth splitMonth,
            double gateThreshold,
            long minBaselineTrips,
            YearMonth yellowSeriesBreak,
            int baselineYear) {
    public Constants {
        Objects.requireNonNull(splitMonth, "catalog.json: constants.split_month is missing");
        Objects.requireNonNull(yellowSeriesBreak, "catalog.json: constants.yellow_series_break is missing");
    }
}

    public record Metric(String id, List<String> services, List<String> geographies, List<String> grains) {}

    public record Zone(int locationId, String borough, String zone, String crzArea) {}
}
