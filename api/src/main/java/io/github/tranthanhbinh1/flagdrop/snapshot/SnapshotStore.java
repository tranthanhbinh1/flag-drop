package io.github.tranthanhbinh1.flagdrop.snapshot;

import java.time.YearMonth;
import java.util.Map;
import java.time.Instant;

import jakarta.enterprise.context.ApplicationScoped;

@ApplicationScoped
public class SnapshotStore {
    public String snapshotId() {
        return "hard-coded";
    }

    public Map<String, YearMonth> latestMonths() {
        return Map.of("yellow", YearMonth.of(2019, 6));
    }

    public Instant builtAt() {
        return Instant.parse("2026-12-24T00:00:00Z");
    }
}
