package io.github.tranthanhbinh1.flagdrop.snapshot;

import io.github.tranthanhbinh1.flagdrop.catalog.Catalog;
import io.quarkus.runtime.StartupEvent;

import java.time.YearMonth;
import java.util.Map;
import java.sql.SQLException;
import java.time.Instant;

import jakarta.annotation.PreDestroy;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.event.Observes;
import tools.jackson.databind.ObjectMapper;

@ApplicationScoped
public class SnapshotStore {
    private final ExplorerConfig explorerConfig;
    private final ObjectMapper mapper;
    private Snapshot currentSnapshot;

    SnapshotStore(ExplorerConfig explorerConfig, ObjectMapper mapper) {
        this.explorerConfig = explorerConfig;
        this.mapper = mapper;
    }

    void onStart(@Observes StartupEvent event) throws SQLException {
        currentSnapshot = Snapshot.load(explorerConfig.snapshotId(), explorerConfig.snapshotFolder(), mapper);
    }

    @PreDestroy
    void close() throws SQLException {
        if (currentSnapshot != null) {
            currentSnapshot.close();
        }
    }

    public String snapshotId() {
        return currentSnapshot.id();
    }

    public Map<String, YearMonth> latestMonths() {
        return currentSnapshot.latestMonths();
    }

    public Catalog catalog() {
        return currentSnapshot.catalog();
    }

    public Instant builtAt() {
        return Instant.parse("2026-12-24T00:00:00Z");
    }
}
