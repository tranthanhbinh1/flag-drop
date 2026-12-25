package io.github.tranthanhbinh1.flagdrop.snapshot;

import io.quarkus.runtime.StartupEvent;

import java.time.YearMonth;
import java.util.Map;
import java.sql.SQLException;
import java.time.Instant;

import jakarta.annotation.PreDestroy;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.event.Observes;

@ApplicationScoped
public class SnapshotStore {
    private final ExplorerConfig explorerConfig;
    private Snapshot currentSnapshot;

    SnapshotStore(ExplorerConfig explorerConfig) {
        this.explorerConfig = explorerConfig;
    }

    void onStart(@Observes StartupEvent event) throws SQLException {
        currentSnapshot = Snapshot.load(explorerConfig.snapshotId(), explorerConfig.snapshotFolder());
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

    public Instant builtAt() {
        return Instant.parse("2026-12-24T00:00:00Z");
    }
}
