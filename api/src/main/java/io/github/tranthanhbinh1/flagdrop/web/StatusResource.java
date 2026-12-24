package io.github.tranthanhbinh1.flagdrop.web;
import io.github.tranthanhbinh1.flagdrop.snapshot.SnapshotStore;
import jakarta.ws.rs.GET;
import jakarta.ws.rs.Path;

@Path("api/v1/status")
public class StatusResource {
    private final SnapshotStore snapshotStore;

    public StatusResource(SnapshotStore snapshotStore) {
        this.snapshotStore = snapshotStore;
    }

    @GET
    public Status status() {
        return new Status(snapshotStore.snapshotId(), snapshotStore.latestMonths(), snapshotStore.builtAt());
    }

}
