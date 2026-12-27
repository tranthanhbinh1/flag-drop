package io.github.tranthanhbinh1.flagdrop.web;
import io.github.tranthanhbinh1.flagdrop.catalog.Catalog;
import io.github.tranthanhbinh1.flagdrop.snapshot.SnapshotStore;
import jakarta.ws.rs.GET;
import jakarta.ws.rs.Path;

@Path("api/v1/catalog")
public class CatalogResource {
    private final SnapshotStore snapshotStore;

    public CatalogResource(SnapshotStore snapshotStore) {
        this.snapshotStore = snapshotStore;
    }

    @GET
    public Catalog catalog() {
        return snapshotStore.catalog();
    }

}
