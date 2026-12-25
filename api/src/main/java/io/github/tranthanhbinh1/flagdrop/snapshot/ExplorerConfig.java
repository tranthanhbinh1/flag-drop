package io.github.tranthanhbinh1.flagdrop.snapshot;

import java.nio.file.Path;

import io.smallrye.config.ConfigMapping;

@ConfigMapping(prefix = "explorer")
interface ExplorerConfig {
    String snapshotId();
    Path snapshotFolder();
}
