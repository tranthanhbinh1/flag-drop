package io.github.tranthanhbinh1.flagdrop.snapshot;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.Properties;

import org.duckdb.DuckDBConnection;
import org.duckdb.DuckDBDriver;

public class Snapshot implements AutoCloseable{
    private final String id;
    private final DuckDBConnection root;

    private Snapshot(String id, DuckDBConnection root) {
        this.id = id;
        this.root = root;
    }

    public static Snapshot load(String id, Path folder) throws SQLException {
        var props = new Properties();
        props.setProperty("threads", "2");
        props.setProperty("memory_limit", "256mb");
        var root = (DuckDBConnection) new DuckDBDriver().connect("jdbc:duckdb:", props);

        try (var statement = root.prepareStatement("create table zone_month as select * from read_parquet(?)")) {
            statement.setString(1, folder.resolve("zone_month.parquet").toString());
            statement.execute();
        }

        return new Snapshot(id, root);
    }

    public String id() {
        return id;
    }

    public Connection connect() throws SQLException {
        return root.duplicate();
    }

    @Override
    public void close() throws SQLException {
        root.close();
    }
}
