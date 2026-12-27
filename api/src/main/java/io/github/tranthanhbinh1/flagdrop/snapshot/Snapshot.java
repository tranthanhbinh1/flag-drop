package io.github.tranthanhbinh1.flagdrop.snapshot;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.LocalDate;
import java.time.YearMonth;
import java.util.HashMap;
import java.util.Map;
import java.util.Properties;

import org.duckdb.DuckDBConnection;
import org.duckdb.DuckDBDriver;

import io.github.tranthanhbinh1.flagdrop.catalog.Catalog;
import tools.jackson.databind.ObjectMapper;

public class Snapshot implements AutoCloseable{
    private final String id;
    private final DuckDBConnection root;
    private final Map<String, YearMonth> latestMonths;
    private final Catalog catalog;

    private Snapshot(String id, DuckDBConnection root, Map<String, YearMonth> latestMonths, Catalog catalog) {
        this.id = id;
        this.root = root;
        this.latestMonths = latestMonths;
        this.catalog = catalog;
    }

    public static Snapshot load(String id, Path folder, ObjectMapper mapper) throws SQLException {
        var catalog = mapper.readValue(folder.resolve("catalog.json"), Catalog.class);

        var props = new Properties();
        props.setProperty("threads", "2");
        props.setProperty("memory_limit", "256mb");
        var root = (DuckDBConnection) new DuckDBDriver().connect("jdbc:duckdb:", props);

        try (var statement = root.prepareStatement("create table zone_month as select * from read_parquet(?)")) {
            statement.setString(1, folder.resolve("zone_month.parquet").toString());
            statement.execute();
        }

        return new Snapshot(id, root, queryLatestMonths(root), catalog);
    }

    private static Map<String, YearMonth> queryLatestMonths(Connection connection) throws SQLException {
        var sql = """
                select series, max(pickup_month) as latest_month
                from zone_month
                where series <> 'unknown_base'
                group by series
                """;
        var months = new HashMap<String, YearMonth>();
        try (var statement = connection.prepareStatement(sql);
            var rows = statement.executeQuery() ) {
            while (rows.next()) {
                var date = rows.getObject("latest_month", LocalDate.class);
                months.put(rows.getString("series"), YearMonth.from(date));
            }
        }
        return Map.copyOf(months);
    }

    public String id() {
        return id;
    }

    public Map<String, YearMonth> latestMonths() {
        return latestMonths;
    }

    public Catalog catalog() {
        return catalog;
    }

    public Connection connect() throws SQLException {
        return root.duplicate();
    }

    @Override
    public void close() throws SQLException {
        root.close();
    }
}
