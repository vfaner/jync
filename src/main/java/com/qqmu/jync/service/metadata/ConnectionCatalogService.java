package com.qqmu.jync.service.metadata;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import com.qqmu.jync.dto.meta.TableMeta;
import com.qqmu.jync.model.DatabaseConfig;
import com.qqmu.jync.repository.DatabaseConfigRepository;
import com.qqmu.jync.service.connection.DataSourceManager;

/**
 * Lists the tables of one saved connection for a UI picker.
 *
 * <p>Unlike a project, which owns a source connection, an ETL task picks its target at form
 * time; the form therefore needs a connection-addressed lookup. The listing is advisory: it
 * dials the live database, so callers must treat a failure as "type the name yourself", not as
 * an error page.
 */
@Service
public class ConnectionCatalogService {

    private static final Logger log = LoggerFactory.getLogger(ConnectionCatalogService.class);

    private final DatabaseConfigRepository repository;
    private final DataSourceManager dataSourceManager;
    private final MetadataReaderFactory readerFactory;

    public ConnectionCatalogService(DatabaseConfigRepository repository,
                                    DataSourceManager dataSourceManager,
                                    MetadataReaderFactory readerFactory) {
        this.repository = repository;
        this.dataSourceManager = dataSourceManager;
        this.readerFactory = readerFactory;
    }

    /**
     * The tables visible in the connection's effective schema.
     *
     * @throws IllegalArgumentException when the id is unknown or the connection speaks no JDBC
     * @throws IllegalStateException    when the database cannot be read; the message is a key
     */
    public Tables listTables(Long connectionId) {
        DatabaseConfig config = repository.findById(connectionId)
                .orElseThrow(() -> new IllegalArgumentException("error.connection.missing"));
        if (!config.effectiveType().hasJdbcDriver()) {
            // Native MongoDB is a source-only URI; there is no JDBC connection to borrow.
            throw new IllegalArgumentException("error.mongodb.native.jdbcUnsupported");
        }
        MetadataReader reader = readerFactory.forType(config.getType(), config.resolvedFamily());
        try (Connection conn = dataSourceManager.getConnection(config)) {
            String configured = config.getSchemaName();
            String schema = configured != null && !configured.isBlank()
                    ? configured
                    : reader.resolveDefaultSchema(conn);
            List<String> tables = reader.listTableNames(conn, schema);
            List<String> views;
            try {
                views = reader.listViewNames(conn, schema);
            } catch (SQLException viewError) {
                // A product or account that cannot enumerate views must still list its tables;
                // the picker remains usable and the user can type a view name by hand.
                log.debug("Cannot list views for connection '{}': {}",
                        config.getName(), viewError.toString());
                views = List.of();
            }
            return new Tables(schema, tables, views);
        } catch (SQLException e) {
            // Keep the driver's raw detail server-side; the browser only gets the key.
            log.debug("Cannot list tables for connection '{}': {}",
                    config.getName(), e.toString());
            throw new IllegalStateException("error.target.tables.read.failed", e);
        }
    }

    /** One table or view offered by a source catalog. */
    public record CatalogObject(String name, String type) {
        public static final String TABLE = "TABLE";
        public static final String VIEW = "VIEW";
    }

    /**
     * One connection's schema and table/view names. {@code tables} and {@code views} stay
     * separate because the single-task target picker accepts only writable tables while the
     * batch source picker can also read views; {@link #objects()} preserves their type.
     */
    public record Tables(String schema, List<String> tables, List<String> views) {

        public Tables {
            tables = tables == null ? List.of() : List.copyOf(tables);
            views = views == null ? List.of() : List.copyOf(views);
        }

        /** Compatibility constructor for callers/tests that predate view listings. */
        public Tables(String schema, List<String> tables) {
            this(schema, tables, List.of());
        }

        /** Tables followed by views, de-duplicated by name, in catalog order. */
        public List<String> allNames() {
            Set<String> names = new LinkedHashSet<>(tables);
            names.addAll(views);
            return List.copyOf(names);
        }

        /** Typed table/view entries for the batch picker. */
        public List<CatalogObject> objects() {
            List<CatalogObject> objects = new ArrayList<>(tables.size() + views.size());
            Set<String> seen = new LinkedHashSet<>();
            for (String table : tables) {
                if (seen.add(table)) {
                    objects.add(new CatalogObject(table, CatalogObject.TABLE));
                }
            }
            for (String view : views) {
                if (seen.add(view)) {
                    objects.add(new CatalogObject(view, CatalogObject.VIEW));
                }
            }
            return List.copyOf(objects);
        }
    }

    /**
     * Primary-key columns per table, read from the connection's effective schema.
     *
     * <p>Used by the ETL batch's bulk "primary-key update" switch: the key differs per table,
     * so each member's key comes from its own source table. A table without a primary key maps
     * to an empty list and the caller names it in the refusal.
     *
     * @throws IllegalArgumentException when the id is unknown or the connection has no JDBC
     * @throws IllegalStateException    when the database cannot be read
     */
    public Map<String, List<String>> primaryKeys(Long connectionId, List<String> tables) {
        DatabaseConfig config = repository.findById(connectionId)
                .orElseThrow(() -> new IllegalArgumentException("error.connection.missing"));
        if (!config.effectiveType().hasJdbcDriver()) {
            throw new IllegalArgumentException("error.mongodb.native.jdbcUnsupported");
        }
        MetadataReader reader = readerFactory.forType(config.getType(), config.resolvedFamily());
        Map<String, List<String>> keys = new LinkedHashMap<>();
        try (Connection conn = dataSourceManager.getConnection(config)) {
            String configured = config.getSchemaName();
            String schema = configured != null && !configured.isBlank()
                    ? configured
                    : reader.resolveDefaultSchema(conn);
            for (String table : tables) {
                // A member's target table may be schema-qualified ("schema.table"); the
                // primary key then lives in that schema, not in the connection's default one.
                int dot = table.lastIndexOf('.');
                String tableSchema = dot > 0 ? table.substring(0, dot).trim() : schema;
                String tableName = dot > 0 ? table.substring(dot + 1).trim() : table;
                TableMeta meta = reader.readTable(conn, tableSchema, tableName);
                keys.put(table, meta == null || meta.getPrimaryKeys() == null
                        ? List.of() : List.copyOf(meta.getPrimaryKeys()));
            }
            return keys;
        } catch (SQLException e) {
            log.debug("Cannot read primary keys for connection '{}': {}",
                    config.getName(), e.toString());
            // Dedicated key: this reads the batch's SOURCE connection, so the table-list
            // message ("target connection") would point the operator at the wrong side.
            throw new IllegalStateException("error.etl.upsertKeys.read.failed", e);
        }
    }
}
