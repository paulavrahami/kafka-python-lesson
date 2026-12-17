/*
 * Read-only, dependency-free JDBC metadata adapter for the Ontop/Doris bank POC.
 * Run with the host JDK 21 or 25 source launcher and the same Connector/J jar as Ontop:
 *   java -cp mysql-connector-j.jar JdbcMetadata.java bank.properties lab_name metadata.json
 *
 * The JSON shape follows Ontop 5.5.0 JsonMetadata / JsonDatabaseTable. It supplies
 * three-part relation names without claiming that JDBC discovery supports them.
 * No primary keys, foreign keys, or non-null facts are invented.
 */
import java.io.Reader;
import java.nio.charset.StandardCharsets;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Properties;
import java.util.Set;

public final class JdbcMetadata {
    private static final String CATALOG = "lake";
    private static final String[] TABLES = {
        "branch_managers", "representatives", "customers", "deposits", "loans", "service_events"
    };
    private static String phase = "arguments";
    private static Path probePath;
    private static final Map<String, Object> probe = new LinkedHashMap<>();

    public static void main(String[] args) {
        try {
            run(args);
        } catch (Exception error) {
            // JDBC exception text can contain a URL, account, or password. Do not
            // emit it or its stack trace; retain only bounded diagnostic codes.
            Map<String, Object> failure = object(
                "phase", phase, "exceptionClass", error.getClass().getName());
            if (error instanceof SQLException) {
                SQLException sql = (SQLException) error;
                failure.put("sqlState", sql.getSQLState());
                failure.put("vendorCode", sql.getErrorCode());
            }
            probe.put("status", "FAILED");
            probe.put("error", failure);
            if (probePath != null) {
                try {
                    writeJson(probePath, probe);
                } catch (Exception ignored) {
                    System.err.println("Could not write the sanitized JDBC probe report.");
                }
            }
            System.err.println("JDBC metadata probe failed: " + toJson(failure));
            System.exit(1);
        }
    }

    private static void run(String[] args) throws Exception {
        if (args.length != 3) {
            System.err.println("Usage: JdbcMetadata.java <properties-file> <lab_namespace> <output-json>");
            throw new IllegalArgumentException("Expected exactly three arguments");
        }
        String namespace = args[1];
        if (!namespace.matches("lab_[a-z0-9_]{1,48}")) {
            throw new IllegalArgumentException("Invalid lab namespace");
        }
        Path propertiesPath = Path.of(args[0]).toAbsolutePath().normalize();
        Path outputPath = Path.of(args[2]).toAbsolutePath().normalize();
        if (propertiesPath.equals(outputPath)) {
            throw new IllegalArgumentException("Input and output must differ");
        }
        probePath = Path.of(outputPath.toString() + ".probe.json");
        if (propertiesPath.equals(probePath)) {
            throw new IllegalArgumentException("Input and report must differ");
        }
        probe.put("status", "RUNNING");
        probe.put("method", "JDBC_RESULT_SET_METADATA_SELECT_LIMIT_0");
        probe.put("catalog", CATALOG);
        probe.put("namespace", namespace);
        probe.put("rowsRead", 0);
        probe.put("constraintsAsserted", false);
        List<Object> tableProbes = new ArrayList<>();
        probe.put("tables", tableProbes);

        phase = "read-properties";
        Properties settings = new Properties();
        try (Reader input = Files.newBufferedReader(propertiesPath, StandardCharsets.UTF_8)) {
            settings.load(input);
        }
        String url = settings.getProperty("jdbc.url");
        String driver = settings.getProperty("jdbc.driver", "com.mysql.cj.jdbc.Driver");
        String user = settings.getProperty("jdbc.user");
        if (url == null || !url.startsWith("jdbc:mysql://") || user == null
                || !(driver.equals("com.mysql.cj.jdbc.Driver") || driver.equals("com.mysql.jdbc.Driver"))) {
            throw new IllegalArgumentException("Expected MySQL JDBC connection properties");
        }
        Properties jdbc = new Properties();
        jdbc.setProperty("user", user);
        jdbc.setProperty("password", settings.getProperty("jdbc.password", ""));
        jdbc.setProperty("connectTimeout", "15000");
        jdbc.setProperty("socketTimeout", "30000");
        // Enforce the client-side read-only hint without requiring Doris to
        // implement MySQL's SET SESSION TRANSACTION READ ONLY statement.
        jdbc.setProperty("readOnlyPropagatesToServer", "false");

        phase = "load-driver";
        Class.forName(driver);
        phase = "connect";
        try (Connection connection = DriverManager.getConnection(url, jdbc)) {
            connection.setReadOnly(true);
            phase = "connection-metadata";
            DatabaseMetaData db = connection.getMetaData();
            String quote = db.getIdentifierQuoteString();
            if (!("`".equals(quote) || "\"".equals(quote))) {
                throw new IllegalStateException("Unsupported JDBC identifier quotation");
            }
            boolean mixedCase = db.storesMixedCaseIdentifiers();
            Map<String, Object> metadata = object(
                "dbmsProductName", db.getDatabaseProductName(),
                "dbmsVersion", db.getDatabaseProductVersion(),
                "driverName", db.getDriverName(),
                "driverVersion", db.getDriverVersion(),
                "quotationString", quote,
                "extractionTime", Instant.now().toString(),
                // These exact IDs come from Ontop's MySQL quoted-ID factories.
                "idFactoryType", mixedCase ? "MYSQL-U" : "MYSQL-D");
            Map<String, Object> connectionProbe = new LinkedHashMap<>(metadata);
            connectionProbe.put("storesMixedCaseIdentifiers", mixedCase);
            connectionProbe.put("jdbcCatalog", connection.getCatalog());
            connectionProbe.put("jdbcReadOnly", connection.isReadOnly());
            connectionProbe.put("readOnlyEnforcement", "CLIENT_HINT_AND_SELECT_ONLY_CODE");
            probe.put("connection", connectionProbe);

            List<Object> relations = new ArrayList<>();
            for (String table : TABLES) {
                phase = "columns:" + table;
                // Only fixed table names and a validated namespace enter SQL.
                String sql = "SELECT * FROM `" + CATALOG + "`.`" + namespace + "`.`" + table + "` LIMIT 0";
                List<Object> columns = new ArrayList<>();
                List<Object> rawColumns = new ArrayList<>();
                Set<String> names = new HashSet<>();
                try (Statement statement = connection.createStatement()) {
                    statement.setQueryTimeout(30);
                    try (ResultSet result = statement.executeQuery(sql)) {
                        ResultSetMetaData rs = result.getMetaData();
                        for (int index = 1; index <= rs.getColumnCount(); index++) {
                            String name = rs.getColumnLabel(index);
                            if (name == null || !name.matches("[A-Za-z_][A-Za-z0-9_]*") || !names.add(name)) {
                                throw new IllegalStateException("Unexpected or duplicate column identifier");
                            }
                            int nullable = rs.isNullable(index);
                            String type = sqlTypeName(rs, index);
                            columns.add(object("name", quoted(name, quote),
                                "isNullable", nullable != ResultSetMetaData.columnNoNulls,
                                "datatype", type));
                            rawColumns.add(object(
                                "name", name,
                                "jdbcType", rs.getColumnType(index),
                                "jdbcTypeName", rs.getColumnTypeName(index),
                                "precision", rs.getPrecision(index),
                                "scale", rs.getScale(index),
                                "jdbcNullable", nullable,
                                "ontopDatatype", type));
                        }
                        if (columns.isEmpty()) {
                            throw new IllegalStateException("No columns returned by metadata probe");
                        }
                        if (result.next()) {
                            throw new IllegalStateException("LIMIT 0 unexpectedly returned a row");
                        }
                    }
                }
                relations.add(object(
                    "name", List.of(quoted(CATALOG, quote), quoted(namespace, quote), quoted(table, quote)),
                    "columns", columns,
                    "uniqueConstraints", List.of(),
                    "otherFunctionalDependencies", List.of(),
                    "foreignKeys", List.of()));
                tableProbes.add(object("table", table, "columnCount", columns.size(),
                    "columns", rawColumns, "rowsRead", 0));
            }
            phase = "write-metadata";
            writeJson(outputPath, object("relations", relations, "metadata", metadata));
            probe.put("status", "SUCCESS");
            probe.put("relationCount", relations.size());
            phase = "write-probe-report";
            writeJson(probePath, probe);
            System.out.println("JDBC metadata probe succeeded: 6 relations, 0 rows read, no PK/FK constraints asserted.");
        }
    }

    private static String sqlTypeName(ResultSetMetaData metadata, int index) throws SQLException {
        String name = metadata.getColumnTypeName(index);
        if (name == null || name.isBlank()) {
            throw new IllegalStateException("JDBC omitted a column type");
        }
        // Mirror Ontop's width/precision formatting, using observed JDBC values.
        // DATE, BIGINT, TEXT and all other types retain the driver's type name.
        int precision = metadata.getPrecision(index);
        if (precision <= 0 || name.contains("(")) {
            return name;
        }
        switch (metadata.getColumnType(index)) {
            case Types.CHAR:
            case Types.VARCHAR:
            case Types.NVARCHAR:
                return name + "(" + precision + ")";
            case Types.DECIMAL:
            case Types.NUMERIC:
                int scale = metadata.getScale(index);
                if (scale < 0 || scale > precision) {
                    throw new IllegalStateException("Invalid JDBC decimal precision or scale");
                }
                return name + "(" + precision + (scale == 0 ? "" : ", " + scale) + ")";
            default:
                return name;
        }
    }

    private static String quoted(String value, String quote) {
        return quote + value.replace(quote, quote + quote) + quote;
    }

    private static Map<String, Object> object(Object... entries) {
        Map<String, Object> result = new LinkedHashMap<>();
        for (int index = 0; index < entries.length; index += 2) {
            result.put((String) entries[index], entries[index + 1]);
        }
        return result;
    }

    private static void writeJson(Path target, Object value) throws Exception {
        Path parent = target.toAbsolutePath().getParent();
        Files.createDirectories(parent);
        Path temporary = Files.createTempFile(parent, ".jdbc-metadata-", ".tmp");
        try {
            Files.writeString(temporary, toJson(value) + "\n", StandardCharsets.UTF_8);
            try {
                Files.move(temporary, target, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
            } catch (AtomicMoveNotSupportedException unsupported) {
                Files.move(temporary, target, StandardCopyOption.REPLACE_EXISTING);
            }
        } finally {
            Files.deleteIfExists(temporary);
        }
    }

    private static String toJson(Object value) {
        if (value == null) return "null";
        if (value instanceof Boolean || value instanceof Number) return value.toString();
        if (value instanceof Map<?, ?>) {
            List<String> items = new ArrayList<>();
            for (Map.Entry<?, ?> item : ((Map<?, ?>) value).entrySet()) {
                items.add(jsonString((String) item.getKey()) + ":" + toJson(item.getValue()));
            }
            return "{" + String.join(",", items) + "}";
        }
        if (value instanceof List<?>) {
            List<String> items = new ArrayList<>();
            for (Object item : (List<?>) value) items.add(toJson(item));
            return "[" + String.join(",", items) + "]";
        }
        if (value instanceof String) return jsonString((String) value);
        throw new IllegalArgumentException("Unsupported JSON value type");
    }

    private static String jsonString(String value) {
        StringBuilder escaped = new StringBuilder("\"");
        for (int index = 0; index < value.length(); index++) {
            char c = value.charAt(index);
            if (c == '"' || c == '\\') escaped.append('\\').append(c);
            else if (c < 0x20 || Character.isSurrogate(c))
                escaped.append(String.format(Locale.ROOT, "\\u%04x", (int) c));
            else escaped.append(c);
        }
        return escaped.append('"').toString();
    }
}
