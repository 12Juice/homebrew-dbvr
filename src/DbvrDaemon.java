import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.Driver;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Deque;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Persistent local JDBC daemon. Keeps one JDBC connection per datasource so
 * callers avoid JVM startup and reconnect cost on every query.
 *
 * Usage: DbvrDaemon <connections.json>
 */
public class DbvrDaemon {
    private static final int DEFAULT_PORT = 8765;
    private static final int DEFAULT_LIMIT = 1000;
    private static final int QUERY_TIMEOUT_SECONDS = 60;
    private static final int MAX_CONNECTIONS_PER_DATASOURCE = 8;
    private static final int MAX_HTTP_THREADS = 16;
    private static final int CONNECTION_WAIT_SECONDS = 30;
    private static final long IDLE_TIMEOUT_MS = Long.getLong("dbvr.idleTimeoutMs", 5 * 60 * 1000L);
    private static final long MAX_CONNECTION_AGE_MS = Long.getLong("dbvr.maxAgeMs", 30 * 60 * 1000L);
    private static final long EVICT_INTERVAL_MS = Long.getLong("dbvr.evictIntervalMs", 30 * 1000L);

    private final Map<String, ConnectionConfig> configs =
            Collections.synchronizedMap(new LinkedHashMap<>());
    private final Map<String, ConnectionPool> pools =
            Collections.synchronizedMap(new LinkedHashMap<>());
    private final List<ProjectConfig> projects = Collections.synchronizedList(new ArrayList<>());
    private String defaultProjectId = "General";
    private int port = DEFAULT_PORT;
    private Path configPath;

    public static void main(String[] args) throws Exception {
        Path configPath = args.length > 0
                ? Path.of(args[0])
                : Path.of(System.getProperty("user.home"), ".config", "dbvr-daemon", "connections.json");
        DbvrDaemon daemon = new DbvrDaemon();
        daemon.loadConfig(configPath);
        daemon.start();
    }

    private void loadConfig(Path path) throws IOException {
        this.configPath = path;
        String raw = Files.readString(path, StandardCharsets.UTF_8);
        Object parsed = new MiniJson(raw).parse();
        if (!(parsed instanceof Map<?, ?> root)) {
            throw new IOException("Config root must be a JSON object");
        }
        Object portValue = root.get("port");
        if (portValue instanceof Number number) {
            this.port = number.intValue();
        }
        String portOverride = System.getProperty("dbvr.port");
        if (portOverride != null) {
            this.port = Integer.parseInt(portOverride);
        }
        Object conns = root.get("connections");
        if (!(conns instanceof Map<?, ?> connMap)) {
            throw new IOException("Config must contain 'connections' object");
        }
        for (Map.Entry<?, ?> entry : connMap.entrySet()) {
            String name = String.valueOf(entry.getKey());
            if (!(entry.getValue() instanceof Map<?, ?> m)) {
                throw new IOException("Connection '" + name + "' must be an object");
            }
            ConnectionConfig cfg = new ConnectionConfig(
                    str(m.get("driverClass")),
                    str(m.get("url")),
                    str(m.get("user")),
                    str(m.get("password")),
                    str(m.get("project")) == null ? "General" : str(m.get("project"))
            );
            if (cfg.driverClass() == null || cfg.url() == null) {
                throw new IOException("Connection '" + name + "' needs driverClass and url");
            }
            configs.put(name, cfg);
        }
        Object projectsValue = root.get("projects");
        if (projectsValue instanceof List<?> list) {
            for (Object item : list) {
                if (item instanceof Map<?, ?> m) {
                    String id = str(m.get("id"));
                    String name = str(m.get("name"));
                    if (id != null && name != null) {
                        projects.add(new ProjectConfig(id, name));
                    }
                }
            }
        }
        if (projects.isEmpty()) {
            projects.add(new ProjectConfig("General", "General"));
        }
        String defaultProject = str(root.get("defaultProject"));
        if (defaultProject != null && findProject(defaultProject) != null) {
            defaultProjectId = defaultProject;
        }
    }

    private ProjectConfig findProject(String idOrName) {
        for (ProjectConfig project : projects) {
            if (project.id().equals(idOrName) || project.name().equals(idOrName)) {
                return project;
            }
        }
        return null;
    }

    private static String str(Object value) {
        return value == null ? null : String.valueOf(value);
    }

    private void start() throws IOException {
        for (ConnectionConfig cfg : configs.values()) {
            try {
                Class.forName(cfg.driverClass());
            } catch (ClassNotFoundException e) {
                throw new IllegalStateException("Driver class not found: " + cfg.driverClass(), e);
            }
        }
        for (Map.Entry<String, ConnectionConfig> entry : configs.entrySet()) {
            pools.put(entry.getKey(), new ConnectionPool(entry.getKey(), entry.getValue()));
        }
        ScheduledExecutorService evictor = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "dbvr-daemon-evictor");
            t.setDaemon(true);
            return t;
        });
        evictor.scheduleWithFixedDelay(this::evictIdleConnections, EVICT_INTERVAL_MS, EVICT_INTERVAL_MS, TimeUnit.MILLISECONDS);
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", port), 0);
        server.createContext("/health", this::handleHealth);
        server.createContext("/version", this::handleVersion);
        server.createContext("/datasources", this::handleDatasources);
        server.createContext("/datasource", this::handleDatasource);
        server.createContext("/drivers", this::handleDrivers);
        server.createContext("/projects", this::handleProjects);
        server.createContext("/auth-models", this::handleAuthModels);
        server.createContext("/network-handlers", this::handleNetworkHandlers);
        server.createContext("/meta/databases", this::handleMetaDatabases);
        server.createContext("/meta/schemas", this::handleMetaSchemas);
        server.createContext("/meta/tables", this::handleMetaTables);
        server.createContext("/meta/ddl", this::handleMetaDdl);
        server.createContext("/query", this::handleQuery);
        server.createContext("/stats", this::handleStats);
        server.setExecutor(Executors.newFixedThreadPool(MAX_HTTP_THREADS));
        server.start();
        Runtime.getRuntime().addShutdownHook(new Thread(this::shutdownPools, "dbvr-daemon-shutdown"));
        System.out.println("dbvr-daemon listening on 127.0.0.1:" + port);
        System.out.flush();
    }

    private void evictIdleConnections() {
        for (Map.Entry<String, ConnectionPool> entry : pools.entrySet()) {
            try {
                int closed = entry.getValue().evictIdle();
                if (closed > 0) {
                    System.out.println("evicted " + closed + " idle connection(s) from " + entry.getKey());
                    System.out.flush();
                }
            } catch (RuntimeException e) {
                System.err.println("evict failed for " + entry.getKey() + ": " + e);
            }
        }
    }

    private void shutdownPools() {
        for (Map.Entry<String, ConnectionPool> entry : pools.entrySet()) {
            try {
                entry.getValue().closeAll();
            } catch (RuntimeException ignored) {
                // best effort on shutdown
            }
        }
    }

    private void handleStats(HttpExchange exchange) throws IOException {
        StringBuilder sb = new StringBuilder("{\"datasources\":{");
        boolean first = true;
        for (Map.Entry<String, ConnectionPool> entry : pools.entrySet()) {
            if (!first) {
                sb.append(',');
            }
            first = false;
            ConnectionPool pool = entry.getValue();
            sb.append(quote(entry.getKey())).append(':').append(pool.statsJson());
        }
        sb.append("}}");
        respond(exchange, 200, sb.toString());
    }

    private void handleHealth(HttpExchange exchange) throws IOException {
        respond(exchange, 200, "{\"status\":\"ok\",\"datasources\":" + configs.size() + "}");
    }

    private void handleVersion(HttpExchange exchange) throws IOException {
        respond(exchange, 200, "{\"version\":\"26.3.2\",\"daemon\":\"dbvrq\"}");
    }

    private void handleDatasources(HttpExchange exchange) throws IOException {
        StringBuilder sb = new StringBuilder("{\"datasources\":[");
        boolean first = true;
        synchronized (configs) {
            for (Map.Entry<String, ConnectionConfig> entry : configs.entrySet()) {
                if (!first) {
                    sb.append(',');
                }
                first = false;
                sb.append('{')
                        .append("\"name\":").append(quote(entry.getKey()))
                        .append(",\"driver\":").append(quote(driverId(entry.getValue().driverClass())))
                        .append(",\"url\":").append(quote(entry.getValue().url()))
                        .append(",\"user\":").append(quote(entry.getValue().user()))
                        .append(",\"project\":").append(quote(projectName(entry.getValue().project())))
                        .append('}');
            }
        }
        sb.append("]}");
        respond(exchange, 200, sb.toString());
    }

    private static String driverId(String driverClass) {
        if ("com.mysql.cj.jdbc.Driver".equals(driverClass)) {
            return "mysql8";
        }
        if ("dm.jdbc.driver.DmDriver".equals(driverClass)) {
            return "dameng";
        }
        return driverClass == null ? "" : driverClass;
    }

    private static String driverClassFor(String driver) {
        return switch (driver == null ? "" : driver.toLowerCase()) {
            case "mysql", "mysql8" -> "com.mysql.cj.jdbc.Driver";
            case "dameng", "dm" -> "dm.jdbc.driver.DmDriver";
            default -> null;
        };
    }

    private void handleDatasource(HttpExchange exchange) throws IOException {
        String method = exchange.getRequestMethod();
        Map<String, String> params = parseQuery(exchange.getRequestURI().getRawQuery());
        if ("POST".equalsIgnoreCase(method)) {
            params.putAll(parseQuery(new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8)));
        }
        if ("GET".equalsIgnoreCase(method)) {
            String name = params.get("name");
            if (name == null || name.isBlank()) {
                respond(exchange, 400, errorJson("Missing name parameter"));
                return;
            }
            ConnectionConfig cfg;
            synchronized (configs) {
                cfg = configs.get(name);
            }
            if (cfg == null) {
                respond(exchange, 404, errorJson("Unknown datasource: " + name));
                return;
            }
            String body = "{"
                    + "\"name\":" + quote(name)
                    + ",\"driver\":" + quote(driverId(cfg.driverClass()))
                    + ",\"driverClass\":" + quote(cfg.driverClass())
                    + ",\"url\":" + quote(cfg.url())
                    + ",\"user\":" + quote(cfg.user())
                    + ",\"project\":" + quote(projectName(cfg.project()))
                    + ",\"hasPassword\":" + (cfg.password() != null && !cfg.password().isEmpty())
                    + "}";
            respond(exchange, 200, body);
            return;
        }
        if ("POST".equalsIgnoreCase(method)) {
            String action = params.getOrDefault("action", "create");
            String name = params.get("name");
            if (name == null || name.isBlank()) {
                respond(exchange, 400, errorJson("Missing name parameter"));
                return;
            }
            synchronized (configs) {
                try {
                    switch (action) {
                        case "create" -> createDatasource(name, params);
                        case "update" -> updateDatasource(name, params);
                        case "delete" -> deleteDatasource(name);
                        default -> throw new IllegalArgumentException("Unknown action: " + action);
                    }
                } catch (IllegalArgumentException e) {
                    respond(exchange, 400, errorJson(e.getMessage()));
                    return;
                }
            }
            respond(exchange, 200, "{\"ok\":true}");
            return;
        }
        respond(exchange, 405, errorJson("Use GET or POST"));
    }

    private void createDatasource(String name, Map<String, String> params) throws IOException {
        if (configs.containsKey(name)) {
            throw new IllegalArgumentException("Datasource already exists: " + name);
        }
        String driverClass = driverClassFor(params.get("driver"));
        if (driverClass == null) {
            throw new IllegalArgumentException("Unsupported driver: " + params.get("driver"));
        }
        String url = params.get("url");
        if (url == null || url.isBlank()) {
            String host = params.get("host");
            String port = params.get("port");
            String database = params.get("database");
            if (host == null || host.isBlank()) {
                throw new IllegalArgumentException("Missing url or host parameter");
            }
            if ("com.mysql.cj.jdbc.Driver".equals(driverClass)) {
                url = "jdbc:mysql://" + host + ":" + (port == null || port.isBlank() ? "3306" : port)
                        + "/" + (database == null ? "" : database)
                        + "?useSSL=false&allowPublicKeyRetrieval=true&serverTimezone=Asia/Shanghai";
            } else {
                url = "jdbc:dm://" + host + ":" + (port == null || port.isBlank() ? "5236" : port);
            }
        }
        try {
            Class.forName(driverClass);
        } catch (ClassNotFoundException e) {
            throw new IllegalArgumentException("Driver class not found: " + driverClass);
        }
        String project = params.get("project");
        if (project == null || project.isBlank()) {
            project = defaultProjectId;
        }
        if (findProject(project) == null) {
            throw new IllegalArgumentException("Unknown project: " + project);
        }
        ConnectionConfig cfg = new ConnectionConfig(driverClass, url, params.get("user"), params.get("password"),
                findProject(project).id());
        configs.put(name, cfg);
        pools.put(name, new ConnectionPool(name, cfg));
        saveConfig();
    }

    private void updateDatasource(String name, Map<String, String> params) throws IOException {
        ConnectionConfig old = configs.get(name);
        if (old == null) {
            throw new IllegalArgumentException("Unknown datasource: " + name);
        }
        String url = params.getOrDefault("url", old.url());
        String user = params.getOrDefault("user", old.user());
        String password = params.getOrDefault("password", old.password());
        String project = params.get("project");
        if (project == null || project.isBlank()) {
            project = old.project();
        }
        if (findProject(project) == null) {
            throw new IllegalArgumentException("Unknown project: " + project);
        }
        ConnectionConfig cfg = new ConnectionConfig(old.driverClass(), url, user, password, findProject(project).id());
        configs.put(name, cfg);
        ConnectionPool oldPool = pools.put(name, new ConnectionPool(name, cfg));
        if (oldPool != null) {
            oldPool.closeAll();
        }
        saveConfig();
    }

    private void deleteDatasource(String name) throws IOException {
        if (!configs.containsKey(name)) {
            throw new IllegalArgumentException("Unknown datasource: " + name);
        }
        configs.remove(name);
        ConnectionPool oldPool = pools.remove(name);
        if (oldPool != null) {
            oldPool.closeAll();
        }
        saveConfig();
    }

    private void saveConfig() throws IOException {
        if (configPath == null) {
            throw new IOException("Config path is not set");
        }
        StringBuilder sb = new StringBuilder();
        sb.append("{\n  \"port\": ").append(port).append(",\n  \"connections\": {\n");
        boolean first = true;
        for (Map.Entry<String, ConnectionConfig> entry : configs.entrySet()) {
            if (!first) {
                sb.append(",\n");
            }
            first = false;
            ConnectionConfig cfg = entry.getValue();
            sb.append("    ").append(quote(entry.getKey())).append(": {")
                    .append("\"driverClass\": ").append(quote(cfg.driverClass()))
                    .append(", \"url\": ").append(quote(cfg.url()))
                    .append(", \"user\": ").append(quote(cfg.user()))
                    .append(", \"password\": ").append(quote(cfg.password()))
                    .append(", \"project\": ").append(quote(cfg.project()))
                    .append("}");
        }
        sb.append("\n  },\n  \"defaultProject\": ").append(quote(defaultProjectId)).append(",\n  \"projects\": [");
        synchronized (projects) {
            for (int i = 0; i < projects.size(); i++) {
                if (i > 0) {
                    sb.append(", ");
                }
                ProjectConfig project = projects.get(i);
                sb.append("{\"id\": ").append(quote(project.id()))
                        .append(", \"name\": ").append(quote(project.name())).append("}");
            }
        }
        sb.append("]\n}\n");
        Files.writeString(configPath, sb.toString(), StandardCharsets.UTF_8);
    }

    private void handleDrivers(HttpExchange exchange) throws IOException {
        String body = "{\"drivers\":["
                + "{\"id\":\"mysql8\",\"name\":\"MySQL 8+\",\"driverClass\":\"com.mysql.cj.jdbc.Driver\",\"urlTemplate\":\"jdbc:mysql://{host}:{port}/{database}\"}"
                + ",{\"id\":\"dameng\",\"name\":\"Dameng\",\"driverClass\":\"dm.jdbc.driver.DmDriver\",\"urlTemplate\":\"jdbc:dm://{host}:{port}\"}"
                + "]}";
        respond(exchange, 200, body);
    }

    private void handleProjects(HttpExchange exchange) throws IOException {
        String method = exchange.getRequestMethod();
        Map<String, String> params = parseQuery(exchange.getRequestURI().getRawQuery());
        if ("POST".equalsIgnoreCase(method)) {
            params.putAll(parseQuery(new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8)));
        }
        if ("GET".equalsIgnoreCase(method)) {
            StringBuilder sb = new StringBuilder("{\"projects\":[");
            synchronized (projects) {
                for (int i = 0; i < projects.size(); i++) {
                    ProjectConfig project = projects.get(i);
                    if (i > 0) {
                        sb.append(',');
                    }
                    sb.append("{\"id\":").append(quote(project.id()))
                            .append(",\"name\":").append(quote(project.name()))
                            .append(",\"default\":").append(project.id().equals(defaultProjectId))
                            .append('}');
                }
            }
            sb.append("]}");
            respond(exchange, 200, sb.toString());
            return;
        }
        if ("POST".equalsIgnoreCase(method)) {
            String action = params.getOrDefault("action", "list");
            try {
                synchronized (projects) {
                    switch (action) {
                        case "create" -> {
                            String name = requireParam(params, "name");
                            if (findProject(name) != null) {
                                throw new IllegalArgumentException("Project already exists: " + name);
                            }
                            projects.add(new ProjectConfig(name, name));
                        }
                        case "delete" -> {
                            String id = requireParam(params, "name");
                            ProjectConfig project = findProject(id);
                            if (project == null) {
                                throw new IllegalArgumentException("Unknown project: " + id);
                            }
                            if ("General".equals(project.id())) {
                                throw new IllegalArgumentException("Cannot delete the General project");
                            }
                            if (project.id().equals(defaultProjectId)) {
                                defaultProjectId = "General";
                            }
                            synchronized (configs) {
                                for (Map.Entry<String, ConnectionConfig> entry : configs.entrySet()) {
                                    ConnectionConfig cfg = entry.getValue();
                                    if (project.id().equals(cfg.project())) {
                                        configs.put(entry.getKey(), new ConnectionConfig(
                                                cfg.driverClass(), cfg.url(), cfg.user(), cfg.password(), "General"));
                                    }
                                }
                            }
                            projects.remove(project);
                        }
                        case "rename" -> {
                            String id = requireParam(params, "name");
                            String newName = requireParam(params, "newName");
                            ProjectConfig project = findProject(id);
                            if (project == null) {
                                throw new IllegalArgumentException("Unknown project: " + id);
                            }
                            if (findProject(newName) != null) {
                                throw new IllegalArgumentException("Project already exists: " + newName);
                            }
                            int index = projects.indexOf(project);
                            projects.set(index, new ProjectConfig(project.id(), newName));
                        }
                        case "default" -> {
                            String id = requireParam(params, "name");
                            ProjectConfig project = findProject(id);
                            if (project == null) {
                                throw new IllegalArgumentException("Unknown project: " + id);
                            }
                            defaultProjectId = project.id();
                        }
                        default -> throw new IllegalArgumentException("Unknown action: " + action);
                    }
                }
                saveConfig();
            } catch (IllegalArgumentException e) {
                respond(exchange, 400, errorJson(e.getMessage()));
                return;
            }
            respond(exchange, 200, "{\"ok\":true}");
            return;
        }
        respond(exchange, 405, errorJson("Use GET or POST"));
    }

    private String projectName(String projectId) {
        ProjectConfig project = findProject(projectId);
        return project == null ? projectId : project.name();
    }

    private static String requireParam(Map<String, String> params, String key) {
        String value = params.get(key);
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("Missing " + key + " parameter");
        }
        return value;
    }

    private void handleAuthModels(HttpExchange exchange) throws IOException {
        respond(exchange, 200, "{\"authModels\":["
                + "{\"id\":\"native\",\"name\":\"Database Native\",\"drivers\":[\"mysql8\",\"dameng\"]}"
                + "]}");
    }

    private void handleNetworkHandlers(HttpExchange exchange) throws IOException {
        respond(exchange, 200, "{\"networkHandlers\":[]}");
    }

    private void handleMetaDatabases(HttpExchange exchange) throws IOException {
        Map<String, String> params = parseQuery(exchange.getRequestURI().getRawQuery());
        try {
            String ds = requireDatasource(params);
            List<String> items = metaDatabases(ds);
            respond(exchange, 200, stringListJson("databases", items));
        } catch (SQLException e) {
            respond(exchange, 400, errorJson(sqlMessage(e)));
        } catch (IllegalArgumentException e) {
            respond(exchange, 400, errorJson(e.getMessage()));
        }
    }

    private void handleMetaSchemas(HttpExchange exchange) throws IOException {
        Map<String, String> params = parseQuery(exchange.getRequestURI().getRawQuery());
        String database = params.get("database");
        try {
            String ds = requireDatasource(params);
            List<String> items = metaSchemas(ds, database);
            respond(exchange, 200, stringListJson("schemas", items));
        } catch (SQLException e) {
            respond(exchange, 400, errorJson(sqlMessage(e)));
        } catch (IllegalArgumentException e) {
            respond(exchange, 400, errorJson(e.getMessage()));
        }
    }

    private void handleMetaTables(HttpExchange exchange) throws IOException {
        Map<String, String> params = parseQuery(exchange.getRequestURI().getRawQuery());
        String database = params.get("database");
        String schema = params.get("schema");
        try {
            String ds = requireDatasource(params);
            List<String> items = metaTables(ds, database, schema);
            respond(exchange, 200, stringListJson("tables", items));
        } catch (SQLException e) {
            respond(exchange, 400, errorJson(sqlMessage(e)));
        } catch (IllegalArgumentException e) {
            respond(exchange, 400, errorJson(e.getMessage()));
        }
    }

    private void handleMetaDdl(HttpExchange exchange) throws IOException {
        Map<String, String> params = parseQuery(exchange.getRequestURI().getRawQuery());
        String type = params.getOrDefault("type", "table");
        String database = params.get("database");
        String schema = params.get("schema");
        String table = params.get("table");
        boolean full = Boolean.parseBoolean(params.get("full"));
        try {
            String ds = requireDatasource(params);
            String ddl = metaDdl(ds, type, database, schema, table, full);
            respond(exchange, 200, "{\"ddl\":" + quote(ddl) + "}");
        } catch (SQLException e) {
            respond(exchange, 400, errorJson(sqlMessage(e)));
        } catch (IllegalArgumentException e) {
            respond(exchange, 400, errorJson(e.getMessage()));
        }
    }

    private String requireDatasource(Map<String, String> params) {
        String ds = params.get("ds");
        if (ds == null || ds.isBlank()) {
            throw new IllegalArgumentException("Missing ds parameter");
        }
        if (!configs.containsKey(ds)) {
            throw new IllegalArgumentException("Unknown datasource: " + ds);
        }
        return ds;
    }

    private static String sqlMessage(SQLException e) {
        return e.getMessage() == null ? e.toString() : e.getMessage();
    }

    private static String stringListJson(String key, List<String> items) {
        StringBuilder sb = new StringBuilder("{\"").append(key).append("\":[");
        for (int i = 0; i < items.size(); i++) {
            if (i > 0) {
                sb.append(',');
            }
            sb.append(quote(items.get(i)));
        }
        sb.append("]}");
        return sb.toString();
    }

    private Connection borrowConnection(String ds) throws SQLException {
        return pools.get(ds).borrow();
    }

    private void releaseConnection(String ds, Connection conn) {
        ConnectionPool pool = pools.get(ds);
        if (pool != null) {
            pool.release(conn);
        }
    }

    private List<String> metaDatabases(String ds) throws SQLException {
        Connection conn = borrowConnection(ds);
        try {
            DatabaseMetaData md = conn.getMetaData();
            List<String> names = new ArrayList<>();
            try (ResultSet rs = md.getCatalogs()) {
                while (rs.next()) {
                    names.add(rs.getString("TABLE_CAT"));
                }
            }
            Collections.sort(names);
            return names;
        } finally {
            releaseConnection(ds, conn);
        }
    }

    private List<String> metaSchemas(String ds, String database) throws SQLException {
        Connection conn = borrowConnection(ds);
        try {
            DatabaseMetaData md = conn.getMetaData();
            List<String> names = new ArrayList<>();
            try (ResultSet rs = md.getSchemas(database, null)) {
                while (rs.next()) {
                    names.add(rs.getString("TABLE_SCHEM"));
                }
            }
            Collections.sort(names);
            return names;
        } finally {
            releaseConnection(ds, conn);
        }
    }
    private List<String> metaTables(String ds, String database, String schema) throws SQLException {
        Connection conn = borrowConnection(ds);
        try {
            DatabaseMetaData md = conn.getMetaData();
            String driver = driverId(configs.get(ds).driverClass());
            String catalog = database;
            String schemaPattern = schema;
            if ("mysql8".equals(driver)) {
                if (catalog == null || catalog.isBlank()) {
                    catalog = conn.getCatalog();
                }
                schemaPattern = null;
            }
            List<String> names = new ArrayList<>();
            try (ResultSet rs = md.getTables(catalog, schemaPattern, "%", new String[]{"TABLE", "VIEW"})) {
                while (rs.next()) {
                    names.add(rs.getString("TABLE_NAME"));
                }
            }
            Collections.sort(names, String.CASE_INSENSITIVE_ORDER);
            return names;
        } finally {
            releaseConnection(ds, conn);
        }
    }

    private String metaDdl(String ds, String type, String database, String schema, String table, boolean full)
            throws SQLException {
        Connection conn = borrowConnection(ds);
        try {
            String driver = driverId(configs.get(ds).driverClass());
            if ("mysql8".equals(driver)) {
                return mysqlDdl(conn, type, database, schema, table);
            }
            if ("dameng".equals(driver)) {
                return damengDdl(conn, type, schema, table);
            }
            throw new IllegalArgumentException("DDL is not supported for datasource driver: " + driver);
        } finally {
            releaseConnection(ds, conn);
        }
    }

    private String mysqlDdl(Connection conn, String type, String database, String schema, String table)
            throws SQLException {
        if ("table".equals(type)) {
            if (table == null || table.isBlank()) {
                throw new IllegalArgumentException("Missing table parameter");
            }
            String qualified = (database == null || database.isBlank() ? "" : quoteMysql(database) + ".")
                    + quoteMysql(table);
            try (Statement st = conn.createStatement();
                 ResultSet rs = st.executeQuery("SHOW CREATE TABLE " + qualified)) {
                rs.next();
                return rs.getString(2);
            }
        }
        if ("schema".equals(type) || "database".equals(type)) {
            String name = database != null && !database.isBlank() ? database : schema;
            if (name == null || name.isBlank()) {
                throw new IllegalArgumentException("Database name not specified");
            }
            try (Statement st = conn.createStatement();
                 ResultSet rs = st.executeQuery("SHOW CREATE DATABASE " + quoteMysql(name))) {
                rs.next();
                return rs.getString(2);
            }
        }
        throw new IllegalArgumentException("Unsupported meta type: " + type);
    }

    private String damengDdl(Connection conn, String type, String schema, String table) throws SQLException {
        if (!"table".equals(type)) {
            throw new IllegalArgumentException("Schema '" + schema + "' does not support DDL");
        }
        if (table == null || table.isBlank()) {
            throw new IllegalArgumentException("Missing table parameter");
        }
        String resolvedSchema = schema == null || schema.isBlank() ? conn.getSchema() : schema;
        String resolvedTable = resolveDamengTableName(conn, resolvedSchema, table);
        String sql = "SELECT DBMS_METADATA.GET_DDL('TABLE', ?, ?) AS ddl FROM DUAL";
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, resolvedTable);
            ps.setString(2, resolvedSchema);
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                return rs.getString(1);
            }
        }
    }

    private String resolveDamengTableName(Connection conn, String schema, String table) throws SQLException {
        DatabaseMetaData md = conn.getMetaData();
        try (ResultSet rs = md.getTables(null, schema, "%", new String[]{"TABLE", "VIEW"})) {
            while (rs.next()) {
                String name = rs.getString("TABLE_NAME");
                if (name.equalsIgnoreCase(table)) {
                    return name;
                }
            }
        }
        return table;
    }

    private static String quoteMysql(String identifier) {
        return "`" + identifier.replace("`", "``") + "`";
    }

    private void handleQuery(HttpExchange exchange) throws IOException {
        if (!"POST".equalsIgnoreCase(exchange.getRequestMethod())) {
            respond(exchange, 405, errorJson("Use POST"));
            return;
        }
        Map<String, String> params = parseQuery(exchange.getRequestURI().getRawQuery());
        String ds = params.get("ds");
        if (ds == null || ds.isBlank()) {
            respond(exchange, 400, errorJson("Missing ds parameter"));
            return;
        }
        if (!configs.containsKey(ds)) {
            respond(exchange, 404, errorJson("Unknown datasource: " + ds));
            return;
        }
        int limit = DEFAULT_LIMIT;
        if (params.get("limit") != null) {
            try {
                limit = Integer.parseInt(params.get("limit"));
            } catch (NumberFormatException ignored) {
                // fall back to default
            }
        }
        String sql = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8).trim();
        if (sql.isEmpty()) {
            respond(exchange, 400, errorJson("Empty SQL"));
            return;
        }
        long started = System.nanoTime();
        try {
            String result = execute(ds, sql, limit);
            long durationMs = (System.nanoTime() - started) / 1_000_000;
            String body = result.substring(0, result.length() - 1) + ",\"durationMs\":" + durationMs + "}";
            respond(exchange, 200, body);
        } catch (SQLException e) {
            respond(exchange, 400, errorJson(e.getMessage() == null ? e.toString() : e.getMessage()));
        }
    }

    private String execute(String ds, String sql, int limit) throws SQLException {
        ConnectionPool pool = pools.get(ds);
        Connection conn = pool.borrow();
        try (Statement st = conn.createStatement()) {
            st.setQueryTimeout(QUERY_TIMEOUT_SECONDS);
            st.setMaxRows(limit);
            boolean hasResultSet = st.execute(sql);
            if (!hasResultSet) {
                int updated = st.getUpdateCount();
                return "{\"columns\":[],\"rows\":[],\"rowCount\":" + updated + ",\"updateCount\":" + updated + "}";
            }
            try (ResultSet rs = st.getResultSet()) {
                ResultSetMetaData meta = rs.getMetaData();
                int columnCount = meta.getColumnCount();
                StringBuilder sb = new StringBuilder();
                sb.append("{\"columns\":[");
                for (int i = 1; i <= columnCount; i++) {
                    if (i > 1) {
                        sb.append(',');
                    }
                    sb.append(quote(meta.getColumnLabel(i)));
                }
                sb.append("],\"rows\":[");
                int rowCount = 0;
                while (rs.next()) {
                    if (rowCount > 0) {
                        sb.append(',');
                    }
                    sb.append('[');
                    for (int i = 1; i <= columnCount; i++) {
                        if (i > 1) {
                            sb.append(',');
                        }
                        appendValue(sb, rs, i, meta.getColumnType(i));
                    }
                    sb.append(']');
                    rowCount++;
                }
                sb.append("],\"rowCount\":").append(rowCount).append('}');
                return sb.toString();
            }
        } finally {
            pool.release(conn);
        }
    }

    private void appendValue(StringBuilder sb, ResultSet rs, int index, int sqlType) throws SQLException {
        Object value = rs.getObject(index);
        if (value == null) {
            sb.append("null");
            return;
        }
        if (value instanceof Number || value instanceof Boolean) {
            sb.append(value);
            return;
        }
        if (value instanceof byte[] bytes) {
            sb.append(quote(java.util.Base64.getEncoder().encodeToString(bytes)));
            return;
        }
        String text = switch (sqlType) {
            case Types.DATE, Types.TIME, Types.TIMESTAMP, Types.TIMESTAMP_WITH_TIMEZONE -> rs.getString(index);
            default -> value.toString();
        };
        sb.append(quote(text));
    }

    /**
     * Bounded connection pool. Each caller gets an exclusive JDBC connection,
     * so concurrent queries never share a Connection instance.
     * Idle connections are closed after IDLE_TIMEOUT_MS and connections older
     * than MAX_CONNECTION_AGE_MS are closed on release, so the daemon never
     * holds database sessions indefinitely.
     */
    private final class ConnectionPool {
        private final String name;
        private final ConnectionConfig config;
        private final Deque<PooledConnection> idle = new ArrayDeque<>();
        private final Map<Connection, Long> createdAt = new java.util.IdentityHashMap<>();
        private final Semaphore permits = new Semaphore(MAX_CONNECTIONS_PER_DATASOURCE, true);
        private final AtomicInteger active = new AtomicInteger();
        private final AtomicInteger open = new AtomicInteger();
        private final AtomicInteger evicted = new AtomicInteger();

        ConnectionPool(String name, ConnectionConfig config) {
            this.name = name;
            this.config = config;
        }

        Connection borrow() throws SQLException {
            try {
                if (!permits.tryAcquire(CONNECTION_WAIT_SECONDS, TimeUnit.SECONDS)) {
                    throw new SQLException("Connection pool exhausted for datasource " + name);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new SQLException("Interrupted while waiting for connection", e);
            }
            try {
                Connection conn = pollUsableIdle();
                if (conn == null) {
                    conn = DriverManager.getConnection(config.url(), config.user(), config.password());
                    synchronized (idle) {
                        createdAt.put(conn, System.currentTimeMillis());
                        open.incrementAndGet();
                    }
                }
                active.incrementAndGet();
                return conn;
            } catch (SQLException e) {
                permits.release();
                throw e;
            }
        }

        void release(Connection conn) {
            active.decrementAndGet();
            if (conn == null) {
                permits.release();
                return;
            }
            boolean returned = false;
            try {
                if (isUsable(conn)) {
                    synchronized (idle) {
                        if (idle.size() < MAX_CONNECTIONS_PER_DATASOURCE) {
                            long now = System.currentTimeMillis();
                            long created = createdAt.getOrDefault(conn, now);
                            idle.addFirst(new PooledConnection(conn, created, now));
                            returned = true;
                        }
                    }
                }
            } catch (RuntimeException ignored) {
                returned = false;
            }
            if (!returned) {
                closeQuietly(conn);
                evicted.incrementAndGet();
            }
            permits.release();
        }

        private Connection pollUsableIdle() {
            List<Connection> expired = new ArrayList<>();
            Connection result = null;
            synchronized (idle) {
                long now = System.currentTimeMillis();
                while (!idle.isEmpty()) {
                    PooledConnection candidate = idle.pollFirst();
                    if (candidate.idleExpired(now) || candidate.ageExpired(now)) {
                        expired.add(candidate.connection());
                        continue;
                    }
                    result = candidate.connection();
                    break;
                }
            }
            for (Connection conn : expired) {
                closeQuietly(conn);
                evicted.incrementAndGet();
            }
            return result;
        }

        /**
         * Close idle connections past their idle timeout or max age.
         * Returns the number of closed connections.
         */
        int evictIdle() {
            List<Connection> toClose = new ArrayList<>();
            synchronized (idle) {
                long now = System.currentTimeMillis();
                while (!idle.isEmpty()) {
                    PooledConnection oldest = idle.peekLast();
                    if (oldest.idleExpired(now) || oldest.ageExpired(now)) {
                        idle.pollLast();
                        toClose.add(oldest.connection());
                    } else {
                        break;
                    }
                }
            }
            for (Connection conn : toClose) {
                closeQuietly(conn);
                evicted.incrementAndGet();
            }
            return toClose.size();
        }

        void closeAll() {
            List<Connection> toClose = new ArrayList<>();
            synchronized (idle) {
                while (!idle.isEmpty()) {
                    toClose.add(idle.poll().connection());
                }
            }
            for (Connection conn : toClose) {
                closeQuietly(conn);
            }
        }

        String statsJson() {
            int idleCount;
            synchronized (idle) {
                idleCount = idle.size();
            }
            return "{\"open\":" + open.get()
                    + ",\"active\":" + active.get()
                    + ",\"idle\":" + idleCount
                    + ",\"maxSize\":" + MAX_CONNECTIONS_PER_DATASOURCE
                    + ",\"evicted\":" + evicted.get()
                    + ",\"idleTimeoutMs\":" + IDLE_TIMEOUT_MS
                    + ",\"maxAgeMs\":" + MAX_CONNECTION_AGE_MS
                    + "}";
        }

        private boolean isUsable(Connection conn) {
            try {
                return !conn.isClosed() && conn.isValid(2);
            } catch (SQLException e) {
                return false;
            }
        }

        private void closeQuietly(Connection conn) {
            synchronized (idle) {
                if (createdAt.remove(conn) != null) {
                    open.decrementAndGet();
                }
            }
            try {
                conn.close();
            } catch (SQLException ignored) {
                // ignore close failure
            }
        }
    }

    private record PooledConnection(Connection connection, long createdAt, long lastUsedAt) {
        boolean idleExpired(long now) {
            return now - lastUsedAt >= IDLE_TIMEOUT_MS;
        }

        boolean ageExpired(long now) {
            return now - createdAt >= MAX_CONNECTION_AGE_MS;
        }
    }

    private static Map<String, String> parseQuery(String raw) {
        Map<String, String> result = new LinkedHashMap<>();
        if (raw == null || raw.isEmpty()) {
            return result;
        }
        for (String pair : raw.split("&")) {
            int idx = pair.indexOf('=');
            if (idx < 0) {
                result.put(decode(pair), "");
            } else {
                result.put(decode(pair.substring(0, idx)), decode(pair.substring(idx + 1)));
            }
        }
        return result;
    }

    private static String decode(String value) {
        return java.net.URLDecoder.decode(value, StandardCharsets.UTF_8);
    }

    private static void respond(HttpExchange exchange, int status, String body) throws IOException {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type", "application/json; charset=utf-8");
        exchange.sendResponseHeaders(status, bytes.length);
        try (OutputStream out = exchange.getResponseBody()) {
            out.write(bytes);
        }
    }

    private static String errorJson(String message) {
        return "{\"error\":" + quote(message) + "}";
    }

    private static String quote(String value) {
        if (value == null) {
            return "null";
        }
        StringBuilder sb = new StringBuilder(value.length() + 2);
        sb.append('"');
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            switch (c) {
                case '"' -> sb.append("\\\"");
                case '\\' -> sb.append("\\\\");
                case '\n' -> sb.append("\\n");
                case '\r' -> sb.append("\\r");
                case '\t' -> sb.append("\\t");
                default -> {
                    if (c < 0x20) {
                        sb.append(String.format("\\u%04x", (int) c));
                    } else {
                        sb.append(c);
                    }
                }
            }
        }
        sb.append('"');
        return sb.toString();
    }

    private record ConnectionConfig(String driverClass, String url, String user, String password, String project) {
    }

    private record ProjectConfig(String id, String name) {
    }

    /**
     * Minimal JSON parser for the config file only.
     */
    private static final class MiniJson {
        private final String src;
        private int pos;

        MiniJson(String src) {
            this.src = src;
        }

        Object parse() throws IOException {
            Object value = parseValue();
            skipWhitespace();
            if (pos != src.length()) {
                throw new IOException("Trailing characters at " + pos);
            }
            return value;
        }

        private Object parseValue() throws IOException {
            skipWhitespace();
            if (pos >= src.length()) {
                throw new IOException("Unexpected end of input");
            }
            char c = src.charAt(pos);
            return switch (c) {
                case '{' -> parseObject();
                case '[' -> parseArray();
                case '"' -> parseString();
                case 't', 'f', 'n' -> parseLiteral();
                default -> parseNumber();
            };
        }

        private Map<String, Object> parseObject() throws IOException {
            Map<String, Object> map = new LinkedHashMap<>();
            pos++;
            skipWhitespace();
            if (peek('}')) {
                pos++;
                return map;
            }
            while (true) {
                skipWhitespace();
                String key = parseString();
                skipWhitespace();
                expect(':');
                Object value = parseValue();
                map.put(key, value);
                skipWhitespace();
                if (peek(',')) {
                    pos++;
                } else {
                    expect('}');
                    return map;
                }
            }
        }

        private List<Object> parseArray() throws IOException {
            List<Object> list = new ArrayList<>();
            pos++;
            skipWhitespace();
            if (peek(']')) {
                pos++;
                return list;
            }
            while (true) {
                list.add(parseValue());
                skipWhitespace();
                if (peek(',')) {
                    pos++;
                } else {
                    expect(']');
                    return list;
                }
            }
        }

        private String parseString() throws IOException {
            expect('"');
            StringBuilder sb = new StringBuilder();
            while (pos < src.length()) {
                char c = src.charAt(pos++);
                if (c == '"') {
                    return sb.toString();
                }
                if (c == '\\') {
                    char e = src.charAt(pos++);
                    switch (e) {
                        case '"' -> sb.append('"');
                        case '\\' -> sb.append('\\');
                        case '/' -> sb.append('/');
                        case 'b' -> sb.append('\b');
                        case 'f' -> sb.append('\f');
                        case 'n' -> sb.append('\n');
                        case 'r' -> sb.append('\r');
                        case 't' -> sb.append('\t');
                        case 'u' -> {
                            sb.append((char) Integer.parseInt(src.substring(pos, pos + 4), 16));
                            pos += 4;
                        }
                        default -> throw new IOException("Invalid escape at " + pos);
                    }
                } else {
                    sb.append(c);
                }
            }
            throw new IOException("Unterminated string");
        }

        private Object parseLiteral() throws IOException {
            if (src.startsWith("true", pos)) {
                pos += 4;
                return Boolean.TRUE;
            }
            if (src.startsWith("false", pos)) {
                pos += 5;
                return Boolean.FALSE;
            }
            if (src.startsWith("null", pos)) {
                pos += 4;
                return null;
            }
            throw new IOException("Invalid literal at " + pos);
        }

        private Number parseNumber() throws IOException {
            int start = pos;
            while (pos < src.length()) {
                char c = src.charAt(pos);
                if (Character.isDigit(c) || c == '-' || c == '+' || c == '.' || c == 'e' || c == 'E') {
                    pos++;
                } else {
                    break;
                }
            }
            String text = src.substring(start, pos);
            if (text.isEmpty()) {
                throw new IOException("Invalid value at " + pos);
            }
            if (text.contains(".") || text.contains("e") || text.contains("E")) {
                return Double.parseDouble(text);
            }
            return Long.parseLong(text);
        }

        private void skipWhitespace() {
            while (pos < src.length() && Character.isWhitespace(src.charAt(pos))) {
                pos++;
            }
        }

        private boolean peek(char c) {
            return pos < src.length() && src.charAt(pos) == c;
        }

        private void expect(char c) throws IOException {
            if (pos >= src.length() || src.charAt(pos) != c) {
                throw new IOException("Expected '" + c + "' at " + pos);
            }
            pos++;
        }
    }
}
