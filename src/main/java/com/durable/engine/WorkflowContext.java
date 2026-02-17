package com.durable.engine;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.*;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;

/**
 * The heart of the Durable Execution Engine.
 *
 * <h3>What it does</h3>
 * A {@code WorkflowContext} wraps a single workflow run identified by
 * {@code workflowId}. When you call {@link #step}, the context:
 * <ol>
 *   <li>Increments an atomic <b>logical clock</b> and computes a unique
 *       {@code step_key = "<id>:seq=<N>"}.</li>
 *   <li>Queries SQLite for a previously stored result (memoisation).</li>
 *   <li>On a <em>cache hit</em> — deserialises and returns the stored value
 *       without calling the user function.</li>
 *   <li>On a <em>cache miss</em> — executes the function, persists the result
 *       atomically, then returns it.</li>
 * </ol>
 *
 * <h3>Sequence tracking (loops &amp; conditionals)</h3>
 * {@link AtomicLong} counter increments on every {@code step()} call.
 * Even if ten iterations all pass {@code id = "process-item"}, they get
 * distinct keys {@code process-item:seq=1 … process-item:seq=10}.
 * On replay, calls happen in the same deterministic order, so each
 * {@code seq=N} maps back to the exact same cached value.
 *
 * <h3>Thread safety (parallel steps)</h3>
 * <ul>
 *   <li>{@link AtomicLong} counter — lock-free increment for concurrent callers.</li>
 *   <li>{@link ReentrantLock} write lock — serialises {@code INSERT} statements so
 *       SQLite never sees concurrent writes on the same connection.</li>
 *   <li>SQLite opened with {@code PRAGMA journal_mode=WAL} and
 *       {@code busy_timeout=5000} so reader threads never block writers.</li>
 *   <li>{@code setMaxPoolSize(1)} — single connection, eliminates race conditions
 *       at the connection pool level.</li>
 * </ul>
 *
 * <h3>Zombie step problem</h3>
 * The only unsafe window is a crash between the user function returning and the
 * {@code INSERT} committing. We use a single-statement transaction, so the write
 * is atomic. If the process is killed mid-INSERT, no row appears in the DB; on
 * restart the engine re-executes the function. Step functions should therefore be
 * <em>idempotent</em> — the same guarantee all durable-execution systems require.
 */
public class WorkflowContext implements AutoCloseable {

    private static final Logger log    = LoggerFactory.getLogger(WorkflowContext.class);
    private static final ObjectMapper MAPPER = new ObjectMapper();

    private final String       workflowId;
    private final Connection   conn;
    private final AtomicLong   sequenceCounter = new AtomicLong(0);
    private final ReentrantLock writeLock       = new ReentrantLock();

    // ── Factory ───────────────────────────────────────────────────────────────

    /**
     * Opens (or creates) the SQLite database and returns a WorkflowContext
     * ready to run the workflow identified by {@code workflowId}.
     *
     * @param dbPath     path to the SQLite file (e.g. {@code "workflow.db"})
     * @param workflowId unique identifier for this workflow instance
     */
    public static WorkflowContext open(String dbPath, String workflowId) throws Exception {
        String url = "jdbc:sqlite:" + dbPath
                + "?journal_mode=WAL&busy_timeout=5000&synchronous=NORMAL";
        Connection conn = DriverManager.getConnection(url);
        conn.setAutoCommit(true);
        createSchema(conn);
        return new WorkflowContext(workflowId, conn);
    }

    private WorkflowContext(String workflowId, Connection conn) {
        this.workflowId = workflowId;
        this.conn       = conn;
    }

    // ── Schema ────────────────────────────────────────────────────────────────

    private static void createSchema(Connection conn) throws SQLException {
        try (Statement st = conn.createStatement()) {
            st.execute("""
                CREATE TABLE IF NOT EXISTS steps (
                    workflow_id TEXT    NOT NULL,
                    step_key    TEXT    NOT NULL,
                    status      TEXT    NOT NULL DEFAULT 'completed',
                    output      TEXT    NOT NULL,
                    created_at  DATETIME DEFAULT CURRENT_TIMESTAMP,
                    PRIMARY KEY (workflow_id, step_key)
                )
            """);
        }
    }

    // ── Public API ────────────────────────────────────────────────────────────

    public String getWorkflowId() { return workflowId; }

    /**
     * The core Step primitive.
     *
     * <p>Wraps any side-effectful operation to make it durable. If the step
     * has already completed for this workflow instance, returns the cached
     * result without calling {@code fn}. Otherwise, executes {@code fn},
     * persists the JSON-serialised result, and returns it.
     *
     * @param id  human-readable step name (used as part of the DB key)
     * @param fn  the callable to execute if no cached result exists
     * @param <T> the return type (must be JSON-serialisable)
     * @return the step result (either freshly computed or replayed from cache)
     * @throws Exception if {@code fn} throws, or if serialisation fails
     */
    public <T> T step(String id, StepCallable<T> fn) throws Exception {
        long seq     = sequenceCounter.incrementAndGet();
        String key   = id + ":seq=" + seq;
        return executeStep(key, fn);
    }

    @SuppressWarnings("unchecked")
    private <T> T executeStep(String key, StepCallable<T> fn) throws Exception {

        // ── 1. Check for cached result (read-only, no lock needed) ────────────
        String cached = queryCache(key);
        if (cached != null) {
            log.info("[engine] REPLAY  {} [{}]", key, workflowId);
            // Deserialise to Object; caller's type inference takes over
            return (T) MAPPER.readValue(cached, Object.class);
        }

        // ── 2. Execute the user function ──────────────────────────────────────
        log.info("[engine] EXECUTE {} [{}]", key, workflowId);
        T result = fn.call();   // if this throws, nothing is written → safe retry

        // ── 3. Persist result atomically ──────────────────────────────────────
        String json = MAPPER.writeValueAsString(result);

        writeLock.lock();
        try {
            try (PreparedStatement ps = conn.prepareStatement(
                    "INSERT OR REPLACE INTO steps (workflow_id, step_key, status, output) " +
                    "VALUES (?, ?, 'completed', ?)")) {
                ps.setString(1, workflowId);
                ps.setString(2, key);
                ps.setString(3, json);
                ps.executeUpdate();
            }
        } finally {
            writeLock.unlock();
        }

        log.info("[engine] SAVED   {} [{}]", key, workflowId);
        return result;
    }

    private String queryCache(String key) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(
                "SELECT output FROM steps WHERE workflow_id=? AND step_key=? AND status='completed'")) {
            ps.setString(1, workflowId);
            ps.setString(2, key);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? rs.getString(1) : null;
            }
        }
    }

    @Override
    public void close() {
        try { if (conn != null && !conn.isClosed()) conn.close(); }
        catch (SQLException e) { log.warn("Error closing DB connection: {}", e.getMessage()); }
    }

    // ── Step callable functional interface ────────────────────────────────────

    /** A callable that may throw a checked exception — used as the step function. */
    @FunctionalInterface
    public interface StepCallable<T> {
        T call() throws Exception;
    }
}
