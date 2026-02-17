package com.durable.engine;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Starts or resumes a workflow identified by {@code workflowId}.
 *
 * Usage:
 * <pre>{@code
 * WorkflowRunner.run("workflow.db", "onboarding-001", ctx -> {
 *     String result = ctx.step("my-step", () -> doSomething());
 *     return result;
 * });
 * }</pre>
 *
 * If the workflow crashes mid-execution, call {@code run()} again with the
 * same {@code workflowId} — completed steps will be skipped automatically.
 */
public class WorkflowRunner {

    private static final Logger log = LoggerFactory.getLogger(WorkflowRunner.class);

    @FunctionalInterface
    public interface WorkflowFunction<T> {
        T execute(WorkflowContext ctx) throws Exception;
    }

    /**
     * Runs the workflow function with a durable context backed by the given database.
     *
     * @param dbPath     path to the SQLite database file
     * @param workflowId unique identifier for this workflow instance
     * @param workflow   the workflow logic to execute
     * @return the workflow's return value
     * @throws Exception if the workflow throws an unrecoverable error
     */
    public static <T> T run(String dbPath, String workflowId,
                             WorkflowFunction<T> workflow) throws Exception {
        log.info("=== WorkflowRunner starting: id={} db={}", workflowId, dbPath);
        try (WorkflowContext ctx = WorkflowContext.open(dbPath, workflowId)) {
            T result = workflow.execute(ctx);
            log.info("=== WorkflowRunner completed: id={}", workflowId);
            return result;
        }
    }
}
