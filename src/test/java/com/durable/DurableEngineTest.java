package com.durable;

import com.durable.engine.WorkflowContext;
import com.durable.engine.WorkflowRunner;
import com.durable.workflow.OnboardingWorkflow;
import org.junit.jupiter.api.*;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Unit and integration tests for the Durable Execution Engine.
 *
 * Tests cover:
 *  1. Memoisation — step fn called exactly once across two Context opens
 *  2. Failure not persisted — failed step re-executes on next run
 *  3. Concurrent steps — parallel writes to SQLite are thread-safe
 *  4. Loop sequence tracking — repeated id in loop gets distinct seq keys
 *  5. Full onboarding workflow — end-to-end without crash
 *  6. WorkflowRunner convenience wrapper
 */
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class DurableEngineTest {

    private static final String DB = "/tmp/durable_test_" + System.currentTimeMillis() + ".db";

    @AfterAll
    static void cleanup() throws Exception {
        Files.deleteIfExists(Path.of(DB));
    }

    // ── Test 1: Memoisation ───────────────────────────────────────────────────

    @Test
    @Order(1)
    void stepFunctionCalledExactlyOnceAcrossRestarts() throws Exception {
        AtomicInteger callCount = new AtomicInteger(0);

        // First run
        try (WorkflowContext ctx = WorkflowContext.open(DB, "wf-memo")) {
            ctx.step("greet", () -> { callCount.incrementAndGet(); return "hello"; });
        }

        // Second run — simulates restart
        try (WorkflowContext ctx = WorkflowContext.open(DB, "wf-memo")) {
            String result = ctx.step("greet", () -> { callCount.incrementAndGet(); return "hello"; });
            assertEquals("hello", result, "Replayed value should match original");
        }

        assertEquals(1, callCount.get(), "fn must be called exactly once across both runs");
    }

    // ── Test 2: Failure not persisted ────────────────────────────────────────

    @Test
    @Order(2)
    void failedStepNotPersistedSoItRetries() throws Exception {
        AtomicInteger callCount = new AtomicInteger(0);
        boolean[] failFlag = {true};

        // First run — fn throws
        try (WorkflowContext ctx = WorkflowContext.open(DB, "wf-fail")) {
            assertThrows(Exception.class, () ->
                ctx.step("flaky", () -> {
                    callCount.incrementAndGet();
                    if (failFlag[0]) throw new RuntimeException("transient error");
                    return 42;
                })
            );
        }

        // Second run — fn now succeeds
        failFlag[0] = false;
        try (WorkflowContext ctx = WorkflowContext.open(DB, "wf-fail")) {
            int result = ctx.step("flaky", () -> {
                callCount.incrementAndGet();
                return 42;
            });
            assertEquals(42, result);
        }

        assertEquals(2, callCount.get(), "fn should be called on each run until it succeeds");
    }

    // ── Test 3: Concurrent parallel steps ────────────────────────────────────

    @Test
    @Order(3)
    void concurrentStepsAreThreadSafe() throws Exception {
        final int N = 20;
        int[] results = new int[N];

        try (WorkflowContext ctx = WorkflowContext.open(DB, "wf-concurrent")) {
            ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor();
            List<Future<Integer>> futures = new ArrayList<>();

            for (int i = 0; i < N; i++) {
                final int idx = i;
                futures.add(pool.submit(() ->
                    ctx.step("parallel-step", () -> idx * idx)
                ));
            }

            for (int i = 0; i < N; i++) {
                results[i] = futures.get(i).get();
            }
            pool.shutdown();
        }

        for (int i = 0; i < N; i++) {
            assertEquals(i * i, results[i],
                "step " + i + " should return " + (i * i) + " but got " + results[i]);
        }
    }

    // ── Test 4: Loop sequence tracking ───────────────────────────────────────

    @Test
    @Order(4)
    void loopStepsGetUniqueSequenceKeysAndReplay() throws Exception {
        AtomicInteger callCount = new AtomicInteger(0);
        List<String> firstRun = new ArrayList<>();

        // First run — execute 5 loop iterations
        try (WorkflowContext ctx = WorkflowContext.open(DB, "wf-loop")) {
            for (int i = 0; i < 5; i++) {
                final int idx = i;
                String r = ctx.step("loop-step", () -> {
                    callCount.incrementAndGet();
                    return "item-" + (char)('A' + idx);
                });
                firstRun.add(r);
            }
        }

        // Second run — all steps should replay, fn must NOT be called again
        List<String> secondRun = new ArrayList<>();
        try (WorkflowContext ctx = WorkflowContext.open(DB, "wf-loop")) {
            for (int i = 0; i < 5; i++) {
                final int idx = i;
                String r = ctx.step("loop-step", () -> {
                    callCount.incrementAndGet();
                    return "item-" + (char)('A' + idx);
                });
                secondRun.add(r);
            }
        }

        assertEquals(5, callCount.get(), "fn should only be called 5 times total (first run only)");
        assertEquals(firstRun, secondRun, "replayed results must match original results");
        assertEquals(List.of("item-A","item-B","item-C","item-D","item-E"), firstRun);
    }

    // ── Test 5: Full onboarding workflow ─────────────────────────────────────

    @Test
    @Order(5)
    void fullOnboardingWorkflowCompletes() throws Exception {
        OnboardingWorkflow.Employee emp = new OnboardingWorkflow.Employee(
                "TEST-001", "Test User", "test@example.com", "Intern");

        try (WorkflowContext ctx = WorkflowContext.open(DB, "wf-onboarding")) {
            OnboardingWorkflow.OnboardingResult result =
                    OnboardingWorkflow.run(ctx, emp, null /* no crash */);

            assertNotNull(result.recordId(),    "HR record ID must be set");
            assertNotNull(result.laptopId(),    "Laptop ID must be set");
            assertNotNull(result.accessToken(), "Access token must be set");
            assertTrue(result.emailSent(),      "Email should be sent");
            assertTrue(result.recordId().startsWith("HR-"));
            assertTrue(result.laptopId().startsWith("LAPTOP-"));
            assertTrue(result.accessToken().startsWith("TOKEN-"));
        }
    }

    // ── Test 6: WorkflowRunner wrapper ────────────────────────────────────────

    @Test
    @Order(6)
    void workflowRunnerOpensAndClosesContext() throws Exception {
        String result = WorkflowRunner.run(DB, "wf-runner-test", ctx ->
            ctx.step("runner-step", () -> "success")
        );
        assertEquals("success", result, "WorkflowRunner should return step result");
    }
}
