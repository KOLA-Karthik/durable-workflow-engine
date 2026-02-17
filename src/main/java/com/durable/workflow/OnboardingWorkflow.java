package com.durable.workflow;

import com.durable.engine.WorkflowContext;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.*;

/**
 * Employee Onboarding Workflow — demonstrates the 4-step durable workflow.
 *
 * <pre>
 * Step 1  (sequential) : Create HR Record
 * Step 2  (parallel)   : Provision Laptop
 * Step 3  (parallel)   : Provision System Access
 * Step 4  (sequential) : Send Welcome Email
 * </pre>
 *
 * Steps 2 and 3 run in parallel via {@link CompletableFuture}. The engine's
 * write lock ensures concurrent DB writes are thread-safe.
 *
 * <h3>Durability</h3>
 * If the process is killed between any two steps, re-running the workflow
 * with the same {@code workflowId} replays completed steps from cache and
 * resumes execution at the first incomplete step.
 */
public class OnboardingWorkflow {

    private static final Logger log = LoggerFactory.getLogger(OnboardingWorkflow.class);

    public record Employee(String id, String name, String email, String role) {}

    public record OnboardingResult(
            String recordId,
            String laptopId,
            String accessToken,
            boolean emailSent
    ) {}

    /**
     * Runs the full onboarding workflow for the given employee.
     * Pass an optional crash point to simulate failure.
     */
    public static OnboardingResult run(WorkflowContext ctx, Employee emp,
                                        String crashAfterStep) throws Exception {

        // ── Step 1: Create HR Record (sequential) ─────────────────────────────
        String recordId = ctx.step("create-hr-record", () -> {
            log.info("[onboarding] Step 1: Creating HR record for {}...", emp.name());
            Thread.sleep(200);  // simulate DB write
            String id = "HR-" + emp.id() + "-" + System.currentTimeMillis();
            log.info("[onboarding] HR record created: {}", id);
            return id;
        });

        simulateCrash(crashAfterStep, "create-hr-record");

        // ── Steps 2 & 3: Provision Laptop + Access (parallel) ─────────────────
        ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor();
        try {
            CompletableFuture<String> laptopFuture = CompletableFuture.supplyAsync(() -> {
                try {
                    return ctx.step("provision-laptop", () -> {
                        log.info("[onboarding] Step 2: Provisioning laptop for {}...", emp.name());
                        Thread.sleep(300);  // simulate IT API call
                        String lid = "LAPTOP-" + emp.id();
                        log.info("[onboarding] Laptop provisioned: {}", lid);
                        return lid;
                    });
                } catch (Exception e) { throw new CompletionException(e); }
            }, pool);

            CompletableFuture<String> accessFuture = CompletableFuture.supplyAsync(() -> {
                try {
                    return ctx.step("provision-access", () -> {
                        log.info("[onboarding] Step 3: Provisioning access for {} ({})...",
                                emp.name(), emp.role());
                        Thread.sleep(250);  // simulate IAM call
                        String token = "TOKEN-" + emp.id() + "-" + emp.role();
                        log.info("[onboarding] Access token: {}", token);
                        return token;
                    });
                } catch (Exception e) { throw new CompletionException(e); }
            }, pool);

            String laptopId;
            String accessToken;
            try {
                laptopId    = laptopFuture.get();
                accessToken = accessFuture.get();
            } catch (ExecutionException e) {
                throw (Exception) e.getCause();
            }

            simulateCrash(crashAfterStep, "provision-laptop");

            // ── Step 4: Send Welcome Email (sequential) ────────────────────────
            boolean emailSent = ctx.step("send-welcome-email", () -> {
                log.info("[onboarding] Step 4: Sending welcome email to {}...", emp.email());
                Thread.sleep(150);  // simulate SMTP call
                log.info("[onboarding] Welcome email sent to {}", emp.email());
                return true;
            });

            return new OnboardingResult(recordId, laptopId, accessToken, emailSent);

        } finally {
            pool.shutdown();
        }
    }

    /**
     * If the {@code target} crash point matches the current step, exits the JVM
     * to simulate a crash (power loss / OOM kill).
     * The completed steps are already persisted; restarting will replay them.
     */
    private static void simulateCrash(String crashAfter, String currentStep) {
        if (crashAfter != null && currentStep.equals(crashAfter)) {
            System.err.println("\n[CRASH SIMULATION] Killing process after: " + currentStep);
            System.err.println("[CRASH SIMULATION] Re-run to resume from this point.\n");
            System.exit(2);
        }
    }
}
