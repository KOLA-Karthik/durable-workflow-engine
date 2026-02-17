package com.durable.cli;

import com.durable.engine.WorkflowRunner;
import com.durable.workflow.OnboardingWorkflow;
import com.durable.workflow.OnboardingWorkflow.Employee;
import com.durable.workflow.OnboardingWorkflow.OnboardingResult;

/**
 * CLI entry point for the Durable Execution Engine demo.
 *
 * <h3>Usage</h3>
 * <pre>
 *   # Build
 *   mvn clean package
 *
 *   # Run full workflow
 *   java -jar target/durable-engine.jar
 *
 *   # Simulate crash AFTER step "create-hr-record" (exit code 2)
 *   java -jar target/durable-engine.jar --crash-after create-hr-record
 *
 *   # Resume — completed steps are skipped automatically
 *   java -jar target/durable-engine.jar
 *
 *   # Use a custom workflow ID (each ID = independent workflow instance)
 *   java -jar target/durable-engine.jar --id onboarding-emp-002
 * </pre>
 *
 * <h3>Valid --crash-after values</h3>
 * <ul>
 *   <li>{@code create-hr-record}  — crash after Step 1</li>
 *   <li>{@code provision-laptop}  — crash after Steps 2+3</li>
 * </ul>
 */
public class WorkflowCLI {

    private static final String DEFAULT_DB = "workflow.db";
    private static final String DEFAULT_ID = "onboarding-emp-001";

    public static void main(String[] args) throws Exception {
        // Parse CLI args
        String crashAfter = null;
        String workflowId = DEFAULT_ID;

        for (int i = 0; i < args.length; i++) {
            if ("--crash-after".equals(args[i]) && i + 1 < args.length) {
                crashAfter = args[++i];
            } else if ("--id".equals(args[i]) && i + 1 < args.length) {
                workflowId = args[++i];
            }
        }

        // ── Banner ────────────────────────────────────────────────────────────
        System.out.println("=====================================================");
        System.out.println("   Native Durable Execution Engine  v1.0");
        System.out.println("=====================================================");
        System.out.printf("  Workflow ID : %s%n", workflowId);
        System.out.printf("  Database    : %s%n", DEFAULT_DB);
        if (crashAfter != null)
            System.out.printf("  Crash after : %s (simulated)%n", crashAfter);
        System.out.println("=====================================================");
        System.out.println();

        Employee emp = new Employee("EMP-001", "Alice Sharma",
                "alice.sharma@example.com", "SWE-Intern");

        final String crash = crashAfter;  // effectively final for lambda

        try {
            OnboardingResult result = WorkflowRunner.run(
                DEFAULT_DB, workflowId,
                ctx -> OnboardingWorkflow.run(ctx, emp, crash)
            );

            // ── Result ────────────────────────────────────────────────────────
            System.out.println();
            System.out.println("=================== RESULT ==========================");
            System.out.printf("  HR Record    : %s%n", result.recordId());
            System.out.printf("  Laptop ID    : %s%n", result.laptopId());
            System.out.printf("  Access Token : %s%n", result.accessToken());
            System.out.printf("  Email Sent   : %b%n", result.emailSent());
            System.out.println("=====================================================");
            System.out.println("  Workflow completed successfully.");

        } catch (Exception e) {
            System.err.println();
            System.err.println("[ERROR] Workflow failed: " + e.getMessage());
            System.err.println("        Re-run to retry from the last completed step.");
            System.exit(1);
        }
    }
}
