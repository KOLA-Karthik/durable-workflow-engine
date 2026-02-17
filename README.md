# Native Durable Execution Engine (Java)

A Java 21 library that makes ordinary workflows durable — if the process crashes
at any point, re-running resumes from the exact last completed step without
re-executing any side effects.

Inspired by DBOS, Temporal, Cadence, and Azure Durable Functions.

## Quick Start

### Prerequisites
- Java 21+
- Maven 3.8+

### Build & Run

```bash
# Build fat JAR
mvn clean package

# Run the full 4-step onboarding workflow
java -jar target/durable-engine.jar

# Simulate a crash after Step 1 (exit code 2)
java -jar target/durable-engine.jar --crash-after create-hr-record

# Resume — Step 1 is replayed from cache, Steps 2-4 execute fresh
java -jar target/durable-engine.jar

# Simulate crash after Steps 2+3
java -jar target/durable-engine.jar --crash-after provision-laptop

# Resume again
java -jar target/durable-engine.jar

# Use a different workflow instance
java -jar target/durable-engine.jar --id onboarding-emp-002

# Run tests
mvn test
```

## Architecture

```
                 WorkflowCLI  (main)
                      |
               WorkflowRunner.run(db, id, fn)
                      |
               WorkflowContext.open(db, id)
                      |
             ┌────────────────────────┐
             │    ctx.step(id, fn)    │
             │                        │
             │  1. seq = counter++    │  AtomicLong (thread-safe)
             │  2. key = id:seq=N     │
             │  3. query SQLite       │  ─── cache hit?  return cached
             │  4. execute fn()       │  ─── cache miss: call fn()
             │  5. INSERT result      │  ReentrantLock (thread-safe write)
             └────────────────────────┘
                      |
              SQLite (WAL mode)
              table: steps
              (workflow_id, step_key, status, output)
```

## Sequence Tracking (Loops & Conditionals)

The engine maintains an `AtomicLong` counter per `WorkflowContext`. Every call
to `step()` increments it and embeds the value into the DB key:

```
step_key = "<user-supplied-id>:seq=<N>"
```

**Example — loop with the same id five times:**

| Iteration | step_key              | Stored in DB             |
|-----------|----------------------|--------------------------|
| 0         | `loop-step:seq=1`    | unique row in steps table |
| 1         | `loop-step:seq=2`    | unique row               |
| 2         | `loop-step:seq=3`    | unique row               |

On replay the counter increments in the same deterministic order, so
`seq=1` always maps to iteration 0's result. **The workflow function must
be deterministic** — same steps must execute in the same order every run.

## Thread Safety (Parallel Steps)

Steps 2 and 3 of the onboarding workflow run in parallel via `CompletableFuture`.
Thread safety is guaranteed by:

| Mechanism | Purpose |
|---|---|
| `AtomicLong.incrementAndGet()` | Lock-free sequence counter for concurrent callers |
| `ReentrantLock` (write lock) | Serialises `INSERT` statements to SQLite |
| SQLite `WAL` mode | Allows concurrent reads while a write is in progress |
| `busy_timeout=5000` | Retries locked writes for up to 5 s instead of failing |

## Zombie Step Problem

A "zombie step" executes its side effect but crashes before the result
is written to the DB. Our solution:

- The `INSERT OR REPLACE` is a single atomic SQL statement — it either
  commits fully or not at all.
- If the process dies mid-INSERT, no row exists → on restart the engine
  re-executes the step function.
- **Step functions should be idempotent** — safe to call more than once.
  (Creating a record with a stable key, sending an email with dedup, etc.)

## Project Structure

```
durable-engine/
├── src/main/java/com/durable/
│   ├── engine/
│   │   ├── WorkflowContext.java     # Core: step(), sequence counter, SQLite
│   │   └── WorkflowRunner.java      # Convenience: opens/closes Context
│   ├── workflow/
│   │   └── OnboardingWorkflow.java  # 4-step example (2 sequential + 2 parallel)
│   └── cli/
│       └── WorkflowCLI.java         # main() with --crash-after support
├── src/test/java/com/durable/
│   └── DurableEngineTest.java       # 6 test cases
├── Prompts.txt                      # All AI prompts used
└── pom.xml
```

## Test Cases

| Test | What it verifies |
|------|-----------------|
| `stepFunctionCalledExactlyOnceAcrossRestarts` | Memoisation: fn called once across two Context opens |
| `failedStepNotPersistedSoItRetries` | Failed step is NOT cached → retries on next run |
| `concurrentStepsAreThreadSafe` | 20 parallel steps write to SQLite without corruption |
| `loopStepsGetUniqueSequenceKeysAndReplay` | 5 loop iterations with same id replay correctly |
| `fullOnboardingWorkflowCompletes` | End-to-end 4-step workflow returns correct results |
| `workflowRunnerOpensAndClosesContext` | WorkflowRunner wrapper opens and closes context correctly |
