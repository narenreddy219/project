# Phase 2 — CPP Control-Plane Optimization and Streaming Stability

Act as a Staff/Principal Scala and Apache Spark engineer.

Use the previously generated discovery, gap-analysis, complexity-analysis, performance-analysis, proposed-design and implementation-plan documents as the source of implementation requirements.

The discovery indicates that CPP already supports STREAMING mode. Extend the existing implementation rather than building a new streaming framework.

## Implementation authorization

Proceed with the first implementation workstream only.

Do not modify the existing transformation business logic, downstream output contracts or production configurations.

Before editing, revalidate all relevant findings against the actual source code.

## Task 1 — STREAMING timeout and cancellation

Inspect the existing timeout mechanism and STREAMING execution path in CorePreProcessorMain.scala and related methods.

Determine why STREAMING bypasses the existing timeout mechanism.

Reuse the existing timeout and Spark job-group cancellation logic wherever safe.

Ensure:

- Unique job groups per feed execution.
- Cancellation affects only the corresponding feed.
- Unrelated feeds continue processing.
- Timed-out feeds cannot publish successful output.
- Resource permits are not released prematurely.
- Audit and archival occur according to verified recovery semantics.
- Thread-local Spark execution properties are cleared.

Do not advance streaming checkpoints before processing completion or a durable, idempotent handoff.

## Task 2 — Persistent worker-pool lifecycle

Inspect the existing ForkJoin pool creation and shutdown behavior.

Compare the existing implementation against a bounded ThreadPoolExecutor, considering blocking Spark actions and JDBC calls.

Choose the minimum-change approach supported by evidence.

Ensure:

- Application-owned worker-pool lifecycle.
- No unnecessary pool creation per streaming cycle.
- Bounded concurrency.
- Configurable worker limits.
- Named threads.
- Graceful shutdown.
- No thread leakage.
- Backward-compatible batch mode.

Retain the existing worker-count default until performance testing establishes safe higher limits.

## Task 3 — Oracle query optimization

Implement the verified Oracle-query reductions identified in the performance-analysis document.

Prioritize:

- Existing metadata-prefetch improvements.
- Repeated CPP-flow queries.
- Repeated merger-ID lookups.
- Safe batch retrieval.
- Version-aware metadata caching.

Preserve database transaction semantics and audit controls.

Do not cache mutable execution status in a manner that compromises correctness.

Do not introduce HikariCP or another dependency without approval.

Measure or instrument Oracle calls per feed.

## Task 4 — Indexed rerun lookup

Replace repeated per-feed directory scans with an indexed lookup where functional equivalence can be demonstrated.

Use the existing reconciliation identifier, COB date and any additional required business keys.

Validate duplicate entries, matching precedence, rerun semantics and directory refresh behavior.

Ensure bounded index memory.

Document current and proposed time and space complexity, including index-construction costs.

## Engineering standards

- Follow existing Scala and Maven package conventions.
- Prefer immutable domain objects.
- Use appropriate thread-safe collections.
- Avoid unbounded collections and task submission.
- Apply deterministic resource cleanup.
- Minimize unnecessary abstractions.
- Preserve backward compatibility.
- Do not introduce additional Spark actions solely for instrumentation.
- Document worst-case complexity and distributed execution costs.

## Testing

Create or extend tests covering:

- Existing batch behavior.
- STREAMING timeout.
- Cancellation isolation.
- Worker-pool reuse.
- Worker-pool shutdown.
- Metadata cache correctness and invalidation.
- Oracle query reduction.
- Indexed rerun matching.
- Duplicate rerun entries.
- Large directory inputs.
- Concurrent execution.

Run the relevant Maven compilation and automated tests.

Use mocks or approved local fixtures. Do not execute production database writes.

## Deliverables

Provide:

1. Source files and methods modified.
2. Original versus modified behavior.
3. Big O time and space complexity comparison.
4. Thread-safety and resource-lifecycle analysis.
5. Test results.
6. Known limitations.
7. Runtime metrics required for UAT.
8. Git diff summary.

Keep commits logically separated by optimization.

Stop after completing this workstream and provide the implementation review summary.

Do not proceed to new feed-dispatch architecture, 50-worker activation or production deployment until this workstream has been reviewed.
