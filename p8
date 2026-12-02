# Phase 2 — Independent Staff Engineer Code Review

Act as an independent Staff/Principal Scala and Apache Spark engineer.

Phase 2 has been implemented locally. Compilation and 28 new tests reportedly pass. Changes remain uncommitted.

Review the actual Git diff and all modified source files against the existing baseline and documented architecture requirements.

Do not assume the implementation agent's summary is correct.

## 1. Concurrency and thread safety

Verify:

- Exactly one application-owned worker pool.
- Explicitly bounded task queue.
- No per-feed executor creation.
- No unbounded future accumulation.
- No nested worker-pool submission deadlocks.
- Shared timeout scheduler lifecycle.
- Cancelled timeout task cleanup.
- Resource permit release only after actual execution termination.
- Thread-local Spark and logging context cleanup.
- Graceful shutdown and interruption handling.
- Behavior when a feed does not terminate within the 60-second cancellation grace period.

Identify whether stuck threads can cause indefinite processing delays or unsafe replacement workers.

## 2. Timeout and output correctness

Trace the complete execution path through FileProcessor, Parquet writing, audit updates and archival.

The implementation summary states that timed-out feeds can leave partial Parquet output.

Investigate:

- Whether downstream Scheduler, Launcher or Engine can consume partial output.
- Whether successful audit status is mandatory for downstream consumption.
- Whether output publication is atomic.
- Timeout-versus-output-commit race conditions.
- Failure between output writing, audit update and archival.
- Duplicate output during retry.
- Whether the existing output contract supports isolated staging and safe publication.
- Whether shared .ok marker ownership has been resolved.

Treat any possibility of incomplete output consumption or inconsistent terminal status as a release-blocking issue.

## 3. Oracle optimization

Verify:

- DMW XML metadata retrieval per recon/side.
- CPP-flow prefetch by the correct business key.
- Preservation of original lookup precedence and semantics.
- Metadata cache thread safety.
- Cache invalidation and TTL behavior.
- Exact meaning of a run when metadata TTL is zero.
- Query-count instrumentation accuracy.
- No caching of mutable execution state.

Compare original and optimized Oracle query complexity.

## 4. Big O and memory analysis

Independently calculate time and space complexity for:

- Feed discovery.
- Worker admission.
- Future and completion tracking.
- Timeout registration.
- Metadata lookup.
- Rerun indexing.
- Index construction.
- Rerun lookup.
- Driver memory growth.

The implementation reports rerun complexity changing from O(P × F) to O(F + P × R).

Define all variables using the actual code.

Determine whether a composite-key index can improve lookup complexity further while preserving business behavior.

Verify that the implementation does not introduce another unbounded memory structure.

## 5. Testing

Review the 28 new tests individually.

Determine which requirements they actually validate.

Identify missing tests for:

- Timeout during Parquet writing.
- Timeout during output commit.
- Timeout during Oracle execution.
- Cancellation grace-period expiration.
- Worker-pool saturation.
- Application shutdown with active feeds.
- Metadata cache invalidation.
- Concurrent duplicate feeds.
- Restart recovery.
- STREAMING checkpoint behavior.
- Partial-output recovery.

Run all locally executable relevant regression tests using the existing Maven configuration.

Do not connect to production infrastructure.

## 6. Packaging and maintainability

Review Scala package structure, class responsibilities, dependencies, naming conventions, configuration validation, error handling and resource ownership.

Identify unnecessary abstractions, duplicated logic and backward-compatibility risks.

## Deliverables

Produce a review report containing:

Severity | File | Method | Line | Finding | Impact | Proposed correction | Required test

Classify findings as P0, P1, P2 or P3.

Provide verified time and space complexity analysis, test coverage gaps, build results and a final verdict:

APPROVE, APPROVE WITH CONDITIONS, or CHANGES REQUIRED.

Correct verified P0 and P1 defects within the existing local feature branch where the required behavior is unambiguous, and rerun relevant tests.

Do not commit, push or deploy changes.

Do not start Phase 3 until the review is complete.
