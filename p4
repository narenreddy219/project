Let's start with Phase 1: Agentic Code Discovery. We will proceed one phase at a time, review the agent's findings, and then move into implementation.

Our initiative name will be OneRec Adaptive Continuous CPP.
Implementation roadmap
01

Code discovery
Start here


Existing implementation, reusable components and bottlenecks

02

Engineering design


Architecture, Big O analysis and package structure

03

Core implementation


Continuous execution, workload admission and streaming

04

Performance optimization


Parquet writes, Spark execution and autoscaling

05

Reliability engineering


Cancellation, audit, idempotency and recovery

06

Testing and benchmarking


Functional equivalence, concurrency and resource utilization

07

Packaging and independent review


Maven artifact, deployment and rollback


Step 1 — Prepare IntelliJ or VS Code
Open the complete OneRec repository, not just the CPP module.

Verify your current branch and working directory.
git status
git branch --show-current


Once you confirm that you are on the approved development baseline and your working tree is safe, create the feature branch.
git switch -c feature/adaptive-continuous-cpp


Open GitHub Copilot in Agent mode.
Step 2 — Execute the first agent prompt
This consolidated prompt incorporates everything we have discussed. You do not need to submit the previous prompts separately.
Phase 1 — OneRec Adaptive Continuous CPP: Engineering Discovery
Role
Act as a Principal Software Engineer specializing in Scala, Apache Spark, Structured Streaming, Hadoop YARN, distributed systems, algorithm design and large-scale data infrastructure.

Apply production-grade engineering standards comparable to mature large-scale technology organizations.
Objective
Modernize the existing OneRec CorePreProcessor from a scheduled application triggered every 15 minutes into a continuous, scalable, workload-aware and resource-efficient processing application.

The current implementation must run on Hadoop/Olympus. Future deployment will be on AWS Databricks.

Maximize reuse of the existing codebase. Target completion of the development candidate within one working day, subject to verified implementation complexity.
Execution mode
This phase is strictly read-only discovery.

Do not modify application source code, dependencies, deployment configurations or database objects.

You may create engineering discovery documents.

Do not assume any existing functionality without source-code evidence.
1. Repository investigation
Inspect all relevant modules, including:
- CorePreProcessor
- DataMerger
- DataConnector
- ReconScheduler
- ReconLauncher
- ReconEngine
- Shared Spark utilities
- Metadata and Oracle utilities
- Audit and archival utilities
- Maven configuration
- Deployment and Spark configurations
- Existing automated tests
Identify actual module names from the repository rather than assuming the names above are exact.
2. Existing execution lifecycle
Trace the complete CPP execution call chain from application initialization through:
- Feed discovery and readiness validation.
- Metadata retrieval.
- Workload classification.
- Feed selection and dispatch.
- ForkJoin pool and thread management.
- SparkSession and SparkContext initialization.
- Transformation execution.
- Parquet writing.
- Output commit.
- Oracle audit updates.
- Archival.
- Application termination.
Identify where the existing 15-minute AutoSys dependency originates.

Determine which parts of the existing lifecycle must change for continuous execution.
3. Reusable continuous execution capabilities
Investigate ReconScheduler and ReconLauncher.

Identify existing mechanisms for:
- Continuous execution.
- Polling or event-driven discovery.
- Workload dispatch.
- Thread management.
- Application lifecycle management.
- Recovery and restart.
- Graceful shutdown.
Determine whether CPP can reuse these mechanisms directly or through minimal modification.

Do not create a new framework when an existing implementation satisfies the requirement.
4. Spark streaming execution assessment
Compare the suitability of:
- Persistent Spark application with continuous dispatch.
- Structured Streaming micro-batch processing.
- Structured Streaming foreachBatch.
- Existing OneRec continuous execution mechanisms.
Evaluate each against:
- Feed-specific transformation requirements.
- Heterogeneous input formats.
- Processing latency.
- Throughput.
- Checkpointing and recovery.
- Backpressure.
- Resource utilization.
- Failure isolation.
- Implementation complexity.
- Hadoop compatibility.
- Future Databricks compatibility.
Recommend the best execution model with source-code evidence.

Do not force Structured Streaming where existing batch DataFrame processing is more efficient or appropriate.
5. Algorithmic complexity analysis
Analyze critical application paths using Big O notation.

Identify:
- Time complexity.
- Space complexity.
- Average, amortized and worst-case behavior where relevant.
- Repeated metadata scans.
- Nested loops.
- Repeated directory listings.
- Unbounded collections.
- Queue and scheduling inefficiencies.
- Duplicate detection complexity.
- Metadata cache growth.
- Driver memory growth.
- Distributed shuffle and communication costs.
Evaluate behavior for 200, 500, 1,000 and 10,000 pending feeds.

Target bounded driver control-plane memory, independent of total historical feed volume.

Distinguish application-level complexity from distributed Spark execution complexity.
6. Workload and concurrency analysis
Inspect existing workload classifications, including small, lightweight, heavy and heavyweight categories where available.

Determine whether these classifications represent CPP workload complexity or ReconEngine workload complexity.

Investigate:
- Existing ForkJoin implementation.
- Blocking operations within worker threads.
- Thread safety.
- Shared mutable state.
- Concurrent Spark job submission.
- Spark scheduler pools.
- Resource contention.
- Queue capacity.
- Workload starvation.
- Existing admission controls.
Evaluate configurable concurrency up to 50 workers with weighted admission control and bounded queues.

Do not assume that 50 concurrent workers require exactly 50 executors.
7. Spark performance and write-path analysis
Trace every DataFrame write operation and identify:
- Current Parquet write mode.
- Output partitioning.
- Repartition and coalesce operations.
- Compression settings.
- Repeated count and collect operations.
- Persistence and checkpointing.
- Unpersist behavior.
- Shuffle-heavy transformations.
- Broadcast joins.
- UDF usage.
- Sorting.
- Data skew.
- Output commit protocol.
- Temporary files and directory operations.
- Overwrite and append semantics.
- Downstream output contracts.
Determine whether reported write duration includes upstream lazy transformation execution.

Identify potential optimization opportunities, but distinguish code-confirmed inefficiencies from hypotheses requiring Spark runtime metrics.

Evaluate AQE, adaptive partitioning, write concurrency and small-file reduction.
8. Cluster resource optimization
Inspect the actual Spark version and existing configuration.

Investigate:
- Driver CPU and memory.
- Executor CPU and memory.
- Memory overhead.
- Dynamic allocation.
- Minimum, initial and maximum executors.
- Executor idle timeout.
- Scheduler backlog timeout.
- Shuffle preservation.
- FAIR versus FIFO scheduling.
- YARN resource allocation.
- Executor utilization.
- Garbage collection and spill risks.
Recommend an environment-native autoscaling approach.

Do not implement a custom YARN autoscaler.
9. Oracle and metadata efficiency
Inspect:
- Database connection pooling.
- Connection lifecycle.
- Metadata retrieval frequency.
- Metadata caching and invalidation.
- Audit transaction boundaries.
- Repeated SQL execution.
- Database concurrency.
- Retry behavior.
- Existing indexing assumptions.
Identify how continuous processing and increased concurrency could affect Oracle.

Preserve existing audit semantics and risk controls.
10. Reliability and failure recovery
Investigate existing:
- Feed-level timeout.
- Spark job groups.
- Cancellation.
- Retry policies.
- Duplicate prevention.
- Output publication.
- Partial-output cleanup.
- Audit consistency.
- Archival.
- Application restart.
- Graceful shutdown.
Identify how one failed or heavyweight feed can be isolated without affecting unrelated feeds.

Evaluate failure scenarios involving Spark, HDFS, Oracle and application termination.
11. Code architecture and packaging
Review the existing Scala package structure and Maven build.

Evaluate separation of responsibilities across:
- Application lifecycle.
- Feed discovery.
- Workload admission.
- Feed execution.
- Transformations.
- Output writing.
- Metadata.
- Audit.
- Recovery.
- Configuration.
- Observability.
Apply SOLID, DRY, KISS and composition principles.

Prefer existing components and minimal changes.

Identify dependency compatibility, build packaging, test coverage and deployment requirements.

Do not propose unnecessary Maven modules, abstractions or dependencies.
12. Future Databricks compatibility
Identify existing Hadoop-specific dependencies and infrastructure coupling.

Recommend how common Scala business logic can remain portable.

Document future integration points for:
- AWS S3.
- Databricks-managed autoscaling.
- Auto Loader at the appropriate ingestion boundary.
- Cloud-compatible output commit mechanisms.
- Iceberg where applicable.
Do not implement Databricks or Auto Loader functionality in this phase.
Required deliverables
Create the following documents under an appropriate engineering documentation directory, following existing repository conventions.
01-CURRENT-STATE.md
Verified architecture, execution call chains, existing capabilities and source-code references.
02-GAP-ANALYSIS.md
For each requirement, provide:

Requirement | Existing implementation | Source evidence | Gap | Proposed action | Risk | Test coverage

Categorize each action as REUSE, MODIFY, NEW, CONFIGURATION ONLY or NO CHANGE.
03-COMPLEXITY-ANALYSIS.md
Current and proposed time complexity, space complexity, distributed execution costs, concurrency behavior and scalability risks.
04-PERFORMANCE-ANALYSIS.md
Verified code-level performance findings, write-path analysis, Spark configuration findings and runtime evidence required.
05-PROPOSED-DESIGN.md
Recommended execution model, component responsibilities, package structure, concurrency model, recovery strategy and architecture decisions.
06-IMPLEMENTATION-PLAN.md
Exact files and methods requiring changes, implementation sequence, dependencies, estimated effort, testing requirements and rollback considerations.

Separate mandatory development from optional optimization.
Evidence requirements
Every material finding must include:
- Module.
- File path.
- Class.
- Method.
- Source line numbers.
- Explanation of current behavior.
- Recommended action and justification.
Label findings as VERIFIED, HYPOTHESIS or NOT FOUND.

Do not fabricate performance results, source references or existing capabilities.
Final instruction
Complete the discovery autonomously.

Summarize the most important findings, reusable capabilities, architectural decisions, implementation blockers and estimated development effort.

Stop after producing the discovery documents.

Wait for architecture approval before modifying application source code.




Step 3 — Review the generated documents
The agent should produce six documents.
01-CURRENT-STATE.md
Understand exactly how CPP works today.

02-GAP-ANALYSIS.md
Determine what to reuse, modify or build.

03-COMPLEXITY-ANALYSIS.md
Evaluate algorithmic and distributed efficiency.

04-PERFORMANCE-ANALYSIS.md
Identify write and cluster bottlenecks.

05-PROPOSED-DESIGN.md
Review architecture and engineering decisions.

06-IMPLEMENTATION-PLAN.md
Approve exact source changes.
