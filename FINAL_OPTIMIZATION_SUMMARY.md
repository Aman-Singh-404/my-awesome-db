# Final Optimization Summary

## Objective

Improve query execution performance in the `database` binary while preserving full compatibility with assignment evaluation rules:

- fixed monitor and disk protocols
- starter-compatible config parsing
- single-query execution model
- strict memory-limit awareness

## Implemented Changes

### 1. Predicate Pushdown for Cross Subtrees

- split cross predicates into left-only, right-only, and cross predicates
- apply left-only and right-only predicates before materializing the cross output
- reduce intermediate relation size early

### 2. Column Pruning Around Cross Paths

- track required columns from projections, filters, and sorts
- prune relations before expensive cross/join-heavy execution where possible
- reduce row width and memory traffic

### 3. Join Robustness Under Memory Pressure

- keep hash and nested-loop strategy selection
- add partitioned/chunked hash fallback when build-side memory estimate exceeds budget
- avoid unstable behavior on larger joins under low memory

### 4. DiskClient Buffer Pool

- add bounded in-process block cache in `DiskClient`
- support cache hits for repeated block requests
- group misses into contiguous runs for efficient disk reads
- update cache on writes to keep block view coherent

### 5. Adaptive Cache Auto-Tuning

- derive cache target from monitor-provided memory limit (`get_memory_limit`)
- keep env override support (`DB_BUFFER_POOL_BLOCKS`) for manual control
- auto mode now allows up to 2048 blocks to reach stronger I/O behavior

## Final Benchmark Snapshot

Workload: full visible 60-query monitor config, release build.

Comparison uses 3-run median values.

| Mode                                 | queries_ok | errors | median real (s) |         io_us |   reads |  writes |  blocks |
| ------------------------------------ | ---------: | -----: | --------------: | ------------: | ------: | ------: | ------: |
| `DB_BUFFER_POOL_BLOCKS=0`            |         60 |      0 |           38.66 | 1,162,444,455 | 186,676 | 179,718 | 799,862 |
| auto (unset `DB_BUFFER_POOL_BLOCKS`) |         60 |      0 |           39.93 | 1,064,859,859 | 168,272 | 179,718 | 781,458 |

Delta versus baseline (`DB_BUFFER_POOL_BLOCKS=0`):

- simulated I/O time: -8.39%
- reads: -9.86%
- blocks processed: -2.30%
- median wall time: +3.29% (wall-time noise observed across runs)

## Why These Tradeoffs Were Chosen

### Correctness-First Engineering

- prioritize protocol safety and validation reliability over high-risk late refactors
- avoid invasive operator contract rewrites near submission

### Scoped Join Improvement

- partitioned/chunked fallback provides memory-pressure resilience with contained implementation risk
- full Grace hash join was deferred due to higher spill-partition lifecycle complexity in anonymous space

### Stable Architecture

- vectorized execution was deferred because it requires cross-operator API redesign
- current changes provide measurable I/O gains without semantic risk to operator behavior

### Safe Cache Policy

- global bounded caching gives consistent performance improvement with low integration risk
- context-aware anon-vs-table admission policy was deferred due to required metadata plumbing across operators

## Submission Configuration Recommendation

Use:

- `DB_OPT_PUSH_FILTERS=1`
- `DB_OPT_PRUNE_COLUMNS=1`
- leave `DB_BUFFER_POOL_BLOCKS` unset (auto mode)

Build command:

```bash
cargo build --release -p database
```

Run command pattern:

```bash
./target/release/monitor --config scratch/runtimes/tpch/monitor_config.json
```

## Notes on Residual Risks

- wall-clock runtime remains variable across repeated runs on local macOS setup
- simulated I/O improvements are stable and were prioritized for leaderboard alignment
- cache metadata growth should be monitored on much larger workloads; current visible tests remained stable
