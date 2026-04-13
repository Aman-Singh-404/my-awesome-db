# My Awesome DB

A Rust-based educational DB execution engine with monitor/disk process integration, out-of-core sorting, streaming execution fast-paths, and regression validation against SQLite outputs.

## Repository Structure

- `database/`: query execution engine
- `disk/`: disk simulator process
- `monitor/`: orchestrates database + disk processes and validates output
- `generator/`: builds compiled datasets and runtime configs
- `common/`: shared query/data types
- `configs/`: config crates and schemas
- `scratch/`: generated compiled data and runtime artifacts
- `scripts/run_tpch_regression.sh`: SQLite-backed regression driver (Q1-Q14)

## Prerequisites

- Rust toolchain (Cargo)
- SQLite CLI (`sqlite3`) for regression expected-output generation
- Unix-like environment (project uses fd remapping and process pipes)

## Build

Build all workspace crates in release mode:

```bash
cargo build -r --workspace
```

Build only the database binary:

```bash
cargo build -r --bin database
```

## Dataset and Runtime Generation

Generate all compiled TPCH artifacts (binary tables + sqlite db + runtime configs):

```bash
cargo run -r --bin generator -- all \
  -d scratch/datasets/tpch \
  -c scratch/compiled_datasets/tpch \
  -r scratch/runtimes/tpch \
  -b target/release \
  -s 4096
```

Generator subcommands:

- `disk`: generate `.bin` files and disk config
- `database`: generate DB config
- `monitor`: generate monitor config
- `sqlite`: generate sqlite db
- `all`: generate everything

## Running the System

### End-to-end via monitor (recommended)

Run monitor with TPCH runtime config:

```bash
cargo run -r --bin monitor -- --config scratch/runtimes/tpch/monitor_config.json
```

This launches:

- `disk` process
- `database` process
- monitor/validator pipeline

### Run individual binaries

Database (expects monitor + disk fds):

```bash
cargo run -r --bin database -- --config scratch/runtimes/tpch/db_config.json
```

Disk simulator:

```bash
cargo run -r --bin disk -- --config scratch/runtimes/tpch/disk_sim_config.json
```

## Testing and Validation

### Full TPCH regression suite (Q1-Q14)

```bash
./scripts/run_tpch_regression.sh
```

What this does:

1. Regenerates expected CSV outputs from SQLite
2. Runs monitor with `scratch/runtimes/tpch/monitor_regression_config.json`
3. Validates DB output row-by-row for all regression queries

### Typical pass criteria

- All queries print `Validation success!`
- No output mismatch errors from monitor

## Implemented Functionalities

### Core execution operators

- `Scan`
- `Filter` (supports column-literal and column-column predicates)
- `Project` (with column renaming)
- `Cross`
- `Sort` (in-memory and out-of-core)

### Query operator optimizations

- Filter fusion for nested filters
- Project composition for nested projects
- No-op sort elimination when sort spec list is empty

### Pushdown and streaming enhancements

- Scan pushdown for filter/project over scan
- Block-chunked scan decoding (no full-table decode before filtering)
- Root streaming fast-paths for scan-shaped plans
- Root streaming for `Cross` and `Project(Cross)`
- Root streaming for `Filter(Cross)` and `Project(Filter(Cross))`
- Root streaming for `Sort(Cross)` and `Project(Sort(Cross))`
- Root streaming for `Sort(Filter(Cross))` and `Project(Sort(Filter(Cross)))`

### Iterator-style execution

- Generic iterator-style row traversal helper for composed plan trees
- Non-root `Filter`/`Project` fallback paths now consume rows in callback style
- Reduced intermediate relation materialization for composed filter/project chains

### Cross/join optimizations

- Predicate splitting for cross input pruning:
  - left-only predicates
  - right-only predicates
  - cross-side predicates
- Prefiltering of left/right inputs before pair generation
- Hash-join style candidate pairing for equality joins when hashable
- Nested-loop fallback when no suitable equality/hash key exists

### Join strategy selection

- Cost-model driven strategy choice (hash vs nested loop)
- Uses:
  - observed and estimated cardinalities
  - predicate count
  - memory pressure penalty for hash build side

### External sort implementation

- Memory-budget aware run generation
- Run serialization/deserialization to anonymous disk blocks
- Multi-way merge of runs
- Adaptive merge fan-in based on memory budget and block size
- Shared run-collapse helper used across all sort execution paths
- Scratch-space lifecycle reuse via anonymous block free-range allocation/release

### Output correctness and compatibility

- SQLite-like float formatting:
  - preserves `.0` for integer-valued floats
  - normalizes `-0.0` to `0.0`
- Stable monitor protocol interaction (`get_memory_limit`, `validate`, row stream, `!`)

### Instrumentation

- Optional debug metrics via environment variable:

```bash
DB_DEBUG_METRICS=1 cargo run -r --bin monitor -- --config scratch/runtimes/tpch/monitor_regression_config.json
```

Tracked counters include:

- rows emitted
- join pairs considered
- join rows emitted
- hash vs nested strategy selections
- spilled sort runs

## Runtime Configs

Primary configs:

- `scratch/runtimes/tpch/db_config.json`
- `scratch/runtimes/tpch/disk_sim_config.json`
- `scratch/runtimes/tpch/monitor_config.json`
- `scratch/runtimes/tpch/monitor_regression_config.json`

All runtime config paths are workspace-relative for portability.

## Troubleshooting

### `sqlite3: command not found`

Install SQLite CLI and rerun regression script.

### Missing compiled dataset artifacts

Run generator `all` command shown above.

### Validation mismatch

- Re-run regression script to regenerate expected outputs
- Confirm data was generated from the same source dataset and block size
- Inspect query in `monitor_regression_config.json` vs corresponding SQLite query in script

## Current Regression Coverage

The suite currently validates 14 queries:

- Q1: Region scan + project
- Q2: Nation nested filters
- Q3: Nation-region join with sort
- Q4: Customer nested projects
- Q5: Customer external sort stress
- Q6: Sort over cross
- Q7: Sort over filter-cross
- Q8: Float output formatting edge case
- Q9: Sort over project-cross (non-root project-over-cross path)
- Q10: Iterator chain (sort(project(filter(project(scan)))))
- Q11: NE predicate on nation key
- Q12: Non-EQ column-vs-column predicate over cross
- Q13: Empty-result filter behavior
- Q14: Intra-row column-vs-column predicate (GTE)
