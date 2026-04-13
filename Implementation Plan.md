Since we are restricted to modifying only the `database/` directory, our implementation plan must focus on internal engine optimizations that leverage the existing `DiskClient` protocol and the 64MB memory limit.

The plan is structured into four sequential workstreams, moving from I/O stability to CPU efficiency and finally to advanced query scalability.

---

### Phase 1: The Buffer Pool (I/O Foundation)

The current `DiskClient` fetches blocks directly from the simulator without caching, which is inefficient for repeated accesses (e.g., Nested Loop Joins).

**Steps:**

1.  **Define a `Page` Structure**: Create a wrapper for a `Vec<u8>` of size `block_size` that tracks its `file_id`, `block_id`, and a "dirty" flag for anonymous blocks.
2.  **Implement `BufferPool`**: Inside `database/src/`, create a manager that holds a fixed number of pages (e.g., 4000 pages for a ~16MB cache within your 64MB limit).
3.  **Eviction Logic**: Implement a **Clock** or **LRU** replacement algorithm.
4.  **Refactor `DiskClient`**: Modify `get_blocks` and `put_blocks` to first check the `BufferPool`. If a page is missing, the pool handles the actual I/O via the existing FDs.

### Phase 2: Vectorized Execution (CPU Efficiency)

The current engine uses a row-at-a-time callback model (`on_row`), which incurs high overhead for large datasets.

**Steps:**

1.  **Define `DataBatch`**: Create a struct that holds a fixed number of rows (e.g., 1024) in a columnar or flattened row format.
2.  **Update Operator Traits**: Refactor the execution functions (like `execute_query`) and callbacks to accept and return `DataBatch` instead of `Vec<Data>`.
3.  **Batch-Aware Operators**: Update `Filter` and `Project` to loop over the batch internally. This allows the compiler to optimize the inner loops and reduces the number of virtual function calls or callback executions.

### Phase 3: Scaling Joins with Grace Hash Join

The current `choose_join_strategy` picks a standard Hash Join, which will fail if the build-side table doesn't fit in the ~35% memory budget (approx. 22MB).

**Steps:**

1.  **Detect Memory Pressure**: In `choose_join_strategy`, if the estimated build-side size exceeds the budget, switch to a `PartitionedHashJoin`.
2.  **Partitioning Step**: Implement a logic that reads the left and right relations, hashes the join keys, and writes them into multiple "buckets" in the **Anonymous Region** of the disk simulator.
3.  **Bucket Processing**: Join the corresponding buckets one by one. Since each bucket is smaller than the original table, it should now fit in the in-memory hash table.

### Phase 4: Optimizer Enhancements (Logical Layer)

You can improve query plans by better utilizing the `TableSpec` statistics already available in `db_config.json`.

**Steps:**

1.  **Join Reordering**: Enhance `optimize_query_op` to analyze `Cross` trees. Use `CardinalityStat` and `DensityStat` to ensure the smallest relation is always on the "build" (left) side of the join.
2.  **Predicate Pushdown Refinement**: Ensure that all filters are pushed below `Cross` operators. Your code already handles `split_cross_predicates`; ensure this is applied recursively across the entire AST.
3.  **Bloom Filter Implementation**: For Joins, create a small Bloom Filter from the build-side keys. Pass this filter down to the probe-side `Scan`. If the probe-side is a `Scan`, it can use the filter to skip rows before they even reach the join operator, saving I/O and CPU.

---

### Implementation Checklist

- [ ] **Buffer Pool**: Does it respect the 64MB limit? (Check `RLIMIT_AS` constraints).
- [ ] **Anonymous Space**: Are you reusing blocks in the RW region for sorting and partitioning to avoid exhausting the simulator's RAM?
- [ ] **Single-Threaded**: Ensure no `std::thread` or `rayon` usage, as `RLIMIT_NPROC` is set to 1.
- [ ] **Float Formatting**: Ensure your `format_float_sqlite_like` logic handles the `-0.0` normalization mentioned in the requirements.
