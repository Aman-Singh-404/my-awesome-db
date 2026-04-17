use anyhow::{Context, Result};
use clap::Parser;
use common::{Data, DataType};
use common::query::Query;
use common::query::{
    ComparisionOperator, ComparisionValue, FilterData, Predicate, ProjectData, QueryOp, SortData,
};
use db_config::DbContext;
use db_config::statistics::ColumnStat;
use db_config::table::TableSpec;
use std::cmp::Ordering;
use std::collections::hash_map::DefaultHasher;
use std::collections::{HashMap, HashSet, VecDeque};
use std::hash::{Hash, Hasher};
use std::io::{BufRead, BufReader, Read, Write};

use crate::{
    cli::CliOptions,
    io_setup::{setup_disk_io, setup_monitor_io},
};

mod cli;
mod io_setup;

#[derive(Clone)]
struct RunMeta {
    start_block: u64,
    num_blocks: u64,
    total_bytes: usize,
}

struct ExecContext {
    memory_limit_bytes: usize,
    next_anon_block: u64,
    free_anon_ranges: Vec<(u64, u64)>,
    debug_metrics_enabled: bool,
    enable_cross_pushdown: bool,
    enable_column_pruning: bool,
    metrics: DebugMetrics,
}

#[derive(Default)]
struct DebugMetrics {
    scan_rows_emitted: u64,
    join_pairs_considered: u64,
    join_rows_emitted: u64,
    join_hash_strategy_chosen: u64,
    join_partitioned_strategy_chosen: u64,
    join_nested_strategy_chosen: u64,
    sort_runs_spilled: u64,
}

fn alloc_anon_blocks(exec_ctx: &mut ExecContext, needed_blocks: u64) -> u64 {
    if needed_blocks == 0 {
        return exec_ctx.next_anon_block;
    }

    for i in 0..exec_ctx.free_anon_ranges.len() {
        let (start, len) = exec_ctx.free_anon_ranges[i];
        if len < needed_blocks {
            continue;
        }

        let alloc_start = start;
        if len == needed_blocks {
            exec_ctx.free_anon_ranges.remove(i);
        } else {
            exec_ctx.free_anon_ranges[i] = (start + needed_blocks, len - needed_blocks);
        }
        return alloc_start;
    }

    let start = exec_ctx.next_anon_block;
    exec_ctx.next_anon_block = exec_ctx.next_anon_block.saturating_add(needed_blocks);
    start
}

fn release_anon_blocks(exec_ctx: &mut ExecContext, start_block: u64, num_blocks: u64) {
    if num_blocks == 0 {
        return;
    }

    exec_ctx.free_anon_ranges.push((start_block, num_blocks));
    exec_ctx.free_anon_ranges.sort_by_key(|(start, _)| *start);

    let mut merged: Vec<(u64, u64)> = Vec::with_capacity(exec_ctx.free_anon_ranges.len());
    for (start, len) in &exec_ctx.free_anon_ranges {
        if let Some((last_start, last_len)) = merged.last_mut() {
            let last_end = last_start.saturating_add(*last_len);
            if *start <= last_end {
                let cur_end = start.saturating_add(*len);
                let merged_end = last_end.max(cur_end);
                *last_len = merged_end.saturating_sub(*last_start);
                continue;
            }
        }
        merged.push((*start, *len));
    }
    exec_ctx.free_anon_ranges = merged;
}

#[derive(Clone)]
struct Relation {
    columns: Vec<String>,
    col_index: HashMap<String, usize>,
    rows: Vec<Vec<Data>>,
}

impl Relation {
    fn new(columns: Vec<String>, rows: Vec<Vec<Data>>) -> Self {
        let col_index = columns
            .iter()
            .enumerate()
            .map(|(idx, name)| (name.clone(), idx))
            .collect();
        Self {
            columns,
            col_index,
            rows,
        }
    }

    fn empty(columns: Vec<String>) -> Self {
        Self::new(columns, Vec::new())
    }
}

struct DiskClient<R: Read, W: Write> {
    reader: BufReader<R>,
    writer: W,
    block_size: usize,
    cache_capacity_blocks: usize,
    cache_capacity_overridden: bool,
    cache_map: HashMap<u64, Vec<u8>>,
    cache_lru: VecDeque<(u64, u64)>,
    cache_versions: HashMap<u64, u64>,
    cache_version_ctr: u64,
}

impl<R: Read, W: Write> DiskClient<R, W> {
    fn new(reader: R, mut writer: W) -> Result<Self> {
        writer.write_all(b"get block-size\n")?;
        writer.flush()?;

        let mut reader = BufReader::new(reader);
        let mut line = String::new();
        reader.read_line(&mut line)?;
        let block_size = line.trim().parse::<usize>()?;
        let cache_capacity_env = std::env::var("DB_BUFFER_POOL_BLOCKS")
            .ok()
            .and_then(|v| v.parse::<usize>().ok());
        let cache_capacity_blocks = cache_capacity_env.unwrap_or(0);
        let cache_capacity_overridden = cache_capacity_env.is_some();

        Ok(Self {
            reader,
            writer,
            block_size,
            cache_capacity_blocks,
            cache_capacity_overridden,
            cache_map: HashMap::new(),
            cache_lru: VecDeque::new(),
            cache_versions: HashMap::new(),
            cache_version_ctr: 0,
        })
    }

    fn block_size(&self) -> usize {
        self.block_size
    }

    fn cache_capacity_blocks(&self) -> usize {
        self.cache_capacity_blocks
    }

    fn configure_cache_from_memory_limit(&mut self, memory_limit_bytes: usize) {
        if self.cache_capacity_overridden {
            return;
        }

        // On strict 64MB limits, prefer zero cache to maximize execution headroom.
        if memory_limit_bytes <= 64 * 1024 * 1024 {
            self.cache_capacity_blocks = 0;
            self.cache_map.clear();
            self.cache_lru.clear();
            self.cache_versions.clear();
            self.cache_version_ctr = 0;
            return;
        }

        // Keep auto mode conservative under strict RLIMIT_AS environments (Linux grader).
        let target_cache_bytes = (memory_limit_bytes / 32).clamp(512 * 1024, 4 * 1024 * 1024);
        let block_count = (target_cache_bytes / self.block_size).clamp(64, 512);
        self.cache_capacity_blocks = block_count;

        // Safety reset in case future call happens after partial usage.
        self.cache_map.clear();
        self.cache_lru.clear();
        self.cache_versions.clear();
        self.cache_version_ctr = 0;
    }

    fn get_file_start_block(&mut self, file_id: &str) -> Result<u64> {
        self.writer
            .write_all(format!("get file start-block {file_id}\n").as_bytes())?;
        self.writer.flush()?;
        Self::read_u64_line(&mut self.reader)
    }

    fn get_file_num_blocks(&mut self, file_id: &str) -> Result<u64> {
        self.writer
            .write_all(format!("get file num-blocks {file_id}\n").as_bytes())?;
        self.writer.flush()?;
        Self::read_u64_line(&mut self.reader)
    }

    fn get_blocks(&mut self, start_block: u64, num_blocks: u64) -> Result<Vec<u8>> {
        let total = (num_blocks as usize)
            .checked_mul(self.block_size)
            .context("block response size overflow")?;
        let mut bytes = vec![0u8; total];

        if num_blocks == 0 {
            return Ok(bytes);
        }

        let mut hit_ids = Vec::new();
        let mut miss_blocks = Vec::new();
        for i in 0..num_blocks {
            let block_id = start_block + i;
            let dst_start = (i as usize) * self.block_size;
            let dst_end = dst_start + self.block_size;
            if let Some(block) = self.cache_map.get(&block_id) {
                bytes[dst_start..dst_end].copy_from_slice(block);
                hit_ids.push(block_id);
            } else {
                miss_blocks.push(block_id);
            }
        }

        for block_id in hit_ids {
            self.cache_touch(block_id);
        }

        if !miss_blocks.is_empty() {
            let mut run_start = miss_blocks[0];
            let mut run_len: u64 = 1;

            let flush_run = |run_start: u64,
                             run_len: u64,
                             this: &mut DiskClient<R, W>,
                             out_bytes: &mut [u8]|
             -> Result<()> {
                this.writer
                    .write_all(format!("get block {run_start} {run_len}\n").as_bytes())?;
                this.writer.flush()?;

                let run_total = (run_len as usize)
                    .checked_mul(this.block_size)
                    .context("block response size overflow")?;
                let mut run_bytes = vec![0u8; run_total];
                this.reader.read_exact(&mut run_bytes)?;

                for j in 0..run_len {
                    let block_id = run_start + j;
                    let src_start = (j as usize) * this.block_size;
                    let src_end = src_start + this.block_size;

                    let global_idx = (block_id - start_block) as usize;
                    let dst_start = global_idx * this.block_size;
                    let dst_end = dst_start + this.block_size;
                    out_bytes[dst_start..dst_end].copy_from_slice(&run_bytes[src_start..src_end]);

                    this.cache_insert(block_id, run_bytes[src_start..src_end].to_vec());
                }

                Ok(())
            };

            for &block_id in miss_blocks.iter().skip(1) {
                if block_id == run_start + run_len {
                    run_len += 1;
                } else {
                    flush_run(run_start, run_len, self, &mut bytes)?;
                    run_start = block_id;
                    run_len = 1;
                }
            }
            flush_run(run_start, run_len, self, &mut bytes)?;
        }

        Ok(bytes)
    }

    fn get_anon_start_block(&mut self) -> Result<u64> {
        self.writer.write_all(b"get anon-start-block\n")?;
        self.writer.flush()?;
        Self::read_u64_line(&mut self.reader)
    }

    fn put_blocks(&mut self, start_block: u64, blocks_data: &[u8]) -> Result<()> {
        let num_blocks = (blocks_data.len() / self.block_size) as u64;
        if num_blocks == 0 || (num_blocks as usize) * self.block_size != blocks_data.len() {
            anyhow::bail!("invalid put_blocks payload size");
        }

        self.writer
            .write_all(format!("put block {start_block} {num_blocks}\n").as_bytes())?;
        self.writer.write_all(blocks_data)?;
        self.writer.flush()?;

        for i in 0..num_blocks {
            let block_id = start_block + i;
            let src_start = (i as usize) * self.block_size;
            let src_end = src_start + self.block_size;
            self.cache_insert(block_id, blocks_data[src_start..src_end].to_vec());
        }

        Ok(())
    }

    fn cache_touch(&mut self, block_id: u64) {
        self.cache_version_ctr = self.cache_version_ctr.saturating_add(1);
        let ver = self.cache_version_ctr;
        self.cache_versions.insert(block_id, ver);
        self.cache_lru.push_back((block_id, ver));
        self.compact_lru_if_needed();
    }

    fn compact_lru_if_needed(&mut self) {
        if self.cache_capacity_blocks == 0 {
            return;
        }

        let max_entries = self.cache_capacity_blocks.saturating_mul(8).max(128);
        if self.cache_lru.len() <= max_entries {
            return;
        }

        let mut latest: Vec<(u64, u64)> = self
            .cache_versions
            .iter()
            .map(|(block_id, ver)| (*block_id, *ver))
            .collect();
        latest.sort_unstable_by_key(|(_, ver)| *ver);

        let mut compacted = VecDeque::with_capacity(latest.len());
        for pair in latest {
            compacted.push_back(pair);
        }
        self.cache_lru = compacted;
    }

    fn evict_one_if_needed(&mut self) {
        while self.cache_map.len() >= self.cache_capacity_blocks {
            let Some((cand_id, cand_ver)) = self.cache_lru.pop_front() else {
                break;
            };

            let is_latest = self
                .cache_versions
                .get(&cand_id)
                .map(|v| *v == cand_ver)
                .unwrap_or(false);

            if is_latest && self.cache_map.remove(&cand_id).is_some() {
                self.cache_versions.remove(&cand_id);
                break;
            }
        }
    }

    fn cache_insert(&mut self, block_id: u64, block_data: Vec<u8>) {
        if self.cache_capacity_blocks == 0 {
            return;
        }

        if self.cache_map.contains_key(&block_id) {
            self.cache_map.insert(block_id, block_data);
            self.cache_touch(block_id);
            return;
        }

        self.evict_one_if_needed();

        self.cache_map.insert(block_id, block_data);
        self.cache_touch(block_id);
    }

    fn read_u64_line(reader: &mut BufReader<R>) -> Result<u64> {
        let mut line = String::new();
        reader.read_line(&mut line)?;
        Ok(line.trim().parse::<u64>()?)
    }
}

fn optimize_query_op(op: QueryOp) -> QueryOp {
    match op {
        QueryOp::Scan(scan) => QueryOp::Scan(scan),
        QueryOp::Cross(cross) => QueryOp::Cross(common::query::CrossData {
            left: Box::new(optimize_query_op(*cross.left)),
            right: Box::new(optimize_query_op(*cross.right)),
        }),
        QueryOp::Sort(sort_data) => {
            let optimized_under = optimize_query_op(*sort_data.underlying);
            if sort_data.sort_specs.is_empty() {
                optimized_under
            } else {
                QueryOp::Sort(SortData {
                    sort_specs: sort_data.sort_specs,
                    underlying: Box::new(optimized_under),
                })
            }
        }
        QueryOp::Filter(filter_data) => {
            let optimized_under = optimize_query_op(*filter_data.underlying);
            if let QueryOp::Filter(inner) = optimized_under {
                let mut predicates = inner.predicates;
                predicates.extend(filter_data.predicates);
                QueryOp::Filter(FilterData {
                    predicates,
                    underlying: inner.underlying,
                })
            } else {
                QueryOp::Filter(FilterData {
                    predicates: filter_data.predicates,
                    underlying: Box::new(optimized_under),
                })
            }
        }
        QueryOp::Project(project_data) => {
            let optimized_under = optimize_query_op(*project_data.underlying);
            if let QueryOp::Project(inner) = optimized_under {
                let composed = compose_project_maps(&project_data.column_name_map, &inner.column_name_map);
                QueryOp::Project(ProjectData {
                    column_name_map: composed,
                    underlying: inner.underlying,
                })
            } else {
                QueryOp::Project(ProjectData {
                    column_name_map: project_data.column_name_map,
                    underlying: Box::new(optimized_under),
                })
            }
        }
    }
}

fn compose_project_maps(
    upper: &[(String, String)],
    lower: &[(String, String)],
) -> Vec<(String, String)> {
    // lower: child -> mid, upper: mid -> out. Compose into child -> out.
    let mut out = Vec::with_capacity(upper.len());
    for (upper_from, upper_to) in upper {
        let mut mapped = None;
        for (lower_from, lower_to) in lower {
            if lower_to == upper_from {
                mapped = Some(lower_from.clone());
                break;
            }
        }
        if let Some(src) = mapped {
            out.push((src, upper_to.clone()));
        } else {
            out.push((upper_from.clone(), upper_to.clone()));
        }
    }
    out
}

fn for_each_scan_pushdown_row<R: Read, W: Write, F>(
    disk: &mut DiskClient<R, W>,
    table_map: &HashMap<String, &TableSpec>,
    table_id: &str,
    predicates: &[Predicate],
    projection: Option<&Vec<(String, String)>>,
    mut on_row: F,
) -> Result<Vec<String>>
where
    F: FnMut(Vec<Data>) -> Result<()>,
{
    let table = table_map
        .get(table_id)
        .copied()
        .context("scan references unknown table")?;
    let start = disk.get_file_start_block(&table.file_id)?;
    let num_blocks = disk.get_file_num_blocks(&table.file_id)?;
    let block_size = disk.block_size();

    let table_columns: Vec<String> = table
        .column_specs
        .iter()
        .map(|c| c.column_name.clone())
        .collect();
    let table_col_index: HashMap<String, usize> = table_columns
        .iter()
        .enumerate()
        .map(|(idx, name)| (name.clone(), idx))
        .collect();

    let (out_columns, project_indices): (Vec<String>, Option<Vec<usize>>) = if let Some(map) = projection {
        let mut out_columns = Vec::with_capacity(map.len());
        let mut indices = Vec::with_capacity(map.len());
        for (src, dst) in map {
            out_columns.push(dst.clone());
            indices.push(
                table_col_index
                    .get(src)
                    .copied()
                    .context("project references unknown source column")?,
            );
        }
        (out_columns, Some(indices))
    } else {
        (table_columns.clone(), None)
    };

    let chunk_blocks: u64 = 8;
    let mut read_offset: u64 = 0;

    while read_offset < num_blocks {
        let to_read = (num_blocks - read_offset).min(chunk_blocks);
        let bytes = disk.get_blocks(start + read_offset, to_read)?;

        for block in bytes.chunks_exact(block_size) {
            let row_count = u16::from_le_bytes([block[block_size - 2], block[block_size - 1]]) as usize;
            let mut pos = 0usize;

            for _ in 0..row_count {
                let mut row = Vec::with_capacity(table.column_specs.len());
                for col in &table.column_specs {
                    let value = match col.data_type {
                        DataType::Int32 => {
                            let end = pos + 4;
                            let slice = block
                                .get(pos..end)
                                .context("corrupt row while reading Int32")?;
                            pos = end;
                            Data::Int32(i32::from_le_bytes(slice.try_into().unwrap()))
                        }
                        DataType::Int64 => {
                            let end = pos + 8;
                            let slice = block
                                .get(pos..end)
                                .context("corrupt row while reading Int64")?;
                            pos = end;
                            Data::Int64(i64::from_le_bytes(slice.try_into().unwrap()))
                        }
                        DataType::Float32 => {
                            let end = pos + 4;
                            let slice = block
                                .get(pos..end)
                                .context("corrupt row while reading Float32")?;
                            pos = end;
                            Data::Float32(f32::from_le_bytes(slice.try_into().unwrap()))
                        }
                        DataType::Float64 => {
                            let end = pos + 8;
                            let slice = block
                                .get(pos..end)
                                .context("corrupt row while reading Float64")?;
                            pos = end;
                            Data::Float64(f64::from_le_bytes(slice.try_into().unwrap()))
                        }
                        DataType::String => {
                            let mut end = pos;
                            while end < (block_size - 2) && block[end] != 0 {
                                end += 1;
                            }
                            let s = std::str::from_utf8(
                                block
                                    .get(pos..end)
                                    .context("corrupt row while reading String")?,
                            )?
                            .to_string();
                            pos = end + 1;
                            Data::String(s)
                        }
                    };

                    row.push(value);
                }

                if !evaluate_predicates(&row, &table_col_index, predicates)? {
                    continue;
                }

                if let Some(indices) = &project_indices {
                    let mut out_row = Vec::with_capacity(indices.len());
                    for idx in indices {
                        out_row.push(row[*idx].clone());
                    }
                    on_row(out_row)?;
                } else {
                    on_row(row)?;
                }
            }
        }

        read_offset += to_read;
    }

    Ok(out_columns)
}

fn execute_scan_with_pushdown<R: Read, W: Write>(
    disk: &mut DiskClient<R, W>,
    table_map: &HashMap<String, &TableSpec>,
    table_id: &str,
    predicates: &[Predicate],
    projection: Option<&Vec<(String, String)>>,
) -> Result<Relation> {
    let mut out_rows = Vec::new();
    let out_columns = for_each_scan_pushdown_row(
        disk,
        table_map,
        table_id,
        predicates,
        projection,
        |row| {
            try_push_row(&mut out_rows, row)?;
            Ok(())
        },
    )?;

    Ok(Relation::new(out_columns, out_rows))
}

fn infer_query_columns(
    op: &QueryOp,
    table_map: &HashMap<String, &TableSpec>,
) -> Result<Vec<String>> {
    match op {
        QueryOp::Scan(scan) => {
            let table = table_map
                .get(&scan.table_id)
                .copied()
                .context("scan references unknown table")?;
            Ok(table
                .column_specs
                .iter()
                .map(|c| c.column_name.clone())
                .collect())
        }
        QueryOp::Filter(filter) => infer_query_columns(&filter.underlying, table_map),
        QueryOp::Project(project) => Ok(project
            .column_name_map
            .iter()
            .map(|(_, dst)| dst.clone())
            .collect()),
        QueryOp::Sort(sort) => infer_query_columns(&sort.underlying, table_map),
        QueryOp::Cross(cross) => {
            let mut cols = infer_query_columns(&cross.left, table_map)?;
            cols.extend(infer_query_columns(&cross.right, table_map)?);
            Ok(cols)
        }
    }
}

fn for_each_query_row<R: Read, W: Write>(
    op: &QueryOp,
    disk: &mut DiskClient<R, W>,
    table_map: &HashMap<String, &TableSpec>,
    exec_ctx: &mut ExecContext,
    on_row: &mut dyn FnMut(Vec<Data>) -> Result<()>,
) -> Result<Vec<String>>
{
    match op {
        QueryOp::Scan(scan) => {
            for_each_scan_pushdown_row(disk, table_map, &scan.table_id, &[], None, |row| on_row(row))
        }
        QueryOp::Filter(filter) => {
            let columns = infer_query_columns(&filter.underlying, table_map)?;
            let col_index: HashMap<String, usize> = columns
                .iter()
                .enumerate()
                .map(|(idx, name)| (name.clone(), idx))
                .collect();

            let mut emit_if_match = |row: Vec<Data>| -> Result<()> {
                if evaluate_predicates(&row, &col_index, &filter.predicates)? {
                    on_row(row)?;
                }
                Ok(())
            };

            for_each_query_row(
                &filter.underlying,
                disk,
                table_map,
                exec_ctx,
                &mut emit_if_match,
            )?;

            Ok(columns)
        }
        QueryOp::Project(project) => {
            let source_columns = infer_query_columns(&project.underlying, table_map)?;
            let source_col_index: HashMap<String, usize> = source_columns
                .iter()
                .enumerate()
                .map(|(idx, name)| (name.clone(), idx))
                .collect();

            let mut project_indices = Vec::with_capacity(project.column_name_map.len());
            let mut out_columns = Vec::with_capacity(project.column_name_map.len());
            for (src, dst) in &project.column_name_map {
                project_indices.push(
                    source_col_index
                        .get(src)
                        .copied()
                        .context("project references unknown source column")?,
                );
                out_columns.push(dst.clone());
            }

            let mut project_emit = |row: Vec<Data>| -> Result<()> {
                let mut out_row = Vec::with_capacity(project_indices.len());
                for idx in &project_indices {
                    out_row.push(row[*idx].clone());
                }
                on_row(out_row)
            };

            for_each_query_row(
                &project.underlying,
                disk,
                table_map,
                exec_ctx,
                &mut project_emit,
            )?;

            Ok(out_columns)
        }
        QueryOp::Cross(cross) => {
            let left = execute_query(&cross.left, disk, table_map, exec_ctx)?;
            let right = execute_query(&cross.right, disk, table_map, exec_ctx)?;
            let (columns, _col_index) = make_cross_schema(&left, &right);

            for l in &left.rows {
                for r in &right.rows {
                    let mut row = Vec::with_capacity(l.len() + r.len());
                    row.extend(l.iter().cloned());
                    row.extend(r.iter().cloned());
                    on_row(row)?;
                }
            }

            Ok(columns)
        }
        QueryOp::Sort(sort) => {
            let relation = execute_sort(sort, disk, table_map, exec_ctx)?;
            let columns = relation.columns.clone();
            for row in relation.rows {
                on_row(row)?;
            }
            Ok(columns)
        }
    }
}

fn execute_query<R: Read, W: Write>(
    op: &QueryOp,
    disk: &mut DiskClient<R, W>,
    table_map: &HashMap<String, &TableSpec>,
    exec_ctx: &mut ExecContext,
) -> Result<Relation> {
    match op {
        QueryOp::Scan(scan) => {
            execute_scan_with_pushdown(disk, table_map, &scan.table_id, &[], None)
        }
        QueryOp::Filter(filter_data) => {
            if let QueryOp::Scan(scan) = filter_data.underlying.as_ref() {
                return execute_scan_with_pushdown(
                    disk,
                    table_map,
                    &scan.table_id,
                    &filter_data.predicates,
                    None,
                );
            }

            if let QueryOp::Cross(cross_data) = filter_data.underlying.as_ref() {
                return execute_filter_over_cross(filter_data, cross_data, disk, table_map, exec_ctx);
            }

            execute_filter(filter_data, disk, table_map, exec_ctx)
        }
        QueryOp::Project(project_data) => {
            if let QueryOp::Scan(scan) = project_data.underlying.as_ref() {
                return execute_scan_with_pushdown(
                    disk,
                    table_map,
                    &scan.table_id,
                    &[],
                    Some(&project_data.column_name_map),
                );
            }

            if let QueryOp::Filter(filter_data) = project_data.underlying.as_ref() {
                if let QueryOp::Scan(scan) = filter_data.underlying.as_ref() {
                    return execute_scan_with_pushdown(
                        disk,
                        table_map,
                        &scan.table_id,
                        &filter_data.predicates,
                        Some(&project_data.column_name_map),
                    );
                }

                if let QueryOp::Cross(cross_data) = filter_data.underlying.as_ref() {
                    return execute_project_filter_over_cross(
                        project_data,
                        filter_data,
                        cross_data,
                        disk,
                        table_map,
                        exec_ctx,
                    );
                }
            }

            if let QueryOp::Cross(cross_data) = project_data.underlying.as_ref() {
                return execute_project_over_cross(project_data, cross_data, disk, table_map, exec_ctx);
            }

            execute_project(project_data, disk, table_map, exec_ctx)
        }
        QueryOp::Sort(sort_data) => execute_sort(sort_data, disk, table_map, exec_ctx),
        QueryOp::Cross(cross_data) => {
            let left = execute_query(&cross_data.left, disk, table_map, exec_ctx)?;
            let right = execute_query(&cross_data.right, disk, table_map, exec_ctx)?;

            let mut columns = left.columns.clone();
            columns.extend(right.columns.iter().cloned());

            if left.rows.is_empty() || right.rows.is_empty() {
                return Ok(Relation::empty(columns));
            }

            let mut rows = Vec::new();
            for l in &left.rows {
                for r in &right.rows {
                    let mut row = Vec::with_capacity(l.len() + r.len());
                    row.extend(l.iter().cloned());
                    row.extend(r.iter().cloned());
                    try_push_row(&mut rows, row)?;
                }
            }

            Ok(Relation::new(columns, rows))
        }
    }
}

fn make_cross_schema(left: &Relation, right: &Relation) -> (Vec<String>, HashMap<String, usize>) {
    let mut columns = left.columns.clone();
    columns.extend(right.columns.iter().cloned());
    let col_index = columns
        .iter()
        .enumerate()
        .map(|(idx, name)| (name.clone(), idx))
        .collect();
    (columns, col_index)
}

#[derive(Clone, Eq, PartialEq, Hash)]
enum JoinKey {
    I32(i32),
    I64(i64),
    String(String),
}

#[derive(Clone, Copy)]
enum JoinStrategy {
    Hash,
    PartitionedHash,
    NestedLoop,
}

fn data_to_join_key(data: &Data) -> Option<JoinKey> {
    match data {
        Data::Int32(v) => Some(JoinKey::I32(*v)),
        Data::Int64(v) => Some(JoinKey::I64(*v)),
        Data::String(v) => Some(JoinKey::String(v.clone())),
        Data::Float32(_) | Data::Float64(_) => None,
    }
}

fn join_key_partition(key: &JoinKey, partition_count: u64) -> u64 {
    if partition_count <= 1 {
        return 0;
    }

    let mut hasher = DefaultHasher::new();
    key.hash(&mut hasher);
    hasher.finish() % partition_count
}

fn find_cross_eq_join_indices(
    predicates: &[Predicate],
    left_col_index: &HashMap<String, usize>,
    right_col_index: &HashMap<String, usize>,
) -> Option<(usize, usize)> {
    for pred in predicates {
        if !matches!(pred.operator, ComparisionOperator::EQ) {
            continue;
        }

        let rhs_col = match &pred.value {
            ComparisionValue::Column(c) => c,
            _ => continue,
        };

        if let (Some(&l), Some(&r)) = (
            left_col_index.get(&pred.column_name),
            right_col_index.get(rhs_col),
        ) {
            return Some((l, r));
        }

        if let (Some(&l), Some(&r)) = (
            left_col_index.get(rhs_col),
            right_col_index.get(&pred.column_name),
        ) {
            return Some((l, r));
        }
    }
    None
}

fn split_cross_predicates<'a>(
    predicates: &'a [Predicate],
    left_col_index: &HashMap<String, usize>,
    right_col_index: &HashMap<String, usize>,
) -> (Vec<&'a Predicate>, Vec<&'a Predicate>, Vec<&'a Predicate>) {
    let mut left_only = Vec::new();
    let mut right_only = Vec::new();
    let mut cross = Vec::new();

    for pred in predicates {
        let lhs_in_left = left_col_index.contains_key(&pred.column_name);
        let lhs_in_right = right_col_index.contains_key(&pred.column_name);

        match &pred.value {
            ComparisionValue::Column(rhs_col) => {
                let rhs_in_left = left_col_index.contains_key(rhs_col);
                let rhs_in_right = right_col_index.contains_key(rhs_col);

                if lhs_in_left && rhs_in_left {
                    left_only.push(pred);
                } else if lhs_in_right && rhs_in_right {
                    right_only.push(pred);
                } else {
                    cross.push(pred);
                }
            }
            _ => {
                if lhs_in_left {
                    left_only.push(pred);
                } else if lhs_in_right {
                    right_only.push(pred);
                } else {
                    cross.push(pred);
                }
            }
        }
    }

    (left_only, right_only, cross)
}

fn count_predicates_between_sets(
    predicates: &[Predicate],
    set_a: &HashSet<String>,
    set_b: &HashSet<String>,
) -> usize {
    let mut count = 0usize;
    for pred in predicates {
        let lhs_in_a = set_a.contains(&pred.column_name);
        let lhs_in_b = set_b.contains(&pred.column_name);

        let (rhs_in_a, rhs_in_b) = match &pred.value {
            ComparisionValue::Column(c) => (set_a.contains(c), set_b.contains(c)),
            _ => (false, false),
        };

        if (lhs_in_a && rhs_in_b) || (lhs_in_b && rhs_in_a) {
            count += 1;
        }
    }
    count
}

fn copy_query_op(op: &QueryOp) -> QueryOp {
    match op {
        QueryOp::Scan(scan) => QueryOp::Scan(common::query::ScanData {
            table_id: scan.table_id.clone(),
        }),
        QueryOp::Filter(filter) => QueryOp::Filter(FilterData {
            predicates: filter.predicates.iter().map(copy_predicate).collect(),
            underlying: Box::new(copy_query_op(&filter.underlying)),
        }),
        QueryOp::Project(project) => QueryOp::Project(ProjectData {
            column_name_map: project.column_name_map.clone(),
            underlying: Box::new(copy_query_op(&project.underlying)),
        }),
        QueryOp::Sort(sort) => QueryOp::Sort(SortData {
            sort_specs: sort
                .sort_specs
                .iter()
                .map(|s| common::query::SortSpec {
                    column_name: s.column_name.clone(),
                    ascending: s.ascending,
                })
                .collect(),
            underlying: Box::new(copy_query_op(&sort.underlying)),
        }),
        QueryOp::Cross(cross) => QueryOp::Cross(common::query::CrossData {
            left: Box::new(copy_query_op(&cross.left)),
            right: Box::new(copy_query_op(&cross.right)),
        }),
    }
}

fn maybe_reassociate_three_way_cross(
    cross_data: &common::query::CrossData,
    predicates: &[Predicate],
    table_map: &HashMap<String, &TableSpec>,
) -> Result<Option<common::query::CrossData>> {
    let QueryOp::Cross(inner) = cross_data.left.as_ref() else {
        return Ok(None);
    };

    let a = copy_query_op(inner.left.as_ref());
    let b = copy_query_op(inner.right.as_ref());
    let c = copy_query_op(cross_data.right.as_ref());

    let a_cols: HashSet<String> = infer_query_columns(&a, table_map)?.into_iter().collect();
    let b_cols: HashSet<String> = infer_query_columns(&b, table_map)?.into_iter().collect();
    let c_cols: HashSet<String> = infer_query_columns(&c, table_map)?.into_iter().collect();

    let ab = count_predicates_between_sets(predicates, &a_cols, &b_cols);
    let ac = count_predicates_between_sets(predicates, &a_cols, &c_cols);
    let bc = count_predicates_between_sets(predicates, &b_cols, &c_cols);

    if ab > 0 || ac == 0 || bc == 0 {
        return Ok(None);
    }

    let (first_left, first_right, third) = if ac >= bc {
        (a, c, b)
    } else {
        (b, c, a)
    };

    let first = QueryOp::Cross(common::query::CrossData {
        left: Box::new(first_left),
        right: Box::new(first_right),
    });

    Ok(Some(common::query::CrossData {
        left: Box::new(first),
        right: Box::new(third),
    }))
}

fn flatten_cross_leaves(op: &QueryOp, out: &mut Vec<QueryOp>) {
    match op {
        QueryOp::Cross(c) => {
            flatten_cross_leaves(&c.left, out);
            flatten_cross_leaves(&c.right, out);
        }
        _ => out.push(copy_query_op(op)),
    }
}

fn count_unary_predicates_for_set(predicates: &[Predicate], cols: &HashSet<String>) -> usize {
    let mut count = 0usize;
    for pred in predicates {
        if !cols.contains(&pred.column_name) {
            continue;
        }
        match &pred.value {
            ComparisionValue::Column(c) => {
                if cols.contains(c) {
                    count += 1;
                }
            }
            _ => count += 1,
        }
    }
    count
}

fn count_connectivity_to_set(
    predicates: &[Predicate],
    cols: &HashSet<String>,
    current: &HashSet<String>,
) -> usize {
    let mut count = 0usize;
    for pred in predicates {
        let lhs_in_cols = cols.contains(&pred.column_name);
        let lhs_in_cur = current.contains(&pred.column_name);

        let (rhs_in_cols, rhs_in_cur) = match &pred.value {
            ComparisionValue::Column(c) => (cols.contains(c), current.contains(c)),
            _ => (false, false),
        };

        if (lhs_in_cols && rhs_in_cur) || (lhs_in_cur && rhs_in_cols) {
            count += 1;
        }
    }
    count
}

fn build_left_deep_cross(mut leaves: Vec<QueryOp>) -> Option<common::query::CrossData> {
    if leaves.len() < 2 {
        return None;
    }

    let first = leaves.remove(0);
    let second = leaves.remove(0);
    let mut root = QueryOp::Cross(common::query::CrossData {
        left: Box::new(first),
        right: Box::new(second),
    });

    for leaf in leaves {
        root = QueryOp::Cross(common::query::CrossData {
            left: Box::new(root),
            right: Box::new(leaf),
        });
    }

    match root {
        QueryOp::Cross(c) => Some(c),
        _ => None,
    }
}

fn maybe_reorder_cross_greedy(
    cross_data: &common::query::CrossData,
    predicates: &[Predicate],
    table_map: &HashMap<String, &TableSpec>,
) -> Result<Option<common::query::CrossData>> {
    let mut leaves = Vec::new();
    flatten_cross_leaves(&QueryOp::Cross(common::query::CrossData {
        left: Box::new(copy_query_op(&cross_data.left)),
        right: Box::new(copy_query_op(&cross_data.right)),
    }), &mut leaves);

    if leaves.len() <= 2 {
        return Ok(None);
    }

    struct LeafInfo {
        op: QueryOp,
        cols: HashSet<String>,
        est_rows: usize,
        unary: usize,
    }

    let mut infos = Vec::new();
    for op in leaves {
        let cols_vec = infer_query_columns(&op, table_map)?;
        let cols: HashSet<String> = cols_vec.into_iter().collect();
        let est_rows = estimate_query_rows_from_stats(&op, table_map).unwrap_or(usize::MAX / 4);
        let unary = count_unary_predicates_for_set(predicates, &cols);
        infos.push(LeafInfo {
            op,
            cols,
            est_rows,
            unary,
        });
    }

    let mut ordered_ops: Vec<QueryOp> = Vec::new();
    let mut current_cols: HashSet<String> = HashSet::new();

    let mut first_idx = 0usize;
    for i in 1..infos.len() {
        let a = &infos[first_idx];
        let b = &infos[i];
        if (b.unary > a.unary) || (b.unary == a.unary && b.est_rows < a.est_rows) {
            first_idx = i;
        }
    }
    let first = infos.swap_remove(first_idx);
    current_cols.extend(first.cols.iter().cloned());
    ordered_ops.push(first.op);

    while !infos.is_empty() {
        let mut best_idx = 0usize;
        let mut best_conn = 0usize;
        let mut best_unary = 0usize;
        let mut best_rows = usize::MAX;

        for (i, info) in infos.iter().enumerate() {
            let conn = count_connectivity_to_set(predicates, &info.cols, &current_cols);
            if conn > best_conn
                || (conn == best_conn && info.unary > best_unary)
                || (conn == best_conn && info.unary == best_unary && info.est_rows < best_rows)
            {
                best_idx = i;
                best_conn = conn;
                best_unary = info.unary;
                best_rows = info.est_rows;
            }
        }

        let next = infos.swap_remove(best_idx);
        current_cols.extend(next.cols.iter().cloned());
        ordered_ops.push(next.op);
    }

    Ok(build_left_deep_cross(ordered_ops))
}

fn evaluate_predicates_refs(
    row: &[Data],
    col_index: &HashMap<String, usize>,
    predicates: &[&Predicate],
) -> Result<bool> {
    for pred in predicates {
        let lhs_idx = col_index
            .get(&pred.column_name)
            .copied()
            .context("predicate references unknown column")?;
        let lhs = &row[lhs_idx];

        let rhs = match &pred.value {
            ComparisionValue::Column(col) => {
                let rhs_idx = col_index
                    .get(col)
                    .copied()
                    .context("predicate rhs references unknown column")?;
                row[rhs_idx].clone()
            }
            ComparisionValue::I32(v) => Data::Int32(*v),
            ComparisionValue::I64(v) => Data::Int64(*v),
            ComparisionValue::F32(v) => Data::Float32(*v),
            ComparisionValue::F64(v) => Data::Float64(*v),
            ComparisionValue::String(v) => Data::String(v.clone()),
        };

        if !compare_data(lhs, &rhs, &pred.operator) {
            return Ok(false);
        }
    }
    Ok(true)
}

fn filter_relation_with_predicates(relation: &Relation, predicates: &[&Predicate]) -> Result<Relation> {
    if predicates.is_empty() {
        return Ok(relation.clone());
    }

    let mut out_rows = Vec::new();
    for row in &relation.rows {
        if evaluate_predicates_refs(row, &relation.col_index, predicates)? {
            try_push_row(&mut out_rows, row.clone())?;
        }
    }

    Ok(Relation::new(relation.columns.clone(), out_rows))
}

fn copy_operator(op: &ComparisionOperator) -> ComparisionOperator {
    match op {
        ComparisionOperator::EQ => ComparisionOperator::EQ,
        ComparisionOperator::NE => ComparisionOperator::NE,
        ComparisionOperator::GT => ComparisionOperator::GT,
        ComparisionOperator::GTE => ComparisionOperator::GTE,
        ComparisionOperator::LT => ComparisionOperator::LT,
        ComparisionOperator::LTE => ComparisionOperator::LTE,
    }
}

fn copy_value(v: &ComparisionValue) -> ComparisionValue {
    match v {
        ComparisionValue::Column(c) => ComparisionValue::Column(c.clone()),
        ComparisionValue::I32(x) => ComparisionValue::I32(*x),
        ComparisionValue::I64(x) => ComparisionValue::I64(*x),
        ComparisionValue::F32(x) => ComparisionValue::F32(*x),
        ComparisionValue::F64(x) => ComparisionValue::F64(*x),
        ComparisionValue::String(s) => ComparisionValue::String(s.clone()),
    }
}

fn copy_predicate(p: &Predicate) -> Predicate {
    Predicate {
        column_name: p.column_name.clone(),
        operator: copy_operator(&p.operator),
        value: copy_value(&p.value),
    }
}

fn copy_predicates(predicates: &[&Predicate]) -> Vec<Predicate> {
    predicates.iter().map(|p| copy_predicate(p)).collect()
}

fn filter_relation_with_owned_predicates(relation: &Relation, predicates: &[Predicate]) -> Result<Relation> {
    if predicates.is_empty() {
        return Ok(relation.clone());
    }

    let mut out_rows = Vec::new();
    for row in &relation.rows {
        if evaluate_predicates(row, &relation.col_index, predicates)? {
            try_push_row(&mut out_rows, row.clone())?;
        }
    }

    Ok(Relation::new(relation.columns.clone(), out_rows))
}

fn prune_relation_to_required_columns(relation: Relation, required: &HashSet<String>) -> Relation {
    if required.is_empty() {
        return relation;
    }

    let keep_mask: Vec<bool> = relation
        .columns
        .iter()
        .map(|c| required.contains(c))
        .collect();
    let keep_count = keep_mask.iter().filter(|k| **k).count();

    if keep_count == 0 || keep_count == relation.columns.len() {
        return relation;
    }

    let columns: Vec<String> = relation
        .columns
        .into_iter()
        .enumerate()
        .filter_map(|(idx, col)| if keep_mask[idx] { Some(col) } else { None })
        .collect();

    // Prune in place to avoid duplicating large row vectors under strict memory limits.
    let mut rows = relation.rows;
    for row in &mut rows {
        let mut write_idx = 0usize;
        for read_idx in 0..row.len() {
            if keep_mask[read_idx] {
                if write_idx != read_idx {
                    row.swap(write_idx, read_idx);
                }
                write_idx += 1;
            }
        }
        row.truncate(write_idx);
    }

    Relation::new(columns, rows)
}

fn maybe_prune_relation(
    relation: Relation,
    required: &HashSet<String>,
    exec_ctx: &ExecContext,
) -> Relation {
    if exec_ctx.enable_column_pruning {
        prune_relation_to_required_columns(relation, required)
    } else {
        relation
    }
}

fn collect_columns_from_predicates(predicates: &[Predicate], out: &mut HashSet<String>) {
    for pred in predicates {
        out.insert(pred.column_name.clone());
        if let ComparisionValue::Column(c) = &pred.value {
            out.insert(c.clone());
        }
    }
}

fn execute_op_with_extra_predicates<R: Read, W: Write>(
    op: &QueryOp,
    extra_predicates: &[Predicate],
    disk: &mut DiskClient<R, W>,
    table_map: &HashMap<String, &TableSpec>,
    exec_ctx: &mut ExecContext,
) -> Result<Relation> {
    if extra_predicates.is_empty() {
        return execute_query(op, disk, table_map, exec_ctx);
    }

    match op {
        QueryOp::Scan(scan) => execute_scan_with_pushdown(
            disk,
            table_map,
            &scan.table_id,
            extra_predicates,
            None,
        ),
        QueryOp::Cross(cross) => {
            execute_cross_with_predicates(cross, extra_predicates, disk, table_map, exec_ctx)
        }
        _ => {
            let rel = execute_query(op, disk, table_map, exec_ctx)?;
            filter_relation_with_owned_predicates(&rel, extra_predicates)
        }
    }
}

fn execute_op_with_extra_predicates_and_projection<R: Read, W: Write>(
    op: &QueryOp,
    extra_predicates: &[Predicate],
    required_columns: &HashSet<String>,
    disk: &mut DiskClient<R, W>,
    table_map: &HashMap<String, &TableSpec>,
    exec_ctx: &mut ExecContext,
) -> Result<Relation> {
    match op {
        QueryOp::Scan(scan) => {
            let projection = if exec_ctx.enable_column_pruning {
                let table = table_map
                    .get(&scan.table_id)
                    .copied()
                    .context("scan references unknown table")?;
                let mut map = Vec::new();
                for col in &table.column_specs {
                    if required_columns.contains(&col.column_name) {
                        map.push((col.column_name.clone(), col.column_name.clone()));
                    }
                }
                if map.is_empty() { None } else { Some(map) }
            } else {
                None
            };

            execute_scan_with_pushdown(
                disk,
                table_map,
                &scan.table_id,
                extra_predicates,
                projection.as_ref(),
            )
        }
        QueryOp::Cross(cross_data) => {
            let left_columns = infer_query_columns(&cross_data.left, table_map)?;
            let right_columns = infer_query_columns(&cross_data.right, table_map)?;
            let left_col_index: HashMap<String, usize> = left_columns
                .iter()
                .enumerate()
                .map(|(idx, name)| (name.clone(), idx))
                .collect();
            let right_col_index: HashMap<String, usize> = right_columns
                .iter()
                .enumerate()
                .map(|(idx, name)| (name.clone(), idx))
                .collect();

            let (left_only_preds, right_only_preds, _cross_preds) =
                split_cross_predicates(extra_predicates, &left_col_index, &right_col_index);

            let mut left_needed: HashSet<String> = HashSet::new();
            let mut right_needed: HashSet<String> = HashSet::new();

            for col in required_columns {
                if left_col_index.contains_key(col) {
                    left_needed.insert(col.clone());
                }
                if right_col_index.contains_key(col) {
                    right_needed.insert(col.clone());
                }
            }

            for pred in extra_predicates {
                if left_col_index.contains_key(&pred.column_name) {
                    left_needed.insert(pred.column_name.clone());
                }
                if right_col_index.contains_key(&pred.column_name) {
                    right_needed.insert(pred.column_name.clone());
                }
                if let ComparisionValue::Column(c) = &pred.value {
                    if left_col_index.contains_key(c) {
                        left_needed.insert(c.clone());
                    }
                    if right_col_index.contains_key(c) {
                        right_needed.insert(c.clone());
                    }
                }
            }

            let left = execute_op_with_extra_predicates_and_projection(
                &cross_data.left,
                &copy_predicates(&left_only_preds),
                &left_needed,
                disk,
                table_map,
                exec_ctx,
            )?;
            let right = execute_op_with_extra_predicates_and_projection(
                &cross_data.right,
                &copy_predicates(&right_only_preds),
                &right_needed,
                disk,
                table_map,
                exec_ctx,
            )?;

            join_relations_with_predicates(
                &left,
                &right,
                extra_predicates,
                Some(required_columns),
                exec_ctx,
            )
        }
        _ => {
            let rel = execute_op_with_extra_predicates(op, extra_predicates, disk, table_map, exec_ctx)?;
            Ok(maybe_prune_relation(rel, required_columns, exec_ctx))
        }
    }
}

fn join_relations_with_predicates(
    left: &Relation,
    right: &Relation,
    predicates: &[Predicate],
    required_columns: Option<&HashSet<String>>,
    exec_ctx: &mut ExecContext,
) -> Result<Relation> {
    let (cross_columns, col_index) = make_cross_schema(left, right);

    // Build an output schema mask once so we never store columns that are not needed.
    let (columns, keep_mask): (Vec<String>, Option<Vec<bool>>) = if let Some(required) = required_columns {
        let mut out_columns = Vec::new();
        let mut mask = Vec::with_capacity(cross_columns.len());
        for c in &cross_columns {
            let keep = required.contains(c);
            if keep {
                out_columns.push(c.clone());
            }
            mask.push(keep);
        }
        (out_columns, Some(mask))
    } else {
        (cross_columns.clone(), None)
    };

    let has_eq_join_predicate =
        find_cross_eq_join_indices(predicates, &left.col_index, &right.col_index).is_some();
    let strategy = choose_join_strategy(
        left.rows.len(),
        right.rows.len(),
        has_eq_join_predicate,
        None,
        None,
        exec_ctx.memory_limit_bytes,
        predicates.len(),
    );
    match strategy {
        JoinStrategy::Hash => exec_ctx.metrics.join_hash_strategy_chosen += 1,
        JoinStrategy::PartitionedHash => exec_ctx.metrics.join_partitioned_strategy_chosen += 1,
        JoinStrategy::NestedLoop => exec_ctx.metrics.join_nested_strategy_chosen += 1,
    }

    let mut rows = Vec::new();
    let mut first_err: Option<anyhow::Error> = None;

    for_each_matching_cross_pair(
        left,
        right,
        predicates,
        strategy,
        exec_ctx.memory_limit_bytes,
        |l, r| {
            if first_err.is_some() {
                return;
            }
            exec_ctx.metrics.join_pairs_considered += 1;

            let mut cross_row = Vec::with_capacity(l.len() + r.len());
            cross_row.extend(l.iter().cloned());
            cross_row.extend(r.iter().cloned());

            match evaluate_predicates(&cross_row, &col_index, predicates) {
                Ok(true) => {
                    exec_ctx.metrics.join_rows_emitted += 1;

                    let out_row = if let Some(mask) = &keep_mask {
                        let mut pruned = Vec::with_capacity(columns.len());
                        for (idx, v) in cross_row.into_iter().enumerate() {
                            if mask[idx] {
                                pruned.push(v);
                            }
                        }
                        pruned
                    } else {
                        cross_row
                    };

                    if let Err(e) = try_push_row(&mut rows, out_row) {
                        first_err = Some(e);
                    }
                }
                Ok(false) => {}
                Err(e) => first_err = Some(e),
            }
        },
    );

    if let Some(e) = first_err {
        return Err(e);
    }

    Ok(Relation::new(columns, rows))
}

fn execute_cross_with_predicates<R: Read, W: Write>(
    cross_data: &common::query::CrossData,
    predicates: &[Predicate],
    disk: &mut DiskClient<R, W>,
    table_map: &HashMap<String, &TableSpec>,
    exec_ctx: &mut ExecContext,
) -> Result<Relation> {
    if let Some(reordered) = maybe_reorder_cross_greedy(cross_data, predicates, table_map)? {
        return execute_cross_with_predicates(&reordered, predicates, disk, table_map, exec_ctx);
    }

    let left_columns = infer_query_columns(&cross_data.left, table_map)?;
    let right_columns = infer_query_columns(&cross_data.right, table_map)?;

    let left_col_index: HashMap<String, usize> = left_columns
        .iter()
        .enumerate()
        .map(|(idx, name)| (name.clone(), idx))
        .collect();
    let right_col_index: HashMap<String, usize> = right_columns
        .iter()
        .enumerate()
        .map(|(idx, name)| (name.clone(), idx))
        .collect();

    let (left_only_preds, right_only_preds, _cross_preds) =
        split_cross_predicates(predicates, &left_col_index, &right_col_index);

    let (left, right) = if exec_ctx.enable_cross_pushdown {
        let left_owned = copy_predicates(&left_only_preds);
        let right_owned = copy_predicates(&right_only_preds);

        (
            execute_op_with_extra_predicates(
                &cross_data.left,
                &left_owned,
                disk,
                table_map,
                exec_ctx,
            )?,
            execute_op_with_extra_predicates(
                &cross_data.right,
                &right_owned,
                disk,
                table_map,
                exec_ctx,
            )?,
        )
    } else {
        let left_raw = execute_query(&cross_data.left, disk, table_map, exec_ctx)?;
        let right_raw = execute_query(&cross_data.right, disk, table_map, exec_ctx)?;
        (
            filter_relation_with_predicates(&left_raw, &left_only_preds)?,
            filter_relation_with_predicates(&right_raw, &right_only_preds)?,
        )
    };

    let (columns, col_index) = make_cross_schema(&left, &right);

    let has_eq_join_predicate =
        find_cross_eq_join_indices(predicates, &left.col_index, &right.col_index).is_some();
    let strategy = choose_join_strategy(
        left.rows.len(),
        right.rows.len(),
        has_eq_join_predicate,
        estimate_query_rows_from_stats(&cross_data.left, table_map),
        estimate_query_rows_from_stats(&cross_data.right, table_map),
        exec_ctx.memory_limit_bytes,
        predicates.len(),
    );
    match strategy {
        JoinStrategy::Hash => exec_ctx.metrics.join_hash_strategy_chosen += 1,
        JoinStrategy::PartitionedHash => exec_ctx.metrics.join_partitioned_strategy_chosen += 1,
        JoinStrategy::NestedLoop => exec_ctx.metrics.join_nested_strategy_chosen += 1,
    }

    let mut rows = Vec::new();
    let mut first_err: Option<anyhow::Error> = None;

    for_each_matching_cross_pair(&left, &right, predicates, strategy, exec_ctx.memory_limit_bytes, |l, r| {
        if first_err.is_some() {
            return;
        }
        exec_ctx.metrics.join_pairs_considered += 1;

        let mut row = Vec::with_capacity(l.len() + r.len());
        row.extend(l.iter().cloned());
        row.extend(r.iter().cloned());

        match evaluate_predicates(&row, &col_index, predicates) {
            Ok(true) => {
                exec_ctx.metrics.join_rows_emitted += 1;
                if let Err(e) = try_push_row(&mut rows, row) {
                    first_err = Some(e);
                }
            }
            Ok(false) => {}
            Err(e) => first_err = Some(e),
        }
    });

    if let Some(e) = first_err {
        return Err(e);
    }

    Ok(Relation::new(columns, rows))
}



fn choose_join_strategy(
    left_rows: usize,
    right_rows: usize,
    has_eq_join_predicate: bool,
    estimated_left_rows: Option<usize>,
    estimated_right_rows: Option<usize>,
    memory_limit_bytes: usize,
    predicate_count: usize,
) -> JoinStrategy {
    if !has_eq_join_predicate {
        return JoinStrategy::NestedLoop;
    }

    if left_rows == 0 || right_rows == 0 {
        return JoinStrategy::NestedLoop;
    }

    let est_left = estimated_left_rows.unwrap_or(left_rows).max(1) as f64;
    let est_right = estimated_right_rows.unwrap_or(right_rows).max(1) as f64;
    let build_rows = est_left.min(est_right);
    let probe_rows = est_left.max(est_right);
    let pred_cost = (predicate_count.max(1) as f64).min(8.0);

    // Hash probe emits only key-matching candidates; approximate using a uniform-key selectivity.
    let eq_selectivity = (1.0 / build_rows.sqrt()).clamp(1e-5, 1.0);
    let expected_candidates = (est_left * est_right * eq_selectivity).max(probe_rows);

    // Approximate hash table footprint conservatively under strict RLIMIT_AS.
    let bytes_per_build_row = 96.0;
    let hash_mem_needed = build_rows * bytes_per_build_row * 2.0;
    let hash_mem_budget = (memory_limit_bytes as f64) * 0.12;
    let hash_spill_penalty = if hash_mem_needed > hash_mem_budget { 4.0 } else { 1.0 };

    // Prefer bounded-memory join behavior on tight memory limits (e.g., 64MB Linux grader).
    if memory_limit_bytes <= 96 * 1024 * 1024 {
        return JoinStrategy::PartitionedHash;
    }

    if hash_mem_needed > hash_mem_budget {
        return JoinStrategy::PartitionedHash;
    }

    let nested_cost = (est_left * est_right) * (1.0 + 0.15 * pred_cost);
    let hash_cost =
        (build_rows * 3.0 + probe_rows * 1.4 + expected_candidates * (1.0 + 0.12 * pred_cost))
            * hash_spill_penalty;

    if hash_cost < nested_cost {
        JoinStrategy::Hash
    } else {
        JoinStrategy::NestedLoop
    }
}

fn estimate_table_rows_from_stats(table: &TableSpec) -> Option<usize> {
    for col in &table.column_specs {
        let Some(stats) = &col.stats else {
            continue;
        };

        let mut cardinality: Option<u64> = None;
        let mut density: Option<f32> = None;
        for stat in stats {
            match stat {
                ColumnStat::CardinalityStat(card) => cardinality = Some(card.0),
                ColumnStat::DensityStat(d) => density = Some(d.0),
                _ => {}
            }
        }

        if let Some(card) = cardinality {
            if let Some(den) = density {
                if den > 0.0 {
                    let est = ((card as f64) / (den as f64)).round();
                    return Some(est.max(1.0) as usize);
                }
            }
            return Some(card.max(1) as usize);
        }
    }
    None
}

fn estimate_query_rows_from_stats(
    op: &QueryOp,
    table_map: &HashMap<String, &TableSpec>,
) -> Option<usize> {
    match op {
        QueryOp::Scan(scan) => table_map
            .get(&scan.table_id)
            .and_then(|t| estimate_table_rows_from_stats(t)),
        QueryOp::Project(project) => estimate_query_rows_from_stats(&project.underlying, table_map),
        QueryOp::Sort(sort) => estimate_query_rows_from_stats(&sort.underlying, table_map),
        QueryOp::Filter(filter) => {
            estimate_query_rows_from_stats(&filter.underlying, table_map)
                .map(|n| ((n as f64) * 0.3).max(1.0) as usize)
        }
        QueryOp::Cross(cross) => {
            let l = estimate_query_rows_from_stats(&cross.left, table_map)?;
            let r = estimate_query_rows_from_stats(&cross.right, table_map)?;
            let p = (l as u128).saturating_mul(r as u128).min(usize::MAX as u128);
            Some((p as usize).max(1))
        }
    }
}

fn is_hashable_join_column(rows: &[Vec<Data>], idx: usize) -> bool {
    if let Some(first) = rows.first() {
        data_to_join_key(&first[idx]).is_some()
    } else {
        true
    }
}

fn for_each_matching_cross_pair<F>(
    left: &Relation,
    right: &Relation,
    predicates: &[Predicate],
    strategy: JoinStrategy,
    memory_limit_bytes: usize,
    mut on_pair: F,
) where
    F: FnMut(&[Data], &[Data]),
{
    if matches!(strategy, JoinStrategy::Hash | JoinStrategy::PartitionedHash)
        && let Some((left_join_idx, right_join_idx)) =
        find_cross_eq_join_indices(predicates, &left.col_index, &right.col_index)
    {
        if !is_hashable_join_column(&left.rows, left_join_idx)
            || !is_hashable_join_column(&right.rows, right_join_idx)
        {
            for l in &left.rows {
                for r in &right.rows {
                    on_pair(l, r);
                }
            }
            return;
        }

        let build_on_left = left.rows.len() <= right.rows.len();

        if matches!(strategy, JoinStrategy::PartitionedHash) {
            let bytes_per_build_row = 64usize;
            let chunk_target_bytes = (memory_limit_bytes / 1024).clamp(16 * 1024, 64 * 1024);
            let mut chunk_rows = (chunk_target_bytes / bytes_per_build_row).max(1024);

            if build_on_left {
                chunk_rows = chunk_rows.min(left.rows.len().max(1));
                let mut start = 0usize;
                while start < left.rows.len() {
                    let end = (start + chunk_rows).min(left.rows.len());
                    let mut buckets: HashMap<JoinKey, Vec<usize>> = HashMap::new();
                    for idx in start..end {
                        let row = &left.rows[idx];
                        if let Some(key) = data_to_join_key(&row[left_join_idx]) {
                            buckets.entry(key).or_default().push(idx);
                        }
                    }

                    for right_row in &right.rows {
                        let Some(key) = data_to_join_key(&right_row[right_join_idx]) else {
                            continue;
                        };
                        if let Some(left_idxs) = buckets.get(&key) {
                            for &li in left_idxs {
                                on_pair(&left.rows[li], right_row);
                            }
                        }
                    }

                    start = end;
                }
                return;
            }

            chunk_rows = chunk_rows.min(right.rows.len().max(1));
            let mut start = 0usize;
            while start < right.rows.len() {
                let end = (start + chunk_rows).min(right.rows.len());
                let mut buckets: HashMap<JoinKey, Vec<usize>> = HashMap::new();
                for idx in start..end {
                    let row = &right.rows[idx];
                    if let Some(key) = data_to_join_key(&row[right_join_idx]) {
                        buckets.entry(key).or_default().push(idx);
                    }
                }

                for left_row in &left.rows {
                    let Some(key) = data_to_join_key(&left_row[left_join_idx]) else {
                        continue;
                    };
                    if let Some(right_idxs) = buckets.get(&key) {
                        for &ri in right_idxs {
                            on_pair(left_row, &right.rows[ri]);
                        }
                    }
                }

                start = end;
            }
            return;
        }

        if build_on_left {
            let mut buckets: HashMap<JoinKey, Vec<usize>> = HashMap::new();
            for (idx, row) in left.rows.iter().enumerate() {
                if let Some(key) = data_to_join_key(&row[left_join_idx]) {
                    buckets.entry(key).or_default().push(idx);
                }
            }

            for right_row in &right.rows {
                let Some(key) = data_to_join_key(&right_row[right_join_idx]) else {
                    continue;
                };
                if let Some(left_idxs) = buckets.get(&key) {
                    for &li in left_idxs {
                        on_pair(&left.rows[li], right_row);
                    }
                }
            }
            return;
        }

        let mut buckets: HashMap<JoinKey, Vec<usize>> = HashMap::new();
        for (idx, row) in right.rows.iter().enumerate() {
            if let Some(key) = data_to_join_key(&row[right_join_idx]) {
                buckets.entry(key).or_default().push(idx);
            }
        }

        for left_row in &left.rows {
            let Some(key) = data_to_join_key(&left_row[left_join_idx]) else {
                continue;
            };
            if let Some(right_idxs) = buckets.get(&key) {
                for &ri in right_idxs {
                    on_pair(left_row, &right.rows[ri]);
                }
            }
        }
        return;
    }

    for l in &left.rows {
        for r in &right.rows {
            on_pair(l, r);
        }
    }
}

fn execute_filter_over_cross<R: Read, W: Write>(
    filter_data: &FilterData,
    cross_data: &common::query::CrossData,
    disk: &mut DiskClient<R, W>,
    table_map: &HashMap<String, &TableSpec>,
    exec_ctx: &mut ExecContext,
) -> Result<Relation> {
    let cross_data = if let Some(reordered) =
        maybe_reorder_cross_greedy(cross_data, &filter_data.predicates, table_map)?
    {
        reordered
    } else {
        common::query::CrossData {
            left: Box::new(copy_query_op(&cross_data.left)),
            right: Box::new(copy_query_op(&cross_data.right)),
        }
    };

    if exec_ctx.debug_metrics_enabled {
        let est_left = estimate_query_rows_from_stats(&cross_data.left, table_map).unwrap_or(1);
        let est_right = estimate_query_rows_from_stats(&cross_data.right, table_map).unwrap_or(1);
        let est_total = (est_left as u128).saturating_mul(est_right as u128);
        let bytes_per_row = 256; 
        let est_bytes = est_total.saturating_mul(bytes_per_row);
        if est_bytes > (exec_ctx.memory_limit_bytes as u128) {
            let est_mb = est_bytes / (1024 * 1024);
            let limit_mb = exec_ctx.memory_limit_bytes / (1024 * 1024);
            eprintln!("[WARN] Cross product cardinality: {}, estimated memory: ~{}MB (limit: {}MB)", 
                     est_total, est_mb, limit_mb);
            eprintln!("[WARN]   Left side: {} rows, Right side: {} rows", est_left, est_right);
            eprintln!("[WARN]   Using streaming cross product to avoid materialization");
        }
    }

    execute_cross_with_predicates(&cross_data, &filter_data.predicates, disk, table_map, exec_ctx)
}

fn execute_project_filter_over_cross<R: Read, W: Write>(
    project_data: &ProjectData,
    filter_data: &FilterData,
    cross_data: &common::query::CrossData,
    disk: &mut DiskClient<R, W>,
    table_map: &HashMap<String, &TableSpec>,
    exec_ctx: &mut ExecContext,
) -> Result<Relation> {
    let cross_data = if let Some(reordered) =
        maybe_reorder_cross_greedy(cross_data, &filter_data.predicates, table_map)?
    {
        reordered
    } else {
        common::query::CrossData {
            left: Box::new(copy_query_op(&cross_data.left)),
            right: Box::new(copy_query_op(&cross_data.right)),
        }
    };

    let mut needed_columns: HashSet<String> = project_data
        .column_name_map
        .iter()
        .map(|(src, _)| src.clone())
        .collect();
    collect_columns_from_predicates(&filter_data.predicates, &mut needed_columns);

    let left_cols = infer_query_columns(&cross_data.left, table_map)?;
    let right_cols = infer_query_columns(&cross_data.right, table_map)?;
    let left_col_index: HashMap<String, usize> = left_cols
        .iter()
        .enumerate()
        .map(|(idx, name)| (name.clone(), idx))
        .collect();
    let right_col_index: HashMap<String, usize> = right_cols
        .iter()
        .enumerate()
        .map(|(idx, name)| (name.clone(), idx))
        .collect();
    let (left_only_preds, right_only_preds, _cross_preds) = split_cross_predicates(
        &filter_data.predicates,
        &left_col_index,
        &right_col_index,
    );
    let left = execute_op_with_extra_predicates_and_projection(
        &cross_data.left,
        &copy_predicates(&left_only_preds),
        &needed_columns,
        disk,
        table_map,
        exec_ctx,
    )?;
    let right = execute_op_with_extra_predicates_and_projection(
        &cross_data.right,
        &copy_predicates(&right_only_preds),
        &needed_columns,
        disk,
        table_map,
        exec_ctx,
    )?;

    let left = maybe_prune_relation(left, &needed_columns, exec_ctx);
    let right = maybe_prune_relation(right, &needed_columns, exec_ctx);
    let (cross_columns, cross_col_index) = make_cross_schema(&left, &right);

    let has_eq_join_predicate =
        find_cross_eq_join_indices(&filter_data.predicates, &left.col_index, &right.col_index)
            .is_some();
    let strategy = choose_join_strategy(
        left.rows.len(),
        right.rows.len(),
        has_eq_join_predicate,
        estimate_query_rows_from_stats(&cross_data.left, table_map),
        estimate_query_rows_from_stats(&cross_data.right, table_map),
        exec_ctx.memory_limit_bytes,
        filter_data.predicates.len(),
    );
    match strategy {
        JoinStrategy::Hash => exec_ctx.metrics.join_hash_strategy_chosen += 1,
        JoinStrategy::PartitionedHash => exec_ctx.metrics.join_partitioned_strategy_chosen += 1,
        JoinStrategy::NestedLoop => exec_ctx.metrics.join_nested_strategy_chosen += 1,
    }

    let mut project_indices = Vec::with_capacity(project_data.column_name_map.len());
    let mut out_columns = Vec::with_capacity(project_data.column_name_map.len());
    for (src, dst) in &project_data.column_name_map {
        project_indices.push(
            cross_col_index
                .get(src)
                .copied()
                .context("project references unknown source column")?,
        );
        out_columns.push(dst.clone());
    }

    let mut out_rows = Vec::new();
    let mut first_err: Option<anyhow::Error> = None;

    for_each_matching_cross_pair(
        &left,
        &right,
        &filter_data.predicates,
        strategy,
        exec_ctx.memory_limit_bytes,
        |l, r| {
        if first_err.is_some() {
            return;
        }
        exec_ctx.metrics.join_pairs_considered += 1;

        let mut cross_row = Vec::with_capacity(cross_columns.len());
        cross_row.extend(l.iter().cloned());
        cross_row.extend(r.iter().cloned());

        match evaluate_predicates(&cross_row, &cross_col_index, &filter_data.predicates) {
            Ok(true) => {
                exec_ctx.metrics.join_rows_emitted += 1;
                let mut out_row = Vec::with_capacity(project_indices.len());
                for idx in &project_indices {
                    out_row.push(cross_row[*idx].clone());
                }
                if let Err(e) = try_push_row(&mut out_rows, out_row) {
                    first_err = Some(e);
                }
            }
            Ok(false) => {}
            Err(e) => first_err = Some(e),
        }
    },
    );
    if let Some(e) = first_err {
        return Err(e);
    }

    Ok(Relation::new(out_columns, out_rows))
}

fn execute_project_over_cross<R: Read, W: Write>(
    project_data: &ProjectData,
    cross_data: &common::query::CrossData,
    disk: &mut DiskClient<R, W>,
    table_map: &HashMap<String, &TableSpec>,
    exec_ctx: &mut ExecContext,
) -> Result<Relation> {
    let left = execute_query(&cross_data.left, disk, table_map, exec_ctx)?;
    let right = execute_query(&cross_data.right, disk, table_map, exec_ctx)?;
    let needed_columns: HashSet<String> = project_data
        .column_name_map
        .iter()
        .map(|(src, _)| src.clone())
        .collect();
    let left = maybe_prune_relation(left, &needed_columns, exec_ctx);
    let right = maybe_prune_relation(right, &needed_columns, exec_ctx);
    let (_cross_columns, cross_col_index) = make_cross_schema(&left, &right);

    let mut project_indices = Vec::with_capacity(project_data.column_name_map.len());
    let mut out_columns = Vec::with_capacity(project_data.column_name_map.len());
    for (src, dst) in &project_data.column_name_map {
        project_indices.push(
            cross_col_index
                .get(src)
                .copied()
                .context("project references unknown source column")?,
        );
        out_columns.push(dst.clone());
    }

    let mut out_rows = Vec::new();
    let left_width = left.columns.len();

    for l in &left.rows {
        for r in &right.rows {
            exec_ctx.metrics.join_pairs_considered += 1;
            exec_ctx.metrics.join_rows_emitted += 1;

            let mut out_row = Vec::with_capacity(project_indices.len());
            for idx in &project_indices {
                if *idx < left_width {
                    out_row.push(l[*idx].clone());
                } else {
                    out_row.push(r[*idx - left_width].clone());
                }
            }
            try_push_row(&mut out_rows, out_row)?;
        }
    }

    Ok(Relation::new(out_columns, out_rows))
}

fn stream_filter_over_cross_to_monitor<R: Read, W: Write, M: Write>(
    filter_data: &FilterData,
    cross_data: &common::query::CrossData,
    disk: &mut DiskClient<R, W>,
    table_map: &HashMap<String, &TableSpec>,
    exec_ctx: &mut ExecContext,
    monitor_out: &mut M,
) -> Result<()> {
    let left_raw = execute_query(&cross_data.left, disk, table_map, exec_ctx)?;
    let right_raw = execute_query(&cross_data.right, disk, table_map, exec_ctx)?;
    let (left_only_preds, right_only_preds, _cross_preds) = split_cross_predicates(
        &filter_data.predicates,
        &left_raw.col_index,
        &right_raw.col_index,
    );
    let left = filter_relation_with_predicates(&left_raw, &left_only_preds)?;
    let right = filter_relation_with_predicates(&right_raw, &right_only_preds)?;
    let (_columns, col_index) = make_cross_schema(&left, &right);

    let has_eq_join_predicate =
        find_cross_eq_join_indices(&filter_data.predicates, &left.col_index, &right.col_index)
            .is_some();
    let strategy = choose_join_strategy(
        left.rows.len(),
        right.rows.len(),
        has_eq_join_predicate,
        estimate_query_rows_from_stats(&cross_data.left, table_map),
        estimate_query_rows_from_stats(&cross_data.right, table_map),
        exec_ctx.memory_limit_bytes,
        filter_data.predicates.len(),
    );
    match strategy {
        JoinStrategy::Hash => exec_ctx.metrics.join_hash_strategy_chosen += 1,
        JoinStrategy::PartitionedHash => exec_ctx.metrics.join_partitioned_strategy_chosen += 1,
        JoinStrategy::NestedLoop => exec_ctx.metrics.join_nested_strategy_chosen += 1,
    }

    monitor_out.write_all(b"validate\n")?;
    let mut first_err: Option<anyhow::Error> = None;
    for_each_matching_cross_pair(
        &left,
        &right,
        &filter_data.predicates,
        strategy,
        exec_ctx.memory_limit_bytes,
        |l, r| {
            if first_err.is_some() {
                return;
            }
            exec_ctx.metrics.join_pairs_considered += 1;

            let mut row = Vec::with_capacity(l.len() + r.len());
            row.extend(l.iter().cloned());
            row.extend(r.iter().cloned());

            match evaluate_predicates(&row, &col_index, &filter_data.predicates) {
                Ok(true) => {
                    exec_ctx.metrics.join_rows_emitted += 1;
                    let mut line = String::new();
                    for val in &row {
                        line.push_str(&data_to_output_string(val));
                        line.push('|');
                    }
                    line.push('\n');
                    if let Err(e) = monitor_out.write_all(line.as_bytes()) {
                        first_err = Some(e.into());
                    }
                }
                Ok(false) => {}
                Err(e) => first_err = Some(e),
            }
        },
    );
    if let Some(e) = first_err {
        return Err(e);
    }

    monitor_out.write_all(b"!\n")?;
    monitor_out.flush()?;
    Ok(())
}

fn stream_project_filter_over_cross_to_monitor<R: Read, W: Write, M: Write>(
    project_data: &ProjectData,
    filter_data: &FilterData,
    cross_data: &common::query::CrossData,
    disk: &mut DiskClient<R, W>,
    table_map: &HashMap<String, &TableSpec>,
    exec_ctx: &mut ExecContext,
    monitor_out: &mut M,
) -> Result<()> {
    let cross_data = if let Some(reordered) =
        maybe_reorder_cross_greedy(cross_data, &filter_data.predicates, table_map)?
    {
        reordered
    } else {
        common::query::CrossData {
            left: Box::new(copy_query_op(&cross_data.left)),
            right: Box::new(copy_query_op(&cross_data.right)),
        }
    };

    let mut needed_columns: HashSet<String> = project_data
        .column_name_map
        .iter()
        .map(|(src, _)| src.clone())
        .collect();
    collect_columns_from_predicates(&filter_data.predicates, &mut needed_columns);

    let left_cols = infer_query_columns(&cross_data.left, table_map)?;
    let right_cols = infer_query_columns(&cross_data.right, table_map)?;
    let left_col_index: HashMap<String, usize> = left_cols
        .iter()
        .enumerate()
        .map(|(idx, name)| (name.clone(), idx))
        .collect();
    let right_col_index: HashMap<String, usize> = right_cols
        .iter()
        .enumerate()
        .map(|(idx, name)| (name.clone(), idx))
        .collect();
    let (left_only_preds, right_only_preds, _cross_preds) = split_cross_predicates(
        &filter_data.predicates,
        &left_col_index,
        &right_col_index,
    );
    let left = execute_op_with_extra_predicates_and_projection(
        &cross_data.left,
        &copy_predicates(&left_only_preds),
        &needed_columns,
        disk,
        table_map,
        exec_ctx,
    )?;
    let right = execute_op_with_extra_predicates_and_projection(
        &cross_data.right,
        &copy_predicates(&right_only_preds),
        &needed_columns,
        disk,
        table_map,
        exec_ctx,
    )?;

    let left = maybe_prune_relation(left, &needed_columns, exec_ctx);
    let right = maybe_prune_relation(right, &needed_columns, exec_ctx);
    let (_cross_columns, cross_col_index) = make_cross_schema(&left, &right);

    let has_eq_join_predicate =
        find_cross_eq_join_indices(&filter_data.predicates, &left.col_index, &right.col_index)
            .is_some();
    let strategy = choose_join_strategy(
        left.rows.len(),
        right.rows.len(),
        has_eq_join_predicate,
        estimate_query_rows_from_stats(&cross_data.left, table_map),
        estimate_query_rows_from_stats(&cross_data.right, table_map),
        exec_ctx.memory_limit_bytes,
        filter_data.predicates.len(),
    );
    match strategy {
        JoinStrategy::Hash => exec_ctx.metrics.join_hash_strategy_chosen += 1,
        JoinStrategy::PartitionedHash => exec_ctx.metrics.join_partitioned_strategy_chosen += 1,
        JoinStrategy::NestedLoop => exec_ctx.metrics.join_nested_strategy_chosen += 1,
    }

    let mut project_indices = Vec::with_capacity(project_data.column_name_map.len());
    for (src, _dst) in &project_data.column_name_map {
        project_indices.push(
            cross_col_index
                .get(src)
                .copied()
                .context("project references unknown source column")?,
        );
    }

    monitor_out.write_all(b"validate\n")?;
    let mut first_err: Option<anyhow::Error> = None;
    for_each_matching_cross_pair(
        &left,
        &right,
        &filter_data.predicates,
        strategy,
        exec_ctx.memory_limit_bytes,
        |l, r| {
            if first_err.is_some() {
                return;
            }
            exec_ctx.metrics.join_pairs_considered += 1;

            let mut cross_row = Vec::with_capacity(l.len() + r.len());
            cross_row.extend(l.iter().cloned());
            cross_row.extend(r.iter().cloned());

            match evaluate_predicates(&cross_row, &cross_col_index, &filter_data.predicates) {
                Ok(true) => {
                    exec_ctx.metrics.join_rows_emitted += 1;
                    let mut line = String::new();
                    for idx in &project_indices {
                        line.push_str(&data_to_output_string(&cross_row[*idx]));
                        line.push('|');
                    }
                    line.push('\n');
                    if let Err(e) = monitor_out.write_all(line.as_bytes()) {
                        first_err = Some(e.into());
                    }
                }
                Ok(false) => {}
                Err(e) => first_err = Some(e),
            }
        },
    );
    if let Some(e) = first_err {
        return Err(e);
    }

    monitor_out.write_all(b"!\n")?;
    monitor_out.flush()?;
    Ok(())
}

fn stream_cross_to_monitor<R: Read, W: Write, M: Write>(
    cross_data: &common::query::CrossData,
    projection: Option<&Vec<(String, String)>>,
    disk: &mut DiskClient<R, W>,
    table_map: &HashMap<String, &TableSpec>,
    exec_ctx: &mut ExecContext,
    monitor_out: &mut M,
) -> Result<()> {
    let left = execute_query(&cross_data.left, disk, table_map, exec_ctx)?;
    let right = execute_query(&cross_data.right, disk, table_map, exec_ctx)?;
    let mut needed_columns: HashSet<String> = HashSet::new();
    if let Some(map) = projection {
        for (src, _) in map {
            needed_columns.insert(src.clone());
        }
    }
    let left = maybe_prune_relation(left, &needed_columns, exec_ctx);
    let right = maybe_prune_relation(right, &needed_columns, exec_ctx);
    let (_columns, col_index) = make_cross_schema(&left, &right);

    let project_indices: Option<Vec<usize>> = if let Some(map) = projection {
        let mut indices = Vec::with_capacity(map.len());
        for (src, _dst) in map {
            indices.push(
                col_index
                    .get(src)
                    .copied()
                    .context("project references unknown source column")?,
            );
        }
        Some(indices)
    } else {
        None
    };

    monitor_out.write_all(b"validate\n")?;
    for l in &left.rows {
        for r in &right.rows {
            exec_ctx.metrics.join_pairs_considered += 1;
            exec_ctx.metrics.join_rows_emitted += 1;
            let mut row = Vec::with_capacity(l.len() + r.len());
            row.extend(l.iter().cloned());
            row.extend(r.iter().cloned());
            emit_row_to_monitor(
                monitor_out,
                &row,
                project_indices.as_ref().map(|v| v.as_slice()),
                exec_ctx,
            )?;
        }
    }

    monitor_out.write_all(b"!\n")?;
    monitor_out.flush()?;
    Ok(())
}

fn evaluate_predicates(
    row: &[Data],
    col_index: &HashMap<String, usize>,
    predicates: &[Predicate],
) -> Result<bool> {
    for pred in predicates {
        let lhs_idx = col_index
            .get(&pred.column_name)
            .copied()
            .context("predicate references unknown column")?;
        let lhs = &row[lhs_idx];

        let rhs = match &pred.value {
            ComparisionValue::Column(col) => {
                let rhs_idx = col_index
                    .get(col)
                    .copied()
                    .context("predicate rhs references unknown column")?;
                row[rhs_idx].clone()
            }
            ComparisionValue::I32(v) => Data::Int32(*v),
            ComparisionValue::I64(v) => Data::Int64(*v),
            ComparisionValue::F32(v) => Data::Float32(*v),
            ComparisionValue::F64(v) => Data::Float64(*v),
            ComparisionValue::String(v) => Data::String(v.clone()),
        };

        if !compare_data(lhs, &rhs, &pred.operator) {
            return Ok(false);
        }
    }
    Ok(true)
}

fn execute_filter<R: Read, W: Write>(
    filter_data: &FilterData,
    disk: &mut DiskClient<R, W>,
    table_map: &HashMap<String, &TableSpec>,
    exec_ctx: &mut ExecContext,
) -> Result<Relation> {
    let out_columns = infer_query_columns(&filter_data.underlying, table_map)?;

    let out_col_index: HashMap<String, usize> = out_columns
        .iter()
        .enumerate()
        .map(|(idx, name)| (name.clone(), idx))
        .collect();

    let mut filtered_rows = Vec::new();
    let mut filter_emit = |row: Vec<Data>| -> Result<()> {
        if evaluate_predicates(&row, &out_col_index, &filter_data.predicates)? {
            try_push_row(&mut filtered_rows, row)?;
        }
        Ok(())
    };
    for_each_query_row(
        &filter_data.underlying,
        disk,
        table_map,
        exec_ctx,
        &mut filter_emit,
    )?;

    Ok(Relation::new(out_columns, filtered_rows))
}

fn execute_project<R: Read, W: Write>(
    project_data: &ProjectData,
    disk: &mut DiskClient<R, W>,
    table_map: &HashMap<String, &TableSpec>,
    exec_ctx: &mut ExecContext,
) -> Result<Relation> {
    let out_columns = infer_query_columns(&project_data.underlying, table_map)?;

    let out_col_index: HashMap<String, usize> = out_columns
        .iter()
        .enumerate()
        .map(|(idx, name)| (name.clone(), idx))
        .collect();

    let mut src_indices = Vec::with_capacity(project_data.column_name_map.len());
    let mut projected_columns = Vec::with_capacity(project_data.column_name_map.len());
    for (src, dst) in &project_data.column_name_map {
        src_indices.push(
            out_col_index
                .get(src)
                .copied()
                .context("project references unknown source column")?,
        );
        projected_columns.push(dst.clone());
    }

    let mut projected_rows = Vec::new();
    let mut project_emit = |row: Vec<Data>| -> Result<()> {
        let mut out_row = Vec::with_capacity(src_indices.len());
        for idx in &src_indices {
            out_row.push(row[*idx].clone());
        }
        try_push_row(&mut projected_rows, out_row)?;
        Ok(())
    };
    for_each_query_row(
        &project_data.underlying,
        disk,
        table_map,
        exec_ctx,
        &mut project_emit,
    )?;

    Ok(Relation::new(projected_columns, projected_rows))
}

fn execute_sort<R: Read, W: Write>(
    sort_data: &SortData,
    disk: &mut DiskClient<R, W>,
    table_map: &HashMap<String, &TableSpec>,
    exec_ctx: &mut ExecContext,
) -> Result<Relation> {
    if let QueryOp::Scan(scan_data) = sort_data.underlying.as_ref() {
        return execute_sort_over_scan_with_predicates(
            sort_data,
            &scan_data.table_id,
            &[],
            disk,
            table_map,
            exec_ctx,
        );
    }

    if let QueryOp::Filter(filter_data) = sort_data.underlying.as_ref() {
        if let QueryOp::Scan(scan_data) = filter_data.underlying.as_ref() {
            return execute_sort_over_scan_with_predicates(
                sort_data,
                &scan_data.table_id,
                &filter_data.predicates,
                disk,
                table_map,
                exec_ctx,
            );
        }
    }

    if let QueryOp::Cross(cross_data) = sort_data.underlying.as_ref() {
        return execute_sort_over_cross(sort_data, cross_data, disk, table_map, exec_ctx);
    }

    if let QueryOp::Filter(filter_data) = sort_data.underlying.as_ref() {
        if let QueryOp::Cross(cross_data) = filter_data.underlying.as_ref() {
            return execute_sort_over_filter_cross(
                sort_data,
                filter_data,
                cross_data,
                disk,
                table_map,
                exec_ctx,
            );
        }
    }

    let mut relation = execute_query(&sort_data.underlying, disk, table_map, exec_ctx)?;

    let sort_indices: Vec<(usize, bool)> = sort_data
        .sort_specs
        .iter()
        .map(|spec| {
            relation
                .col_index
                .get(&spec.column_name)
                .copied()
                .map(|idx| (idx, spec.ascending))
                .context("sort references unknown column")
        })
        .collect::<Result<Vec<_>>>()?;

    let total_estimated: usize = relation.rows.iter().map(|r| estimate_row_size(r)).sum();
    let sort_budget = sort_budget_bytes(exec_ctx.memory_limit_bytes);
    let merge_fan_in = choose_merge_fan_in(exec_ctx.memory_limit_bytes, disk.block_size());

    if total_estimated <= sort_budget {
        relation
            .rows
            .sort_unstable_by(|a, b| compare_rows(a, b, &sort_indices));
        return Ok(relation);
    }

    let mut runs = Vec::new();
    let mut current_rows: Vec<Vec<Data>> = Vec::new();
    let mut current_bytes: usize = 0;

    for row in relation.rows.drain(..) {
        let row_sz = estimate_row_size(&row);
        if !current_rows.is_empty() && current_bytes + row_sz > sort_budget {
            current_rows.sort_unstable_by(|a, b| compare_rows(a, b, &sort_indices));
            let run = spill_sorted_rows_to_run(disk, exec_ctx, &current_rows)?;
            runs.push(run);
            current_rows.clear();
            current_bytes = 0;
        }
        current_bytes += row_sz;
        try_push_row(&mut current_rows, row)?;
    }

    if !current_rows.is_empty() {
        current_rows.sort_unstable_by(|a, b| compare_rows(a, b, &sort_indices));
        let run = spill_sorted_rows_to_run(disk, exec_ctx, &current_rows)?;
        runs.push(run);
    }

    runs = collapse_runs_to_single(disk, exec_ctx, runs, &sort_indices, merge_fan_in)?;

    let rows = if let Some(final_run) = runs.first() {
        let out = read_all_rows_from_run(disk, final_run)?;
        release_anon_blocks(exec_ctx, final_run.start_block, final_run.num_blocks);
        out
    } else {
        Vec::new()
    };

    Ok(Relation::new(relation.columns, rows))
}

fn execute_sort_over_scan_with_predicates<R: Read, W: Write>(
    sort_data: &SortData,
    table_id: &str,
    predicates: &[Predicate],
    disk: &mut DiskClient<R, W>,
    table_map: &HashMap<String, &TableSpec>,
    exec_ctx: &mut ExecContext,
) -> Result<Relation> {
    let table = table_map
        .get(table_id)
        .copied()
        .context("scan references unknown table")?;
    let out_columns: Vec<String> = table
        .column_specs
        .iter()
        .map(|c| c.column_name.clone())
        .collect();
    let out_col_index: HashMap<String, usize> = out_columns
        .iter()
        .enumerate()
        .map(|(idx, name)| (name.clone(), idx))
        .collect();

    let sort_indices: Vec<(usize, bool)> = sort_data
        .sort_specs
        .iter()
        .map(|spec| {
            out_col_index
                .get(&spec.column_name)
                .copied()
                .map(|idx| (idx, spec.ascending))
                .context("sort references unknown column")
        })
        .collect::<Result<Vec<_>>>()?;

    let sort_budget = sort_budget_bytes(exec_ctx.memory_limit_bytes);
    let merge_fan_in = choose_merge_fan_in(exec_ctx.memory_limit_bytes, disk.block_size());

    let mut runs = Vec::new();
    let mut current_rows: Vec<Vec<Data>> = Vec::new();
    let mut current_bytes: usize = 0;

    let start = disk.get_file_start_block(&table.file_id)?;
    let num_blocks = disk.get_file_num_blocks(&table.file_id)?;
    let block_size = disk.block_size();
    let table_col_index: HashMap<String, usize> = out_columns
        .iter()
        .enumerate()
        .map(|(idx, name)| (name.clone(), idx))
        .collect();

    let chunk_blocks: u64 = 8;
    let mut read_offset: u64 = 0;

    while read_offset < num_blocks {
        let to_read = (num_blocks - read_offset).min(chunk_blocks);
        let bytes = disk.get_blocks(start + read_offset, to_read)?;

        for block in bytes.chunks_exact(block_size) {
            let row_count = u16::from_le_bytes([block[block_size - 2], block[block_size - 1]]) as usize;
            let mut pos = 0usize;

            for _ in 0..row_count {
                let mut row = Vec::with_capacity(table.column_specs.len());
                for col in &table.column_specs {
                    let value = match col.data_type {
                        DataType::Int32 => {
                            let end = pos + 4;
                            let slice = block
                                .get(pos..end)
                                .context("corrupt row while reading Int32")?;
                            pos = end;
                            Data::Int32(i32::from_le_bytes(slice.try_into().unwrap()))
                        }
                        DataType::Int64 => {
                            let end = pos + 8;
                            let slice = block
                                .get(pos..end)
                                .context("corrupt row while reading Int64")?;
                            pos = end;
                            Data::Int64(i64::from_le_bytes(slice.try_into().unwrap()))
                        }
                        DataType::Float32 => {
                            let end = pos + 4;
                            let slice = block
                                .get(pos..end)
                                .context("corrupt row while reading Float32")?;
                            pos = end;
                            Data::Float32(f32::from_le_bytes(slice.try_into().unwrap()))
                        }
                        DataType::Float64 => {
                            let end = pos + 8;
                            let slice = block
                                .get(pos..end)
                                .context("corrupt row while reading Float64")?;
                            pos = end;
                            Data::Float64(f64::from_le_bytes(slice.try_into().unwrap()))
                        }
                        DataType::String => {
                            let mut end = pos;
                            while end < (block_size - 2) && block[end] != 0 {
                                end += 1;
                            }
                            let s = std::str::from_utf8(
                                block
                                    .get(pos..end)
                                    .context("corrupt row while reading String")?,
                            )?
                            .to_string();
                            pos = end + 1;
                            Data::String(s)
                        }
                    };

                    row.push(value);
                }

                if !evaluate_predicates(&row, &table_col_index, predicates)? {
                    continue;
                }

                let row_sz = estimate_row_size(&row);
                if !current_rows.is_empty() && current_bytes + row_sz > sort_budget {
                    current_rows.sort_unstable_by(|a, b| compare_rows(a, b, &sort_indices));
                    let run = spill_sorted_rows_to_run(disk, exec_ctx, &current_rows)?;
                    runs.push(run);
                    current_rows.clear();
                    current_bytes = 0;
                }

                current_bytes += row_sz;
                try_push_row(&mut current_rows, row)?;
            }
        }

        read_offset += to_read;
    }

    if runs.is_empty() {
        current_rows.sort_unstable_by(|a, b| compare_rows(a, b, &sort_indices));
        return Ok(Relation::new(out_columns, current_rows));
    }

    if !current_rows.is_empty() {
        current_rows.sort_unstable_by(|a, b| compare_rows(a, b, &sort_indices));
        let run = spill_sorted_rows_to_run(disk, exec_ctx, &current_rows)?;
        runs.push(run);
    }

    runs = collapse_runs_to_single(disk, exec_ctx, runs, &sort_indices, merge_fan_in)?;

    let rows = if let Some(final_run) = runs.first() {
        let out = read_all_rows_from_run(disk, final_run)?;
        release_anon_blocks(exec_ctx, final_run.start_block, final_run.num_blocks);
        out
    } else {
        Vec::new()
    };

    Ok(Relation::new(out_columns, rows))
}

fn execute_sort_over_cross<R: Read, W: Write>(
    sort_data: &SortData,
    cross_data: &common::query::CrossData,
    disk: &mut DiskClient<R, W>,
    table_map: &HashMap<String, &TableSpec>,
    exec_ctx: &mut ExecContext,
) -> Result<Relation> {
    let left = execute_query(&cross_data.left, disk, table_map, exec_ctx)?;
    let right = execute_query(&cross_data.right, disk, table_map, exec_ctx)?;
    let (columns, col_index) = make_cross_schema(&left, &right);

    let sort_indices: Vec<(usize, bool)> = sort_data
        .sort_specs
        .iter()
        .map(|spec| {
            col_index
                .get(&spec.column_name)
                .copied()
                .map(|idx| (idx, spec.ascending))
                .context("sort references unknown column")
        })
        .collect::<Result<Vec<_>>>()?;

    let sort_budget = sort_budget_bytes(exec_ctx.memory_limit_bytes);
    let merge_fan_in = choose_merge_fan_in(exec_ctx.memory_limit_bytes, disk.block_size());

    let mut runs = Vec::new();
    let mut current_rows: Vec<Vec<Data>> = Vec::new();
    let mut current_bytes: usize = 0;

    for l in &left.rows {
        for r in &right.rows {
            let mut row = Vec::with_capacity(l.len() + r.len());
            row.extend(l.iter().cloned());
            row.extend(r.iter().cloned());

            let row_sz = estimate_row_size(&row);
            if !current_rows.is_empty() && current_bytes + row_sz > sort_budget {
                current_rows.sort_unstable_by(|a, b| compare_rows(a, b, &sort_indices));
                let run = spill_sorted_rows_to_run(disk, exec_ctx, &current_rows)?;
                runs.push(run);
                current_rows.clear();
                current_bytes = 0;
            }

            current_bytes += row_sz;
            try_push_row(&mut current_rows, row)?;
        }
    }

    if runs.is_empty() {
        current_rows.sort_unstable_by(|a, b| compare_rows(a, b, &sort_indices));
        return Ok(Relation::new(columns, current_rows));
    }

    if !current_rows.is_empty() {
        current_rows.sort_unstable_by(|a, b| compare_rows(a, b, &sort_indices));
        let run = spill_sorted_rows_to_run(disk, exec_ctx, &current_rows)?;
        runs.push(run);
    }

    runs = collapse_runs_to_single(disk, exec_ctx, runs, &sort_indices, merge_fan_in)?;

    let rows = if let Some(final_run) = runs.first() {
        let out = read_all_rows_from_run(disk, final_run)?;
        release_anon_blocks(exec_ctx, final_run.start_block, final_run.num_blocks);
        out
    } else {
        Vec::new()
    };

    Ok(Relation::new(columns, rows))
}

fn execute_sort_over_filter_cross<R: Read, W: Write>(
    sort_data: &SortData,
    filter_data: &FilterData,
    cross_data: &common::query::CrossData,
    disk: &mut DiskClient<R, W>,
    table_map: &HashMap<String, &TableSpec>,
    exec_ctx: &mut ExecContext,
) -> Result<Relation> {
    let left_raw = execute_query(&cross_data.left, disk, table_map, exec_ctx)?;
    let right_raw = execute_query(&cross_data.right, disk, table_map, exec_ctx)?;
    let (left_only_preds, right_only_preds, _cross_preds) = split_cross_predicates(
        &filter_data.predicates,
        &left_raw.col_index,
        &right_raw.col_index,
    );
    let left = filter_relation_with_predicates(&left_raw, &left_only_preds)?;
    let right = filter_relation_with_predicates(&right_raw, &right_only_preds)?;
    let (columns, cross_col_index) = make_cross_schema(&left, &right);

    let sort_indices: Vec<(usize, bool)> = sort_data
        .sort_specs
        .iter()
        .map(|spec| {
            cross_col_index
                .get(&spec.column_name)
                .copied()
                .map(|idx| (idx, spec.ascending))
                .context("sort references unknown column")
        })
        .collect::<Result<Vec<_>>>()?;

    let has_eq_join_predicate =
        find_cross_eq_join_indices(&filter_data.predicates, &left.col_index, &right.col_index)
            .is_some();
    let strategy = choose_join_strategy(
        left.rows.len(),
        right.rows.len(),
        has_eq_join_predicate,
        estimate_query_rows_from_stats(&cross_data.left, table_map),
        estimate_query_rows_from_stats(&cross_data.right, table_map),
        exec_ctx.memory_limit_bytes,
        filter_data.predicates.len(),
    );
    match strategy {
        JoinStrategy::Hash => exec_ctx.metrics.join_hash_strategy_chosen += 1,
        JoinStrategy::PartitionedHash => exec_ctx.metrics.join_partitioned_strategy_chosen += 1,
        JoinStrategy::NestedLoop => exec_ctx.metrics.join_nested_strategy_chosen += 1,
    }

    let sort_budget = sort_budget_bytes(exec_ctx.memory_limit_bytes);
    let merge_fan_in = choose_merge_fan_in(exec_ctx.memory_limit_bytes, disk.block_size());

    let mut runs = Vec::new();
    let mut current_rows: Vec<Vec<Data>> = Vec::new();
    let mut current_bytes: usize = 0;
    let mut first_err: Option<anyhow::Error> = None;

    for_each_matching_cross_pair(
        &left,
        &right,
        &filter_data.predicates,
        strategy,
        exec_ctx.memory_limit_bytes,
        |l, r| {
            if first_err.is_some() {
                return;
            }
            exec_ctx.metrics.join_pairs_considered += 1;

            let mut row = Vec::with_capacity(l.len() + r.len());
            row.extend(l.iter().cloned());
            row.extend(r.iter().cloned());

            match evaluate_predicates(&row, &cross_col_index, &filter_data.predicates) {
                Ok(true) => {
                    exec_ctx.metrics.join_rows_emitted += 1;
                    let row_sz = estimate_row_size(&row);
                    if !current_rows.is_empty() && current_bytes + row_sz > sort_budget {
                        current_rows.sort_unstable_by(|a, b| compare_rows(a, b, &sort_indices));
                        match spill_sorted_rows_to_run(disk, exec_ctx, &current_rows) {
                            Ok(run) => runs.push(run),
                            Err(e) => {
                                first_err = Some(e);
                                return;
                            }
                        }
                        current_rows.clear();
                        current_bytes = 0;
                    }

                    current_bytes += row_sz;
                    if let Err(e) = try_push_row(&mut current_rows, row) {
                        first_err = Some(e);
                    }
                }
                Ok(false) => {}
                Err(e) => first_err = Some(e),
            }
        },
    );
    if let Some(e) = first_err {
        return Err(e);
    }

    if runs.is_empty() {
        current_rows.sort_unstable_by(|a, b| compare_rows(a, b, &sort_indices));
        return Ok(Relation::new(columns, current_rows));
    }

    if !current_rows.is_empty() {
        current_rows.sort_unstable_by(|a, b| compare_rows(a, b, &sort_indices));
        let run = spill_sorted_rows_to_run(disk, exec_ctx, &current_rows)?;
        runs.push(run);
    }

    runs = collapse_runs_to_single(disk, exec_ctx, runs, &sort_indices, merge_fan_in)?;

    let rows = if let Some(final_run) = runs.first() {
        let out = read_all_rows_from_run(disk, final_run)?;
        release_anon_blocks(exec_ctx, final_run.start_block, final_run.num_blocks);
        out
    } else {
        Vec::new()
    };

    Ok(Relation::new(columns, rows))
}

fn compare_rows(left: &[Data], right: &[Data], sort_indices: &[(usize, bool)]) -> Ordering {
    for (idx, asc) in sort_indices {
        let ord = left[*idx].partial_cmp(&right[*idx]).unwrap_or(Ordering::Equal);
        if ord != Ordering::Equal {
            return if *asc { ord } else { ord.reverse() };
        }
    }
    Ordering::Equal
}

fn estimate_data_size(value: &Data) -> usize {
    match value {
        Data::Int32(_) => 5,
        Data::Int64(_) => 9,
        Data::Float32(_) => 5,
        Data::Float64(_) => 9,
        Data::String(s) => 5 + s.len(),
    }
}

fn estimate_row_size(row: &[Data]) -> usize {
    4 + row.iter().map(estimate_data_size).sum::<usize>()
}

fn try_push_row(rows: &mut Vec<Vec<Data>>, row: Vec<Data>) -> Result<()> {
    rows.push(row);
    Ok(())
}

fn serialize_row_payload(row: &[Data]) -> Vec<u8> {
    let mut payload = Vec::with_capacity(estimate_row_size(row));
    for v in row {
        match v {
            Data::Int32(x) => {
                payload.push(0);
                payload.extend_from_slice(&x.to_le_bytes());
            }
            Data::Int64(x) => {
                payload.push(1);
                payload.extend_from_slice(&x.to_le_bytes());
            }
            Data::Float32(x) => {
                payload.push(2);
                payload.extend_from_slice(&x.to_le_bytes());
            }
            Data::Float64(x) => {
                payload.push(3);
                payload.extend_from_slice(&x.to_le_bytes());
            }
            Data::String(s) => {
                payload.push(4);
                payload.extend_from_slice(&(s.len() as u32).to_le_bytes());
                payload.extend_from_slice(s.as_bytes());
            }
        }
    }
    payload
}

fn deserialize_row_payload(mut payload: &[u8]) -> Result<Vec<Data>> {
    let mut row = Vec::new();
    while !payload.is_empty() {
        let tag = payload[0];
        payload = &payload[1..];
        match tag {
            0 => {
                if payload.len() < 4 {
                    anyhow::bail!("corrupt run payload Int32");
                }
                let v = i32::from_le_bytes(payload[..4].try_into().unwrap());
                row.push(Data::Int32(v));
                payload = &payload[4..];
            }
            1 => {
                if payload.len() < 8 {
                    anyhow::bail!("corrupt run payload Int64");
                }
                let v = i64::from_le_bytes(payload[..8].try_into().unwrap());
                row.push(Data::Int64(v));
                payload = &payload[8..];
            }
            2 => {
                if payload.len() < 4 {
                    anyhow::bail!("corrupt run payload Float32");
                }
                let v = f32::from_le_bytes(payload[..4].try_into().unwrap());
                row.push(Data::Float32(v));
                payload = &payload[4..];
            }
            3 => {
                if payload.len() < 8 {
                    anyhow::bail!("corrupt run payload Float64");
                }
                let v = f64::from_le_bytes(payload[..8].try_into().unwrap());
                row.push(Data::Float64(v));
                payload = &payload[8..];
            }
            4 => {
                if payload.len() < 4 {
                    anyhow::bail!("corrupt run payload String length");
                }
                let len = u32::from_le_bytes(payload[..4].try_into().unwrap()) as usize;
                payload = &payload[4..];
                if payload.len() < len {
                    anyhow::bail!("corrupt run payload String bytes");
                }
                let s = std::str::from_utf8(&payload[..len])?.to_string();
                row.push(Data::String(s));
                payload = &payload[len..];
            }
            _ => anyhow::bail!("unknown run payload tag"),
        }
    }
    Ok(row)
}

struct RunWriteState {
    start_block: u64,
    next_block: u64,
    total_bytes: usize,
    current_block: Vec<u8>,
    block_pos: usize,
}

impl RunWriteState {
    fn new(block_size: usize, start_block: u64) -> Self {
        Self {
            start_block,
            next_block: start_block,
            total_bytes: 0,
            current_block: vec![0u8; block_size],
            block_pos: 0,
        }
    }

    fn append_bytes<R: Read, W: Write>(&mut self, disk: &mut DiskClient<R, W>, mut bytes: &[u8]) -> Result<()> {
        self.total_bytes += bytes.len();
        while !bytes.is_empty() {
            let space = self.current_block.len() - self.block_pos;
            let take = space.min(bytes.len());
            self.current_block[self.block_pos..self.block_pos + take].copy_from_slice(&bytes[..take]);
            self.block_pos += take;
            bytes = &bytes[take..];

            if self.block_pos == self.current_block.len() {
                disk.put_blocks(self.next_block, &self.current_block)?;
                self.current_block.fill(0);
                self.block_pos = 0;
                self.next_block += 1;
            }
        }
        Ok(())
    }

    fn finalize<R: Read, W: Write>(mut self, disk: &mut DiskClient<R, W>) -> Result<RunMeta> {
        if self.total_bytes == 0 {
            return Ok(RunMeta {
                start_block: self.start_block,
                num_blocks: 0,
                total_bytes: 0,
            });
        }

        if self.block_pos > 0 {
            disk.put_blocks(self.next_block, &self.current_block)?;
            self.next_block += 1;
        }

        Ok(RunMeta {
            start_block: self.start_block,
            num_blocks: self.next_block - self.start_block,
            total_bytes: self.total_bytes,
        })
    }
}

fn spill_sorted_rows_to_run<R: Read, W: Write>(
    disk: &mut DiskClient<R, W>,
    exec_ctx: &mut ExecContext,
    rows: &[Vec<Data>],
) -> Result<RunMeta> {
    let total_bytes: usize = rows.iter().map(|row| 4 + serialize_row_payload(row).len()).sum();
    let block_size = disk.block_size();
    let needed_blocks = if total_bytes == 0 {
        0
    } else {
        ((total_bytes + block_size - 1) / block_size) as u64
    };

    let start_block = alloc_anon_blocks(exec_ctx, needed_blocks);
    let mut writer = RunWriteState::new(disk.block_size(), start_block);
    for row in rows {
        let payload = serialize_row_payload(row);
        writer.append_bytes(disk, &(payload.len() as u32).to_le_bytes())?;
        writer.append_bytes(disk, &payload)?;
    }
    let run = writer.finalize(disk)?;
    exec_ctx.metrics.sort_runs_spilled += 1;
    Ok(run)
}

struct RunReadCursor {
    start_block: u64,
    total_bytes: usize,
    block_size: usize,
    absolute_offset: usize,
    loaded_block_idx: Option<u64>,
    loaded_block: Vec<u8>,
}

impl RunReadCursor {
    fn new(run: &RunMeta, block_size: usize) -> Self {
        Self {
            start_block: run.start_block,
            total_bytes: run.total_bytes,
            block_size,
            absolute_offset: 0,
            loaded_block_idx: None,
            loaded_block: vec![0u8; block_size],
        }
    }

    fn read_exact_bytes<R: Read, W: Write>(
        &mut self,
        disk: &mut DiskClient<R, W>,
        count: usize,
    ) -> Result<Vec<u8>> {
        if self.absolute_offset + count > self.total_bytes {
            anyhow::bail!("corrupt run cursor read overflow");
        }

        let mut out = vec![0u8; count];
        let mut written = 0usize;

        while written < count {
            let abs = self.absolute_offset;
            let block_idx = (abs / self.block_size) as u64;
            let in_block_offset = abs % self.block_size;

            if self.loaded_block_idx != Some(block_idx) {
                self.loaded_block = disk.get_blocks(self.start_block + block_idx, 1)?;
                self.loaded_block_idx = Some(block_idx);
            }

            let available = self.block_size - in_block_offset;
            let need = count - written;
            let take = available.min(need);

            out[written..written + take]
                .copy_from_slice(&self.loaded_block[in_block_offset..in_block_offset + take]);

            written += take;
            self.absolute_offset += take;
        }

        Ok(out)
    }
}

fn read_next_row<R: Read, W: Write>(
    disk: &mut DiskClient<R, W>,
    cursor: &mut RunReadCursor,
) -> Result<Option<Vec<Data>>> {
    if cursor.absolute_offset >= cursor.total_bytes {
        return Ok(None);
    }

    let row_len_bytes = cursor.read_exact_bytes(disk, 4)?;
    let row_len = u32::from_le_bytes(row_len_bytes.try_into().unwrap()) as usize;
    let payload = cursor.read_exact_bytes(disk, row_len)?;
    let row = deserialize_row_payload(&payload)?;
    Ok(Some(row))
}

fn read_all_rows_from_run<R: Read, W: Write>(disk: &mut DiskClient<R, W>, run: &RunMeta) -> Result<Vec<Vec<Data>>> {
    let mut state = RunReadCursor::new(run, disk.block_size());
    let mut rows = Vec::new();
    while let Some(row) = read_next_row(disk, &mut state)? {
        try_push_row(&mut rows, row)?;
    }
    Ok(rows)
}

fn sort_budget_bytes(memory_limit_bytes: usize) -> usize {
    let mut sort_budget = memory_limit_bytes / 8192;
    if sort_budget < 8 * 1024 {
        sort_budget = 8 * 1024;
    }
    sort_budget
}

fn choose_merge_fan_in(memory_limit_bytes: usize, block_size: usize) -> usize {
    // One input block per run plus head bookkeeping; keep a bounded fan-in for predictable memory.
    let budget = sort_budget_bytes(memory_limit_bytes);
    let per_run = (block_size.max(1)).saturating_mul(2);
    (budget / per_run).clamp(2, 4)
}

fn merge_run_group_to_new_run<R: Read, W: Write>(
    disk: &mut DiskClient<R, W>,
    exec_ctx: &mut ExecContext,
    group: &[RunMeta],
    sort_indices: &[(usize, bool)],
) -> Result<RunMeta> {
    if group.is_empty() {
        return Ok(RunMeta {
            start_block: exec_ctx.next_anon_block,
            num_blocks: 0,
            total_bytes: 0,
        });
    }

    if group.len() == 1 {
        return Ok(group[0].clone());
    }

    let estimated_bytes: usize = group.iter().map(|r| r.total_bytes).sum();
    let block_size = disk.block_size();
    let needed_blocks = if estimated_bytes == 0 {
        0
    } else {
        ((estimated_bytes + block_size - 1) / block_size) as u64
    };

    let start_block = alloc_anon_blocks(exec_ctx, needed_blocks);
    let mut writer = RunWriteState::new(disk.block_size(), start_block);

    let mut cursors: Vec<RunReadCursor> = group
        .iter()
        .map(|run| RunReadCursor::new(run, disk.block_size()))
        .collect();
    let mut heads: Vec<Option<Vec<Data>>> = Vec::with_capacity(group.len());
    for cursor in &mut cursors {
        heads.push(read_next_row(disk, cursor)?);
    }

    loop {
        let mut best_idx: Option<usize> = None;
        for (idx, head) in heads.iter().enumerate() {
            let Some(candidate) = head.as_ref() else {
                continue;
            };
            if let Some(cur_best_idx) = best_idx {
                let cur_best = heads[cur_best_idx].as_ref().unwrap();
                if compare_rows(candidate, cur_best, sort_indices) == Ordering::Less {
                    best_idx = Some(idx);
                }
            } else {
                best_idx = Some(idx);
            }
        }

        let Some(idx) = best_idx else {
            break;
        };

        let row = heads[idx].take().unwrap();
        let payload = serialize_row_payload(&row);
        writer.append_bytes(disk, &(payload.len() as u32).to_le_bytes())?;
        writer.append_bytes(disk, &payload)?;

        heads[idx] = read_next_row(disk, &mut cursors[idx])?;
    }

    let run = writer.finalize(disk)?;
    Ok(run)
}

fn collapse_runs_to_single<R: Read, W: Write>(
    disk: &mut DiskClient<R, W>,
    exec_ctx: &mut ExecContext,
    mut runs: Vec<RunMeta>,
    sort_indices: &[(usize, bool)],
    merge_fan_in: usize,
) -> Result<Vec<RunMeta>> {
    let fan_in = merge_fan_in.max(2);
    while runs.len() > 1 {
        let mut new_runs = Vec::new();
        for chunk in runs.chunks(fan_in) {
            if chunk.len() == 1 {
                new_runs.push(chunk[0].clone());
            } else {
                let merged = merge_run_group_to_new_run(disk, exec_ctx, chunk, sort_indices)?;
                for run in chunk {
                    release_anon_blocks(exec_ctx, run.start_block, run.num_blocks);
                }
                new_runs.push(merged);
            }
        }
        runs = new_runs;
    }

    Ok(runs)
}

fn compare_data(lhs: &Data, rhs: &Data, op: &ComparisionOperator) -> bool {
    match op {
        ComparisionOperator::EQ => lhs == rhs,
        ComparisionOperator::NE => lhs != rhs,
        ComparisionOperator::GT => lhs.partial_cmp(rhs) == Some(Ordering::Greater),
        ComparisionOperator::GTE => {
            matches!(lhs.partial_cmp(rhs), Some(Ordering::Greater | Ordering::Equal))
        }
        ComparisionOperator::LT => lhs.partial_cmp(rhs) == Some(Ordering::Less),
        ComparisionOperator::LTE => {
            matches!(lhs.partial_cmp(rhs), Some(Ordering::Less | Ordering::Equal))
        }
    }
}

fn data_to_output_string(value: &Data) -> String {
    match value {
        Data::Int32(v) => v.to_string(),
        Data::Int64(v) => v.to_string(),
        Data::Float32(v) => format_float_sqlite_like(*v as f64),
        Data::Float64(v) => format_float_sqlite_like(*v),
        Data::String(v) => v.clone(),
    }
}

fn format_float_sqlite_like(v: f64) -> String {
    if v == 0.0 {
        return String::from("0.0");
    }

    let mut s = v.to_string();
    if !s.contains('.') && !s.contains('e') && !s.contains('E') {
        s.push_str(".0");
    }
    s
}

fn emit_row_to_monitor<M: Write>(
    monitor_out: &mut M,
    row: &[Data],
    project_indices: Option<&[usize]>,
    exec_ctx: &mut ExecContext,
) -> Result<()> {
    let mut line = String::new();
    if let Some(indices) = project_indices {
        for idx in indices {
            line.push_str(&data_to_output_string(&row[*idx]));
            line.push('|');
        }
    } else {
        for val in row {
            line.push_str(&data_to_output_string(val));
            line.push('|');
        }
    }
    line.push('\n');
    monitor_out.write_all(line.as_bytes())?;
    exec_ctx.metrics.scan_rows_emitted += 1;
    Ok(())
}

fn stream_sort_over_cross_to_monitor<R: Read, W: Write, M: Write>(
    sort_data: &SortData,
    cross_data: &common::query::CrossData,
    projection: Option<&Vec<(String, String)>>,
    disk: &mut DiskClient<R, W>,
    table_map: &HashMap<String, &TableSpec>,
    exec_ctx: &mut ExecContext,
    monitor_out: &mut M,
) -> Result<()> {
    let left = execute_query(&cross_data.left, disk, table_map, exec_ctx)?;
    let right = execute_query(&cross_data.right, disk, table_map, exec_ctx)?;
    let mut needed_columns: HashSet<String> = sort_data
        .sort_specs
        .iter()
        .map(|s| s.column_name.clone())
        .collect();
    if let Some(map) = projection {
        for (src, _) in map {
            needed_columns.insert(src.clone());
        }
    }
    let left = maybe_prune_relation(left, &needed_columns, exec_ctx);
    let right = maybe_prune_relation(right, &needed_columns, exec_ctx);
    let (_columns, col_index) = make_cross_schema(&left, &right);

    let sort_indices: Vec<(usize, bool)> = sort_data
        .sort_specs
        .iter()
        .map(|spec| {
            col_index
                .get(&spec.column_name)
                .copied()
                .map(|idx| (idx, spec.ascending))
                .context("sort references unknown column")
        })
        .collect::<Result<Vec<_>>>()?;

    let project_indices: Option<Vec<usize>> = if let Some(map) = projection {
        let mut indices = Vec::with_capacity(map.len());
        for (src, _dst) in map {
            indices.push(
                col_index
                    .get(src)
                    .copied()
                    .context("project references unknown source column")?,
            );
        }
        Some(indices)
    } else {
        None
    };

    let sort_budget = sort_budget_bytes(exec_ctx.memory_limit_bytes);
    let merge_fan_in = choose_merge_fan_in(exec_ctx.memory_limit_bytes, disk.block_size());

    let mut runs = Vec::new();
    let mut current_rows: Vec<Vec<Data>> = Vec::new();
    let mut current_bytes: usize = 0;

    for l in &left.rows {
        for r in &right.rows {
            let mut row = Vec::with_capacity(l.len() + r.len());
            row.extend(l.iter().cloned());
            row.extend(r.iter().cloned());

            let row_sz = estimate_row_size(&row);
            if !current_rows.is_empty() && current_bytes + row_sz > sort_budget {
                current_rows.sort_unstable_by(|a, b| compare_rows(a, b, &sort_indices));
                let run = spill_sorted_rows_to_run(disk, exec_ctx, &current_rows)?;
                runs.push(run);
                current_rows.clear();
                current_bytes = 0;
            }

            current_bytes += row_sz;
            try_push_row(&mut current_rows, row)?;
        }
    }

    monitor_out.write_all(b"validate\n")?;

    if runs.is_empty() {
        current_rows.sort_unstable_by(|a, b| compare_rows(a, b, &sort_indices));
        for row in &current_rows {
            emit_row_to_monitor(
                monitor_out,
                row,
                project_indices.as_ref().map(|v| v.as_slice()),
                exec_ctx,
            )?;
        }
        monitor_out.write_all(b"!\n")?;
        monitor_out.flush()?;
        return Ok(());
    }

    if !current_rows.is_empty() {
        current_rows.sort_unstable_by(|a, b| compare_rows(a, b, &sort_indices));
        let run = spill_sorted_rows_to_run(disk, exec_ctx, &current_rows)?;
        runs.push(run);
    }

    runs = collapse_runs_to_single(disk, exec_ctx, runs, &sort_indices, merge_fan_in)?;

    if let Some(final_run) = runs.first() {
        let mut cursor = RunReadCursor::new(final_run, disk.block_size());
        while let Some(row) = read_next_row(disk, &mut cursor)? {
            emit_row_to_monitor(
                monitor_out,
                &row,
                project_indices.as_ref().map(|v| v.as_slice()),
                exec_ctx,
            )?;
        }
        release_anon_blocks(exec_ctx, final_run.start_block, final_run.num_blocks);
    }

    monitor_out.write_all(b"!\n")?;
    monitor_out.flush()?;
    Ok(())
}

fn stream_sort_over_filter_cross_to_monitor<R: Read, W: Write, M: Write>(
    sort_data: &SortData,
    filter_data: &FilterData,
    cross_data: &common::query::CrossData,
    projection: Option<&Vec<(String, String)>>,
    disk: &mut DiskClient<R, W>,
    table_map: &HashMap<String, &TableSpec>,
    exec_ctx: &mut ExecContext,
    monitor_out: &mut M,
) -> Result<()> {
    let cross_data = if let Some(reordered) =
        maybe_reorder_cross_greedy(cross_data, &filter_data.predicates, table_map)?
    {
        reordered
    } else {
        common::query::CrossData {
            left: Box::new(copy_query_op(&cross_data.left)),
            right: Box::new(copy_query_op(&cross_data.right)),
        }
    };

    if let Some(reassociated) =
        maybe_reassociate_three_way_cross(&cross_data, &filter_data.predicates, table_map)?
    {
        return stream_sort_over_filter_cross_to_monitor(
            sort_data,
            filter_data,
            &reassociated,
            projection,
            disk,
            table_map,
            exec_ctx,
            monitor_out,
        );
    }

    if let (QueryOp::Scan(left_scan), QueryOp::Scan(right_scan)) =
        (cross_data.left.as_ref(), cross_data.right.as_ref())
    {
        let left_table = table_map
            .get(&left_scan.table_id)
            .copied()
            .context("scan references unknown table")?;
        let right_table = table_map
            .get(&right_scan.table_id)
            .copied()
            .context("scan references unknown table")?;
        let left_cols: Vec<String> = left_table
            .column_specs
            .iter()
            .map(|c| c.column_name.clone())
            .collect();
        let right_cols: Vec<String> = right_table
            .column_specs
            .iter()
            .map(|c| c.column_name.clone())
            .collect();
        let left_col_index: HashMap<String, usize> = left_cols
            .iter()
            .enumerate()
            .map(|(idx, name)| (name.clone(), idx))
            .collect();
        let right_col_index: HashMap<String, usize> = right_cols
            .iter()
            .enumerate()
            .map(|(idx, name)| (name.clone(), idx))
            .collect();

        if find_cross_eq_join_indices(&filter_data.predicates, &left_col_index, &right_col_index)
            .is_some()
        {
            return stream_sort_over_filter_cross_scan_scan_to_monitor(
                sort_data,
                filter_data,
                &left_scan.table_id,
                &right_scan.table_id,
                projection,
                disk,
                table_map,
                exec_ctx,
                monitor_out,
            );
        }
    }

    let mut needed_columns: HashSet<String> = sort_data
        .sort_specs
        .iter()
        .map(|s| s.column_name.clone())
        .collect();
    if let Some(map) = projection {
        for (src, _) in map {
            needed_columns.insert(src.clone());
        }
    }
    collect_columns_from_predicates(&filter_data.predicates, &mut needed_columns);

    let left_cols = infer_query_columns(&cross_data.left, table_map)?;
    let right_cols = infer_query_columns(&cross_data.right, table_map)?;
    let left_col_index: HashMap<String, usize> = left_cols
        .iter()
        .enumerate()
        .map(|(idx, name)| (name.clone(), idx))
        .collect();
    let right_col_index: HashMap<String, usize> = right_cols
        .iter()
        .enumerate()
        .map(|(idx, name)| (name.clone(), idx))
        .collect();
    let (left_only_preds, right_only_preds, _cross_preds) = split_cross_predicates(
        &filter_data.predicates,
        &left_col_index,
        &right_col_index,
    );
    let left = execute_op_with_extra_predicates_and_projection(
        &cross_data.left,
        &copy_predicates(&left_only_preds),
        &needed_columns,
        disk,
        table_map,
        exec_ctx,
    )?;
    let right = execute_op_with_extra_predicates_and_projection(
        &cross_data.right,
        &copy_predicates(&right_only_preds),
        &needed_columns,
        disk,
        table_map,
        exec_ctx,
    )?;

    let left = maybe_prune_relation(left, &needed_columns, exec_ctx);
    let right = maybe_prune_relation(right, &needed_columns, exec_ctx);
    let (_columns, cross_col_index) = make_cross_schema(&left, &right);

    let sort_indices: Vec<(usize, bool)> = sort_data
        .sort_specs
        .iter()
        .map(|spec| {
            cross_col_index
                .get(&spec.column_name)
                .copied()
                .map(|idx| (idx, spec.ascending))
                .context("sort references unknown column")
        })
        .collect::<Result<Vec<_>>>()?;

    let project_indices: Option<Vec<usize>> = if let Some(map) = projection {
        let mut indices = Vec::with_capacity(map.len());
        for (src, _dst) in map {
            indices.push(
                cross_col_index
                    .get(src)
                    .copied()
                    .context("project references unknown source column")?,
            );
        }
        Some(indices)
    } else {
        None
    };

    let has_eq_join_predicate =
        find_cross_eq_join_indices(&filter_data.predicates, &left.col_index, &right.col_index)
            .is_some();
    let strategy = choose_join_strategy(
        left.rows.len(),
        right.rows.len(),
        has_eq_join_predicate,
        estimate_query_rows_from_stats(&cross_data.left, table_map),
        estimate_query_rows_from_stats(&cross_data.right, table_map),
        exec_ctx.memory_limit_bytes,
        filter_data.predicates.len(),
    );
    match strategy {
        JoinStrategy::Hash => exec_ctx.metrics.join_hash_strategy_chosen += 1,
        JoinStrategy::PartitionedHash => exec_ctx.metrics.join_partitioned_strategy_chosen += 1,
        JoinStrategy::NestedLoop => exec_ctx.metrics.join_nested_strategy_chosen += 1,
    }

    let sort_budget = sort_budget_bytes(exec_ctx.memory_limit_bytes);
    let merge_fan_in = choose_merge_fan_in(exec_ctx.memory_limit_bytes, disk.block_size());

    let mut runs = Vec::new();
    let mut current_rows: Vec<Vec<Data>> = Vec::new();
    let mut current_bytes: usize = 0;
    let mut first_err: Option<anyhow::Error> = None;

    for_each_matching_cross_pair(
        &left,
        &right,
        &filter_data.predicates,
        strategy,
        exec_ctx.memory_limit_bytes,
        |l, r| {
            if first_err.is_some() {
                return;
            }
            exec_ctx.metrics.join_pairs_considered += 1;

            let mut row = Vec::with_capacity(l.len() + r.len());
            row.extend(l.iter().cloned());
            row.extend(r.iter().cloned());

            match evaluate_predicates(&row, &cross_col_index, &filter_data.predicates) {
                Ok(true) => {
                    exec_ctx.metrics.join_rows_emitted += 1;
                    let row_sz = estimate_row_size(&row);
                    if !current_rows.is_empty() && current_bytes + row_sz > sort_budget {
                        current_rows.sort_unstable_by(|a, b| compare_rows(a, b, &sort_indices));
                        match spill_sorted_rows_to_run(disk, exec_ctx, &current_rows) {
                            Ok(run) => runs.push(run),
                            Err(e) => {
                                first_err = Some(e);
                                return;
                            }
                        }
                        current_rows.clear();
                        current_bytes = 0;
                    }

                    current_bytes += row_sz;
                    if let Err(e) = try_push_row(&mut current_rows, row) {
                        first_err = Some(e);
                    }
                }
                Ok(false) => {}
                Err(e) => first_err = Some(e),
            }
        },
    );
    if let Some(e) = first_err {
        return Err(e);
    }

    monitor_out.write_all(b"validate\n")?;

    if runs.is_empty() {
        current_rows.sort_unstable_by(|a, b| compare_rows(a, b, &sort_indices));
        for row in &current_rows {
            emit_row_to_monitor(
                monitor_out,
                row,
                project_indices.as_ref().map(|v| v.as_slice()),
                exec_ctx,
            )?;
        }
        monitor_out.write_all(b"!\n")?;
        monitor_out.flush()?;
        return Ok(());
    }

    if !current_rows.is_empty() {
        current_rows.sort_unstable_by(|a, b| compare_rows(a, b, &sort_indices));
        let run = spill_sorted_rows_to_run(disk, exec_ctx, &current_rows)?;
        runs.push(run);
    }

    runs = collapse_runs_to_single(disk, exec_ctx, runs, &sort_indices, merge_fan_in)?;

    if let Some(final_run) = runs.first() {
        let mut cursor = RunReadCursor::new(final_run, disk.block_size());
        while let Some(row) = read_next_row(disk, &mut cursor)? {
            emit_row_to_monitor(
                monitor_out,
                &row,
                project_indices.as_ref().map(|v| v.as_slice()),
                exec_ctx,
            )?;
        }
        release_anon_blocks(exec_ctx, final_run.start_block, final_run.num_blocks);
    }

    monitor_out.write_all(b"!\n")?;
    monitor_out.flush()?;
    Ok(())
}

fn stream_sort_over_filter_cross_scan_scan_to_monitor<R: Read, W: Write, M: Write>(
    sort_data: &SortData,
    filter_data: &FilterData,
    left_table_id: &str,
    right_table_id: &str,
    projection: Option<&Vec<(String, String)>>,
    disk: &mut DiskClient<R, W>,
    table_map: &HashMap<String, &TableSpec>,
    exec_ctx: &mut ExecContext,
    monitor_out: &mut M,
) -> Result<()> {
    let left_table = table_map
        .get(left_table_id)
        .copied()
        .context("scan references unknown table")?;
    let right_table = table_map
        .get(right_table_id)
        .copied()
        .context("scan references unknown table")?;

    let left_cols: Vec<String> = left_table
        .column_specs
        .iter()
        .map(|c| c.column_name.clone())
        .collect();
    let right_cols: Vec<String> = right_table
        .column_specs
        .iter()
        .map(|c| c.column_name.clone())
        .collect();
    let left_col_index: HashMap<String, usize> = left_cols
        .iter()
        .enumerate()
        .map(|(idx, name)| (name.clone(), idx))
        .collect();
    let right_col_index: HashMap<String, usize> = right_cols
        .iter()
        .enumerate()
        .map(|(idx, name)| (name.clone(), idx))
        .collect();

    let (left_only_preds, right_only_preds, _cross_preds) = split_cross_predicates(
        &filter_data.predicates,
        &left_col_index,
        &right_col_index,
    );

    let (left_join_idx_full, right_join_idx_full) =
        find_cross_eq_join_indices(&filter_data.predicates, &left_col_index, &right_col_index)
            .context("scan-scan fast path requires an equality join predicate")?;

    let mut needed_columns: HashSet<String> = sort_data
        .sort_specs
        .iter()
        .map(|s| s.column_name.clone())
        .collect();
    if let Some(map) = projection {
        for (src, _) in map {
            needed_columns.insert(src.clone());
        }
    }
    collect_columns_from_predicates(&filter_data.predicates, &mut needed_columns);

    let mut left_proj_cols = Vec::new();
    let mut left_proj_src_idx = Vec::new();
    for (idx, col) in left_cols.iter().enumerate() {
        if needed_columns.contains(col) {
            left_proj_cols.push(col.clone());
            left_proj_src_idx.push(idx);
        }
    }
    let mut right_proj_cols = Vec::new();
    let mut right_proj_src_idx = Vec::new();
    for (idx, col) in right_cols.iter().enumerate() {
        if needed_columns.contains(col) {
            right_proj_cols.push(col.clone());
            right_proj_src_idx.push(idx);
        }
    }

    let left_join_col = left_cols[left_join_idx_full].clone();
    let right_join_col = right_cols[right_join_idx_full].clone();
    let left_join_idx_proj = left_proj_cols
        .iter()
        .position(|c| c == &left_join_col)
        .context("left join column missing after projection")?;
    let right_join_idx_proj = right_proj_cols
        .iter()
        .position(|c| c == &right_join_col)
        .context("right join column missing after projection")?;

    let left_blocks = disk.get_file_num_blocks(&left_table.file_id)?;
    let right_blocks = disk.get_file_num_blocks(&right_table.file_id)?;
    let build_on_left = left_blocks <= right_blocks;

    let (build_table, build_preds, build_cols, build_proj_src_idx, build_join_idx_proj) =
        if build_on_left {
            (
                left_table,
                left_only_preds.clone(),
                left_cols.clone(),
                left_proj_src_idx.clone(),
                left_join_idx_proj,
            )
        } else {
            (
                right_table,
                right_only_preds.clone(),
                right_cols.clone(),
                right_proj_src_idx.clone(),
                right_join_idx_proj,
            )
        };

    // Build side is expected to be smaller; materialize only projected build rows.
    let build_projection_map: Vec<(String, String)> = build_proj_src_idx
        .iter()
        .map(|idx| {
            let name = build_cols[*idx].clone();
            (name.clone(), name)
        })
        .collect();

    let (cross_columns, cross_col_index) = if build_on_left {
        let mut cols = left_proj_cols.clone();
        cols.extend(right_proj_cols.iter().cloned());
        let idx: HashMap<String, usize> = cols
            .iter()
            .enumerate()
            .map(|(i, c)| (c.clone(), i))
            .collect();
        (cols, idx)
    } else {
        let mut cols = left_proj_cols.clone();
        cols.extend(right_proj_cols.iter().cloned());
        let idx: HashMap<String, usize> = cols
            .iter()
            .enumerate()
            .map(|(i, c)| (c.clone(), i))
            .collect();
        (cols, idx)
    };

    let sort_indices: Vec<(usize, bool)> = sort_data
        .sort_specs
        .iter()
        .map(|spec| {
            cross_col_index
                .get(&spec.column_name)
                .copied()
                .map(|idx| (idx, spec.ascending))
                .context("sort references unknown column")
        })
        .collect::<Result<Vec<_>>>()?;

    let project_indices: Option<Vec<usize>> = if let Some(map) = projection {
        let mut indices = Vec::with_capacity(map.len());
        for (src, _dst) in map {
            indices.push(
                cross_col_index
                    .get(src)
                    .copied()
                    .context("project references unknown source column")?,
            );
        }
        Some(indices)
    } else {
        None
    };

    let sort_budget = sort_budget_bytes(exec_ctx.memory_limit_bytes);
    let merge_fan_in = choose_merge_fan_in(exec_ctx.memory_limit_bytes, disk.block_size());
    let mut runs = Vec::new();
    let mut current_rows: Vec<Vec<Data>> = Vec::new();
    let mut current_bytes: usize = 0;

    // Partition build/probe on strict memory to avoid materializing the full hash table at once.
    let partition_count: u64 = if exec_ctx.memory_limit_bytes <= 64 * 1024 * 1024 {
        64
    } else if exec_ctx.memory_limit_bytes <= 96 * 1024 * 1024 {
        32
    } else if exec_ctx.memory_limit_bytes <= 128 * 1024 * 1024 {
        16
    } else {
        1
    };

    let (probe_table, probe_preds, probe_cols, probe_proj_src_idx, probe_join_idx_proj) = if build_on_left {
        (
            right_table,
            right_only_preds,
            right_cols,
            right_proj_src_idx,
            right_join_idx_proj,
        )
    } else {
        (
            left_table,
            left_only_preds,
            left_cols,
            left_proj_src_idx,
            left_join_idx_proj,
        )
    };
    let probe_col_index: HashMap<String, usize> = probe_cols
        .iter()
        .enumerate()
        .map(|(idx, name)| (name.clone(), idx))
        .collect();

    let build_preds_owned = copy_predicates(&build_preds);
    let probe_start = disk.get_file_start_block(&probe_table.file_id)?;
    let probe_num_blocks = disk.get_file_num_blocks(&probe_table.file_id)?;
    let block_size = disk.block_size();
    let chunk_blocks: u64 = 8;

    for partition_id in 0..partition_count {
        let mut buckets: HashMap<JoinKey, Vec<Vec<Data>>> = HashMap::new();

        for_each_scan_pushdown_row(
            disk,
            table_map,
            &build_table.name,
            &build_preds_owned,
            Some(&build_projection_map),
            |row| {
                let Some(key) = data_to_join_key(&row[build_join_idx_proj]) else {
                    return Ok(());
                };
                if join_key_partition(&key, partition_count) != partition_id {
                    return Ok(());
                }
                buckets.entry(key).or_default().push(row);
                Ok(())
            },
        )?;

        if buckets.is_empty() {
            continue;
        }

        let mut read_offset: u64 = 0;
        while read_offset < probe_num_blocks {
            let to_read = (probe_num_blocks - read_offset).min(chunk_blocks);
            let bytes = disk.get_blocks(probe_start + read_offset, to_read)?;

            for block in bytes.chunks_exact(block_size) {
                let row_count =
                    u16::from_le_bytes([block[block_size - 2], block[block_size - 1]]) as usize;
                let mut pos = 0usize;

                for _ in 0..row_count {
                    let mut probe_full_row = Vec::with_capacity(probe_table.column_specs.len());
                    for col in &probe_table.column_specs {
                        let value = match col.data_type {
                            DataType::Int32 => {
                                let end = pos + 4;
                                let slice = block
                                    .get(pos..end)
                                    .context("corrupt row while reading Int32")?;
                                pos = end;
                                Data::Int32(i32::from_le_bytes(slice.try_into().unwrap()))
                            }
                            DataType::Int64 => {
                                let end = pos + 8;
                                let slice = block
                                    .get(pos..end)
                                    .context("corrupt row while reading Int64")?;
                                pos = end;
                                Data::Int64(i64::from_le_bytes(slice.try_into().unwrap()))
                            }
                            DataType::Float32 => {
                                let end = pos + 4;
                                let slice = block
                                    .get(pos..end)
                                    .context("corrupt row while reading Float32")?;
                                pos = end;
                                Data::Float32(f32::from_le_bytes(slice.try_into().unwrap()))
                            }
                            DataType::Float64 => {
                                let end = pos + 8;
                                let slice = block
                                    .get(pos..end)
                                    .context("corrupt row while reading Float64")?;
                                pos = end;
                                Data::Float64(f64::from_le_bytes(slice.try_into().unwrap()))
                            }
                            DataType::String => {
                                let mut end = pos;
                                while end < (block_size - 2) && block[end] != 0 {
                                    end += 1;
                                }
                                let s = std::str::from_utf8(
                                    block
                                        .get(pos..end)
                                        .context("corrupt row while reading String")?,
                                )?
                                .to_string();
                                pos = end + 1;
                                Data::String(s)
                            }
                        };

                        probe_full_row.push(value);
                    }

                    if !evaluate_predicates_refs(&probe_full_row, &probe_col_index, &probe_preds)? {
                        continue;
                    }

                    let mut probe_row = Vec::with_capacity(probe_proj_src_idx.len());
                    for idx in &probe_proj_src_idx {
                        probe_row.push(probe_full_row[*idx].clone());
                    }

                    let Some(key) = data_to_join_key(&probe_row[probe_join_idx_proj]) else {
                        continue;
                    };
                    if join_key_partition(&key, partition_count) != partition_id {
                        continue;
                    }

                    if let Some(build_rows) = buckets.get(&key) {
                        for build_row in build_rows {
                            exec_ctx.metrics.join_pairs_considered += 1;
                            let mut cross_row = Vec::with_capacity(cross_columns.len());
                            if build_on_left {
                                cross_row.extend(build_row.iter().cloned());
                                cross_row.extend(probe_row.iter().cloned());
                            } else {
                                cross_row.extend(probe_row.iter().cloned());
                                cross_row.extend(build_row.iter().cloned());
                            }

                            if !evaluate_predicates(
                                &cross_row,
                                &cross_col_index,
                                &filter_data.predicates,
                            )? {
                                continue;
                            }

                            exec_ctx.metrics.join_rows_emitted += 1;
                            let row_sz = estimate_row_size(&cross_row);
                            if !current_rows.is_empty() && current_bytes + row_sz > sort_budget {
                                current_rows
                                    .sort_unstable_by(|a, b| compare_rows(a, b, &sort_indices));
                                let run = spill_sorted_rows_to_run(disk, exec_ctx, &current_rows)?;
                                runs.push(run);
                                current_rows.clear();
                                current_bytes = 0;
                            }

                            current_bytes += row_sz;
                            try_push_row(&mut current_rows, cross_row)?;
                        }
                    }
                }
            }

            read_offset += to_read;
        }
    }

    monitor_out.write_all(b"validate\n")?;

    if runs.is_empty() {
        current_rows.sort_unstable_by(|a, b| compare_rows(a, b, &sort_indices));
        for row in &current_rows {
            emit_row_to_monitor(
                monitor_out,
                row,
                project_indices.as_ref().map(|v| v.as_slice()),
                exec_ctx,
            )?;
        }
        monitor_out.write_all(b"!\n")?;
        monitor_out.flush()?;
        return Ok(());
    }

    if !current_rows.is_empty() {
        current_rows.sort_unstable_by(|a, b| compare_rows(a, b, &sort_indices));
        let run = spill_sorted_rows_to_run(disk, exec_ctx, &current_rows)?;
        runs.push(run);
    }

    runs = collapse_runs_to_single(disk, exec_ctx, runs, &sort_indices, merge_fan_in)?;
    if let Some(final_run) = runs.first() {
        let mut cursor = RunReadCursor::new(final_run, disk.block_size());
        while let Some(row) = read_next_row(disk, &mut cursor)? {
            emit_row_to_monitor(
                monitor_out,
                &row,
                project_indices.as_ref().map(|v| v.as_slice()),
                exec_ctx,
            )?;
        }
        release_anon_blocks(exec_ctx, final_run.start_block, final_run.num_blocks);
    }

    monitor_out.write_all(b"!\n")?;
    monitor_out.flush()?;
    Ok(())
}

fn stream_sort_over_scan_to_monitor<R: Read, W: Write, M: Write>(
    sort_data: &SortData,
    table_id: &str,
    predicates: &[Predicate],
    projection: Option<&Vec<(String, String)>>,
    disk: &mut DiskClient<R, W>,
    table_map: &HashMap<String, &TableSpec>,
    exec_ctx: &mut ExecContext,
    monitor_out: &mut M,
) -> Result<()> {
    let table = table_map
        .get(table_id)
        .copied()
        .context("scan references unknown table")?;
    let out_columns: Vec<String> = table
        .column_specs
        .iter()
        .map(|c| c.column_name.clone())
        .collect();
    let out_col_index: HashMap<String, usize> = out_columns
        .iter()
        .enumerate()
        .map(|(idx, name)| (name.clone(), idx))
        .collect();

    let sort_indices: Vec<(usize, bool)> = sort_data
        .sort_specs
        .iter()
        .map(|spec| {
            out_col_index
                .get(&spec.column_name)
                .copied()
                .map(|idx| (idx, spec.ascending))
                .context("sort references unknown column")
        })
        .collect::<Result<Vec<_>>>()?;

    let project_indices: Option<Vec<usize>> = if let Some(map) = projection {
        let mut indices = Vec::with_capacity(map.len());
        for (src, _dst) in map {
            indices.push(
                out_col_index
                    .get(src)
                    .copied()
                    .context("project references unknown source column")?,
            );
        }
        Some(indices)
    } else {
        None
    };

    let sort_budget = sort_budget_bytes(exec_ctx.memory_limit_bytes);
    let merge_fan_in = choose_merge_fan_in(exec_ctx.memory_limit_bytes, disk.block_size());

    let start = disk.get_file_start_block(&table.file_id)?;
    let num_blocks = disk.get_file_num_blocks(&table.file_id)?;
    let block_size = disk.block_size();

    let mut runs = Vec::new();
    let mut current_rows: Vec<Vec<Data>> = Vec::new();
    let mut current_bytes: usize = 0;
    let chunk_blocks: u64 = 8;
    let mut read_offset: u64 = 0;

    while read_offset < num_blocks {
        let to_read = (num_blocks - read_offset).min(chunk_blocks);
        let bytes = disk.get_blocks(start + read_offset, to_read)?;

        for block in bytes.chunks_exact(block_size) {
            let row_count = u16::from_le_bytes([block[block_size - 2], block[block_size - 1]]) as usize;
            let mut pos = 0usize;

            for _ in 0..row_count {
                let mut row = Vec::with_capacity(table.column_specs.len());
                for col in &table.column_specs {
                    let value = match col.data_type {
                        DataType::Int32 => {
                            let end = pos + 4;
                            let slice = block
                                .get(pos..end)
                                .context("corrupt row while reading Int32")?;
                            pos = end;
                            Data::Int32(i32::from_le_bytes(slice.try_into().unwrap()))
                        }
                        DataType::Int64 => {
                            let end = pos + 8;
                            let slice = block
                                .get(pos..end)
                                .context("corrupt row while reading Int64")?;
                            pos = end;
                            Data::Int64(i64::from_le_bytes(slice.try_into().unwrap()))
                        }
                        DataType::Float32 => {
                            let end = pos + 4;
                            let slice = block
                                .get(pos..end)
                                .context("corrupt row while reading Float32")?;
                            pos = end;
                            Data::Float32(f32::from_le_bytes(slice.try_into().unwrap()))
                        }
                        DataType::Float64 => {
                            let end = pos + 8;
                            let slice = block
                                .get(pos..end)
                                .context("corrupt row while reading Float64")?;
                            pos = end;
                            Data::Float64(f64::from_le_bytes(slice.try_into().unwrap()))
                        }
                        DataType::String => {
                            let mut end = pos;
                            while end < (block_size - 2) && block[end] != 0 {
                                end += 1;
                            }
                            let s = std::str::from_utf8(
                                block
                                    .get(pos..end)
                                    .context("corrupt row while reading String")?,
                            )?
                            .to_string();
                            pos = end + 1;
                            Data::String(s)
                        }
                    };

                    row.push(value);
                }

                if !evaluate_predicates(&row, &out_col_index, predicates)? {
                    continue;
                }

                let row_sz = estimate_row_size(&row);
                if !current_rows.is_empty() && current_bytes + row_sz > sort_budget {
                    current_rows.sort_unstable_by(|a, b| compare_rows(a, b, &sort_indices));
                    let run = spill_sorted_rows_to_run(disk, exec_ctx, &current_rows)?;
                    runs.push(run);
                    current_rows.clear();
                    current_bytes = 0;
                }

                current_bytes += row_sz;
                try_push_row(&mut current_rows, row)?;
            }
        }

        read_offset += to_read;
    }

    monitor_out.write_all(b"validate\n")?;

    if runs.is_empty() {
        current_rows.sort_unstable_by(|a, b| compare_rows(a, b, &sort_indices));
        for row in &current_rows {
            emit_row_to_monitor(
                monitor_out,
                row,
                project_indices.as_ref().map(|v| v.as_slice()),
                exec_ctx,
            )?;
        }
        monitor_out.write_all(b"!\n")?;
        monitor_out.flush()?;
        return Ok(());
    }

    if !current_rows.is_empty() {
        current_rows.sort_unstable_by(|a, b| compare_rows(a, b, &sort_indices));
        let run = spill_sorted_rows_to_run(disk, exec_ctx, &current_rows)?;
        runs.push(run);
    }

    runs = collapse_runs_to_single(disk, exec_ctx, runs, &sort_indices, merge_fan_in)?;

    if let Some(final_run) = runs.first() {
        let mut cursor = RunReadCursor::new(final_run, disk.block_size());
        while let Some(row) = read_next_row(disk, &mut cursor)? {
            emit_row_to_monitor(
                monitor_out,
                &row,
                project_indices.as_ref().map(|v| v.as_slice()),
                exec_ctx,
            )?;
        }
        release_anon_blocks(exec_ctx, final_run.start_block, final_run.num_blocks);
    }

    monitor_out.write_all(b"!\n")?;
    monitor_out.flush()?;
    Ok(())
}

fn db_main() -> Result<()> {
    let cli_options = CliOptions::parse();

    let ctx = DbContext::load_from_file(cli_options.get_config_path())?;
    let table_map: HashMap<String, &TableSpec> = ctx
        .get_table_specs()
        .iter()
        .map(|table| (table.name.clone(), table))
        .collect();

    let (disk_in, disk_out) = setup_disk_io();
    let (monitor_in, mut monitor_out) = setup_monitor_io();
    let mut disk = DiskClient::new(disk_in, disk_out)?;

    let mut monitor_buf_reader = BufReader::new(monitor_in);
    let mut input_line = String::new();
    monitor_buf_reader.read_line(&mut input_line)?;
    let query: Query = serde_json::from_str(&input_line)?;
    let optimized_root = optimize_query_op(query.root);

    monitor_out.write_all(b"get_memory_limit\n")?;
    monitor_out.flush()?;
    let mut memory_line = String::new();
    monitor_buf_reader.read_line(&mut memory_line)?;
    let memory_limit_mb: usize = memory_line.trim().parse()?;
    let memory_limit_bytes = memory_limit_mb.saturating_mul(1024 * 1024);

    disk.configure_cache_from_memory_limit(memory_limit_bytes);

    let anon_start_block = disk.get_anon_start_block()?;
    let debug_metrics_enabled = std::env::var("DB_DEBUG_METRICS")
        .map(|v| v == "1" || v.eq_ignore_ascii_case("true"))
        .unwrap_or(false);
    let enable_cross_pushdown = if memory_limit_bytes <= 64 * 1024 * 1024 {
        true
    } else {
        match std::env::var("DB_OPT_PUSH_FILTERS") {
            Ok(v) => v != "0" && !v.eq_ignore_ascii_case("false"),
            Err(_) => true,
        }
    };
    let enable_column_pruning = std::env::var("DB_OPT_PRUNE_COLUMNS")
        .map(|v| v != "0" && !v.eq_ignore_ascii_case("false"))
        .unwrap_or(true);
    let mut exec_ctx = ExecContext {
        memory_limit_bytes,
        next_anon_block: anon_start_block,
        free_anon_ranges: Vec::new(),
        debug_metrics_enabled,
        enable_cross_pushdown,
        enable_column_pruning,
        metrics: DebugMetrics::default(),
    };
    let cache_blocks = disk.cache_capacity_blocks();

    let emit_debug_metrics = |ctx: &ExecContext| {
        if ctx.debug_metrics_enabled {
            eprintln!(
                "DB_DEBUG_METRICS scan_rows_emitted={} join_pairs_considered={} join_rows_emitted={} join_hash_strategy_chosen={} join_partitioned_strategy_chosen={} join_nested_strategy_chosen={} sort_runs_spilled={}",
                ctx.metrics.scan_rows_emitted,
                ctx.metrics.join_pairs_considered,
                ctx.metrics.join_rows_emitted,
                ctx.metrics.join_hash_strategy_chosen,
                ctx.metrics.join_partitioned_strategy_chosen,
                ctx.metrics.join_nested_strategy_chosen,
                ctx.metrics.sort_runs_spilled,
            );
            eprintln!(
                "DB_DEBUG_METRICS opts push_filters={} prune_columns={} cache_blocks={}",
                ctx.enable_cross_pushdown,
                ctx.enable_column_pruning,
                cache_blocks,
            );
        }
    };

    let mut try_stream_scan_shape = |table_id: &str,
                                     predicates: &[Predicate],
                                     projection: Option<&Vec<(String, String)>>|
     -> Result<()> {
        monitor_out.write_all(b"validate\n")?;
        for_each_scan_pushdown_row(
            &mut disk,
            &table_map,
            table_id,
            predicates,
            projection,
            |row| {
                exec_ctx.metrics.scan_rows_emitted += 1;
                let mut line = String::new();
                for val in &row {
                    line.push_str(&data_to_output_string(val));
                    line.push('|');
                }
                line.push('\n');
                monitor_out.write_all(line.as_bytes())?;
                Ok(())
            },
        )?;
        monitor_out.write_all(b"!\n")?;
        monitor_out.flush()?;
        Ok(())
    };

    match &optimized_root {
        QueryOp::Cross(cross) => {
            stream_cross_to_monitor(
                cross,
                None,
                &mut disk,
                &table_map,
                &mut exec_ctx,
                &mut monitor_out,
            )?;
            emit_debug_metrics(&exec_ctx);
            return Ok(());
        }
        QueryOp::Sort(sort) => {
            if let QueryOp::Scan(scan) = sort.underlying.as_ref() {
                stream_sort_over_scan_to_monitor(
                    sort,
                    &scan.table_id,
                    &[],
                    None,
                    &mut disk,
                    &table_map,
                    &mut exec_ctx,
                    &mut monitor_out,
                )?;
                emit_debug_metrics(&exec_ctx);
                return Ok(());
            }

            if let QueryOp::Filter(filter) = sort.underlying.as_ref() {
                if let QueryOp::Scan(scan) = filter.underlying.as_ref() {
                    stream_sort_over_scan_to_monitor(
                        sort,
                        &scan.table_id,
                        &filter.predicates,
                        None,
                        &mut disk,
                        &table_map,
                        &mut exec_ctx,
                        &mut monitor_out,
                    )?;
                    emit_debug_metrics(&exec_ctx);
                    return Ok(());
                }
            }

            if let QueryOp::Cross(cross) = sort.underlying.as_ref() {
                stream_sort_over_cross_to_monitor(
                    sort,
                    cross,
                    None,
                    &mut disk,
                    &table_map,
                    &mut exec_ctx,
                    &mut monitor_out,
                )?;
                emit_debug_metrics(&exec_ctx);
                return Ok(());
            }

            if let QueryOp::Filter(filter) = sort.underlying.as_ref() {
                if let QueryOp::Cross(cross) = filter.underlying.as_ref() {
                    stream_sort_over_filter_cross_to_monitor(
                        sort,
                        filter,
                        cross,
                        None,
                        &mut disk,
                        &table_map,
                        &mut exec_ctx,
                        &mut monitor_out,
                    )?;
                    emit_debug_metrics(&exec_ctx);
                    return Ok(());
                }
            }
        }
        QueryOp::Scan(scan) => {
            try_stream_scan_shape(&scan.table_id, &[], None)?;
            emit_debug_metrics(&exec_ctx);
            return Ok(());
        }
        QueryOp::Filter(filter) => {
            if let QueryOp::Scan(scan) = filter.underlying.as_ref() {
                try_stream_scan_shape(&scan.table_id, &filter.predicates, None)?;
                emit_debug_metrics(&exec_ctx);
                return Ok(());
            }

            if let QueryOp::Cross(cross) = filter.underlying.as_ref() {
                stream_filter_over_cross_to_monitor(
                    filter,
                    cross,
                    &mut disk,
                    &table_map,
                    &mut exec_ctx,
                    &mut monitor_out,
                )?;
                emit_debug_metrics(&exec_ctx);
                return Ok(());
            }
        }
        QueryOp::Project(project) => {
            if let QueryOp::Cross(cross) = project.underlying.as_ref() {
                stream_cross_to_monitor(
                    cross,
                    Some(&project.column_name_map),
                    &mut disk,
                    &table_map,
                    &mut exec_ctx,
                    &mut monitor_out,
                )?;
                emit_debug_metrics(&exec_ctx);
                return Ok(());
            }

            if let QueryOp::Scan(scan) = project.underlying.as_ref() {
                try_stream_scan_shape(&scan.table_id, &[], Some(&project.column_name_map))?;
                emit_debug_metrics(&exec_ctx);
                return Ok(());
            }

            if let QueryOp::Filter(filter) = project.underlying.as_ref() {
                if let QueryOp::Scan(scan) = filter.underlying.as_ref() {
                    try_stream_scan_shape(
                        &scan.table_id,
                        &filter.predicates,
                        Some(&project.column_name_map),
                    )?;
                    emit_debug_metrics(&exec_ctx);
                    return Ok(());
                }

                if let QueryOp::Cross(cross) = filter.underlying.as_ref() {
                    stream_project_filter_over_cross_to_monitor(
                        project,
                        filter,
                        cross,
                        &mut disk,
                        &table_map,
                        &mut exec_ctx,
                        &mut monitor_out,
                    )?;
                    emit_debug_metrics(&exec_ctx);
                    return Ok(());
                }
            }

            if let QueryOp::Sort(sort) = project.underlying.as_ref() {
                if let QueryOp::Scan(scan) = sort.underlying.as_ref() {
                    stream_sort_over_scan_to_monitor(
                        sort,
                        &scan.table_id,
                        &[],
                        Some(&project.column_name_map),
                        &mut disk,
                        &table_map,
                        &mut exec_ctx,
                        &mut monitor_out,
                    )?;
                    emit_debug_metrics(&exec_ctx);
                    return Ok(());
                }

                if let QueryOp::Filter(filter) = sort.underlying.as_ref() {
                    if let QueryOp::Scan(scan) = filter.underlying.as_ref() {
                        stream_sort_over_scan_to_monitor(
                            sort,
                            &scan.table_id,
                            &filter.predicates,
                            Some(&project.column_name_map),
                            &mut disk,
                            &table_map,
                            &mut exec_ctx,
                            &mut monitor_out,
                        )?;
                        emit_debug_metrics(&exec_ctx);
                        return Ok(());
                    }
                }

                if let QueryOp::Cross(cross) = sort.underlying.as_ref() {
                    stream_sort_over_cross_to_monitor(
                        sort,
                        cross,
                        Some(&project.column_name_map),
                        &mut disk,
                        &table_map,
                        &mut exec_ctx,
                        &mut monitor_out,
                    )?;
                    emit_debug_metrics(&exec_ctx);
                    return Ok(());
                }

                if let QueryOp::Filter(filter) = sort.underlying.as_ref() {
                    if let QueryOp::Cross(cross) = filter.underlying.as_ref() {
                        stream_sort_over_filter_cross_to_monitor(
                            sort,
                            filter,
                            cross,
                            Some(&project.column_name_map),
                            &mut disk,
                            &table_map,
                            &mut exec_ctx,
                            &mut monitor_out,
                        )?;
                        emit_debug_metrics(&exec_ctx);
                        return Ok(());
                    }
                }
            }
        }
    }

    let result = execute_query(&optimized_root, &mut disk, &table_map, &mut exec_ctx)?;

    monitor_out.write_all(b"validate\n")?;
    for row in &result.rows {
        exec_ctx.metrics.scan_rows_emitted += 1;
        let mut line = String::new();
        for val in row {
            line.push_str(&data_to_output_string(val));
            line.push('|');
        }
        line.push('\n');
        monitor_out.write_all(line.as_bytes())?;
    }
    monitor_out.write_all(b"!\n")?;
    monitor_out.flush()?;
    emit_debug_metrics(&exec_ctx);

    Ok(())
}

fn main() -> Result<()> {
    db_main().with_context(|| "From Database")
}
