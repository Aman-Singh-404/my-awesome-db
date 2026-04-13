#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

DB_PATH="scratch/compiled_datasets/tpch/sqlite.db"
RUNTIME_DIR="scratch/runtimes/tpch"
REG_CONFIG="$RUNTIME_DIR/monitor_regression_config.json"

if [[ ! -f "$DB_PATH" ]]; then
  echo "Missing SQLite DB at $DB_PATH"
  echo "Run generator first: cargo run -r --bin generator -- all -d scratch/datasets/tpch -c scratch/compiled_datasets/tpch -r scratch/runtimes/tpch -b target/release -s 4096"
  exit 1
fi

sqlite3 -separator '|' "$DB_PATH" "SELECT r_regionkey, r_name, '' FROM region;" > "$RUNTIME_DIR/expected_reg_1.csv"
sqlite3 -separator '|' "$DB_PATH" "SELECT n_nationkey, n_name, '' FROM nation WHERE n_regionkey >= 1 AND n_nationkey < 20;" > "$RUNTIME_DIR/expected_reg_2.csv"
sqlite3 -separator '|' "$DB_PATH" "SELECT n_nationkey, r_name, '' FROM nation, region WHERE n_regionkey = r_regionkey ORDER BY n_nationkey ASC, r_name DESC;" > "$RUNTIME_DIR/expected_reg_3.csv"
sqlite3 -separator '|' "$DB_PATH" "SELECT c_name, '' FROM customer WHERE c_nationkey = 1;" > "$RUNTIME_DIR/expected_reg_4.csv"
sqlite3 -separator '|' "$DB_PATH" "SELECT c_custkey, c_name, '' FROM customer ORDER BY c_name ASC, c_custkey ASC;" > "$RUNTIME_DIR/expected_reg_5.csv"
sqlite3 -separator '|' "$DB_PATH" "SELECT n_nationkey, r_regionkey, '' FROM nation, region ORDER BY n_nationkey ASC, r_regionkey DESC;" > "$RUNTIME_DIR/expected_reg_6.csv"
sqlite3 -separator '|' "$DB_PATH" "SELECT n_nationkey, r_name, '' FROM nation, region WHERE n_regionkey = r_regionkey AND n_nationkey < 20 AND r_regionkey >= 1 ORDER BY n_nationkey ASC, r_name ASC;" > "$RUNTIME_DIR/expected_reg_7.csv"
sqlite3 -separator '|' "$DB_PATH" "SELECT c_custkey, c_acctbal, '' FROM customer WHERE c_acctbal > 9000.0 ORDER BY c_acctbal DESC, c_custkey ASC;" > "$RUNTIME_DIR/expected_reg_8.csv"
sqlite3 -separator '|' "$DB_PATH" "SELECT n_nationkey, r_regionkey, '' FROM nation, region ORDER BY n_nationkey ASC, r_regionkey DESC;" > "$RUNTIME_DIR/expected_reg_9.csv"
sqlite3 -separator '|' "$DB_PATH" "SELECT c_name, c_custkey, '' FROM customer WHERE c_nationkey = 1 ORDER BY c_name ASC, c_custkey ASC;" > "$RUNTIME_DIR/expected_reg_10.csv"
sqlite3 -separator '|' "$DB_PATH" "SELECT n_nationkey, n_name, '' FROM nation WHERE n_nationkey <> 10;" > "$RUNTIME_DIR/expected_reg_11.csv"
sqlite3 -separator '|' "$DB_PATH" "SELECT n_nationkey, r_regionkey, '' FROM nation, region WHERE n_nationkey > r_regionkey ORDER BY n_nationkey ASC, r_regionkey ASC;" > "$RUNTIME_DIR/expected_reg_12.csv"
sqlite3 -separator '|' "$DB_PATH" "SELECT c_custkey, c_name, '' FROM customer WHERE c_custkey < 0;" > "$RUNTIME_DIR/expected_reg_13.csv"
sqlite3 -separator '|' "$DB_PATH" "SELECT n_nationkey, n_regionkey, '' FROM nation WHERE n_nationkey >= n_regionkey ORDER BY n_nationkey ASC;" > "$RUNTIME_DIR/expected_reg_14.csv"

cargo run -r --bin monitor -- --config "$REG_CONFIG"
