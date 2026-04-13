# Test Cases for My-Awesome-DB Assignment
We have added the set of visible correctness and benchmark test cases for the assignment. Check out the [tests_gen](tests_gen) folder.<br>
These test cases are on TPC-H dataset.

run
```bash
cargo run -r --bin tests_gen -- -c scratch/compiled_datasets/tpch -r scratch/runtimes/tpch
```
to generate the test cases.

Please note that, this assumes you have the directory structure as specified in the assignment and have run the generator before hand. This will replace the monitor_config.json in the runtime folder with set of test cases added.

## @68_f1
**Anonymous Poet:**
In test case 13, 
```sql
SELECT l_orderkey, l_linenumber, '' FROM lineitem WHERE l_quantity <= 10;
```
```rust
pub fn test_q13() -> (Query, String, bool) {
let sql = "SELECT l_orderkey, l_linenumber, '' FROM lineitem WHERE l_quantity <= 10;";
let query = QueryOp::scan("lineitem")
.filter(
"l_quantity",
ComparisionOperator::LTE,
ComparisionValue::I32(10),
)
.project_multiple(
MultiProjectBuilder::new("l_orderkey", "l_orderkey")
.add("l_linenumber", "l_linenumber"),
)
.build();
(query, sql.to_string(), false)
}
```
here `l_quantity` is `FLOAT64` in the database schema, but here INT(10) is used as ComparisonValue.
This was mentioned in the assignment.
Floating Point Output
When outputting Float32 or Float64 values, format them to match the output that
SQLite would produce for the same value. (Details to be announced.)

### Reply
1. **PAIDEMARRY SAI KAMAL:**
Thanks for pointing this out, currently l_quantity in the official TPC-H spec is specified as Float64, but the test dataset we gave only contains int values for this field, So feel free to change the field to Int32 in the initial schema provided.<br>
Also in the assignment we guarantee that we never compare different types, so Float64 comparison with Int32 is incorrect, (Float64 with Float32 or Int32 with Int 64 …etc are all incorrect). If you find any cases as such, let us know.<br>
When output putting float values, you don’t need to change anything, we are planning to directly parse the value and see if they are in an error threshold like 1% of each other, and you can assume that we won’t put any edge cases with floats, like comparing <=0.1 while having float specified in text as 0.1 which can’t be represented in float, hence is rounded up or down in the range of floats.
2. **Anonymous Beaker**
sir test cases 33 and 34 have the same issue - the datatype in the schema is I64 but in the json file it is being compared to an I32 value

## @68_f3
**KATARU SIRI DHARAN:**
Sir for query number 30:
```sql
SELECT n_name, r_name, ''
FROM nation, region;
```
Since this is a cross join (Cartesian product), my understanding is that SQL does not guarantee any specific ordering of the output unless an ORDER BY clause is explicitly provided. So, the result should be order-insensitive.<br>
But, it seems that the monitor expects the output to follow the order of rows in the nation table.<br>
Could you please consider relaxing this requirement and accepting any valid cross join output, since SQL itself does not guarantee ordering in this case?

### Reply
1. **PAIDEMARRY SAI KAMAL:**
Question 30 is different, I suppose you meant question 31, when output order is not unique we have added a new validator which first reads all the output and sorts it in memory before comparing, I can see that both tests are correctly marked if this validator is required or not. Can you recheck and let us know.
2. **KATARU SIRI DHARAN**
Sorry, the mistake was in my code.

## @68_f4
**Anonymous Comp:**
sir which directories we are not allowed to change. can u please clarify this?

### Reply
1. Anonymous Helix
sir can we change the files under common folder?
2. **PAIDEMARRY SAI KAMAL:**
Yes, as stated in the assignment you can change any files in any folder of the whole codebase. including deleting folder if you wish to do so. To add, you can rm -rf the entire codebase and code everything yourselves if you wish from scratch.<br>
At the end we would run the cargo build -r database and collect the database executable from target/release folder.<br>
The monitor and disk won’t be used from your codebase, we compile them separately from our own codebase.<br>
You need to ensure that IO communication your database does + config file its using all strictly follow as in the starter code. ( as you don’t have control over config.json files, which we will provide, which are compatible with the starter code).<br>
So idea is that your database program must be able to parse the db_config.json as in the stater code and able to communicate with disk and monitor using protocols + FD’s specified in the assignment.<br>
As long as you follow that your code is going to work.<br>
Let me know if you still have queries on this.
3. **PAIDEMARRY SAI KAMAL:**
A simple way to check if your changes are compatible is as follows<br>
Do change you like in your codebase. build the database executable.<br>
Now clone the starter repo and the testcases fresh, run generator …etc<br>
Build the codebase.<br>
Remove the database executable in targets/release folder with executable you built from your change code. ( you can also simply change the db_prog path in the monitor_config to point to release folder’s database prog of your changed codebase instead of the default generated same code base path.<br>
check by running monitor, if it works, then everything is fine.

## @68_f6
**Anonymous Beaker:**
what will be the time limit under which our code should run for a single test case?

### Reply
1. **PAIDEMARRY SAI KAMAL:**
That depends on the test case and the size of the dataset, a testcase involving huge joins will be given more time, compared to a test case like simple scan operations.<br>
As said in one the previous posts, time limit for correctness tests will be generous, and they will typically be run against smaller sized datasets, since that first submission deadline is for correctness, I hope this answers the question.