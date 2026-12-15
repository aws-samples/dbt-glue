## v1.12.5

- Added optional exponential backoff and jitter for Glue `GetStatement` polling, to, on the one hand, ensure that short statements are polled quickly, and, on the other hand to reduce `ThrottlingException` when short and long-running statements run in parallel. New profile options: `statement_poll_backoff` (default `false`), `statement_poll_max_interval` (default `30.0`), `statement_poll_backoff_factor` (default `2.0`) and `statement_poll_jitter_ratio` (default `0.0`, i.e. no jitter; e.g. `0.2` randomises each delay by ±20%, for fixed and backoff polling). With backoff enabled, `statement_poll_interval` is the first delay. Existing profiles keep the previous fixed-interval behaviour.
- Fixed AWS Glue 5.0 Lake Formation Fine-Grained Access Control (FGAC) compatibility by replacing unsupported RDD-based result collection with the DataFrame API (#687).
- Added a `skip_use_schema` profile option (default `false`). When set to `true`, the adapter skips the `use <schema>` statement run at session init. This is for setups where the profile-level `schema` is a placeholder resolved per-model at runtime and all model SQL is fully catalog-qualified: in that case the `use <placeholder>` statement fails with `SCHEMA_NOT_FOUND` on every session init (once per cursor, so repeatedly on reused sessions), while the session's default database is never actually consulted. Only enable it when no unqualified table reference relies on the session's current database.
- Fixed a `file_format='s3tables'` model being left with 0 rows when its query failed at execution time (#713). The table is now built with a single `create or replace table ... as select` on the catalog-qualified name, as for `iceberg`, instead of an empty `create or replace table` followed by `insert into`, so a failed run keeps the previous data. `contract.enforced` is now checked for `s3tables` table models too.
- Upgrade dependencies: mock 5.2.0, tox 4.61.2, mypy 2.3.1, black 26.10.1, dbt-adapters 1.24.5
- Fixed statement execution errors being masked by a `TypeError`. On any statement failure (e.g. a `ThrottlingException` on the Glue `GetStatement` API), `GlueConnection._init_session` and `GlueCursor.execute` raised `dbt_common.exceptions.ExecutableError` incorrectly — passing a single string, or the class itself, when its constructor requires `(cwd, cmd, msg)`. The resulting `ExecutableError.__init__() missing 2 required positional arguments: 'cmd' and 'msg'` replaced the real error, hiding the underlying cause from operators. These now raise `DbtDatabaseError` with the original message preserved and the original exception chained as the cause.

## v1.12.4

- Fixed `is_incremental()` always returning `False` for `file_format='s3tables'` models. dbt-core's built-in `is_incremental()` macro does not pass `file_format` to `adapter.get_relation()`, so relations backed by the S3 Tables catalog could never be resolved. dbt-glue now overrides `is_incremental()` to pass the model's `file_format` through (#620).
- Fixed `ThrottlingException` on the Glue `GetSession` API when `use_arrow` is enabled. The session's `SecurityConfiguration` is now resolved once per session instead of on every query, the boto3 clients created inside the session are reused, and they honour the profile's `boto_retry_mode` and `boto_retry_max_attempts` instead of botocore's legacy retry policy.
- Upgrade dependencies: moto 5.2.3, pytest 9.1.1, dbt-common 1.39.0, tox 4.61.1.

## v1.12.4a1 (pre-release / hotfix)

**Note:** This is a pre-release hotfix, not picked up by a normal `pip install --upgrade dbt-glue`. It does NOT bump the dbt-core dependency; dbt-core remains pinned to `~=1.12.3`. Install explicitly with `pip install dbt-glue==1.12.4a1` to get this fix ahead of the next stable release.

- Fixed `is_incremental()` always returning `False` for `file_format='s3tables'` models. dbt-core's built-in `is_incremental()` macro does not pass `file_format` to `adapter.get_relation()`, so relations backed by the S3 Tables catalog could never be resolved. dbt-glue now overrides `is_incremental()` to pass the model's `file_format` through (#620).
- Fixed `ThrottlingException` on the Glue `GetSession` API when `use_arrow` is enabled. The session's `SecurityConfiguration` is now resolved once per session instead of on every query, the boto3 clients created inside the session are reused, and they honour the profile's `boto_retry_mode` and `boto_retry_max_attempts` instead of botocore's legacy retry policy.

## v1.12.3

- Fixed `ref()` and `source()` in Python models to use dbt-core's resolved functions
- This fix addresses a bug where spark.sql('use ...') would fail with a None database error when the database field wasn't set in profiles.yml, by falling back to the schema value.
- Fixed incorrect error response assumption in Glue statement output. The `Status` field from `Statement.Output` should only return lowercase `ok` or `error`. The previous check `output.get('Status') == 'ERROR'` would miss non-uppercase, causing errors to silently pass as successful executions.
- Fixed incorrect behaviour where dbt-glue adapter does not quote the schema and identifier when config is set.
- Fixed incremental append and partition_by support for Iceberg Python
- Added `root_location` profile option to store table data at `location`/`table` (omitting the schema segment) instead of the default `location`/`schema`/`table`.
- Centralized S3 location path construction into a single `_build_location` helper, fixing Windows path joins that previously used backslashes.
- Secured fork-PR integration test workflows against pwn requests (TOCTOU) by replacing the `pull_request_target` label gate with a `/test glue <sha>` maintainer command that pins the reviewed commit
- Fixed a vulnerable transitive `sqlparse` dependency by upgrading dbt-core past 1.12.0, which raises the minimum required `sqlparse` version (#690). dbt-core 1.11 is skipped because its `sqlparse` constraint still permitted the vulnerable version.
- Dropped Python 3.9 support, since dbt-core 1.12 and dbt-spark 1.11 both require Python 3.10+ (#657).
- Upgrade dependencies: dbt-core 1.12.3, dbt-spark 1.11.0, dbt-tests-adapter 1.20.0.

## 1.10.19

- Made GetStatement polling rate and boto3 retry settings configurable in the dbt profile using `statement_poll_interval`, `boto_retry_mode` and `boto_retry_max_attempts`.
- Upgrade dependencies: dbt-core 1.10.19, mypy 1.19.1, moto 5.1.19.

## v1.10.15
- Added ability to have specific models use the same glue session separate from the project level session by specifying a "group_session_id" in the model's meta.
- Ensured that when "group_session_id" is set, "enable_session_per_model" is not enabled for that model so that session usage behavior acts appropriately.
- Added testing to capture proper behavior of "group_session_id".
- Upgrade dependencies: dbt-core 1.10.15, moto 5.1.17, black 25.11.0.

## v1.10.13
- Added ability to use Spark temporary views when using iceberg targets instead of physical tables to store intermediate results, by setting model config use_iceberg_temp_views to 'True'
- Added ability to purge iceberg and s3tables underlying data s3 object during drop table when config purge_dropped_iceberg_data is set to 'True' in model config
- Improved unit testing of drop_relation by separating out glue__get_drop_sql and unit testing the output for each condition
- Improved coverage of unit testing for glue__make_target_relation and glue__create_temporary_view
- Separated glue__make_target_relation into utils/make_target_relation.sql so that we could mock this often called macro, allowing us to better unit test macros that call this one
- Fixed several bugs on S3 tables support

## v1.10.11
- Fix duplicate table macro issue in published package (GitHub #608)
- Add test to prevent duplicate macro definitions in future releases
- Improve build process to ensure clean package builds
- Fix issue where including unrelated values in `meta` section would create new sessions when `glue_session_id` is set
- Fix NoneType error in meta configuration handling
- Upgrade dependencies: dbt-core 1.10.11, dbt-spark 1.9.3, moto 5.1.12, mypy 1.18.1.

## v1.10.9
- Allow temporary tables to be created in different schema/database than target model using profile temp-schema variable
- Add experimental Python model support with Iceberg file format (requires AWS Glue 4.0+)
- Add experimental Amazon S3 Tables support with `file_format='s3tables'`
- Upgrade dependencies: dbt-core 1.10.9, dbt-tests-adapter 1.18.0, moto 5.1.10, freezegun 1.5.5.
- Fix merge strategy with schema changes for Iceberg tables

## v1.9.4
- Reduce debug logging
- Fix invalid Spark relation type: iceberg_table
- Fix Iceberg snapshot issue of incorrect DROP VIEW calls
- Upgrade dependencies: dbt-core 1.9.4, dbt-spark 1.9.2, moto 5.1.3.
- Fix schema removal issue from DROP VIEW and get_insert_overwrite_sql strategy

## v1.9.2
- Correctly handle EntityNotFound when trying to determine session state, setting state to does not exist instead of STOPPED.
- Allow spawning new isolated sessions for the models that require different session configuration.
- Correctly handle EntityNotFound when listing relations.
- Add configuration property to allow spark casting of seed column types.
- Fix the get_columns_in_relation function error when on_schema_change is specified.
- Upgrade dependencies: dbt-core 1.9.2, dbt-spark 1.9.1, dbt-tests-adapter 1.11.0, mypy 1.15.0, moto 5.0.28, and black 25.1.0.
- Fix the temporary view creation issue when using schema_on_change
- Fix error handling and logging
- Fix missing catalog identifier related issues for Iceberg
- Add update_iceberg_ts column with an add_iceberg_timestamp option.
- Add refresh table when missing columns are detected
- Fix ALTER TABLE ADD COLUMN returning None

## v1.9.0
- Allow to load big seed files
- Migrates the PySpark code for the Iceberg file format at a macro level, making the impl.py file more readable.
- Fixes the get_columns_in_relation function to work for both Iceberg and non-Iceberg tables without hard-coding the catalog name.
- Fixes the get_location table function to work for both Iceberg and non-Iceberg tables on macOS and Windows.
- Adds a helper function to retrieve the Iceberg catalog namespace from the profile.yaml file.
- Adds merge_exclude_columns and incremental_predicates features.
- Drop Python 3.8 support
- Upgrade default Glue version to 5.0
- Upgrade dependencies: dbt-core 1.9.0 and dbt-spark 1.9.0

## v1.8.6
- Fix session provisioning timeout and delay handling
- Add write options for Delta format
- Add on_schema_change possibility
- Fix table materialization for Delta models
- Change GlueColumn parent from base Column to SparkColumn
- Fix unraised DbtDatabaseError
- Fix get_columns_in_relation function to stop returning additional partition columns
- Fix null values handling in seeds
- Fix exceptions import for FailedToConnectError and ExecutableError
- Fix the case-sensitive comparison on the seed name

## v1.8.1
- Fix typo in README.md
- Fix unit test failure caused by moto 5 upgrade
- Fix pagination bug when listing glue databases and tables
- Fix _create_session_config isolation to prevent overrides between sessions
- Fix tmp table location for the default file_format

## v1.7.2
- Fix the issue that removes double quote unexpectedly
- Add use_arrow as experimental feature to achieve better scalability
- Fix Column bug
- Pick only valid columns from describe relation output

## v1.7.1
- Remove unnecessary parameter for Delta Lake from readme
- Adds limited model contract enforcement
- glue_session_id is automatically created or re-used when user provides it
- Fix iceberg full refresh
- Fix wrong role create db

## v1.7.0
- add compatibility with dbt 1.6
- fixed tests

## v1.6.6
- Replace retry logic with WaiterModel

## v1.6.5
- support Glue Optimistic Locking for Iceberg models

## v1.6.4
- Fix session reuse

## v1.6.3
- Fix unintended session at end
- Fix glue session per model

## v1.6.2
- support Hudi, Delta, Iceberg natively supported in Glue through datalake_format parameter
- upgrade default Glue version to 4.0
- Support delta tables in Athena managed by Lake Formation

## v1.6.1
- adding support for database AWS Lake Formation tag management
- fix the boto3 version to use lakeformation tags
- Fixed msck repair call for Delta non-partitioned tables
- re-use the glue-session to run multiple dbt run commands

## v1.6.0
- adding support for AWS Lake Formation tag management
- adding support for AWS Lake Formation data filtering and row, column, cell level security
- add compatibility with dbt 1.6
- fix Snapshot for Hudi

## v1.5.3
- use session to build client
- enable data skipping using hudi metadata in read path
- enable models to substitute sql with pyspark variables

## v1.5.2
- fix the naming for query execution timeout
- add assumeRole feature for AWS API Call
- fix get response for insert_overwrite issue

## v1.5.1
- Replace delete session per stop session

## v1.5.0
- add compatibility with dbt 1.5
- add multithreading
- add hudi bulk insert shuffle parallelism
- fix hudi snapshots without parameters

## v1.4.23
- run pre_hooks before create tmp table

## v1.4.22
- fix typos in sample_profiles.yml and README.md

## v1.4.21
- add Hudi related extensions #167
- add  add execute_pyspark capability for registering python/pyspark UDFs #163

## v1.4.1
- add compatibility with dbt 1.4.1

## v1.4.0
- add compatibility with dbt 1.4.0

## v1.3.14
- Fix HUDI merge strategy

## v1.3.13
- Fix exception handling for correct DBT report
- Update READEME.md to use Apache Iceberg Connector for AWS Glue v0.14.0

## v1.3.12
- add ability to override any hudi option

## v1.3.11
- add details on Iceberg documentation (provide details on commit locking, catalog alias. Provide least privilege IAM Permission for DynamoDB Commit Locking. Correct typos)
- add customizable DynamoDB table name for Iceberg Commit Locking.
- Refactoring of unused --conf parameter for Iceberg file format (warehouse_path)

## v1.3.10
- Fix error catching for seed feature


## v1.3.9
- implementation of Iceberg append, merge, and insert_overwrite operation and refacto of the existing create and create or replace implementation.
- add method to create dbt snapshots from Iceberg tables
- update README.md


## v1.3.8
- add __version__.py to fix `dbt --version`


## v0.3.7
- improve support for Boto backoff and retry logic

## v0.3.6
- improvement of seed
- add seed_format and seed_mode to configuration

## v0.3.5
- Add error checking for HUDI incremental materializations
- Specify location for tmp table

## v0.3.4

- Add method to create a default location for Iceberg without using final trailing slash.
  The fix will make Iceberg tables readable from query engines like Trino.

## v0.3.3

- Add support for Iceberg table materializion, and iceberg_table_replace materializion

## v0.3.2

- Added default_arguments param for Glue to add custom Glue configuration options.

## v0.3.1

- Include config `full_refresh` flag when materialization is incremental

## v0.3.0
- Updated dependencies to support dbt-core 1.3.0


## v0.2.15

- Force database parameter must be omitted or have the same value as schema  [Github Issue Link](https://github.com/aws-samples/dbt-glue/issues/93)

## v0.2.14

- Fix duplicates when using partitions changes with Hudi/Merge incremental materialization  [Github Issue Link](https://github.com/aws-samples/dbt-glue/issues/90)

## v0.2.12

- Added a function to add an end space in case of single quote at the end of a query. Ex: WHERE column='foo' [Github Issue Link](https://github.com/aws-samples/dbt-glue/issues/87)

## v0.2.11

- [#80](https://github.com/aws-samples/dbt-glue/pull/80): Fix default glue version on documentation
  - Changing default glue version and fixing a typo. [Github Issue Link](https://github.com/aws-samples/dbt-glue/issues/80)
  - Changing on Readme file the pip and python commands by python3 and pip3. This resolves potential issues when python2 is installed too.

## v0.2.1

- [#45](https://github.com/aws-samples/dbt-glue/pull/45): Modified Connection argument for Glue Session and table relation information for incremental mode
  - Modified Connection argument for Glue Session
  - Updated get_relation method to return relation as dict instead of list. [Github Issue Link](https://github.com/aws-samples/dbt-glue/issues/52)
  - Added Conf param for Glue to add custom spark configuration options.
  - Updated glue.sql.sources.partitionOverwriteMode to spark.sql.sources.partitionOverwriteMode to work partition overwrite properly.
- Override default types for STRING from TEXT to STRING

