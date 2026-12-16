## 0.0.19 ##
* Configure the YDB SDK retry count and fast and slow backoff delays in `profiles.yml`

## 0.0.18 ##
* Allow incremental staging tables to override table `WITH` options with `tmp_` model settings

## 0.0.17 ##
* Support the `microbatch` incremental strategy

## 0.0.16 ##
* Incremental models stage rows in a view instead of a temp table, so the dataset is written once
* Add `tmp_relation_type` to opt back into staging via a temp table
* Add per-statement SQL headers: `merge_sql_header` and `tmp_sql_header`

## 0.0.15 ##
* Add cross-database utils macros
* Support partitioning configuration for tables
* Fix and extend seed types
* Tidy generated SQL formatting

## 0.0.14 ##
* Pass lib version to sdk header

## 0.0.13 ##
* Use long timeout for queries
* Support sql_header in views

## 0.0.12 ##
* Ability to use nested schemas

## 0.0.11 ##
* Ability to manually disable quoting

## 0.0.10 ##
* Fix add column query

## 0.0.9 ##
* Ability to configure snapshot table scheme

## 0.0.8 ##
* Snapshot support
* Fix source usage in root folder

## 0.0.7 ##
* Update profile_template for dbt init

## 0.0.6 ##
* Incremental materializations support

## 0.0.5 ##
* Lower details log level to debug

## 0.0.4 ##
* Additional configuration params to table materializations
* Fix error formatting

## 0.0.3 ##
* Column tables support

## 0.0.2 ##
* Add several auth methods

## 0.0.1 ##
* Basic DBT adapter
