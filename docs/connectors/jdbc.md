# JDBC support

[← Back to Spark Adapter](../SPARK_ADAPTER.md#connector-support)

Spark's generic JDBC data source (`spark.read.jdbc(...)`, `df.write.jdbc(...)`,
`format("jdbc")`) is part of `spark-sql` itself, so it needs no extra dependency.

Two specs test it:

- `JdbcConnectorSpec` runs against an embedded, in-memory Apache Derby database, which is on
  the test classpath through Spark's Hive dependencies.
- `JdbcDatabasesSpec` runs against real PostgreSQL 16, MySQL 8.0, SQL Server 2022 and Oracle
  23 Free servers. CI's `jdbc-databases` job starts them as service containers. To run it
  locally, set:
  - the URLs: `INVARACT_TEST_POSTGRES_URL`, `INVARACT_TEST_MYSQL_URL`,
    `INVARACT_TEST_SQLSERVER_URL` and `INVARACT_TEST_ORACLE_URL`;
  - the credentials: `INVARACT_TEST_JDBC_USER` and `INVARACT_TEST_JDBC_PASSWORD`, or a
    database's own (`INVARACT_TEST_SQLSERVER_USER`, ...).

  A database whose URL is not set has its tests cancelled.

**One location string for a table, read or written.** A JDBC table is located as
`jdbc:` + the connection URL + `/` + the table name:
`jdbc:jdbc:derby:memory:orders_db;create=true/ORDERS`. The URL's own `jdbc:` makes the prefix
appear twice; that is expected. A read has always been located this way
(`SparkPlanAdapter.jdbcLocationOf`, reading the relation's `JDBCOptions`); a write used to be
located by its whole options map rendered as text, which no contract could match and which
could put a password into an error message. Both now go through
`SparkPlanAdapter.jdbcLocation`, so they cannot drift apart. A save with neither a `path` nor
a JDBC `url` and `dbtable` is located as `<source class>(no path)`, with a diagnostic, and the
options map is never shown.

The format is `jdbc` on both sides (the provider's `DataSourceRegister.shortName()` for a
write; `SparkPlanAdapter.readFormatOf` for a read).

**Credentials are never part of a location.** A URL can carry them (`user:password@host`,
an Oracle thin URL's `user/password@`, its password taken whole when it is in double quotes as
Oracle needs for one with a `-`, `@` or `/`, or a `user`, `username`, `password` or `pwd` property in
its query or `;` properties). `Locations.withoutJdbcCredentials` (contract) leaves them out:

- of the location `SparkPlanAdapter.jdbcLocation` builds;
- of any `jdbc:` location compared through `Locations.canonical`.

So a contract declares the table without them, and one that still has them matches the same table.

**A read by `query` reads the query's tables.** `SparkPlanAdapter.jdbcQueryTables` parses the
query with Spark's own SQL parser and collects every table it names, those inside a `WITH`
clause and a subquery included. Two database habits are handled:

- **Identifiers in double quotes.** PostgreSQL and Oracle write them `b."id"`, and Spark's
  default SQL reads double quotes as a string. The query is parsed with double-quoted
  identifiers first (Spark's ANSI dialect, `spark.sql.ansi.doubleQuotedIdentifiers`), then with
  the default dialect.
- **A `prepareQuery` option.** Spark sends it ahead of the query, as SQL Server needs for a
  `WITH` clause. It is parsed with the query, so a table named only there is read too. The read is a read of each table, located as a `dbtable` read
of it is. The database computes the query's columns, so each is opaque with no source column:
the datasets are known, the column lineage is not.

openlineage-spark parses the query for column lineage too. Doing the same needs each table's
columns, which Invaract does not read from the database. A query Spark's parser cannot read
(another dialect's SQL) stays located by its text, which no contract declares.

**A JDBC catalog's table is the same location.** A table of a `JDBCTableCatalog`
(`spark.sql.catalog.pg.url=...`) is located from the catalog's URL and the table's name in the
database (`SparkPlanAdapter.tableLocationAndFormat`), so `INSERT INTO pg.public.orders` writes
the table `dbtable=public.orders` writes. Before this it was located by its catalog identifier,
with a diagnostic.

This pass covered what a contract needs to name a JDBC table and to check a job that reads or
overwrites one. It did not survey vendor-specific behaviour (type mapping per database,
`truncate`/`cascadeTruncate`, isolation levels, partitioned reads); those rows are marked ❓
below rather than assumed.

## JDBC operation-surface coverage ledger

| Operation | Status | Evidence / next step |
|---|---|---|
| `spark.read.jdbc(url, table, props)` / `format("jdbc").option("dbtable", ...)` | ✅ Covered | `LogicalRelation` over `JDBCRelation`, located by `jdbcLocationOf`. `JdbcConnectorSpec`'s "a JDBC table read and written is the same location to the contract", under `rejectUndeclaredInputs`. |
| `format("jdbc").option("query", ...)` | ✅ Covered | A read of each table the query names (`jdbcQueryTables`), its `prepareQuery` included; its columns opaque. `JdbcDatabasesSpec`'s query test, with a `WITH` clause and a subquery, on all four databases. On SQL Server the `WITH` clause goes in `prepareQuery`; on Oracle the identifiers are double-quoted. |
| `df.write.jdbc(url, table, props)`, `overwrite` | ✅ Covered | `SaveIntoDataSourceCommand` with `url` and `dbtable` options. `JdbcConnectorSpec`'s PASS/FAIL pair. |
| `df.write.jdbc(...)`, `append` | ✅ Covered | Same command and location. `JdbcDatabasesSpec`'s write test. |
| `df.write.jdbc(...)`, `ignore`/`error` | ❓ Not investigated | Same command and location; the save mode comes from `SaveMode` as for every other `save`. No test yet. |
| `INSERT INTO` a JDBC table through a catalog (`JDBCTableCatalog`) | ✅ Covered | `AppendData` over the catalog's `JDBCTable`, located from its URL and name. `JdbcDatabasesSpec`'s catalog test, on PostgreSQL. |
| `MERGE`/`UPDATE`/`DELETE` | 🚫 N/A | Spark has no row-level DML for the generic JDBC source. |
| Streaming read or write | 🚫 N/A | The generic JDBC source implements neither. |
| A save with no `path` and no `url`/`dbtable` | ✅ Covered | Located as `<source class>(no path)` with a diagnostic, never the options map. `JdbcConnectorSpec`'s location-precedence test. |

## JDBC feature-surface coverage ledger

| Feature | Status | Evidence / next step |
|---|---|---|
| Option names in any case (`URL`, `DBTable`) | ✅ Confirmed | The write's options are read case-insensitively, as Spark reads them. `JdbcConnectorSpec`'s location-precedence test. |
| Credentials in the options (`user`, `password`) | ✅ Confirmed not exposed | Neither the location nor any message is built from the options map. `JdbcConnectorSpec`'s FAIL test asserts the refusal text has no options in it. |
| Credentials in the URL | 🔧 Found and fixed | They were part of the location, so a refusal showed them and a contract had to repeat them. Now left out (`Locations.withoutJdbcCredentials`). `LocationsTest`, and `JdbcDatabasesSpec`'s credentials test. |
| Dataset names in OpenLineage | ✅ Confirmed | As openlineage-spark names them: `postgres://host:5432`, `sales.public.orders`; `mysql://host:3306`, `sales.orders`; `sqlserver://host:1433`, `master.dbo.orders`; `oracle://host:1521`, `FREEPDB1.orders`. `JdbcDatabasesSpec` on all four, and lineage-crosscheck's `NamingParitySpec` for every dialect. |
| Column names as the database reports them | ✅ Confirmed transparent | Derby upper-cases unquoted names (`ID`, `VALUE`); a contract declares them as the read reports them, and `spark.sql.caseSensitive=false` (the default) also lets lower-case declarations match. |
| Vendor type mapping (`NUMBER`, `VARCHAR2`, `TIMESTAMP WITH TIME ZONE`, ...) | ❓ Not investigated | Spark's per-dialect mapping decides the column types a read reports; only Derby was used. |
| `truncate=true` / `cascadeTruncate` on overwrite | ❓ Not investigated | Changes how Spark overwrites the table, not what the plan says; worth one test per dialect. |
| Partitioned reads (`partitionColumn`, `lowerBound`, `upperBound`, `numPartitions`) | ❓ Not investigated | Expected to be transparent (same relation, same location); unconfirmed. |
