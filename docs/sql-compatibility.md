# auscultix-idx SQL Compatibility Reference

`auscultix-idx` rejects unsupported SQL syntax and unknown functions with an explicit error (never silently misinterprets unknown tokens as column names).

## Supported DDL
- `CREATE TABLE [IF NOT EXISTS] <tbl> (<col> <TYPE> [PRIMARY KEY [AUTOINCREMENT]] [UNIQUE] [NOT NULL] [DEFAULT <val>], ..., [PRIMARY KEY (...)], [UNIQUE (...)]) [WITH (type=..., mode=mutable|append_only, layout=hybrid|row|columnar, sync=never|batch|always, fulltext=all|none|<cols>, time=<col>)]`
  - `NOT NULL` is enforced on INSERT and UPDATE. `DEFAULT` takes a literal, a signed number, `NULL`, `TRUE`/`FALSE`, `CURRENT_TIMESTAMP`/`CURRENT_DATE`/`CURRENT_TIME` (UTC), optionally in parentheses; it fills columns an INSERT does not name (an explicit `NULL` stays `NULL`).
  - **Table types** (`type=`) set storage defaults and rules by purpose; explicit `mode`/`layout`/`sync` still win:

    | type | storage | full-text | rules |
    |---|---|---|---|
    | `record` | mutable, hybrid (rows + column chunks) | none | look-ups through the primary key and `CREATE INDEX` columns |
    | `log` | append-only, row, batched fsync | none | no UPDATE/DELETE, hash-chained parts (`VERIFY`) |
    | `analytics` | mutable, columnar | none | zone-map aggregates |
    | `search` | mutable, hybrid | all text columns, or `fulltext='a,b'` | |
    | `kv` | mutable, row | none | exactly one PRIMARY KEY column |
    | `timeseries` | append-only, row, batched fsync | none | `time='<col>'` required, NOT NULL and indexed |

    Without `type` a table keeps the original behaviour (hybrid layout, every field in the full-text index).
  - Columns not in the full-text index are still searched correctly (`=`, `CONTAINS`, `MATCH`, `LIKE`) by scanning.
- `CREATE INDEX [IF NOT EXISTS] <idx> ON <tbl> (<col>)`: a sorted index used for `=`, `IN`, `<`, `<=`, `>`, `>=`, `BETWEEN`, `AND`/`OR` and join columns. The primary key, single-column UNIQUE keys, the auto-increment column and a timeseries time column are indexed automatically. Indexes are saved on clean close and reloaded on open.
- `ALTER TABLE <tbl> ADD [COLUMN] <col> <TYPE>`
- `DROP TABLE [IF EXISTS] <tbl>`
- `SHOW TABLES`, `DESCRIBE <tbl>`
- `COMPACT <tbl>`, `SEAL <tbl>`, `VERIFY <tbl>`, `STATS <tbl>`, `BACKUP TO '<dir>'`

## Supported DML & Queries
- **Bind Parameters**: `?` and `$1` (including `NULL`)
- **SELECT**:
  - `SELECT DISTINCT`, `*`, column aliases (`AS`), `COUNT(*)`, `COUNT(col)`, `COUNT(DISTINCT col)`, `SUM`, `AVG`, `MIN`, `MAX`
  - Scalar expressions: `COALESCE(...)`, `IFNULL(...)`, `CASE [expr] WHEN ... THEN ... ELSE ... END`, `LOWER(...)`, `UPPER(...)`, `SUBSTR(...)`, `LENGTH(...)`, `||` concatenation, arithmetic (`+`, `-`, `*`, `/`, `%`)
  - `INNER JOIN` / `LEFT JOIN` (single or chained) with multi-condition `ON` (`AND`/`OR`, column comparisons and bound parameters)
  - `WHERE` with `=`, `!=`, `<>`, `<`, `<=`, `>`, `>=`, `LIKE`, `CONTAINS`, `MATCH` (inverted index), `IN (...)`, `IN (SELECT ...)`, `NOT IN (...)`, `BETWEEN ... AND ...`, `IS [NOT] NULL`, `AND`, `OR`, `NOT`
  - `GROUP BY`, `HAVING`, `ORDER BY ... [ASC|DESC] [COLLATE NOCASE|BINARY]`, `LIMIT`, `OFFSET` (no default row cap when `LIMIT` is omitted)
- **INSERT**:
  - Multi-row `VALUES (...), (...)`
  - `INSERT OR IGNORE`, `INSERT OR REPLACE`
  - `ON CONFLICT (...) DO NOTHING` and `ON CONFLICT (...) DO UPDATE SET col = <val|excluded.col> [WHERE ...]`
- **UPDATE**: `UPDATE <tbl> SET col = <literal|expr>, ... [WHERE ...]`
- **DELETE**: `DELETE FROM <tbl> [WHERE ...]`
- **Transactions**: `BEGIN`, `COMMIT`, `ROLLBACK` (both single-request batches and stateful session-bound transactions). One transaction writes at a time; other writers wait up to `Catalog.BusyTimeout` (default 10s) before getting "database is locked".
