# auscultix-idx SQL Compatibility Reference

`auscultix-idx` rejects unsupported SQL syntax and unknown functions with an explicit error (never silently misinterprets unknown tokens as column names).

## Supported DDL
- `CREATE TABLE [IF NOT EXISTS] <tbl> (<col> <TYPE> [PRIMARY KEY [AUTOINCREMENT]] [UNIQUE] [NOT NULL] [DEFAULT <val>], ..., [PRIMARY KEY (...)], [UNIQUE (...)]) [WITH (mode=mutable|append_only, layout=hybrid|row|columnar, sync=never|batch|always)]`
- `CREATE INDEX [IF NOT EXISTS] <idx> ON <tbl> (<col>)`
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
- **Transactions**: `BEGIN`, `COMMIT`, `ROLLBACK` (both single-request batches and stateful session-bound transactions)
