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
    | `timeseries` | append-only, hybrid, batched fsync | none | `time='<col>'` required, NOT NULL and indexed |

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

## Column storage (hybrid and columnar layouts)
Each segment stores its fields column by column, after Parquet and ORC:
- **Pages** of 4096 rows, each with row and null counts and a numeric or text (lower-cased) min/max.
- **Encodings** before zstd: integers as zig-zag deltas; repetitive text through a sorted per-column dictionary with bit-packed ids; other text length-prefixed. NULL is a per-page bitmap, so `''` stays distinct from `NULL`.
- **Bloom filter** per column over the lower-cased values (`colmeta.json` holds pages and statistics; `columns.zst` holds chunks, dictionaries and filters).
- Indexed `SELECT`s and joins that name their columns read only those columns' pages for the matching rows instead of unpacking whole row blocks; aggregates read columns for rows on disk and include rows not yet flushed.
- Segments written by earlier builds (one zstd frame per column) are still read; the fast paths skip them (they stored `''` as NULL) and compaction rewrites them in the current format.

## Streaming ingest (append-only tables: `log`, `timeseries`)
- A multi-row `INSERT` (and `UPDATE`, and a transaction's commit) writes all its rows and then syncs once, instead of once per row; concurrent writers share one fsync.
- When the buffer reaches a part's size it is frozen and sealed (compressed, written, hash-chained) in the background while new rows go to a fresh buffer and WAL file; readers see frozen rows until the part is committed. If the buffer reaches twice the part size while a seal runs, writers wait for it.
- A failed seal keeps its rows buffered and in their WAL files; the next seal covers them, and `SEAL`/close report the error. After a crash during a seal, opening drops the unfinished part and replays both WAL files.
- WAL records are binary (JSON records written by earlier builds are still replayed), for both append-only and mutable tables.
- Measured with 200k capture-like rows (5 fields + 200-byte payload) while a reader polls a time window: Go API 104k rows/s (sync per batch), SQL `INSERT` of 500 rows into a `timeseries` table 64k rows/s, window query 4.7 ms on average during ingest (`IDX_STREAMBENCH=200000 go test ./pkg/dsl -run TestStreamBench -v`).
