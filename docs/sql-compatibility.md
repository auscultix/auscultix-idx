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
- `CREATE INDEX [IF NOT EXISTS] <idx> ON <tbl> (<col>)`: a sorted index used for `=`, `IN`, `<`, `<=`, `>`, `>=`, `BETWEEN`, `AND`/`OR` and join columns. The primary key, single-column UNIQUE keys, the auto-increment column and a timeseries time column are indexed automatically. Indexes live in a B+tree file per table (see *Secondary index file* below).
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

## Unstructured data
Rows keep their payload exactly as received, in any format (bytes, text, frames, JSON). Formats say how to read it; they are data, added with SQL, not code.

- Table types: `document` (mutable; the payload must be a JSON object or array) and `raw` (append-only, batched fsync, any bytes; `parse='<format>'` names its format).
- Paths: `col->'$.a.b[0]'` gives JSON, `col->>'$.a.b'` gives the value (text, number, `true`/`false`; NULL when missing). Keys match case-insensitively; `[#-1]` is the last element; `$.` may be left out. A path, or any function expression such as `json_extract(payload,'$.n')`, can be used in `WHERE`, `ORDER BY`, `GROUP BY`, aggregates and `CREATE INDEX` (the index is kept up to date and survives reopening).
- JSON functions: `json`, `json_extract`, `json_type`, `json_array_length`, `json_valid`, `json_object`, `json_array`, and for partial updates `json_set`, `json_insert`, `json_replace`, `json_remove`, `json_patch` (RFC 7396), e.g. `UPDATE t SET payload = json_set(payload, '$.dev.fw', '2.0') WHERE ...`.
- Formats: built in `json`, `kv`, `csv`, `text`, `hex`; more with `CREATE FORMAT name WITH (kind='regex'|'kv'|'csv'|'binary'|'json', ...)` (see `pkg/dsl/format.go`; binary fields are `name:type@offset[:length][&mask][>>shift]`), `DROP FORMAT`, `SHOW FORMATS`. `parse(payload, 'name')` returns the parsed tree as JSON, e.g. `WHERE parse(payload,'fw')->>'$.act' = 'DROP'`.
- Pipelines: `CREATE PIPELINE p FROM raw_table INTO table WITH (format='name', keep='col,...', errors='keep'|'skip'|'stop', batch='1000')` parses each new durable row of an append-only table as it is written (writes signal the pipeline; a timer catches writes made through the Go API). Output rows get `src_id`, the kept columns, the parsed top-level values as columns and the parsed tree as JSON payload. Pipelines resume after a restart from a checkpoint (and, for an append-only target, from the newest target row, so a crash repeats nothing; for a mutable target make `src_id` unique). `SHOW PIPELINES` gives checkpoint, lag, processed, failed, state. `DROP PIPELINE p`. Tables used by a pipeline cannot be dropped.
- Go API: `Catalog.Subscribe(table, afterID, batch, fn)` calls fn with each batch of new durable rows of an append-only table, in id order (used by pipelines; rule matching builds on it).
- Measured with 100k rows (`IDX_DOCBENCH=100000 go test ./pkg/dsl -run TestDocBench -v`): 28k documents/s inserted; path lookup 506 ms without an index, 2.5 ms with one; raw frames 129k rows/s; a binary-format pipeline parses 63k rows/s.

## Rule matching (many rules against streaming rows)
Rules are rows of a table, so thousands are loaded with `INSERT` and changed with `UPDATE`/`DELETE`; a running matcher picks up the change before its next batch.

- `CREATE MATCHER m FROM <append-only table> RULES <rules table> INTO <alerts table> WITH (keep='dev,t', rule_cols='name,severity', start='beginning'|'now', batch='1000')`, `DROP MATCHER`, `SHOW MATCHERS` (rules in use, rules left out with the first error, rules without a prefilter literal, checkpoint, lag, rows checked, alerts).
- Rule columns: `id`, `target` (payload by default; or a column, a path such as `payload->>'$.http.uri'`, or an expression such as `parse(payload,'fw')->>'$.msg'`), `contains` (a literal or a JSON array of literals that must all occur), `hex` (bytes), `regex` (RE2: linear time, no look-around or back-references), `nocase`, `cond` (a SQL condition on the row, e.g. `dev = 'pump' AND len > 1000`), `enabled`. All given parts must hold. Other rule columns listed in `rule_cols` are copied to the alert.
- Alert rows: `rule_id`, `src_id`, `end` (offset just past the match), kept source columns, rule columns. One alert per rule and row. Matchers resume after a restart; with an append-only alerts table a crash between writing alerts and saving the checkpoint repeats nothing.
- How it scales (`pkg/match`): rules are indexed, not rows (percolator). Each rule gives its longest required literal (from `contains`/`hex`, or read out of the regular expression) to an Aho-Corasick automaton; one pass over a row finds the few rules that can match, and only those are checked in full. Rules with no usable literal (under 3 bytes) are checked on every row. Speed does not depend on the number of rules: 10,000 or 100,000 rules match about 330k rows/s (65 MB/s) of 200-byte rows on one core (`IDX_MATCHBENCH=100000 go test ./pkg/match -run TestMatchBench -v`); through SQL, writing and matching 100k rows against 10,000 rules runs at 90k rows/s (`IDX_MATCHERBENCH=100000 go test ./pkg/dsl -run TestMatcherBench -v`).

## Tokenizing rules (analyzers)

How a column's text is split into index terms is defined as data and chosen per column.

```sql
CREATE ANALYZER kr WITH (tokenizer='ngram', min='2', max='2', filters='lower')
CREATE ANALYZER kv WITH (tokenizer='pattern', pattern='[\s,;=]+', filters='lower,stop,length', stopwords='the,a', min_len='2')
CREATE TABLE frames (msg TEXT, tag TEXT) WITH (type='raw', analyzers='payload=bytes3, msg=kr, tag=kv')
SELECT analyze('Pump-01 경보', 'word')      -- ["pump","01","경보"]
SHOW ANALYZERS
DROP ANALYZER kv
```

- Tokenizers: `standard` (the default rules), `word` (letters and digits), `whitespace`, `keyword` (the whole value), `pattern` (`pattern=`, `mode=split|match`; with `match` the first group, or the whole match, is the term), `ngram` (characters, `min=`/`max=`), `bytes` (bytes, `min=`/`max=`; for binary data).
- Filters, applied in order: `lower`, `compound` (adds the parts of `a-b_c`), `stop` (`stopwords=`), `length` (`min_len=`/`max_len=`), `truncate` (`max_len=`).
- Built in: `standard`, `word`, `whitespace`, `keyword`, `trigram`, `bigram` (characters, lowercased), `bytes3`, `bytes4` (bytes, ASCII lowercased).
- A table keeps a copy of each analyzer it uses: redefining or dropping one later never changes how an existing table was indexed. `payload` can have an analyzer too.
- A column with its own analyzer: `=` and `MATCH` use the index through the same rules. `CONTAINS` uses the index when the analyzer is an n-gram one (`ngram`, `bytes`, filters only `lower`) and the needle is at least as long as the n-grams; otherwise it scans. Results are always checked against the row, so the index only narrows the search.
- Under the standard rules `CONTAINS` always scans (a substring is not a word).
- `CONTAINS` ignores case for text; when either side is not valid UTF-8 (binary data) only ASCII letters fold and other bytes compare exactly.
- Cost (200,000 rows of 200 bytes): with `trigram` on log-like text, `CONTAINS` 380 ms → 11 ms, writes 91k → 21k rows/s, disk 13 → 80 MB. With `bytes3` on random binary data (the worst case), 250 ms → 6 ms, 69k → 3.7k rows/s, 41 → 283 MB.

Index files: segments keep the term dictionary in blocks of 128 sorted terms with shared prefixes removed (`termdict.dat`, zstd per block); only each block's first term stays in memory (`termidx.zst`), and a lookup reads one block. Posting lists of up to 4 rows are stored inside the dictionary; longer ones go in `postings.dat`. Segments written with the older whole-dictionary format (`terms.zst`) are still read.

### Secondary index file (B+tree)

Column indexes and UNIQUE/PRIMARY KEY lookups of a table are kept in `index.bt`, a B+tree in 4 KB pages.

- Crash-safe: changes are copy-on-write. A commit writes the changed pages to free pages, syncs, then writes one of two alternating meta pages and syncs again, so a crash at any point leaves the previous commit whole. Every page has a CRC32 checksum; a damaged or unreadable file is rebuilt from the rows.
- Recent changes stay in memory and are committed when they grow past a quarter of the index (at least 4096) and when the table closes. Before each commit the table is synced and its next row id is recorded; on open only rows from that id on are indexed again.
- After a crash the file may still list rows deleted after its last commit. Lookups always re-check rows against the query, and a unique-key entry read from the file is confirmed against the row, so this never changes results.
- Pages store the start their keys share once (index keys all begin with the column name). A key and its value are at most 1000 bytes; text values are indexed by their first 200 bytes (lookups stay a superset and rows are re-checked).
- Measured (300,000 rows, four indexed columns plus a UNIQUE key, compared with the earlier in-memory indexes): open after a clean close 245 → 25 ms; indexes after a crash 4.1 s rebuild → about 15 ms catch-up (3,500 rows); memory after open 80 → 14 MB; writes 47k → 36–40k rows/s; file 82 MB (about a third of it free pages kept for reuse). The earlier `index.snap` file is removed on open.
