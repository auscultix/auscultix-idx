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
    | `stream` | append-only, row, batched fsync | none | rows never change (no UPDATE), but DELETE removes old rows: ids go to `deleted.log` and are hidden from reads; `COMPACT` drops the files of the oldest parts once all their rows are gone (their chain links stay, so `VERIFY` still passes). For write-once data with retention, e.g. received traffic: about 2x the inserts/s of a default table |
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
  - Without a column list (`INSERT INTO t VALUES (...)`) the values go to the declared columns in order, as in SQLite
  - `INSERT OR IGNORE`, `INSERT OR REPLACE`
  - `ON CONFLICT (...) DO NOTHING` and `ON CONFLICT (...) DO UPDATE SET col = <val|excluded.col> [WHERE ...]`
- **UPDATE**: `UPDATE <tbl> SET col = <literal|expr>, ... [WHERE ...]`
- **DELETE**: `DELETE FROM <tbl> [WHERE ...]`
- **Transactions**: `BEGIN`, `COMMIT`, `ROLLBACK` (both single-request batches and stateful session-bound transactions). One transaction writes at a time; other writers wait up to `Catalog.BusyTimeout` (default 10s) before getting "database is locked".
  - A commit is one binary record (CRC32-checked) written over `tx_commit.log` and synced once, then applied to the tables, which sync their own files; the log is then emptied. After a crash the logged commit is applied again on open (applying it twice changes nothing); a torn record was never acknowledged and is dropped. A `tx_commit_journal.json` left by an older engine is still replayed.
  - `catalog.json` is not rewritten by commits that only add or change rows: on open the next auto-increment number is found again from the rows and the index file. It is rewritten when a commit (or a DELETE outside a transaction) removes a row whose number would otherwise be given out again, and on close.
  - Effect, a receiver-like transaction (500 inserts into a `stream` table plus two UPDATEs and an upsert): 31k → 40k rows/s.
- **Read-only open**: `dsl.OpenCatalogReadOnly(dir)` takes no lock and changes no file (no WAL file, no clean-up, index files read and never committed; an index file that is missing or out of date is built in memory), so several processes can read one folder at once. For data that is replaced whole and never written while read. Only reads are allowed; mutable tables only; a catalog with a commit still to apply is refused.
- **database/sql driver** (`import _ "auscultix-idx/pkg/sqldriver"`, `sql.Open("idx", dir)`): opens the catalog read-only, one opened catalog per `*sql.DB`. `?` parameters; values come back as from SQLite's driver (INTEGER int64, REAL float64, TEXT string, BLOB []byte, NULL nil).

## General SQL (SQLite semantics)

Statements the narrow grammar above does not read run on a general executor with SQLite's rules. The engine picks it on its own; nothing changes in the SQL.

- **When:** any statement the narrow parser refuses, every `SELECT` with a join, `GROUP BY`, `HAVING` or an aggregate (except `GROUP BY` on `analytics` and `timeseries` tables, which stay on the column store), and queries on `sqlite_master` / `sqlite_schema`.
- **Values:** NULL, integer, real and text, with column affinity as in SQLite (`'5' = 5` on an INTEGER column, integer division `7/2 = 3`, NULL in arithmetic and three-valued `AND`/`OR`). Results carry the type: `SELECT 1` returns the number 1.
- **Queries:** `alias.*`, any expression in the select list, `WHERE`, `ON`, `GROUP BY`, `HAVING` and `ORDER BY` (by expression, alias or position); `INNER`, `LEFT`, `CROSS` joins and `USING`; subqueries as tables, scalar values, `IN`, `EXISTS`, correlated or not; row values `(a, b) IN (SELECT ...)`; `UNION [ALL]`, `INTERSECT`, `EXCEPT`; `DISTINCT`; `LIMIT` / `OFFSET` as expressions.
- **Aggregates:** `COUNT`, `SUM`, `TOTAL`, `AVG`, `MIN`, `MAX`, `GROUP_CONCAT`, each with `DISTINCT`. Groups come out sorted by their key, and a bare column next to `MIN()` / `MAX()` comes from that row, as in SQLite.
- **Functions:** `COALESCE`, `IFNULL`, `NULLIF`, `IIF`, two-argument `MAX` / `MIN`, `ABS`, `SIGN`, `ROUND`, `LENGTH`, `LOWER`, `UPPER`, `TRIM` family, `REPLACE`, `SUBSTR`, `INSTR`, `TYPEOF`, `QUOTE`, `HEX`, `CHAR`, `UNICODE`, `PRINTF` / `FORMAT`; `CAST`; `LIKE` (with `ESCAPE`), `GLOB`, `BETWEEN`, `COLLATE NOCASE`.
- **Dates:** `CURRENT_DATE` / `TIME` / `TIMESTAMP`, `DATE`, `TIME`, `DATETIME`, `JULIANDAY`, `UNIXEPOCH`, `STRFTIME`, with time zones in the text (`+09:00`, `Z`) and the modifiers `±N days|hours|minutes|seconds|months|years`, `start of day|month|year`, `weekday N`, `localtime`, `utc`.
- **Writes:** `INSERT ... SELECT`, `REPLACE INTO`, `INSERT OR <policy>`, `DEFAULT VALUES`; `ON CONFLICT (...) DO UPDATE SET col = <expression over the old row and excluded.*> [WHERE ...]`; `UPDATE` and `DELETE` with any expression and subqueries in `SET` and `WHERE`. All of them work inside transactions and see rows written earlier in it.
- **Schema reading:** `sqlite_master` lists the application's tables (not the engine's `sys_` tables) with the `CREATE TABLE` text as written; `ALTER TABLE ADD COLUMN` adds the column to that text, as SQLite does, and fills the default into existing rows; `ALTER TABLE t DROP [COLUMN] c` removes a column (refused for key, unique, indexed and foreign-key columns, as in SQLite) and clears its values. `PRAGMA table_info(t)` / `table_xinfo(t)` return SQLite's columns; other pragmas (`foreign_keys`, `journal_mode`, ...) are accepted and return nothing.
- **Accepted and ignored in `CREATE TABLE`:** `WITHOUT ROWID`, `STRICT`.
- **Order:** `ORDER BY` on the fast path follows SQLite too: NULL first, numbers before text, text compared byte by byte (case matters unless `COLLATE NOCASE`), ties in row order.
- **Columns named `key` or `payload`:** a table that declares such a column stores it as an ordinary column; the engine's own document key and payload are used only by tables that do not.
- **BLOB as text:** the engine has no byte type. A value written as `\u2063blob:` followed by base64 (`BlobTextPrefix`) counts as a BLOB: `length()` gives its byte length and `typeof()` gives `blob`.
- **`sqlite_sequence`:** lists the last number each AUTOINCREMENT table handed out. `INSERT INTO sqlite_sequence(name, seq)` and `UPDATE sqlite_sequence SET seq = n WHERE name = t` raise it (never lower it), so a copy from SQLite does not hand out numbers of deleted rows again.
- **Real numbers in JSON:** a whole REAL value is written `2.0`, so clients read it back as a real number.
- **Reading only the rows needed:** a table in a join (or a single table) whose `=` conditions compare indexed TEXT or INTEGER columns with constants, parameters or earlier tables is read through those indexes, a value at a time, instead of whole (`JOIN vulnerability v ON v.id = ap.vuln_id` looks up each `vuln_id`); a value of another type (REAL) reads the whole table instead. `col IN (list)` of constants or parameters is read the same way, a value of the list at a time. Of several indexed `=` / `IN` conditions ANDed together, one that gives few rows is used alone. A `LIMIT` without `ORDER BY`, `DISTINCT`, `GROUP BY` or aggregates reads rows in row order and stops when it has enough; `LIMIT 0` reads none.
- **Missing columns:** a table with declared columns only (a plain or `record` table, not filled by a pipeline) reports `no such column` for a name it does not have, as SQLite does, also with `LIMIT 0` (how clients check whether a column exists). Other tables read a missing name as NULL.
- **Join results** are keyed by plain column names (`cve`, not `a.cve`), as SQLite names them; a repeated name gets a suffix (`name:1`). `Result.Columns` lists the names in order.
- **Not yet:** window functions (`OVER (...)`), `FILTER`, `WITH` (common table expressions), `RETURNING`, subqueries inside `ON CONFLICT DO UPDATE`, and the `sqlite_sequence` table. A column named `key`, `payload` or `doc_id` clashes with the engine's own fields.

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

## Rules over time (windows and sequences)

Rules in a matcher's rules table can look across rows as well as at one row. They need the source rows' time: `CREATE MATCHER ... WITH (time='ts')`, or a timeseries table's time column by default. Times can be numbers (seconds, milliseconds, microseconds or nanoseconds since 1970, told apart by size) or dates (`2026-12-12T09:00:00Z`, `2026-12-12 09:00:00`; without a zone, UTC).

| rule column | meaning |
|---|---|
| `window` | how far back to look: `90` (seconds), `30s`, `5m`, `1h`, `1d` |
| `group_by` | columns that form a group, e.g. `src` or `src,dst` (default: one group) |
| `count` | alert when this many matches fall in the window, per group |
| `distinct` | with `count`: alert when this many different values of the column are seen (one source reaching many ports) |
| `after` | rule ids that must match first, in this order, within the window of the first; this rule's match completes the sequence |
| `alert` | `0`: the rule writes no alert of its own (a step that only feeds sequences) |

```sql
INSERT INTO rules (id, target, contains, alert) VALUES ('fail', 'msg', 'login failed', 0), ('ok', 'msg', 'login ok', 0);
INSERT INTO rules (id, target, contains, window, group_by, count) VALUES ('brute', 'msg', 'login failed', '60s', 'src', 5);
INSERT INTO rules (id, cond, window, group_by, count, distinct) VALUES ('scan', 'dst_port > 0', '10s', 'src', 20, 'dst_port');
INSERT INTO rules (id, target, contains, window, group_by, after) VALUES ('takeover', 'msg', 'config changed', '5m', 'usr', 'fail,ok');
```

- The single-row part of a rule (contains, regex, hex, cond, target) works as before and decides which rows count.
- Alerts carry `first_id` (the row that opened the window or sequence), `src_id` (the row that completed it), `count`, `grp` (the group values, comma separated), `first_time` and `last_time`, plus the kept columns of the completing row.
- A rule fires once and starts over for that group. Each group keeps one partial sequence; a repeat of the first step while only that step has been seen moves the start forward. A step may appear more than once (`after='a,a'`); one row advances a sequence by one step at most.
- The window holds the matches within `window` of the newest time seen, so rows may arrive slightly out of order.
- Rows whose time is missing or unreadable are left out of rules over time (counted in the matcher status as `NoTime`).
- Restarts: the checkpoint also records the first row the open windows still need; after a restart (clean or not) those rows are read again without writing alerts, so the state is the same as before.
- Changing a rule resets only that rule's open windows. Rule errors (bad window, `count` without `window`, unknown steps in `after`, no time column) are reported in the matcher status.
- Cost: about 0.7 µs per match fed to rules over time (10,000 groups); groups with nothing left in their window are dropped, and at most 100,000 groups per rule are kept (the oldest go first).

## Foreign keys

```sql
CREATE TABLE scans (id INTEGER PRIMARY KEY AUTOINCREMENT,
  project_id INTEGER NOT NULL REFERENCES projects(id) ON DELETE CASCADE, ...);
CREATE TABLE findings (..., component_id INTEGER,
  FOREIGN KEY (component_id) REFERENCES components ON DELETE SET NULL);
```

- `ON DELETE CASCADE` deletes the rows pointing at a deleted row (and so on down), `SET NULL` clears the column, `NO ACTION` / `RESTRICT` (the default) refuses the delete while rows point at it.
- A delete with such work runs as one transaction (inside an open transaction it is part of it), so it happens entirely or not at all.
- Without a column, `REFERENCES t` means t's primary key. Single-column keys only; `ON UPDATE` accepts only `NO ACTION` / `RESTRICT`; `SET DEFAULT` is refused.
- `INSERT` and `UPDATE` check that a non-NULL value points at an existing row (inside a transaction, rows written earlier in it count); otherwise `FOREIGN KEY constraint failed`.

## Indexes over several columns, unique indexes

- `CREATE INDEX ix ON t(a, b)` gives `a` and `b` an index each (an index made before only on `a` gets `b` when the statement runs again); rows are always checked against the whole condition, so the indexes narrow the search. Of several `=` conditions on indexed columns, one that gives at most 2048 rows is read alone and the others are checked on its rows, so `eco = 'npm' AND name = 'x'` does not read every npm row.
- `CREATE UNIQUE INDEX ux ON t(a, b)` adds a UNIQUE constraint over the columns after checking the rows already there (duplicates: refused). It is kept in the catalog like a table's `UNIQUE (a, b)`.

## Talking over standard input/output

`auscultix-idx serve -stdio -db <dir>` answers the framed RPC (see the clients) on its standard input and output, with no network port and no token, and ends when its input closes. Frames are never compressed in this mode, so a client needs no zstd. `clients/python` has `AuscultixPipeClient`, which starts the engine this way. Useful where local TCP connections are unreliable or unwanted (a desktop app that owns its data).

Sessions on one stream: a request that names a session runs in that session's transaction; a request without one runs outside every session (it does not see another session's uncommitted rows).

## System tables (monitoring)

Tables whose names start with `sys_` belong to the engine: users read them with SQL, and INSERT, UPDATE, DELETE, CREATE, ALTER, DROP and indexes on them are refused. `serve` fills them every 10 seconds (`-monitor 10s`, `0` turns it off); in Go, `Catalog.StartMonitor`.

| table | content | kept |
|---|---|---|
| `sys_tables` | every table now: `rows`, `disk_bytes`, `segments`, `columns`, `indexes`, `system` (1 for sys_ tables) | refreshed each minute and when a table is created or dropped |
| `sys_table_history` | `name`, `rows`, `disk_bytes` each hour | 365 days |
| `sys_metrics` | each sample: `cpu_proc`, `cpu_sys` (%), `mem_proc` (bytes), `mem_sys_used`, `mem_sys_total`, `mem_sys_pct`, `heap`, `goroutines` | 24 hours |
| `sys_metrics_1m`, `sys_metrics_1h` | per minute / hour: `samples`, `cpu_proc_avg`/`_max`, `cpu_sys_avg`/`_max`, `mem_proc_avg`/`_max`, `mem_sys_pct_avg`/`_max`, `mem_sys_total`, `heap_max`, `data_rows`, `data_bytes` (user tables) | 30 days / 365 days |

- `cpu_proc` is the engine's share of the whole machine (all cores = 100); `cpu_sys` is the machine's. `mem_proc` is the engine's resident memory (working set).
- `t` is milliseconds since 1970 (indexed), `at` the local time as text: `SELECT * FROM sys_metrics WHERE t > ? ORDER BY t`.
- Readings come from Windows system calls or `/proc` on Linux; elsewhere CPU and memory are 0.
