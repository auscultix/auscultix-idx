# auscultix-idx

High-speed, crash-safe storage, inverted-index, columnar analytics, and SQL/DDL engine written in Pure Go (`CGO_ENABLED=0`). Designed to replace SQLite for unstructured and semi-structured security data (SBOM, SAST, audit logs, and raw artifacts) across Windows, Linux, and macOS.

## Features
- **Dual Storage Modes (`mode`)**:
  - `mutable` (`pkg/store`): Upsert/Update/Delete via tombstones, background & non-blocking Compaction, `MANIFEST.json` atomic commits.
  - `append_only` (`pkg/appendlog`): WORM immutable log with SHA-256 hash-chained parts (`chain.json`) and `VERIFY` integrity checks.
- **Selectable Layouts (`layout`)**:
  - `row`: 32KB Zstd blocks (`docs.zst`) + Bloom filter + sorted term dictionary + Delta-Varint posting lists.
  - `columnar`: Dictionary-encoded Zstd columns (`columns.zst`) + per-segment Min/Max `ZoneMap` pruning for zero-payload `GROUP BY` / `COUNT` / `SUM` / `AVG` / `MIN` / `MAX`.
  - `hybrid`: Both row/inverted-index and columnar storage together.
- **Crash-Safe Filesystem**:
  - Cross-platform exclusive directory locking (`LOCK`: Windows `LockFileEx` / Unix `flock`).
  - Staged `.tmp` segment writes with `fsync` + atomic `os.Rename`.
  - Generational WAL rotation, configurable `SyncPolicy` (`never` | `batch` | `always`), tail-truncation recovery, and per-file IEEE CRC32 verification.
  - Reference-counted segment readers (`Acquire`/`Release`) for safe concurrent reads during compaction on Windows.
- **SQL DSL & DDL Catalog (`pkg/dsl`)**:
  - `CREATE TABLE ... WITH (mode='...', layout='...', sync='...')`, `ALTER TABLE ... ADD COLUMN`, `DROP TABLE`, `SHOW TABLES`, `DESCRIBE`, `BACKUP TO '...'`.
  - `SELECT` (full-text `MATCH`, `WHERE`, `GROUP BY`, `HAVING`, `ORDER BY`, `LIMIT`, `OFFSET`, `INNER/LEFT JOIN`), `INSERT`/`UPSERT`/`APPEND`, `UPDATE`, `DELETE`, `BEGIN`/`COMMIT`/`ROLLBACK`.
- **Polyglot Connector & Session Server (`pkg/connector`)**:
  - Pooled connections, `ReadOnly` RBAC, sliding-TTL sessions, `AuthToken`, and optional TLS.
  - Dual transport: **HTTP/JSON** (`:8484`) and **Framed Binary Socket RPC** (`:8485`, 12-byte `AX` header with automatic Zstd compression).
  - Reference clients in [Python](clients/python/auscultix_idx_client.py) and [TypeScript](clients/ts/auscultix_idx_client.ts); wire spec in [docs/protocol.md](docs/protocol.md).

## Quick Start
```powershell
# Run tests
$env:CGO_ENABLED="0"; go test -count=1 -v ./...

# Build binary
$env:CGO_ENABLED="0"; go build -o auscultix-idx.exe ./cmd/auscultix-idx

# Run 50,000-doc benchmark
.\auscultix-idx.exe bench -n 50000

# Start HTTP + Framed Socket RPC server
.\auscultix-idx.exe serve -db idx_catalog -addr :8484 -rpc-addr :8485
```
