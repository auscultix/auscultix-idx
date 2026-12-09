# `auscultix-idx` Universal Wire Protocol (Socket RPC & HTTP/JSON)

Any language (Python, Node.js, Rust, Java, C#, Go) can connect to `auscultix-idx serve` over **Framed Socket RPC** (default `:8485`) or **HTTP/JSON** (default `:8484`).

## 1. Framed Socket RPC (`TCP` / `Unix Domain Socket`)

Every request and response uses a fixed **12-byte little-endian header**:

| Offset | Size | Field | Description |
|---|---|---|---|
| `0..1` | 2B | `Magic` | `'A'`, `'X'` (`0x41 0x58`) |
| `2` | 1B | `VerFlags` | Low nibble `0x0F` = version (`1`); High nibble `0x10` = Zstd-compressed payload |
| `3` | 1B | `Op` | `1`=Ping, `2`=CreateSession, `3`=RevokeSession, `4`=Query, `5`=Stats, `6`=Auth |
| `4..7` | 4B | `ReqID` | `uint32` LE correlation ID |
| `8..11` | 4B | `Length` | `uint32` LE payload length in bytes (max 32 MiB) |
| `12..` | N B | `Payload` | UTF-8 JSON (or Zstd-compressed JSON if `VerFlags & 0x10 != 0`) |

### Operations
- `Op=6 (Auth)`: `{"token":"..."}` -> `{"ok":true}`
- `Op=2 (CreateSession)`: `{"clientId":"...", "readOnly":false, "ttl":1800000000000}` -> `{"ok":true, "session":{"id":"sess_...", ...}}`
- `Op=4 (Query)`: `{"sessionId":"sess_...", "sql":"SELECT ...", "all":false, "readOnly":false}` -> `{"ok":true, "result":{...}}`
- `Op=1 (Ping)`: empty -> `{"ok":true}`
- `Op=5 (Stats)`: empty -> `{"ok":true, "stats":{...}}`

## 2. HTTP/JSON API
- `GET /v1/health`
- `POST /v1/sessions` / `GET /v1/sessions` / `DELETE /v1/sessions/{id}`
- `POST /v1/query` (`Authorization: Bearer <token>` or `X-Auth-Token: <token>`, `X-Session-ID: sess_...`)
