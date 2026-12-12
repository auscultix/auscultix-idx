"""Zero-dependency Python client for auscultix-idx Framed Socket RPC & HTTP/JSON."""

from __future__ import annotations

import json
import socket
import struct
import subprocess
import threading
import urllib.request
from typing import Any, Dict, List, Optional

_MAGIC = b"AX"
_VER = 1
_FLAG_ZSTD = 0x10

OP_PING = 1
OP_CREATE_SESSION = 2
OP_REVOKE_SESSION = 3
OP_QUERY = 4
OP_STATS = 5
OP_AUTH = 6


class AuscultixRPCClient:
    """Persistent TCP/Unix socket client using the 12-byte AX binary frame."""

    def __init__(self, host: str = "127.0.0.1", port: int = 8485, auth_token: str = "", timeout: float = 30.0) -> None:
        self._sock = socket.create_connection((host, port), timeout=timeout)
        self._sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self._seq = 0
        self.session_id: Optional[str] = None
        if auth_token:
            self.authenticate(auth_token)

    def close(self) -> None:
        self._sock.close()

    def __enter__(self) -> "AuscultixRPCClient":
        return self

    def __exit__(self, *_: Any) -> None:
        self.close()

    def _recv_exact(self, n: int) -> bytes:
        buf = bytearray()
        while len(buf) < n:
            chunk = self._sock.recv(n - len(buf))
            if not chunk:
                raise ConnectionError("socket closed by auscultix-idx")
            buf.extend(chunk)
        return bytes(buf)

    def _call(self, op: int, body: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
        self._seq += 1
        req_id = self._seq
        payload = json.dumps(body).encode("utf-8") if body is not None else b""
        hdr = _MAGIC + struct.pack("<BBII", _VER, op, req_id, len(payload))
        self._sock.sendall(hdr + payload)

        rhdr = self._recv_exact(12)
        if rhdr[:2] != _MAGIC:
            raise ValueError("invalid RPC magic")
        ver_flags, _, got_id, length = struct.unpack("<BBII", rhdr[2:12])
        if got_id != req_id:
            raise ValueError(f"mismatched req_id {got_id} != {req_id}")
        raw = self._recv_exact(length) if length > 0 else b"{}"
        if ver_flags & _FLAG_ZSTD:
            try:
                import zstandard  # optional if large payloads trigger server compression
                raw = zstandard.ZstdDecompressor().decompress(raw)
            except ImportError as exc:
                raise RuntimeError("server sent zstd-compressed RPC frame; install 'zstandard'") from exc
        resp = json.loads(raw.decode("utf-8"))
        if not resp.get("ok", False):
            raise RuntimeError(resp.get("error", "unknown RPC error"))
        return resp

    def authenticate(self, token: str) -> None:
        self._call(OP_AUTH, {"token": token})

    def ping(self) -> bool:
        return bool(self._call(OP_PING).get("ok"))

    def begin_session(self, client_id: str = "python-sdk", read_only: bool = False) -> Dict[str, Any]:
        resp = self._call(OP_CREATE_SESSION, {"clientId": client_id, "readOnly": read_only})
        self.session_id = resp["session"]["id"]
        return resp["session"]

    def exec(self, sql: str, params: Optional[List[Any]] = None, read_only: bool = False) -> Dict[str, Any]:
        body: Dict[str, Any] = {
            "sessionId": self.session_id or "",
            "readOnly": read_only,
            "sql": sql,
        }
        if params is not None:
            body["params"] = params
        resp = self._call(OP_QUERY, body)
        return resp["result"]

    def exec_all(self, sql: str, params: Optional[List[Any]] = None, read_only: bool = False) -> List[Dict[str, Any]]:
        body: Dict[str, Any] = {
            "sessionId": self.session_id or "",
            "readOnly": read_only,
            "sql": sql,
            "all": True,
        }
        if params is not None:
            body["params"] = params
        resp = self._call(OP_QUERY, body)
        return resp["results"]


class AuscultixHTTPClient:
    """HTTP/JSON client wrapper for auscultix-idx /v1 endpoints."""

    def __init__(self, base_url: str = "http://127.0.0.1:8484", auth_token: str = "") -> None:
        self.base_url = base_url.rstrip("/")
        self.auth_token = auth_token
        self.session_id: Optional[str] = None

    def _req(self, method: str, path: str, body: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
        data = json.dumps(body).encode("utf-8") if body is not None else None
        headers = {"Content-Type": "application/json"}
        if self.auth_token:
            headers["Authorization"] = f"Bearer {self.auth_token}"
        if self.session_id:
            headers["X-Session-ID"] = self.session_id
        req = urllib.request.Request(self.base_url + path, data=data, headers=headers, method=method)
        with urllib.request.urlopen(req) as resp:
            return json.loads(resp.read().decode("utf-8"))

    def begin_session(self, client_id: str = "python-http", read_only: bool = False) -> Dict[str, Any]:
        sess = self._req("POST", "/v1/sessions", {"clientId": client_id, "readOnly": read_only})
        self.session_id = sess["id"]
        return sess

    def exec(self, sql: str, params: Optional[List[Any]] = None) -> Dict[str, Any]:
        body: Dict[str, Any] = {"sessionId": self.session_id or "", "sql": sql}
        if params is not None:
            body["params"] = params
        return self._req("POST", "/v1/query", body)


class AuscultixPipeClient:
    """Starts `auscultix-idx serve -stdio -db <dir>` as a child process and talks to it over
    its standard input/output: no network, no port, no token. The engine ends when this
    client closes (or this process ends). Calls are serialized with a lock."""

    def __init__(self, exe: str, db_dir: str, stderr: Any = None) -> None:
        flags = getattr(subprocess, "CREATE_NO_WINDOW", 0)
        self._proc = subprocess.Popen([exe, "serve", "-stdio", "-db", db_dir], stdin=subprocess.PIPE,
                                      stdout=subprocess.PIPE, stderr=stderr if stderr is not None else subprocess.DEVNULL,
                                      creationflags=flags)
        self._lock = threading.Lock()
        self._seq = 0
        self.session_id: Optional[str] = None

    def _read(self, n: int) -> bytes:
        buf = bytearray()
        while len(buf) < n:
            chunk = self._proc.stdout.read(n - len(buf))
            if not chunk:
                raise ConnectionError(f"auscultix-idx ended (exit {self._proc.poll()})")
            buf.extend(chunk)
        return bytes(buf)

    def _call(self, op: int, body: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
        payload = json.dumps(body).encode("utf-8") if body is not None else b""
        with self._lock:
            self._seq = (self._seq + 1) & 0xFFFFFFFF
            req_id = self._seq
            self._proc.stdin.write(_MAGIC + struct.pack("<BBII", _VER, op, req_id, len(payload)) + payload)
            self._proc.stdin.flush()
            rhdr = self._read(12)
            if rhdr[:2] != _MAGIC:
                raise ValueError("invalid RPC magic")
            ver_flags, _, got_id, length = struct.unpack("<BBII", rhdr[2:12])
            raw = self._read(length) if length > 0 else b"{}"
        if got_id != req_id:
            raise ValueError(f"mismatched req_id {got_id} != {req_id}")
        if ver_flags & _FLAG_ZSTD:
            raise RuntimeError("compressed frame on a pipe")
        resp = json.loads(raw.decode("utf-8"))
        if not resp.get("ok", False):
            raise RuntimeError(resp.get("error", "unknown RPC error"))
        return resp

    def ping(self) -> bool:
        return bool(self._call(OP_PING).get("ok"))

    def begin_session(self, client_id: str = "python-pipe", read_only: bool = False) -> Dict[str, Any]:
        resp = self._call(OP_CREATE_SESSION, {"clientId": client_id, "readOnly": read_only})
        self.session_id = resp["session"]["id"]
        return resp["session"]

    def exec(self, sql: str, params: Optional[List[Any]] = None, read_only: bool = False) -> Dict[str, Any]:
        body: Dict[str, Any] = {"sessionId": self.session_id or "", "readOnly": read_only, "sql": sql}
        if params is not None:
            body["params"] = params
        return self._call(OP_QUERY, body)["result"]

    def close(self) -> None:
        if self._proc.poll() is None:
            try:
                self._proc.stdin.close()
                self._proc.wait(timeout=30)
            except Exception:
                self._proc.kill()
                self._proc.wait()

    def __enter__(self) -> "AuscultixPipeClient":
        return self

    def __exit__(self, *_: Any) -> None:
        self.close()
