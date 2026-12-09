// Zero-dependency TypeScript/Node.js client for auscultix-idx Framed Socket RPC & HTTP/JSON.
import * as net from "net";
import * as tls from "tls";

const MAGIC = Buffer.from("AX");
const VER = 1;
const FLAG_ZSTD = 0x10;

export const OP_PING = 1;
export const OP_CREATE_SESSION = 2;
export const OP_REVOKE_SESSION = 3;
export const OP_QUERY = 4;
export const OP_STATS = 5;
export const OP_AUTH = 6;

export interface QueryResult {
  command: string;
  tookMs: number;
  affected?: number;
  count?: number;
  verified?: boolean;
  rows?: Array<Record<string, unknown>>;
}

export class AuscultixRPCClient {
  private sock: net.Socket;
  private seq = 0;
  private buf = Buffer.alloc(0);
  private pending = new Map<number, { resolve: (v: any) => void; reject: (e: Error) => void }>();
  public sessionId = "";

  private constructor(sock: net.Socket) {
    this.sock = sock;
    this.sock.setNoDelay(true);
    this.sock.on("data", (chunk: Buffer) => this.onData(chunk));
    this.sock.on("error", (err) => {
      for (const p of this.pending.values()) p.reject(err);
      this.pending.clear();
    });
  }

  static async connect(opts: {
    host?: string;
    port?: number;
    authToken?: string;
    useTLS?: boolean;
    rejectUnauthorized?: boolean;
  } = {}): Promise<AuscultixRPCClient> {
    const host = opts.host ?? "127.0.0.1";
    const port = opts.port ?? 8485;
    const sock = await new Promise<net.Socket>((resolve, reject) => {
      const s = opts.useTLS
        ? tls.connect({ host, port, rejectUnauthorized: opts.rejectUnauthorized ?? true }, () => resolve(s))
        : net.createConnection({ host, port }, () => resolve(s));
      s.once("error", reject);
    });
    const client = new AuscultixRPCClient(sock);
    if (opts.authToken) {
      await client.authenticate(opts.authToken);
    }
    return client;
  }

  close(): void {
    this.sock.end();
  }

  private onData(chunk: Buffer): void {
    this.buf = Buffer.concat([this.buf, chunk]);
    while (this.buf.length >= 12) {
      if (this.buf[0] !== MAGIC[0] || this.buf[1] !== MAGIC[1]) {
        throw new Error("invalid RPC magic");
      }
      const verFlags = this.buf[2];
      const reqId = this.buf.readUInt32LE(4);
      const length = this.buf.readUInt32LE(8);
      if (this.buf.length < 12 + length) break;

      const payload = this.buf.subarray(12, 12 + length);
      this.buf = this.buf.subarray(12 + length);
      const entry = this.pending.get(reqId);
      if (!entry) continue;
      this.pending.delete(reqId);

      if ((verFlags & FLAG_ZSTD) !== 0) {
        entry.reject(new Error("zstd-compressed RPC frame received; decode with fzstd/zstd"));
        continue;
      }
      const resp = JSON.parse(payload.toString("utf8"));
      if (!resp.ok) entry.reject(new Error(resp.error || "RPC error"));
      else entry.resolve(resp);
    }
  }

  private call(op: number, body?: unknown): Promise<any> {
    const reqId = ++this.seq;
    const payload = body !== undefined ? Buffer.from(JSON.stringify(body), "utf8") : Buffer.alloc(0);
    const hdr = Buffer.alloc(12);
    MAGIC.copy(hdr, 0);
    hdr[2] = VER;
    hdr[3] = op;
    hdr.writeUInt32LE(reqId, 4);
    hdr.writeUInt32LE(payload.length, 8);

    return new Promise((resolve, reject) => {
      this.pending.set(reqId, { resolve, reject });
      this.sock.write(Buffer.concat([hdr, payload]));
    });
  }

  async authenticate(token: string): Promise<void> {
    await this.call(OP_AUTH, { token });
  }

  async beginSession(clientId = "ts-sdk", readOnly = false): Promise<string> {
    const resp = await this.call(OP_CREATE_SESSION, { clientId, readOnly });
    this.sessionId = resp.session.id;
    return this.sessionId;
  }

  async exec(sql: string, readOnly = false): Promise<QueryResult> {
    const resp = await this.call(OP_QUERY, { sessionId: this.sessionId, readOnly, sql });
    return resp.result as QueryResult;
  }

  async execAll(sql: string, readOnly = false): Promise<QueryResult[]> {
    const resp = await this.call(OP_QUERY, { sessionId: this.sessionId, readOnly, sql, all: true });
    return resp.results as QueryResult[];
  }
}
