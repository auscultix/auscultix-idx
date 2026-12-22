package connector

import (
	"bufio"
	"context"
	"crypto/subtle"
	"crypto/tls"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"sync/atomic"

	"auscultix-idx/pkg/dsl"
	"github.com/klauspost/compress/zstd"
)

const (
	rpcMagic0 byte = 'A'
	rpcMagic1 byte = 'X'
	rpcVer    byte = 1
	rpcFlagZstd byte = 0x10

	opPing          byte = 1
	opCreateSession byte = 2
	opRevokeSession byte = 3
	opQuery         byte = 4
	opStats         byte = 5
	opAuth          byte = 6

	maxRPCFrameBytes   = 32 * 1024 * 1024
	rpcCompressMinSize = 1024
	// maxRPCDecodedBytes caps what one compressed frame may expand to. Without it the
	// zstd decoder accepts up to 64 GiB, so a few-KiB frame could exhaust memory.
	// Compressed responses (query results) legitimately expand past the 32 MiB wire
	// limit, so the cap is a fixed multiple of it rather than the wire limit itself.
	maxRPCDecodedBytes = 4 * maxRPCFrameBytes
)

var (
	rpcZstdEnc, _ = zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.SpeedFastest))
	rpcZstdDec    = mustRPCDecoder()
)

func mustRPCDecoder() *zstd.Decoder {
	dec, err := zstd.NewReader(nil,
		zstd.WithDecoderMaxMemory(maxRPCDecodedBytes),
		zstd.WithDecoderMaxWindow(maxRPCDecodedBytes),
	)
	if err != nil {
		panic("auscultix-idx: zstd decoder: " + err.Error())
	}
	return dec
}

// tokenEqual compares a presented auth token with the configured one in constant time.
func tokenEqual(got, want string) bool {
	return subtle.ConstantTimeCompare([]byte(got), []byte(want)) == 1
}

type rpcQueryReq struct {
	SessionID string `json:"sessionId,omitempty"`
	ReadOnly  bool   `json:"readOnly,omitempty"`
	SQL       string `json:"sql"`
	Params    []any  `json:"params,omitempty"`
	All       bool   `json:"all,omitempty"`
}

type rpcQueryResp struct {
	OK      bool          `json:"ok"`
	Error   string        `json:"error,omitempty"`
	Result  *dsl.Result   `json:"result,omitempty"`
	Results []*dsl.Result `json:"results,omitempty"`
}

type rpcGenericResp struct {
	OK      bool     `json:"ok"`
	Error   string   `json:"error,omitempty"`
	Session *Session `json:"session,omitempty"`
	Stats   *Stats   `json:"stats,omitempty"`
}

// ListenAndServeRPC starts a persistent framed-socket RPC server on network/addr
// (e.g., "tcp", ":8485" or "unix", "/tmp/auscultix-idx.sock").
// If TLSCertFile and TLSKeyFile are configured in Options, TLS is enabled automatically.
func (c *Connector) ListenAndServeRPC(network, addr string) error {
	ln, err := net.Listen(network, addr)
	if err != nil {
		return err
	}
	if c.opts.TLSCertFile != "" && c.opts.TLSKeyFile != "" {
		cert, err := tls.LoadX509KeyPair(c.opts.TLSCertFile, c.opts.TLSKeyFile)
		if err != nil {
			_ = ln.Close()
			return fmt.Errorf("load RPC TLS keypair: %w", err)
		}
		ln = tls.NewListener(ln, &tls.Config{
			Certificates: []tls.Certificate{cert},
			MinVersion:   tls.VersionTLS12,
		})
	}
	return c.ServeRPC(ln)
}

// ServeRPC accepts persistent socket connections on ln and processes framed RPC calls.
func (c *Connector) ServeRPC(ln net.Listener) error {
	defer ln.Close()
	go func() {
		<-c.stopCh
		_ = ln.Close()
	}()
	for {
		conn, err := ln.Accept()
		if err != nil {
			if c.closed.Load() {
				return nil
			}
			return err
		}
		c.wg.Add(1)
		go func(nc net.Conn) {
			defer c.wg.Done()
			c.handleRPCConn(nc)
		}(conn)
	}
}

func (c *Connector) handleRPCConn(nc net.Conn) {
	defer nc.Close()
	if tc, ok := nc.(*net.TCPConn); ok {
		_ = tc.SetNoDelay(true)
	}

	_ = c.serveRPCStream(nc, nc, true, false)
}

// ServeStdio answers RPC frames read from r on w until r ends (the parent process closed
// its end). Frames are not compressed, and no token is needed: only the process that
// started this one can write to its standard input.
func (c *Connector) ServeStdio(r io.Reader, w io.Writer) error {
	return c.serveRPCStream(r, w, false, true)
}

func (c *Connector) serveRPCStream(rd io.Reader, wr io.Writer, compress, trusted bool) error {
	// Acquire one pooled logical Connection for the lifetime of this stream
	logical, err := c.Connect(context.Background(), ConnectOptions{})
	if err != nil {
		return err
	}
	defer logical.Close()

	r := bufio.NewReaderSize(rd, 64*1024)
	w := bufio.NewWriterSize(wr, 64*1024)
	authed := c.opts.AuthToken == "" || trusted

	for {
		op, reqID, payload, err := readRPCFrame(r)
		if err != nil {
			if err == io.EOF {
				return nil
			}
			return err
		}
		var respBytes []byte
		if op == opAuth {
			var req struct {
				Token string `json:"token"`
			}
			_ = json.Unmarshal(payload, &req)
			if c.opts.AuthToken == "" || tokenEqual(req.Token, c.opts.AuthToken) {
				authed = true
				respBytes, _ = json.Marshal(rpcGenericResp{OK: true})
			} else {
				respBytes, _ = json.Marshal(rpcGenericResp{OK: false, Error: "unauthorized"})
			}
		} else if !authed && op != opPing {
			respBytes, _ = json.Marshal(rpcGenericResp{OK: false, Error: "unauthorized: authenticate with opAuth first"})
		} else {
			respBytes = c.dispatchRPC(context.Background(), logical, op, payload)
		}
		if err := writeRPCFrameOpt(w, op, reqID, respBytes, compress); err != nil {
			return err
		}
		if err := w.Flush(); err != nil {
			return err
		}
	}
}

func (c *Connector) dispatchRPC(ctx context.Context, logical *Connection, op byte, payload []byte) []byte {
	switch op {
	case opPing:
		err := logical.Ping(ctx)
		if err != nil {
			b, _ := json.Marshal(rpcGenericResp{OK: false, Error: err.Error()})
			return b
		}
		b, _ := json.Marshal(rpcGenericResp{OK: true})
		return b

	case opCreateSession:
		var opts SessionOptions
		if len(payload) > 0 {
			_ = json.Unmarshal(payload, &opts)
		}
		s, err := logical.BeginSession(opts)
		if err != nil {
			b, _ := json.Marshal(rpcGenericResp{OK: false, Error: err.Error()})
			return b
		}
		b, _ := json.Marshal(rpcGenericResp{OK: true, Session: s})
		return b

	case opRevokeSession:
		var req struct {
			SessionID string `json:"sessionId"`
		}
		_ = json.Unmarshal(payload, &req)
		if err := c.RevokeSession(req.SessionID); err != nil {
			b, _ := json.Marshal(rpcGenericResp{OK: false, Error: err.Error()})
			return b
		}
		b, _ := json.Marshal(rpcGenericResp{OK: true})
		return b

	case opStream:
		return c.dispatchStream(payload)

	case opStats:
		st := c.Stats()
		b, _ := json.Marshal(rpcGenericResp{OK: true, Stats: &st})
		return b

	case opQuery:
		var req rpcQueryReq
		if err := json.Unmarshal(payload, &req); err != nil {
			b, _ := json.Marshal(rpcQueryResp{OK: false, Error: "invalid query frame"})
			return b
		}
		if req.SessionID != "" {
			if err := logical.AttachSession(req.SessionID); err != nil {
				b, _ := json.Marshal(rpcQueryResp{OK: false, Error: err.Error()})
				return b
			}
		} else {
			logical.DetachSession()
		}
		if req.ReadOnly {
			logical.mu.Lock()
			logical.readOnly = true
			logical.mu.Unlock()
		}
		if req.All {
			results, err := logical.ExecAllParams(ctx, req.SQL, req.Params)
			if err != nil {
				b, _ := json.Marshal(rpcQueryResp{OK: false, Error: err.Error()})
				return b
			}
			b, _ := json.Marshal(rpcQueryResp{OK: true, Results: results})
			return b
		}
		res, err := logical.ExecParams(ctx, req.SQL, req.Params...)
		if err != nil {
			b, _ := json.Marshal(rpcQueryResp{OK: false, Error: err.Error()})
			return b
		}
		b, _ := json.Marshal(rpcQueryResp{OK: true, Result: res})
		return b

	default:
		b, _ := json.Marshal(rpcGenericResp{OK: false, Error: fmt.Sprintf("unknown rpc op %d", op)})
		return b
	}
}

func readRPCFrame(r io.Reader) (byte, uint32, []byte, error) {
	var hdr [12]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return 0, 0, nil, err
	}
	if hdr[0] != rpcMagic0 || hdr[1] != rpcMagic1 || (hdr[2]&0x0F) != rpcVer {
		return 0, 0, nil, fmt.Errorf("invalid RPC frame header")
	}
	flags := hdr[2] & 0xF0
	op := hdr[3]
	reqID := binary.LittleEndian.Uint32(hdr[4:8])
	length := binary.LittleEndian.Uint32(hdr[8:12])
	if length > maxRPCFrameBytes {
		return 0, 0, nil, fmt.Errorf("RPC frame too large: %d", length)
	}
	payload := make([]byte, length)
	if length > 0 {
		if _, err := io.ReadFull(r, payload); err != nil {
			return 0, 0, nil, err
		}
		if flags&rpcFlagZstd != 0 {
			dec, err := rpcZstdDec.DecodeAll(payload, nil)
			if err != nil {
				if errors.Is(err, zstd.ErrDecoderSizeExceeded) || errors.Is(err, zstd.ErrWindowSizeExceeded) {
					return 0, 0, nil, fmt.Errorf("RPC frame decompresses beyond %d bytes: %w", maxRPCDecodedBytes, err)
				}
				return 0, 0, nil, fmt.Errorf("decompress RPC frame: %w", err)
			}
			payload = dec
		}
	}
	return op, reqID, payload, nil
}

func writeRPCFrame(w io.Writer, op byte, reqID uint32, payload []byte) error {
	return writeRPCFrameOpt(w, op, reqID, payload, true)
}

func writeRPCFrameOpt(w io.Writer, op byte, reqID uint32, payload []byte, compress bool) error {
	verFlags := rpcVer
	if compress && len(payload) >= rpcCompressMinSize && rpcZstdEnc != nil {
		comp := rpcZstdEnc.EncodeAll(payload, nil)
		if len(comp) < len(payload) {
			payload = comp
			verFlags |= rpcFlagZstd
		}
	}
	var hdr [12]byte
	hdr[0] = rpcMagic0
	hdr[1] = rpcMagic1
	hdr[2] = verFlags
	hdr[3] = op
	binary.LittleEndian.PutUint32(hdr[4:8], reqID)
	binary.LittleEndian.PutUint32(hdr[8:12], uint32(len(payload)))
	if _, err := w.Write(hdr[:]); err != nil {
		return err
	}
	if len(payload) > 0 {
		if _, err := w.Write(payload); err != nil {
			return err
		}
	}
	return nil
}

// RPCClient is a persistent, low-latency socket client for auscultix-idx RPC.
type RPCClient struct {
	mu    sync.Mutex
	nc    net.Conn
	r     *bufio.Reader
	w     *bufio.Writer
	seq   atomic.Uint32
	sess  string
	readO bool
}

func DialRPC(network, addr string, opts ConnectOptions) (*RPCClient, error) {
	var nc net.Conn
	var err error
	if opts.TLSConfig != nil {
		nc, err = tls.Dial(network, addr, opts.TLSConfig)
	} else {
		nc, err = net.Dial(network, addr)
	}
	if err != nil {
		return nil, err
	}
	if tc, ok := nc.(*net.TCPConn); ok {
		_ = tc.SetNoDelay(true)
	}
	rc := &RPCClient{
		nc:    nc,
		r:     bufio.NewReaderSize(nc, 64*1024),
		w:     bufio.NewWriterSize(nc, 64*1024),
		sess:  opts.SessionID,
		readO: opts.ReadOnly,
	}
	if opts.AuthToken != "" {
		if err := rc.Authenticate(opts.AuthToken); err != nil {
			_ = rc.Close()
			return nil, err
		}
	}
	return rc, nil
}

func (rc *RPCClient) Authenticate(token string) error {
	raw, err := rc.call(opAuth, map[string]string{"token": token})
	if err != nil {
		return err
	}
	var out rpcGenericResp
	if err := json.Unmarshal(raw, &out); err != nil {
		return err
	}
	if !out.OK {
		return fmt.Errorf("%s", out.Error)
	}
	return nil
}

func (rc *RPCClient) Close() error {
	return rc.nc.Close()
}

func (rc *RPCClient) call(op byte, req any) ([]byte, error) {
	var payload []byte
	if req != nil {
		var err error
		payload, err = json.Marshal(req)
		if err != nil {
			return nil, err
		}
	}
	reqID := rc.seq.Add(1)

	rc.mu.Lock()
	defer rc.mu.Unlock()
	if err := writeRPCFrame(rc.w, op, reqID, payload); err != nil {
		return nil, err
	}
	if err := rc.w.Flush(); err != nil {
		return nil, err
	}
	_, gotID, resp, err := readRPCFrame(rc.r)
	if err != nil {
		return nil, err
	}
	if gotID != reqID {
		return nil, fmt.Errorf("mismatched RPC response id %d != %d", gotID, reqID)
	}
	return resp, nil
}

func (rc *RPCClient) Ping() error {
	raw, err := rc.call(opPing, nil)
	if err != nil {
		return err
	}
	var out rpcGenericResp
	if err := json.Unmarshal(raw, &out); err != nil {
		return err
	}
	if !out.OK {
		return fmt.Errorf("%s", out.Error)
	}
	return nil
}

func (rc *RPCClient) BeginSession(opts SessionOptions) (*Session, error) {
	raw, err := rc.call(opCreateSession, opts)
	if err != nil {
		return nil, err
	}
	var out rpcGenericResp
	if err := json.Unmarshal(raw, &out); err != nil {
		return nil, err
	}
	if !out.OK {
		return nil, fmt.Errorf("%s", out.Error)
	}
	rc.sess = out.Session.ID
	return out.Session, nil
}

func (rc *RPCClient) Exec(sql string, params ...any) (*dsl.Result, error) {
	raw, err := rc.call(opQuery, rpcQueryReq{
		SessionID: rc.sess,
		ReadOnly:  rc.readO,
		SQL:       sql,
		Params:    params,
	})
	if err != nil {
		return nil, err
	}
	var out rpcQueryResp
	if err := json.Unmarshal(raw, &out); err != nil {
		return nil, err
	}
	if !out.OK {
		return nil, fmt.Errorf("%s", out.Error)
	}
	return out.Result, nil
}

func (rc *RPCClient) ExecAll(sql string, params ...any) ([]*dsl.Result, error) {
	raw, err := rc.call(opQuery, rpcQueryReq{
		SessionID: rc.sess,
		ReadOnly:  rc.readO,
		SQL:       sql,
		Params:    params,
		All:       true,
	})
	if err != nil {
		return nil, err
	}
	var out rpcQueryResp
	if err := json.Unmarshal(raw, &out); err != nil {
		return nil, err
	}
	if !out.OK {
		return nil, fmt.Errorf("%s", out.Error)
	}
	return out.Results, nil
}

func (rc *RPCClient) Stats() (*Stats, error) {
	raw, err := rc.call(opStats, nil)
	if err != nil {
		return nil, err
	}
	var out rpcGenericResp
	if err := json.Unmarshal(raw, &out); err != nil {
		return nil, err
	}
	if !out.OK {
		return nil, fmt.Errorf("%s", out.Error)
	}
	return out.Stats, nil
}
