package connector

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestConnectorPoolSessionRBACAndTTL(t *testing.T) {
	dir := t.TempDir()
	mgr, err := Open("auscultix://"+dir, Options{
		MaxOpenConns: 1,
		MaxSessions:  4,
		SessionTTL:   80 * time.Millisecond,
		ReapInterval: 20 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer mgr.Close()

	// 1. Pool limit: MaxOpenConns=1 blocks second Connect until first closes
	ctx := context.Background()
	c1, err := mgr.Connect(ctx, ConnectOptions{ClientID: "admin-cli"})
	if err != nil {
		t.Fatalf("Connect c1: %v", err)
	}
	waitCtx, cancel := context.WithTimeout(ctx, 40*time.Millisecond)
	_, err = mgr.Connect(waitCtx, ConnectOptions{ClientID: "blocked"})
	cancel()
	if err == nil {
		t.Fatalf("expected pool exhaustion timeout when MaxOpenConns=1")
	}

	if _, err := c1.ExecAll(ctx, `
		CREATE TABLE events (id UINT64, severity STRING, payload BYTES)
		WITH (mode = 'append_only', layout = 'columnar');
		INSERT INTO events (key, severity, payload) VALUES ('e1', 'HIGH', 'alert');
	`); err != nil {
		c1.Close()
		t.Fatalf("c1 setup: %v", err)
	}
	_ = c1.Close()

	// 2. Read-only session rejects writes/DDL, allows SELECT & SHOW TABLES
	c2, err := mgr.Connect(ctx, ConnectOptions{ClientID: "viewer"})
	if err != nil {
		t.Fatalf("Connect c2: %v", err)
	}
	defer c2.Close()

	roSess, err := c2.BeginSession(SessionOptions{
		ReadOnly: true,
		TTL:      80 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("BeginSession: %v", err)
	}

	res, err := c2.Exec(ctx, `SELECT COUNT(*) AS cnt FROM events`)
	if err != nil || res.Rows[0]["cnt"] != 1 {
		t.Fatalf("expected 1 row from read-only SELECT, got %+v err=%v", res, err)
	}
	if _, err := c2.Exec(ctx, `INSERT INTO events (key, severity, payload) VALUES ('e2', 'LOW', 'x')`); err == nil {
		t.Fatalf("expected INSERT to be rejected in read-only session")
	}
	if mgr.Stats().RejectedWrites != 1 {
		t.Fatalf("expected RejectedWrites=1, got %d", mgr.Stats().RejectedWrites)
	}

	// 3. Session TTL expiration
	time.Sleep(120 * time.Millisecond)
	if _, err := mgr.GetSession(roSess.ID); err == nil {
		t.Fatalf("expected session %s to be expired", roSess.ID)
	}
	if _, err := c2.Exec(ctx, `SHOW TABLES`); err == nil {
		t.Fatalf("expected query with expired session to fail")
	}
}

func TestHTTPConnectorEndToEnd(t *testing.T) {
	dir := t.TempDir()
	mgr, err := Open(dir, Options{MaxOpenConns: 8})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer mgr.Close()

	srv := httptest.NewServer(mgr.Handler())
	defer srv.Close()

	// 1. Create RW session
	resp, err := http.Post(srv.URL+"/v1/sessions", "application/json", bytes.NewBufferString(`{"clientId":"auscultix-web","readOnly":false}`))
	if err != nil || resp.StatusCode != http.StatusCreated {
		t.Fatalf("POST /v1/sessions failed: status=%v err=%v", resp, err)
	}
	var sess Session
	_ = json.NewDecoder(resp.Body).Decode(&sess)
	resp.Body.Close()

	// 2. Execute DDL + DML + SELECT via HTTP
	qBody, _ := json.Marshal(map[string]any{
		"sessionId": sess.ID,
		"all":       true,
		"sql": `
			CREATE TABLE findings (id UINT64, pkg STRING, payload BYTES) WITH (mode='mutable', layout='hybrid');
			INSERT INTO findings (key, pkg, payload) VALUES ('f1', 'openssl', 'CVE-2024-0001');
			SELECT pkg, payload FROM findings WHERE pkg = 'openssl';
		`,
	})
	qResp, err := http.Post(srv.URL+"/v1/query", "application/json", bytes.NewReader(qBody))
	if err != nil || qResp.StatusCode != http.StatusOK {
		t.Fatalf("POST /v1/query failed: status=%v err=%v", qResp, err)
	}
	var qOut struct {
		Results []struct {
			Count int              `json:"count"`
			Rows  []map[string]any `json:"rows"`
		} `json:"results"`
	}
	_ = json.NewDecoder(qResp.Body).Decode(&qOut)
	qResp.Body.Close()
	if len(qOut.Results) != 3 || qOut.Results[2].Count != 1 {
		t.Fatalf("unexpected HTTP query output: %+v", qOut)
	}

	// 3. Health & Revoke session
	hResp, err := http.Get(srv.URL + "/v1/health")
	if err != nil || hResp.StatusCode != http.StatusOK {
		t.Fatalf("GET /v1/health failed: %v", err)
	}
	hResp.Body.Close()

	req, _ := http.NewRequest(http.MethodDelete, srv.URL+"/v1/sessions/"+sess.ID, nil)
	dResp, err := http.DefaultClient.Do(req)
	if err != nil || dResp.StatusCode != http.StatusOK {
		t.Fatalf("DELETE /v1/sessions failed: %v", err)
	}
	dResp.Body.Close()
}

func TestRPCSocketClientEndToEnd(t *testing.T) {
	dir := t.TempDir()
	mgr, err := Open(dir, Options{MaxOpenConns: 8})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer mgr.Close()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	go func() {
		_ = mgr.ServeRPC(ln)
	}()

	rc, err := DialRPC("tcp", ln.Addr().String(), ConnectOptions{})
	if err != nil {
		t.Fatalf("DialRPC: %v", err)
	}
	defer rc.Close()

	if err := rc.Ping(); err != nil {
		t.Fatalf("Ping: %v", err)
	}
	if _, err := rc.BeginSession(SessionOptions{ClientID: "rpc-worker"}); err != nil {
		t.Fatalf("BeginSession: %v", err)
	}
	results, err := rc.ExecAll(`
		CREATE TABLE rpc_logs (id UINT64, severity STRING, payload BYTES) WITH (mode='append_only', layout='columnar');
		INSERT INTO rpc_logs (key, severity, payload) VALUES ('r1', 'CRITICAL', 'kernel panic');
		SELECT severity, COUNT(*) AS cnt FROM rpc_logs GROUP BY severity;
	`)
	if err != nil {
		t.Fatalf("RPC ExecAll: %v", err)
	}
	if len(results) != 3 || results[2].Count != 1 || results[2].Rows[0]["cnt"] != float64(1) {
		t.Fatalf("unexpected RPC results: %+v", results)
	}

	// Verify read-only RPC client rejects writes
	roClient, err := DialRPC("tcp", ln.Addr().String(), ConnectOptions{ReadOnly: true})
	if err != nil {
		t.Fatalf("DialRPC ro: %v", err)
	}
	defer roClient.Close()
	if _, err := roClient.Exec(`INSERT INTO rpc_logs (key, severity, payload) VALUES ('r2', 'LOW', 'ok')`); err == nil {
		t.Fatalf("expected read-only RPC client to reject INSERT")
	}
	st, err := roClient.Stats()
	if err != nil || st.RejectedWrites != 1 {
		t.Fatalf("expected RejectedWrites=1 via RPC Stats, got %+v err=%v", st, err)
	}
}

func TestConnectorAuthAndZstdRPC(t *testing.T) {
	dir := t.TempDir()
	mgr, err := Open(dir, Options{AuthToken: "secret-token-123"})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer mgr.Close()

	// HTTP auth check
	srv := httptest.NewServer(mgr.Handler())
	defer srv.Close()
	unauthResp, err := http.Post(srv.URL+"/v1/sessions", "application/json", bytes.NewBufferString(`{}`))
	if err != nil || unauthResp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 without auth token, got %v err=%v", unauthResp, err)
	}
	unauthResp.Body.Close()

	// RPC auth check + Zstd compressed large payload (> 1KB)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = mgr.ServeRPC(ln) }()

	if _, err := DialRPC("tcp", ln.Addr().String(), ConnectOptions{AuthToken: "wrong"}); err == nil {
		t.Fatalf("expected wrong AuthToken to fail")
	}
	rc, err := DialRPC("tcp", ln.Addr().String(), ConnectOptions{AuthToken: "secret-token-123"})
	if err != nil {
		t.Fatalf("DialRPC authed: %v", err)
	}
	defer rc.Close()

	bigPayload := strings.Repeat("auscultix-zstd-rpc-frame-", 80) // > 1KB -> triggers rpcFlagZstd
	results, err := rc.ExecAll(`
		CREATE TABLE big_tbl (id UINT64, payload BYTES) WITH (mode='mutable', layout='hybrid');
		INSERT INTO big_tbl (key, payload) VALUES ('b1', '` + bigPayload + `');
		SELECT key, payload FROM big_tbl WHERE key = 'b1';
	`)
	if err != nil || len(results) != 3 || results[2].Rows[0]["payload"] != bigPayload {
		t.Fatalf("unexpected Zstd RPC result: %+v err=%v", results, err)
	}
}

func TestRPCTLSHandshake(t *testing.T) {
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := x509.Certificate{
		SerialNumber: big.NewInt(1),
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(24 * time.Hour),
		KeyUsage:     x509.KeyUsageKeyEncipherment | x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
	}
	der, err := x509.CreateCertificate(rand.Reader, &tmpl, &tmpl, &priv.PublicKey, priv)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalECPrivateKey(priv)
	if err != nil {
		t.Fatal(err)
	}
	certDir := t.TempDir()
	certPath := filepath.Join(certDir, "cert.pem")
	keyPath := filepath.Join(certDir, "key.pem")
	_ = os.WriteFile(certPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0644)
	_ = os.WriteFile(keyPath, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}), 0600)

	mgr, err := Open(t.TempDir(), Options{
		AuthToken:   "tls-secret",
		TLSCertFile: certPath,
		TLSKeyFile:  keyPath,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	cert, err := tls.LoadX509KeyPair(certPath, keyPath)
	if err != nil {
		t.Fatal(err)
	}
	tlsLn := tls.NewListener(ln, &tls.Config{Certificates: []tls.Certificate{cert}})
	go func() { _ = mgr.ServeRPC(tlsLn) }()

	rc, err := DialRPC("tcp", ln.Addr().String(), ConnectOptions{
		AuthToken: "tls-secret",
		TLSConfig: &tls.Config{InsecureSkipVerify: true},
	})
	if err != nil {
		t.Fatalf("DialRPC TLS: %v", err)
	}
	defer rc.Close()

	if err := rc.Ping(); err != nil {
		t.Fatalf("TLS RPC Ping: %v", err)
	}
}

func TestHTTPSessionBoundTransactionY4(t *testing.T) {
	dir := t.TempDir()
	mgr, err := Open(dir, Options{MaxOpenConns: 8})
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	srv := httptest.NewServer(mgr.Handler())
	defer srv.Close()

	// Create session
	sResp, err := http.Post(srv.URL+"/v1/sessions", "application/json", bytes.NewBufferString(`{"clientId":"tx-client"}`))
	if err != nil {
		t.Fatal(err)
	}
	var sess Session
	_ = json.NewDecoder(sResp.Body).Decode(&sess)
	sResp.Body.Close()

	postSQL := func(sqlStr string) map[string]any {
		body, _ := json.Marshal(map[string]any{"sessionId": sess.ID, "sql": sqlStr})
		r, err := http.Post(srv.URL+"/v1/query", "application/json", bytes.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		defer r.Body.Close()
		var out map[string]any
		_ = json.NewDecoder(r.Body).Decode(&out)
		if r.StatusCode != http.StatusOK {
			t.Fatalf("query %q failed (%d): %v", sqlStr, r.StatusCode, out)
		}
		return out
	}

	postSQL(`CREATE TABLE items (id INTEGER PRIMARY KEY AUTOINCREMENT, name STRING) WITH (mode='mutable', layout='row')`)
	postSQL(`BEGIN`)
	postSQL(`INSERT INTO items (name) VALUES ('uncommitted-item')`)

	// Read-your-own-writes across separate HTTP request in same session
	sel := postSQL(`SELECT name FROM items WHERE name = 'uncommitted-item'`)
	if int(sel["count"].(float64)) != 1 {
		t.Fatalf("Y-4 read-your-own-writes failed: %+v", sel)
	}

	// Rollback across separate HTTP request
	postSQL(`ROLLBACK`)
	afterRB := postSQL(`SELECT name FROM items`)
	if cnt, _ := afterRB["count"].(float64); int(cnt) != 0 {
		t.Fatalf("Y-4 rollback failed: expected 0 rows, got %+v", afterRB)
	}
}
