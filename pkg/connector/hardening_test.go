package connector

import (
	"bytes"
	"encoding/binary"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/klauspost/compress/zstd"
)

// zeroReader yields n zero bytes without holding them in memory.
type zeroReader struct{ n int64 }

func (z *zeroReader) Read(p []byte) (int, error) {
	if z.n <= 0 {
		return 0, io.EOF
	}
	if int64(len(p)) > z.n {
		p = p[:z.n]
	}
	clear(p)
	z.n -= int64(len(p))
	return len(p), nil
}

func zstdFrame(t *testing.T, payload []byte) []byte {
	t.Helper()
	var hdr [12]byte
	hdr[0], hdr[1], hdr[2], hdr[3] = rpcMagic0, rpcMagic1, rpcVer|rpcFlagZstd, opPing
	binary.LittleEndian.PutUint32(hdr[4:8], 7)
	binary.LittleEndian.PutUint32(hdr[8:12], uint32(len(payload)))
	return append(hdr[:], payload...)
}

// A small compressed frame that expands past maxRPCDecodedBytes must be rejected
// instead of being decompressed into memory.
func TestRPCFrameRejectsZstdBomb(t *testing.T) {
	var comp bytes.Buffer
	enc, err := zstd.NewWriter(&comp, zstd.WithEncoderLevel(zstd.SpeedFastest))
	if err != nil {
		t.Fatal(err)
	}
	// Streamed: the frame header carries no content size, so the limit has to be
	// enforced while decoding, not only from the header.
	if _, err := io.Copy(enc, &zeroReader{n: maxRPCDecodedBytes + 1}); err != nil {
		t.Fatal(err)
	}
	if err := enc.Close(); err != nil {
		t.Fatal(err)
	}
	if comp.Len() > maxRPCFrameBytes {
		t.Fatalf("bomb frame unexpectedly large: %d", comp.Len())
	}
	_, _, _, err = readRPCFrame(bytes.NewReader(zstdFrame(t, comp.Bytes())))
	if err == nil || !strings.Contains(err.Error(), "decompresses beyond") {
		t.Fatalf("expected oversized decompressed frame to be rejected, got %v", err)
	}

	// Single-shot encoding records the content size in the header; rejected up front.
	fcs := rpcZstdEnc.EncodeAll(make([]byte, maxRPCDecodedBytes+1), nil)
	_, _, _, err = readRPCFrame(bytes.NewReader(zstdFrame(t, fcs)))
	if err == nil || !strings.Contains(err.Error(), "decompresses beyond") {
		t.Fatalf("expected declared-size bomb to be rejected, got %v", err)
	}
}

func TestRPCFrameZstdWithinLimit(t *testing.T) {
	want := bytes.Repeat([]byte("auscultix-"), 200_000) // 2 MB
	var buf bytes.Buffer
	if err := writeRPCFrame(&buf, opPing, 9, want); err != nil {
		t.Fatal(err)
	}
	if buf.Bytes()[2]&rpcFlagZstd == 0 {
		t.Fatal("expected compressed frame")
	}
	_, id, got, err := readRPCFrame(&buf)
	if err != nil || id != 9 || !bytes.Equal(got, want) {
		t.Fatalf("round trip failed: id=%d len=%d err=%v", id, len(got), err)
	}
}

func TestHTTPWrongTokenRejected(t *testing.T) {
	mgr, err := Open(t.TempDir(), Options{AuthToken: "secret-token-123"})
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()
	srv := httptest.NewServer(mgr.Handler())
	defer srv.Close()

	for name, set := range map[string]func(*http.Request){
		"wrong header":  func(r *http.Request) { r.Header.Set("X-Auth-Token", "secret-token-124") },
		"prefix bearer": func(r *http.Request) { r.Header.Set("Authorization", "Bearer secret-token-12") },
		"longer bearer": func(r *http.Request) { r.Header.Set("Authorization", "Bearer secret-token-1234") },
	} {
		req, _ := http.NewRequest(http.MethodPost, srv.URL+"/v1/sessions", strings.NewReader(`{}`))
		set(req)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusUnauthorized {
			t.Fatalf("%s: expected 401, got %d", name, resp.StatusCode)
		}
	}
	req, _ := http.NewRequest(http.MethodPost, srv.URL+"/v1/sessions", strings.NewReader(`{}`))
	req.Header.Set("Authorization", "Bearer secret-token-123")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode == http.StatusUnauthorized {
		t.Fatal("right token rejected")
	}
}

func TestTokenEqual(t *testing.T) {
	if !tokenEqual("abc", "abc") || tokenEqual("abc", "abd") || tokenEqual("ab", "abc") || tokenEqual("", "abc") {
		t.Fatal("tokenEqual mismatch")
	}
}
