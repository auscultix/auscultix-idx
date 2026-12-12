// Package connector provides connection pooling, client session management
// (TTL, read-only RBAC, idle reaping), and HTTP/JSON transport for auscultix-idx.
package connector

import (
	"context"
	"crypto/rand"
	"crypto/tls"
	"encoding/hex"
	"fmt"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"auscultix-idx/pkg/dsl"
)

const (
	defaultSessionTTL = 30 * time.Minute
	defaultReapPeriod = 30 * time.Second
)

type Options struct {
	MaxOpenConns int           // 0 = unlimited
	MaxSessions  int           // 0 = unlimited
	SessionTTL   time.Duration // default 30m
	ReapInterval time.Duration // default 30s
	QueryTimeout time.Duration // default 0 (no forced timeout unless ctx has deadline)
	AuthToken    string        // optional shared secret for HTTP & RPC authentication
	TLSCertFile  string        // optional TLS certificate PEM path
	TLSKeyFile   string        // optional TLS private key PEM path
}

type ConnectOptions struct {
	ClientID     string
	SessionID    string
	ReadOnly     bool
	DefaultTable string
	AuthToken    string
	TLSConfig    *tls.Config
}

type SessionOptions struct {
	ClientID     string
	ReadOnly     bool
	DefaultTable string
	TTL          time.Duration
	Variables    map[string]string
}

type Session struct {
	ID           string            `json:"id"`
	ClientID     string            `json:"clientId,omitempty"`
	ReadOnly     bool              `json:"readOnly"`
	DefaultTable string            `json:"defaultTable,omitempty"`
	Variables    map[string]string `json:"variables,omitempty"`
	CreatedAt    time.Time         `json:"createdAt"`
	LastActiveAt time.Time         `json:"lastActiveAt"`
	ExpiresAt    time.Time         `json:"expiresAt"`
	QueryCount   uint64            `json:"queryCount"`
	ttl          time.Duration
	tx           *dsl.TxState
}

type Stats struct {
	DataDir        string `json:"dataDir"`
	MaxOpenConns   int    `json:"maxOpenConns"`
	ActiveConns    int64  `json:"activeConns"`
	ActiveSessions int    `json:"activeSessions"`
	TotalQueries   uint64 `json:"totalQueries"`
	RejectedWrites uint64 `json:"rejectedWrites"`
}

// Connector manages a single exclusive dsl.Catalog instance, pooled logical
// Connections, and authenticated/stateful client Sessions.
type Connector struct {
	dir     string
	opts    Options
	catalog *dsl.Catalog
	sem     chan struct{}

	sessMu   sync.RWMutex
	sessions map[string]*Session

	activeConns    atomic.Int64
	totalQueries   atomic.Uint64
	rejectedWrites atomic.Uint64
	closed         atomic.Bool

	stopCh chan struct{}
	wg     sync.WaitGroup
}

// Open initializes a Connector backed by the Catalog at dsn (filesystem path,
// file://path, or auscultix://path).
func Open(dsn string, opts Options) (*Connector, error) {
	dir, err := parseDSN(dsn)
	if err != nil {
		return nil, err
	}
	if opts.SessionTTL <= 0 {
		opts.SessionTTL = defaultSessionTTL
	}
	if opts.ReapInterval <= 0 {
		opts.ReapInterval = defaultReapPeriod
	}

	cat, err := dsl.OpenCatalog(dir)
	if err != nil {
		return nil, err
	}

	var sem chan struct{}
	if opts.MaxOpenConns > 0 {
		sem = make(chan struct{}, opts.MaxOpenConns)
	}

	c := &Connector{
		dir:      dir,
		opts:     opts,
		catalog:  cat,
		sem:      sem,
		sessions: map[string]*Session{},
		stopCh:   make(chan struct{}),
	}

	c.wg.Add(1)
	go c.reapLoop()
	return c, nil
}

func parseDSN(dsn string) (string, error) {
	dsn = strings.TrimSpace(dsn)
	if dsn == "" {
		return "", fmt.Errorf("empty DSN")
	}
	for _, prefix := range []string{"auscultix://", "file://"} {
		if strings.HasPrefix(dsn, prefix) {
			p := strings.TrimPrefix(dsn, prefix)
			// Handle Windows file:///C:/... or auscultix:///C:/...
			if len(p) >= 3 && p[0] == '/' && p[2] == ':' {
				p = p[1:]
			}
			if p == "" {
				return "", fmt.Errorf("empty path in DSN %q", dsn)
			}
			return p, nil
		}
	}
	return dsn, nil
}

func (c *Connector) Close() error {
	if !c.closed.CompareAndSwap(false, true) {
		return nil
	}
	close(c.stopCh)
	c.wg.Wait()

	c.sessMu.Lock()
	c.sessions = map[string]*Session{}
	c.sessMu.Unlock()

	if c.catalog != nil {
		return c.catalog.Close()
	}
	return nil
}

func (c *Connector) reapLoop() {
	defer c.wg.Done()
	t := time.NewTicker(c.opts.ReapInterval)
	defer t.Stop()
	for {
		select {
		case <-c.stopCh:
			return
		case <-t.C:
			c.ReapExpired()
		}
	}
}

// ReapExpired removes all sessions whose ExpiresAt has passed.
func (c *Connector) ReapExpired() int {
	now := time.Now()
	var expired []*Session
	c.sessMu.Lock()
	for id, s := range c.sessions {
		if !s.ExpiresAt.IsZero() && now.After(s.ExpiresAt) {
			delete(c.sessions, id)
			expired = append(expired, s)
		}
	}
	c.sessMu.Unlock()
	for _, s := range expired {
		if s.tx != nil && s.tx.IsActive() && c.catalog != nil {
			_ = c.catalog.RollbackTx(s.tx)
		}
	}
	return len(expired)
}

func (c *Connector) CreateSession(opts SessionOptions) (*Session, error) {
	if c.closed.Load() {
		return nil, fmt.Errorf("connector is closed")
	}
	ttl := opts.TTL
	if ttl <= 0 {
		ttl = c.opts.SessionTTL
	}
	var rnd [16]byte
	if _, err := rand.Read(rnd[:]); err != nil {
		return nil, err
	}
	id := "sess_" + hex.EncodeToString(rnd[:])
	now := time.Now()
	vars := make(map[string]string, len(opts.Variables))
	for k, v := range opts.Variables {
		vars[k] = v
	}
	s := &Session{
		ID:           id,
		ClientID:     opts.ClientID,
		ReadOnly:     opts.ReadOnly,
		DefaultTable: opts.DefaultTable,
		Variables:    vars,
		CreatedAt:    now,
		LastActiveAt: now,
		ExpiresAt:    now.Add(ttl),
		ttl:          ttl,
		tx:           c.catalog.NewTxState(),
	}

	c.sessMu.Lock()
	defer c.sessMu.Unlock()
	if c.opts.MaxSessions > 0 && len(c.sessions) >= c.opts.MaxSessions {
		return nil, fmt.Errorf("max sessions (%d) reached", c.opts.MaxSessions)
	}
	c.sessions[id] = s
	cp := *s
	return &cp, nil
}

func (c *Connector) GetSession(id string) (*Session, error) {
	now := time.Now()
	c.sessMu.Lock()
	defer c.sessMu.Unlock()
	s, ok := c.sessions[id]
	if !ok {
		return nil, fmt.Errorf("session %q not found", id)
	}
	if !s.ExpiresAt.IsZero() && now.After(s.ExpiresAt) {
		delete(c.sessions, id)
		return nil, fmt.Errorf("session %q expired", id)
	}
	s.LastActiveAt = now
	s.ExpiresAt = now.Add(s.ttl)
	cp := *s
	return &cp, nil
}

func (c *Connector) RevokeSession(id string) error {
	c.sessMu.Lock()
	s, ok := c.sessions[id]
	if !ok {
		c.sessMu.Unlock()
		return fmt.Errorf("session %q not found", id)
	}
	delete(c.sessions, id)
	c.sessMu.Unlock()
	if s.tx != nil && s.tx.IsActive() && c.catalog != nil {
		_ = c.catalog.RollbackTx(s.tx)
	}
	return nil
}

func (c *Connector) ListSessions() []Session {
	now := time.Now()
	c.sessMu.RLock()
	defer c.sessMu.RUnlock()
	out := make([]Session, 0, len(c.sessions))
	for _, s := range c.sessions {
		if !s.ExpiresAt.IsZero() && now.After(s.ExpiresAt) {
			continue
		}
		out = append(out, *s)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].CreatedAt.Before(out[j].CreatedAt) })
	return out
}

func (c *Connector) Stats() Stats {
	c.sessMu.RLock()
	sessCount := len(c.sessions)
	c.sessMu.RUnlock()
	return Stats{
		DataDir:        c.dir,
		MaxOpenConns:   c.opts.MaxOpenConns,
		ActiveConns:    c.activeConns.Load(),
		ActiveSessions: sessCount,
		TotalQueries:   c.totalQueries.Load(),
		RejectedWrites: c.rejectedWrites.Load(),
	}
}

// Connect acquires a pooled Connection handle, waiting up to ctx.Done() if MaxOpenConns is reached.
func (c *Connector) Connect(ctx context.Context, opts ConnectOptions) (*Connection, error) {
	if c.closed.Load() {
		return nil, fmt.Errorf("connector is closed")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if c.sem != nil {
		select {
		case c.sem <- struct{}{}:
		case <-ctx.Done():
			return nil, fmt.Errorf("acquire connection: %w", ctx.Err())
		case <-c.stopCh:
			return nil, fmt.Errorf("connector is closed")
		}
	}
	c.activeConns.Add(1)

	conn := &Connection{
		connector:    c,
		clientID:     opts.ClientID,
		readOnly:     opts.ReadOnly,
		defaultTable: opts.DefaultTable,
		createdAt:    time.Now(),
		tx:           c.catalog.NewTxState(),
	}
	if opts.SessionID != "" {
		if err := conn.AttachSession(opts.SessionID); err != nil {
			_ = conn.Close()
			return nil, err
		}
	}
	return conn, nil
}

// Connection represents a pooled client connection bound to a Connector and optional Session.
type Connection struct {
	mu           sync.Mutex
	connector    *Connector
	clientID     string
	sessionID    string
	readOnly     bool
	defaultTable string
	createdAt    time.Time
	tx           *dsl.TxState
	home         *dsl.TxState // the connection's own transaction while a session's is attached
	closed       bool
}

func (cn *Connection) BeginSession(opts SessionOptions) (*Session, error) {
	cn.mu.Lock()
	defer cn.mu.Unlock()
	if cn.closed {
		return nil, fmt.Errorf("connection is closed")
	}
	if opts.ClientID == "" {
		opts.ClientID = cn.clientID
	}
	if cn.readOnly {
		opts.ReadOnly = true
	}
	s, err := cn.connector.CreateSession(opts)
	if err != nil {
		return nil, err
	}
	if cn.sessionID == "" {
		cn.home = cn.tx
	}
	cn.sessionID = s.ID
	if s.tx != nil { // the session's transaction, as AttachSession does
		cn.tx = s.tx
	}
	return s, nil
}

func (cn *Connection) AttachSession(sessionID string) error {
	cn.mu.Lock()
	defer cn.mu.Unlock()
	if cn.closed {
		return fmt.Errorf("connection is closed")
	}
	s, err := cn.connector.GetSession(sessionID)
	if err != nil {
		return err
	}
	if cn.sessionID == "" {
		cn.home = cn.tx
	}
	cn.sessionID = s.ID
	if s.tx != nil {
		cn.tx = s.tx
	}
	if s.ReadOnly {
		cn.readOnly = true
	}
	if s.DefaultTable != "" {
		cn.defaultTable = s.DefaultTable
	}
	return nil
}

func (cn *Connection) Ping(ctx context.Context) error {
	cn.mu.Lock()
	closed := cn.closed
	cn.mu.Unlock()
	if closed || cn.connector.closed.Load() {
		return fmt.Errorf("connection closed")
	}
	if ctx != nil && ctx.Err() != nil {
		return ctx.Err()
	}
	return nil
}

func (cn *Connection) Exec(ctx context.Context, sql string) (*dsl.Result, error) {
	return cn.ExecParams(ctx, sql)
}

func (cn *Connection) ExecParams(ctx context.Context, sql string, params ...any) (*dsl.Result, error) {
	results, err := cn.ExecAllParams(ctx, sql, params)
	if err != nil {
		return nil, err
	}
	if len(results) == 0 {
		return nil, fmt.Errorf("empty query")
	}
	return results[len(results)-1], nil
}

func (cn *Connection) ExecAll(ctx context.Context, sql string) ([]*dsl.Result, error) {
	return cn.ExecAllParams(ctx, sql, nil)
}

func (cn *Connection) ExecAllParams(ctx context.Context, sql string, params []any) ([]*dsl.Result, error) {
	cn.mu.Lock()
	if cn.closed {
		cn.mu.Unlock()
		return nil, fmt.Errorf("connection is closed")
	}
	sessID := cn.sessionID
	ro := cn.readOnly
	cn.mu.Unlock()

	if ctx == nil {
		ctx = context.Background()
	}
	if cn.connector.opts.QueryTimeout > 0 {
		if _, hasDeadline := ctx.Deadline(); !hasDeadline {
			var cancel context.CancelFunc
			ctx, cancel = context.WithTimeout(ctx, cn.connector.opts.QueryTimeout)
			defer cancel()
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	if sessID != "" {
		s, err := cn.connector.GetSession(sessID)
		if err != nil {
			return nil, err
		}
		if s.ReadOnly {
			ro = true
		}
	}

	if ro {
		isRO, err := dsl.IsReadOnlySQL(sql)
		if err != nil {
			return nil, err
		}
		if !isRO {
			cn.connector.rejectedWrites.Add(1)
			return nil, fmt.Errorf("read-only connection/session cannot execute write or DDL statements")
		}
	}

	type execOut struct {
		res []*dsl.Result
		err error
	}
	ch := make(chan execOut, 1)
	go func() {
		res, err := cn.connector.catalog.ExecAllCtxParamsTx(ctx, sql, params, cn.tx)
		ch <- execOut{res: res, err: err}
	}()

	select {
	case <-ctx.Done():
		return nil, fmt.Errorf("query cancelled/timed out: %w", ctx.Err())
	case out := <-ch:
		if out.err != nil {
			return nil, out.err
		}
		cn.connector.totalQueries.Add(uint64(len(out.res)))
		if sessID != "" {
			cn.connector.sessMu.Lock()
			if s, ok := cn.connector.sessions[sessID]; ok {
				s.QueryCount += uint64(len(out.res))
			}
			cn.connector.sessMu.Unlock()
		}
		return out.res, nil
	}
}

func (cn *Connection) Close() error {
	cn.mu.Lock()
	if cn.closed {
		cn.mu.Unlock()
		return nil
	}
	cn.closed = true
	cn.mu.Unlock()

	cn.connector.activeConns.Add(-1)
	if cn.connector.sem != nil {
		<-cn.connector.sem
	}
	return nil
}

// Catalog is the catalog this connector serves.
func (c *Connector) Catalog() *dsl.Catalog { return c.catalog }

// DetachSession goes back to the connection's own transaction: a request without a session
// must not run inside the transaction of the session used before it on the same stream.
func (cn *Connection) DetachSession() {
	cn.mu.Lock()
	defer cn.mu.Unlock()
	if cn.sessionID == "" {
		return
	}
	cn.sessionID = ""
	if cn.home != nil {
		cn.tx, cn.home = cn.home, nil
	}
}
