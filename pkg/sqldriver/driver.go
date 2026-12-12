// Package sqldriver lets Go programs read an idx catalog through database/sql:
//
//	import _ "auscultix-idx/pkg/sqldriver"
//	db, err := sql.Open("idx", "path/to/catalog")
//
// The catalog is opened read-only (dsl.OpenCatalogReadOnly): no lock, no file changed, so
// several processes can read the same folder at once. It is meant for data that is replaced
// whole, never written while read. Statements other than reads fail. All connections of one
// *sql.DB share one opened catalog; closing the *sql.DB closes it.
//
// Values come back as SQLite's driver gives them: INTEGER int64, REAL float64, TEXT string,
// BLOB []byte, NULL nil.
package sqldriver

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"

	"auscultix-idx/pkg/dsl"
)

func init() { sql.Register("idx", Driver{}) }

type Driver struct{}

func (Driver) Open(dsn string) (driver.Conn, error) {
	c, err := Driver{}.OpenConnector(dsn)
	if err != nil {
		return nil, err
	}
	return c.Connect(context.Background())
}

func (Driver) OpenConnector(dsn string) (driver.Connector, error) {
	return &connector{dir: dsn}, nil
}

type connector struct {
	dir  string
	once sync.Once
	cat  *dsl.Catalog
	err  error
}

func (c *connector) Connect(context.Context) (driver.Conn, error) {
	c.once.Do(func() { c.cat, c.err = dsl.OpenCatalogReadOnly(c.dir) })
	if c.err != nil {
		return nil, c.err
	}
	return &conn{cat: c.cat}, nil
}

func (c *connector) Driver() driver.Driver { return Driver{} }

// Close is called by (*sql.DB).Close.
func (c *connector) Close() error {
	if c.cat != nil {
		return c.cat.Close()
	}
	return nil
}

type conn struct{ cat *dsl.Catalog }

func (c *conn) Prepare(query string) (driver.Stmt, error) { return &stmt{c: c, q: query}, nil }
func (c *conn) Close() error                              { return nil }
func (c *conn) Begin() (driver.Tx, error)                 { return nil, errors.New("idx: read-only") }

func (c *conn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	res, err := c.run(ctx, query, args)
	if err != nil {
		return nil, err
	}
	return newRows(res), nil
}

func (c *conn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	res, err := c.run(ctx, query, args)
	if err != nil {
		return nil, err
	}
	return result{res}, nil
}

func (c *conn) run(ctx context.Context, query string, args []driver.NamedValue) (*dsl.Result, error) {
	params := make([]any, len(args))
	for i, a := range args {
		if a.Name != "" {
			return nil, fmt.Errorf("idx: named parameter %s not supported", a.Name)
		}
		if b, ok := a.Value.([]byte); ok {
			params[i] = dsl.BlobTextPrefix + base64.StdEncoding.EncodeToString(b)
		} else {
			params[i] = a.Value
		}
	}
	results, err := c.cat.ExecAllCtxParams(ctx, query, params)
	if err != nil {
		return nil, err
	}
	if len(results) == 0 {
		return nil, errors.New("idx: empty query")
	}
	return results[len(results)-1], nil
}

type stmt struct {
	c *conn
	q string
}

func (s *stmt) Close() error  { return nil }
func (s *stmt) NumInput() int { return -1 }
func (s *stmt) Exec(args []driver.Value) (driver.Result, error) {
	return s.c.ExecContext(context.Background(), s.q, named(args))
}
func (s *stmt) Query(args []driver.Value) (driver.Rows, error) {
	return s.c.QueryContext(context.Background(), s.q, named(args))
}

func named(args []driver.Value) []driver.NamedValue {
	out := make([]driver.NamedValue, len(args))
	for i, v := range args {
		out[i] = driver.NamedValue{Ordinal: i + 1, Value: v}
	}
	return out
}

type result struct{ r *dsl.Result }

func (r result) LastInsertId() (int64, error) { return int64(r.r.LastInsertID), nil }
func (r result) RowsAffected() (int64, error) { return int64(r.r.Affected), nil }

type rows struct {
	cols  []string // keys in each row map
	names []string // as reported (a repeated name loses its ":n")
	data  []map[string]any
	i     int
}

func newRows(res *dsl.Result) *rows {
	cols := res.Columns
	if len(cols) == 0 && len(res.Rows) > 0 {
		for k := range res.Rows[0] {
			cols = append(cols, k)
		}
	}
	names := make([]string, len(cols))
	for i, c := range cols {
		names[i] = c
		if j := strings.LastIndexByte(c, ':'); j > 0 && strings.Trim(c[j+1:], "0123456789") == "" && j+1 < len(c) {
			names[i] = c[:j]
		}
	}
	return &rows{cols: cols, names: names, data: res.Rows}
}

func (r *rows) Columns() []string { return r.names }
func (r *rows) Close() error      { return nil }

func (r *rows) Next(dest []driver.Value) error {
	if r.i >= len(r.data) {
		return io.EOF
	}
	row := r.data[r.i]
	r.i++
	for k, c := range r.cols {
		dest[k] = value(row[c])
	}
	return nil
}

func value(v any) driver.Value {
	switch x := v.(type) {
	case nil, int64, float64, []byte, bool:
		return x
	case string:
		if strings.HasPrefix(x, dsl.BlobTextPrefix) {
			if b, err := base64.StdEncoding.DecodeString(x[len(dsl.BlobTextPrefix):]); err == nil {
				return b
			}
		}
		return x
	case int:
		return int64(x)
	case int32:
		return int64(x)
	case uint64:
		return int64(x)
	case float32:
		return float64(x)
	}
	return fmt.Sprint(v)
}
