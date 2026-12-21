package connector

import (
	"bytes"
	"encoding/json"
	"errors"
	"path/filepath"
	"strings"
	"sync"

	"auscultix-idx/pkg/streamstore"
)

// Reading stream folders (pkg/streamstore) that a receiver writes in another process. The folders must be beside the
// catalog's folder (in the same parent); nothing here writes to them.

const opStream byte = 7

type streamReq struct {
	Dir  string `json:"dir"`
	What string `json:"what"` // rows, names, tables, raw, conns, meta, last, checkpoint, floor, close

	// rows, names
	Desc     bool     `json:"desc,omitempty"`
	After    int64    `json:"after,omitempty"`
	Before   int64    `json:"before,omitempty"`
	RawAfter int64    `json:"raw_after,omitempty"`
	RawUpto  int64    `json:"raw_upto,omitempty"`
	TFrom    int64    `json:"t_from,omitempty"`
	TTo      int64    `json:"t_to,omitempty"`
	Name     string   `json:"name,omitempty"`
	States   []string `json:"states,omitempty"`
	Text     string   `json:"text,omitempty"` // in fields, name or the connection's first address; ASCII letters in any case
	Conn     int64    `json:"conn,omitempty"`
	Limit    int      `json:"limit,omitempty"`
	Table    string   `json:"table,omitempty"`     // rows a parser sent to this table; "" = plain rows
	AnyTable bool     `json:"any_table,omitempty"` // all rows
	Query    string   `json:"query,omitempty"`     // see streamstore.ParseQuery
	// Tokens are the rules tok.<name>:value in Query uses (streamstore.TokenDef); with What "tokens", Text is
	// split by each rule and the tokens are given back (no folder is read)
	Tokens []streamstore.TokenDef `json:"tokens,omitempty"`

	// agg: over the folders in dirs (Dir is not used)
	Dirs  []string             `json:"dirs,omitempty"`
	Agg   *streamstore.AggSpec `json:"agg,omitempty"`
	State string               `json:"state,omitempty"` // from the last answer, to count only newer rows

	// raw
	From  int64 `json:"from,omitempty"`
	To    int64 `json:"to,omitempty"`
	Side  *int  `json:"side,omitempty"` // direction, nil = both
	Kind  *int  `json:"kind,omitempty"`
	Bytes int   `json:"bytes,omitempty"` // stop after this many data bytes

	// meta
	Meta string `json:"meta,omitempty"`
}

type streamRow struct {
	ID        int64           `json:"id"`
	Conn      int64           `json:"conn_id"`
	Dir       uint8           `json:"dir"`
	T         int64           `json:"t"`
	RawFrom   int64           `json:"raw_from"`
	RawTo     int64           `json:"raw_to"`
	Proto     string          `json:"proto"`
	Name      string          `json:"name"`
	State     string          `json:"state"`
	Size      int             `json:"size"`
	Fields    json.RawMessage `json:"fields"`
	Units     json.RawMessage `json:"units,omitempty"`
	Table     string          `json:"table,omitempty"`
	A         string          `json:"a"`
	B         string          `json:"b"`
	Transport string          `json:"transport"`
}

type streamRaw struct {
	Seq  int64  `json:"id"`
	Conn int64  `json:"conn_id"`
	Kind uint8  `json:"kind"`
	Dir  uint8  `json:"dir"`
	T    int64  `json:"t"`
	Data []byte `json:"data"`
}

type streamReaders struct {
	mu sync.Mutex
	m  map[string]*streamstore.Reader
}

var readers = streamReaders{m: map[string]*streamstore.Reader{}}

func (c *Connector) streamReader(dir string) (*streamstore.Reader, error) {
	abs, err := filepath.Abs(dir)
	if err != nil {
		return nil, err
	}
	base, err := filepath.Abs(filepath.Dir(c.dir))
	if err != nil {
		return nil, err
	}
	rel, err := filepath.Rel(base, abs)
	if err != nil || rel == "." || strings.HasPrefix(rel, "..") || filepath.IsAbs(rel) {
		return nil, errors.New("stream folder must be beside the catalog folder")
	}
	readers.mu.Lock()
	defer readers.mu.Unlock()
	if r := readers.m[abs]; r != nil {
		return r, nil
	}
	r, err := streamstore.NewReader(abs)
	if err != nil {
		return nil, err
	}
	readers.m[abs] = r
	return r, nil
}

func (c *Connector) streamCall(payload []byte) (any, error) {
	var q streamReq
	if err := json.Unmarshal(payload, &q); err != nil {
		return nil, errors.New("invalid stream request")
	}
	if q.What == "agg" {
		return c.streamAgg(q)
	}
	if q.What == "tokens" {
		toks, err := streamstore.CompileTokens(q.Tokens)
		if err != nil {
			return nil, err
		}
		if len(q.Text) > 64<<10 {
			return nil, errors.New("미리 볼 글은 64KB 까지입니다")
		}
		return map[string]any{"tokens": toks.Preview(q.Text)}, nil
	}
	if q.What == "close" { // the folder is about to be deleted: let go of it
		abs, err := filepath.Abs(q.Dir)
		if err != nil {
			return nil, err
		}
		readers.mu.Lock()
		if r := readers.m[abs]; r != nil {
			r.Close()
			delete(readers.m, abs)
		}
		readers.mu.Unlock()
		return map[string]any{}, nil
	}
	rd, err := c.streamReader(q.Dir)
	if err != nil {
		return nil, err
	}
	switch q.What {
	case "rows", "names":
		evs, err := rd.Conns()
		if err != nil {
			return nil, err
		}
		conns := map[int64]streamstore.ConnEvent{}
		for _, e := range evs {
			if e.Ev == "open" {
				conns[e.ID] = e
			}
		}
		limit := q.Limit
		if limit <= 0 {
			limit = 100
		}
		rq := streamstore.RowQuery{Desc: q.Desc, After: q.After, Before: q.Before, RawAfter: q.RawAfter, RawUpto: q.RawUpto, TFrom: q.TFrom, TTo: q.TTo,
			Name: q.Name, States: q.States, Text: q.Text, Table: q.Table, AnyTable: q.AnyTable}
		if q.Text != "" { // text in a connection's first address picks all its rows
			text := streamstore.Lower(q.Text)
			for id, e := range conns {
				if streamstore.ContainsFold([]byte(e.A), text) {
					if rq.TextConns == nil {
						rq.TextConns = map[int64]bool{}
					}
					rq.TextConns[id] = true
				}
			}
		}
		toks, err := streamstore.CompileTokens(q.Tokens)
		if err != nil {
			return nil, err
		}
		match, need, err := streamstore.ParseQueryTokens(q.Query, toks)
		if err != nil {
			return nil, err
		}
		rq.Need = need
		if q.Conn != 0 || match != nil {
			rq.Match = func(r *streamstore.Row) bool { return (q.Conn == 0 || r.Conn == q.Conn) && (match == nil || match(r)) }
		}
		if q.What == "names" {
			type key struct{ name, proto string }
			count, order, n := map[key]int{}, []key{}, 0
			err := rd.Rows(rq, func(r *streamstore.Row) bool {
				k := key{r.Name, r.Proto}
				if count[k] == 0 {
					order = append(order, k)
				}
				count[k]++
				n++
				return n < limit
			})
			out := make([]map[string]any, 0, len(order))
			for _, k := range order {
				out = append(out, map[string]any{"name": k.name, "proto": k.proto, "n": count[k]})
			}
			return map[string]any{"names": out}, err
		}
		out := []streamRow{}
		err = rd.Rows(rq, func(r *streamstore.Row) bool {
			ce := conns[r.Conn]
			x := streamRow{ID: r.ID, Conn: r.Conn, Dir: r.Dir, T: r.T, RawFrom: r.RawFrom, RawTo: r.RawTo, Proto: r.Proto, Name: r.Name, State: r.State, Size: r.Size,
				Fields: append(json.RawMessage(nil), r.Fields...), A: ce.A, B: ce.B, Transport: ce.Transport, Table: r.Table}
			if len(r.Units) > 0 {
				x.Units = append(json.RawMessage(nil), r.Units...)
			}
			out = append(out, x)
			return len(out) < limit
		})
		return map[string]any{"rows": out}, err
	case "raw":
		to := q.To
		if to == 0 {
			to = 1 << 62
		}
		limit := q.Limit
		if limit <= 0 {
			limit = 2000
		}
		out, size, more := []streamRaw{}, 0, false
		err := rd.Raw(q.From, to, q.Desc, func(r streamstore.Raw) bool {
			if (q.Conn != 0 && r.Conn != q.Conn) || (q.Side != nil && int(r.Dir) != *q.Side) || (q.Kind != nil && int(r.Kind) != *q.Kind) {
				return true
			}
			if len(out) >= limit || (q.Bytes > 0 && size >= q.Bytes) {
				more = true
				return false
			}
			out = append(out, streamRaw{r.Seq, r.Conn, r.Kind, r.Dir, r.T, bytes.Clone(r.Data)})
			size += len(r.Data)
			return true
		})
		return map[string]any{"raw": out, "more": more}, err
	case "tables":
		ts, err := rd.Tables()
		return map[string]any{"tables": ts}, err
	case "conns":
		evs, err := rd.Conns()
		return map[string]any{"conns": evs}, err
	case "meta":
		return map[string]any{"meta": json.RawMessage(nonNull(rd.Meta(q.Meta)))}, nil
	case "last":
		last, size, err := rd.Last()
		return map[string]any{"last": last, "bytes": size}, err
	case "checkpoint":
		cp, err := rd.Checkpoint()
		return map[string]any{"checkpoint": cp}, err
	case "floor":
		return map[string]any{"floor": rd.Floor()}, nil
	}
	return nil, errors.New("unknown stream request " + q.What)
}

func nonNull(b []byte) []byte {
	if len(bytes.TrimSpace(b)) == 0 {
		return []byte("null")
	}
	return b
}

func (c *Connector) dispatchStream(payload []byte) []byte {
	v, err := c.streamCall(payload)
	if err != nil {
		b, _ := json.Marshal(map[string]any{"ok": false, "error": err.Error()})
		return b
	}
	m := v.(map[string]any)
	m["ok"] = true
	b, err := json.Marshal(m)
	if err != nil {
		b, _ = json.Marshal(map[string]any{"ok": false, "error": err.Error()})
	}
	return b
}

// streamAgg counts rows of several folders together (the receivers of a table or a stream).
func (c *Connector) streamAgg(q streamReq) (any, error) {
	if q.Agg == nil {
		return nil, errors.New("agg: nothing to count")
	}
	if len(q.Dirs) == 0 || len(q.Dirs) > 200 {
		return nil, errors.New("agg: 1 to 200 folders")
	}
	rds := map[string]*streamstore.Reader{}
	for _, d := range q.Dirs {
		rd, err := c.streamReader(d)
		if err != nil {
			return nil, err
		}
		rds[filepath.Base(d)] = rd
	}
	r, err := streamstore.Agg(rds, *q.Agg, q.State)
	if errors.Is(err, streamstore.ErrAggTooMany) {
		return nil, errors.New("agg: too many buckets; narrow the range or use a wider interval")
	}
	if err != nil {
		return nil, err
	}
	return map[string]any{"n": r.N, "v": r.V, "buckets": r.Buckets, "other": r.Other, "missing": r.Missing,
		"upto": r.Upto, "scanned": r.Scanned, "resumed": r.Resumed, "state": r.State}, nil
}
