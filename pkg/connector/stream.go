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
	What string `json:"what"` // rows, names, raw, conns, meta, last, checkpoint, floor, close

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

// containsFold: needle (already lower case) in hay, ASCII letters compared in any case.
func containsFold(hay []byte, needle []byte) bool {
	if len(needle) == 0 {
		return true
	}
	first := needle[0]
	for i := 0; i+len(needle) <= len(hay); i++ {
		c := hay[i]
		if 'A' <= c && c <= 'Z' {
			c += 'a' - 'A'
		}
		if c != first {
			continue
		}
		ok := true
		for k := 1; k < len(needle); k++ {
			c := hay[i+k]
			if 'A' <= c && c <= 'Z' {
				c += 'a' - 'A'
			}
			if c != needle[k] {
				ok = false
				break
			}
		}
		if ok {
			return true
		}
	}
	return false
}

func (c *Connector) streamCall(payload []byte) (any, error) {
	var q streamReq
	if err := json.Unmarshal(payload, &q); err != nil {
		return nil, errors.New("invalid stream request")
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
		text := []byte(strings.ToLower(q.Text))
		rq := streamstore.RowQuery{Desc: q.Desc, After: q.After, Before: q.Before, RawAfter: q.RawAfter, RawUpto: q.RawUpto, TFrom: q.TFrom, TTo: q.TTo,
			Name: q.Name, States: q.States}
		if len(text) > 0 || q.Conn != 0 {
			rq.Match = func(r *streamstore.Row) bool {
				if q.Conn != 0 && r.Conn != q.Conn {
					return false
				}
				return len(text) == 0 || containsFold(r.Fields, text) || containsFold([]byte(r.Name), text) || containsFold([]byte(conns[r.Conn].A), text)
			}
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
				Fields: append(json.RawMessage(nil), r.Fields...), A: ce.A, B: ce.B, Transport: ce.Transport}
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
