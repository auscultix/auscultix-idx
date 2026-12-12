package dsl

// Following an append-only table: Subscribe calls a function with each new batch of rows, in
// id order, as soon as they are durable (a write signals its table; a timer catches writes made
// through the Go API). Pipelines are stored subscriptions that parse raw rows with a format and
// write the result to another table:
//
//	CREATE PIPELINE p FROM frames INTO frames_parsed WITH (format='myproto', keep='t,dev', errors='keep')
//
// Each output row has src_id (the source row id), the kept source columns, the parsed top-level
// values as columns, and the whole parsed tree as its JSON payload (so payload->>'$.a.b' works).
// errors: keep (default; a row with parse_error), skip, or stop (the pipeline halts at the row).
// A pipeline resumes after a restart from its checkpoint; with an append-only target it also
// checks the newest target row, so a crash between writing and checkpointing repeats nothing.

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"auscultix-idx/pkg/fsutil"
	"auscultix-idx/pkg/segment"
)

// PipelineSpec is a stored pipeline definition.
type PipelineSpec struct {
	Name   string   `json:"name"`
	From   string   `json:"from"`
	Into   string   `json:"into"`
	Format string   `json:"format"`
	Keep   []string `json:"keep,omitempty"`
	Errors string   `json:"errors,omitempty"`
	Batch  int      `json:"batch,omitempty"`
}

// PipelineStatus reports a pipeline's progress.
type PipelineStatus struct {
	Name       string
	Checkpoint uint64 // last source id handled
	Durable    uint64 // newest durable source id
	Processed  uint64 // rows parsed since open
	Failed     uint64 // rows that did not parse since open
	State      string // running, stopped (errors=stop), error, closed
	LastError  string
}

type pipeline struct {
	spec PipelineSpec
	c    *Catalog
	stop func()

	mu     sync.Mutex
	status PipelineStatus
}

// --- change notification ---

func (mt *managedTable) changed() <-chan struct{} {
	mt.notifyMu.Lock()
	defer mt.notifyMu.Unlock()
	if mt.notify == nil {
		mt.notify = make(chan struct{})
	}
	return mt.notify
}

func (mt *managedTable) signal() {
	mt.notifyMu.Lock()
	if mt.notify != nil {
		close(mt.notify)
		mt.notify = nil
	}
	mt.notifyMu.Unlock()
}

type durableLog interface {
	DurableID() uint64
}

// Subscribe calls fn with each batch of rows written to an append-only table after id after,
// in id order, once they are durable. When fn returns an error the same rows are offered again
// later. stop ends the subscription and waits for a running fn.
func (c *Catalog) Subscribe(table string, after uint64, batch int, fn func(docs []segment.Document) error) (stop func(), err error) {
	c.mu.RLock()
	mt, ok := c.tables[strings.ToLower(table)]
	c.mu.RUnlock()
	if !ok {
		return nil, fmt.Errorf("table %q does not exist", table)
	}
	if !mt.target.IsAppendOnly() {
		return nil, fmt.Errorf("table %q is not append-only: only log, timeseries and raw tables can be followed", table)
	}
	return c.follow(mt, after, batch, func(docs []segment.Document) (uint64, error) {
		if err := fn(docs); err != nil {
			return 0, err
		}
		return docs[len(docs)-1].ID, nil
	}, nil), nil
}

func targetDurable(t Target) uint64 {
	if a, ok := t.(AppendTarget); ok {
		return a.L.DurableID()
	}
	if d, ok := t.(durableLog); ok {
		return d.DurableID()
	}
	return 0
}

// follow runs fn on new rows; fn returns the id it handled up to.
func (c *Catalog) follow(mt *managedTable, after uint64, batch int, fn func([]segment.Document) (uint64, error), onErr func(error)) func() {
	if batch <= 0 {
		batch = 1000
	}
	stopCh, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		pos := after
		for {
			ch := mt.changed()
			n, err := func() (int, error) {
				durable := targetDurable(mt.target)
				if durable <= pos {
					return 0, nil
				}
				end := pos + uint64(batch)
				if end > durable {
					end = durable
				}
				ids := make([]uint64, 0, end-pos)
				for id := pos + 1; id <= end; id++ {
					ids = append(ids, id)
				}
				docs, err := mt.target.GetMany(ids)
				if err != nil {
					return 0, err
				}
				if len(docs) == 0 {
					pos = end
					return len(ids), nil
				}
				sort.Slice(docs, func(i, j int) bool { return docs[i].ID < docs[j].ID })
				upTo, err := fn(docs)
				if upTo > pos {
					pos = upTo
				}
				if err != nil {
					return 0, err
				}
				if upTo < docs[len(docs)-1].ID { // fn stopped early
					return 0, nil
				}
				pos = end
				return len(ids), nil
			}()
			if err != nil && onErr != nil {
				onErr(err)
			}
			if err == nil && n == batch {
				select {
				case <-stopCh:
					return
				default:
					continue
				}
			}
			wait := 500 * time.Millisecond
			if err != nil {
				wait = time.Second
			}
			select {
			case <-stopCh:
				return
			case <-ch:
			case <-time.After(wait):
			}
		}
	}()
	var once sync.Once
	return func() {
		once.Do(func() { close(stopCh) })
		<-done
	}
}

// --- pipelines ---

func (c *Catalog) pipelineDir() string { return filepath.Join(c.dir, "pipelines") }

func (c *Catalog) readCheckpoint(name string) uint64 {
	raw, err := os.ReadFile(filepath.Join(c.pipelineDir(), name+".ckpt"))
	if err != nil {
		return 0
	}
	n, _ := strconv.ParseUint(strings.TrimSpace(string(raw)), 10, 64)
	return n
}

func writeFileAtomic(path, s string) error {
	return fsutil.WriteFileAtomic(path, []byte(s), 0644)
}

func (c *Catalog) writeCheckpoint(name string, id uint64) error {
	return fsutil.WriteFileAtomic(filepath.Join(c.pipelineDir(), name+".ckpt"), []byte(strconv.FormatUint(id, 10)), 0644)
}

// startPipelineLocked starts a pipeline; c.mu is held.
func (c *Catalog) startPipelineLocked(spec PipelineSpec) error {
	src, ok := c.tables[spec.From]
	if !ok {
		return fmt.Errorf("pipeline %s: table %q does not exist", spec.Name, spec.From)
	}
	dst, ok := c.tables[spec.Into]
	if !ok {
		return fmt.Errorf("pipeline %s: table %q does not exist", spec.Name, spec.Into)
	}
	if !src.target.IsAppendOnly() {
		return fmt.Errorf("pipeline %s: source %q is not append-only (use a raw, log or timeseries table)", spec.Name, spec.From)
	}
	if spec.From == spec.Into {
		return fmt.Errorf("pipeline %s: source and target are the same table", spec.Name)
	}
	format, err := lookupFormat(spec.Format)
	if err != nil {
		return fmt.Errorf("pipeline %s: %w", spec.Name, err)
	}
	dst.fedByPipeline = true // its rows carry parsed fields beyond the declared columns
	ckpt := c.readCheckpoint(spec.Name)
	if dst.target.IsAppendOnly() { // the newest target row says how far a crashed run got
		if last := targetDurable(dst.target); last > 0 {
			if d, ok, _ := dst.target.Get(last); ok && d != nil {
				if v, err := strconv.ParseUint(d.Fields["src_id"], 10, 64); err == nil && v > ckpt {
					ckpt = v
				}
			}
		}
	}
	pl := &pipeline{spec: spec, c: c, status: PipelineStatus{Name: spec.Name, Checkpoint: ckpt, State: "running"}}
	pl.stop = c.follow(src, ckpt, spec.Batch, func(docs []segment.Document) (uint64, error) {
		return pl.process(format, dst, docs)
	}, func(err error) {
		pl.mu.Lock()
		pl.status.State, pl.status.LastError = "error", err.Error()
		pl.mu.Unlock()
	})
	c.pipes[spec.Name] = pl
	return nil
}

var errPipelineStopped = fmt.Errorf("pipeline stopped at a row that does not parse (errors=stop)")

func (pl *pipeline) process(format *rawFormat, dst *managedTable, docs []segment.Document) (uint64, error) {
	pl.mu.Lock()
	stopped := pl.status.State == "stopped"
	pl.mu.Unlock()
	if stopped {
		return 0, nil
	}
	spec := pl.spec
	rows := make([]segment.Document, 0, len(docs))
	upTo := docs[len(docs)-1].ID
	var failed, parsed uint64
	var stopErr error
	for _, d := range docs {
		tree, err := format.decode(d.Payload)
		fields := map[string]string{}
		var payload []byte
		if err != nil {
			failed++
			switch spec.Errors {
			case "skip":
				continue
			case "stop":
				upTo, stopErr = d.ID-1, fmt.Errorf("row %d: %v", d.ID, err)
			}
			if stopErr != nil {
				break
			}
			fields["parse_error"] = err.Error()
		} else {
			parsed++
			fields = flattenParsed(tree)
			payload = []byte(encodeJSON(tree))
		}
		for _, k := range spec.Keep {
			if v, ok := docField(d, k); ok {
				fields[k] = v
			}
		}
		fields["src_id"] = strconv.FormatUint(d.ID, 10)
		rows = append(rows, segment.Document{Key: d.Key, Fields: fields, Payload: payload})
	}
	if len(rows) > 0 {
		if err := pl.c.insertDocs(dst, rows); err != nil {
			return 0, err
		}
	}
	if err := pl.c.writeCheckpoint(spec.Name, upTo); err != nil {
		return upTo, err
	}
	pl.mu.Lock()
	pl.status.Checkpoint = upTo
	pl.status.Processed += parsed
	pl.status.Failed += failed
	if stopErr != nil {
		pl.status.State, pl.status.LastError = "stopped", stopErr.Error()
	} else {
		pl.status.State, pl.status.LastError = "running", ""
	}
	pl.mu.Unlock()
	return upTo, nil
}

// insertDocs writes rows through the normal INSERT path (types, defaults, constraints,
// indexes), syncs once and signals followers of the table. A unique src_id makes repeats no-ops.
func (c *Catalog) insertDocs(mt *managedTable, rows []segment.Document) error {
	srcUnique := false
	mt.idxMu.RLock()
	for _, ck := range mt.constraintListLocked() {
		if len(ck.cols) == 1 && ck.cols[0] == "src_id" {
			srcUnique = true
		}
	}
	mt.idxMu.RUnlock()
	for _, r := range rows {
		cols := make([]string, 0, len(r.Fields)+2)
		vals := make([]string, 0, len(r.Fields)+2)
		if r.Key != "" {
			cols, vals = append(cols, "key"), append(vals, r.Key)
		}
		if r.Payload != nil {
			cols, vals = append(cols, "payload"), append(vals, string(r.Payload))
		}
		for k, v := range r.Fields {
			cols, vals = append(cols, k), append(vals, v)
		}
		st := &InsertStmt{Command: "INSERT", Table: mt.spec.Name, Cols: cols, Rows: [][]string{vals}}
		if srcUnique {
			st.ConflictPolicy = "IGNORE"
		}
		if _, err := c.execInsertRows(mt, st, nil); err != nil {
			return err
		}
	}
	if err := mt.target.Sync(); err != nil {
		return err
	}
	mt.signal()
	return nil
}

// PipelineStatuses reports every pipeline, sorted by name.
func (c *Catalog) PipelineStatuses() []PipelineStatus {
	c.mu.RLock()
	defer c.mu.RUnlock()
	out := make([]PipelineStatus, 0, len(c.pipes))
	for _, pl := range c.pipes {
		pl.mu.Lock()
		st := pl.status
		pl.mu.Unlock()
		if src, ok := c.tables[pl.spec.From]; ok {
			st.Durable = targetDurable(src.target)
		}
		out = append(out, st)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

// --- SQL statements ---

type CreateFormatStmt struct {
	IfNotExists bool
	Spec        FormatSpec
}

type CreatePipelineStmt struct {
	IfNotExists bool
	Spec        PipelineSpec
}

type DropObjectStmt struct {
	Kind     string // FORMAT | PIPELINE
	Name     string
	IfExists bool
}

type ShowObjectsStmt struct{ Kind string } // FORMATS | PIPELINES

// parseOptionList reads ( key = 'value', ... ); keys are lower-cased, values kept as written.
func (p *parser) parseOptionList() (map[string]string, error) {
	out := map[string]string{}
	if err := p.expectSym("("); err != nil {
		return nil, err
	}
	for p.pos < len(p.toks) && p.peekUpper() != ")" {
		if p.matchUpper(",") {
			continue
		}
		k, ok := p.next()
		if !ok || k.kind == "sym" {
			return nil, fmt.Errorf("expected option name")
		}
		if err := p.expectSym("="); err != nil {
			return nil, err
		}
		v, ok := p.next()
		if !ok {
			return nil, fmt.Errorf("expected value for %s", k.val)
		}
		out[strings.ToLower(k.val)] = v.val
	}
	if err := p.expectSym(")"); err != nil {
		return nil, err
	}
	return out, nil
}

func (p *parser) parseIfNotExists() (bool, error) {
	if !p.matchUpper("IF") {
		return false, nil
	}
	if !p.matchUpper("NOT") || !p.matchUpper("EXISTS") {
		return false, fmt.Errorf("expected IF NOT EXISTS")
	}
	return true, nil
}

func (p *parser) parseCreateFormat() (*CreateFormatStmt, error) {
	p.next() // CREATE
	p.next() // FORMAT
	st := &CreateFormatStmt{}
	var err error
	if st.IfNotExists, err = p.parseIfNotExists(); err != nil {
		return nil, err
	}
	name, ok := p.next()
	if !ok || name.kind == "sym" {
		return nil, fmt.Errorf("expected format name")
	}
	st.Spec.Name = strings.ToLower(name.val)
	if !p.matchUpper("WITH") {
		return nil, fmt.Errorf("expected WITH (kind='...', ...)")
	}
	opts, err := p.parseOptionList()
	if err != nil {
		return nil, err
	}
	st.Spec.Kind = strings.ToLower(opts["kind"])
	delete(opts, "kind")
	if len(opts) > 0 {
		st.Spec.Options = opts
	}
	return st, nil
}

func (p *parser) parseCreatePipeline() (*CreatePipelineStmt, error) {
	p.next() // CREATE
	p.next() // PIPELINE
	st := &CreatePipelineStmt{}
	var err error
	if st.IfNotExists, err = p.parseIfNotExists(); err != nil {
		return nil, err
	}
	name, ok := p.next()
	if !ok || name.kind == "sym" {
		return nil, fmt.Errorf("expected pipeline name")
	}
	st.Spec.Name = strings.ToLower(name.val)
	if !p.matchUpper("FROM") {
		return nil, fmt.Errorf("expected FROM <table>")
	}
	from, _ := p.next()
	if !p.matchUpper("INTO") {
		return nil, fmt.Errorf("expected INTO <table>")
	}
	into, _ := p.next()
	st.Spec.From, st.Spec.Into = strings.ToLower(from.val), strings.ToLower(into.val)
	if p.matchUpper("WITH") {
		opts, err := p.parseOptionList()
		if err != nil {
			return nil, err
		}
		for k, v := range opts {
			switch k {
			case "format":
				st.Spec.Format = strings.ToLower(v)
			case "keep":
				for _, c := range strings.Split(v, ",") {
					if c = strings.ToLower(strings.TrimSpace(c)); c != "" {
						st.Spec.Keep = append(st.Spec.Keep, c)
					}
				}
			case "errors":
				st.Spec.Errors = strings.ToLower(v)
			case "batch":
				n, err := strconv.Atoi(v)
				if err != nil || n <= 0 {
					return nil, fmt.Errorf("batch must be a positive number")
				}
				st.Spec.Batch = n
			default:
				return nil, fmt.Errorf("unknown pipeline option %q (want format, keep, errors or batch)", k)
			}
		}
	}
	switch st.Spec.Errors {
	case "", "keep", "skip", "stop":
	default:
		return nil, fmt.Errorf("errors must be keep, skip or stop")
	}
	return st, nil
}

func (p *parser) parseDropObject() (*DropObjectStmt, error) {
	p.next() // DROP
	kind, _ := p.next()
	st := &DropObjectStmt{Kind: strings.ToUpper(kind.val)}
	if p.matchUpper("IF") {
		if !p.matchUpper("EXISTS") {
			return nil, fmt.Errorf("expected IF EXISTS")
		}
		st.IfExists = true
	}
	name, ok := p.next()
	if !ok || name.kind == "sym" {
		return nil, fmt.Errorf("expected %s name", strings.ToLower(st.Kind))
	}
	st.Name = strings.ToLower(name.val)
	return st, nil
}

func (c *Catalog) execCreateFormat(s *CreateFormatStmt) (*Result, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, ok := c.formats[s.Spec.Name]; ok {
		if s.IfNotExists {
			return &Result{Command: "CREATE FORMAT"}, nil
		}
		return nil, fmt.Errorf("format %q already exists", s.Spec.Name)
	}
	if err := registerFormat(c, s.Spec); err != nil {
		return nil, err
	}
	c.formats[s.Spec.Name] = s.Spec
	if err := c.persistLocked(); err != nil {
		delete(c.formats, s.Spec.Name)
		unregisterFormat(c, s.Spec.Name)
		return nil, err
	}
	return &Result{Command: "CREATE FORMAT", Affected: 1}, nil
}

func (c *Catalog) execCreatePipeline(s *CreatePipelineStmt) (*Result, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	spec := s.Spec
	if _, ok := c.pipes[spec.Name]; ok {
		if s.IfNotExists {
			return &Result{Command: "CREATE PIPELINE"}, nil
		}
		return nil, fmt.Errorf("pipeline %q already exists", spec.Name)
	}
	if spec.Format == "" {
		if src, ok := c.tables[spec.From]; ok {
			spec.Format = src.spec.Parse
		}
		if spec.Format == "" {
			return nil, fmt.Errorf("pipeline %s: give WITH (format='...') or create the source with parse='...'", spec.Name)
		}
	}
	_ = os.Remove(filepath.Join(c.pipelineDir(), spec.Name+".ckpt"))
	if err := c.startPipelineLocked(spec); err != nil {
		return nil, err
	}
	if err := c.persistLocked(); err != nil {
		c.pipes[spec.Name].stop()
		delete(c.pipes, spec.Name)
		return nil, err
	}
	return &Result{Command: "CREATE PIPELINE", Affected: 1}, nil
}

func (c *Catalog) execDropObject(s *DropObjectStmt) (*Result, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	cmd := "DROP " + s.Kind
	switch s.Kind {
	case "FORMAT":
		if _, ok := c.formats[s.Name]; !ok {
			if s.IfExists {
				return &Result{Command: cmd}, nil
			}
			return nil, fmt.Errorf("format %q does not exist", s.Name)
		}
		for _, pl := range c.pipes {
			if pl.spec.Format == s.Name {
				return nil, fmt.Errorf("format %q is used by pipeline %s", s.Name, pl.spec.Name)
			}
		}
		spec := c.formats[s.Name]
		delete(c.formats, s.Name)
		if err := c.persistLocked(); err != nil {
			c.formats[s.Name] = spec
			return nil, err
		}
		unregisterFormat(c, s.Name)
	case "MATCHER":
		return c.dropMatcherLocked(s.Name, s.IfExists)
	case "ANALYZER":
		return c.dropAnalyzerLocked(s.Name, s.IfExists)
	case "PIPELINE":
		pl, ok := c.pipes[s.Name]
		if !ok {
			if s.IfExists {
				return &Result{Command: cmd}, nil
			}
			return nil, fmt.Errorf("pipeline %q does not exist", s.Name)
		}
		pl.stop()
		delete(c.pipes, s.Name)
		if err := c.persistLocked(); err != nil {
			return nil, err
		}
		_ = os.Remove(filepath.Join(c.pipelineDir(), s.Name+".ckpt"))
	default:
		return nil, fmt.Errorf("unsupported DROP %s", s.Kind)
	}
	return &Result{Command: cmd, Affected: 1}, nil
}

func (c *Catalog) execShowObjects(s *ShowObjectsStmt) (*Result, error) {
	res := &Result{Command: "SHOW " + s.Kind}
	switch s.Kind {
	case "FORMATS":
		c.mu.RLock()
		names := map[string]FormatSpec{}
		for n, f := range builtinFormats {
			names[n] = f
		}
		for n, f := range c.formats {
			names[n] = f
		}
		c.mu.RUnlock()
		keys := make([]string, 0, len(names))
		for n := range names {
			keys = append(keys, n)
		}
		sort.Strings(keys)
		for _, n := range keys {
			f := names[n]
			opts, _ := json.Marshal(f.Options)
			_, builtin := builtinFormats[n]
			res.Rows = append(res.Rows, map[string]any{"name": n, "kind": f.Kind, "options": string(opts), "builtin": builtin})
		}
	case "MATCHERS":
		c.showMatchers(res)
	case "ANALYZERS":
		c.showAnalyzers(res)
	case "PIPELINES":
		c.mu.RLock()
		specs := map[string]PipelineSpec{}
		for n, pl := range c.pipes {
			specs[n] = pl.spec
		}
		c.mu.RUnlock()
		for _, st := range c.PipelineStatuses() {
			sp := specs[st.Name]
			res.Rows = append(res.Rows, map[string]any{
				"name": st.Name, "from": sp.From, "into": sp.Into, "format": sp.Format,
				"checkpoint": st.Checkpoint, "lag": st.Durable - min(st.Durable, st.Checkpoint),
				"processed": st.Processed, "failed": st.Failed, "state": st.State, "last_error": st.LastError,
			})
		}
	}
	res.Count = len(res.Rows)
	return res, nil
}
