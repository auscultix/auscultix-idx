package dsl

// Matchers run a table of rules against each new row of an append-only table and write one
// alert row per (rule, row) match:
//
//	CREATE MATCHER m FROM frames RULES sigs INTO alerts WITH (keep='dev,t', rule_cols='name,severity')
//
// The rules are rows (load thousands with INSERT); a change to the rules table is picked up
// before the next batch. Rule columns:
//
//	id        rule id (else the key, else the row id)
//	target    what to scan: payload (default, the raw bytes), a column, a path such as
//	          payload->>'$.http.uri', or an expression such as parse(payload,'fw')->>'$.msg'
//	contains  a literal, or a JSON array of literals that must all occur
//	hex       bytes that must occur, in hex ("deadbeef")
//	regex     a regular expression (RE2: linear time, no look-around or back-references)
//	nocase    1/true: contains and regex ignore ASCII case
//	cond      a SQL condition on the row, e.g. dev = 'pump' AND len > 1000
//	enabled   0/false switches a rule off
//
// Alert rows get rule_id, src_id, end (offset just past the match), the kept source columns
// and the listed rule columns (name and severity by default, when the rules have them).
// start='now' skips rows written before the matcher was created (default: from the beginning).

import (
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"

	"auscultix-idx/pkg/match"
	"auscultix-idx/pkg/segment"
)

// MatcherSpec is a stored matcher definition.
type MatcherSpec struct {
	Name     string   `json:"name"`
	From     string   `json:"from"`
	Rules    string   `json:"rules"`
	Into     string   `json:"into"`
	Keep     []string `json:"keep,omitempty"`
	RuleCols []string `json:"ruleCols,omitempty"`
	Start    string   `json:"start,omitempty"`
	Batch    int      `json:"batch,omitempty"`
}

// MatcherStatus reports a matcher's progress.
type MatcherStatus struct {
	Name       string
	Checkpoint uint64
	Durable    uint64
	Rules      int    // rules in use
	BadRules   int    // rules left out (see LastRuleError)
	Unfiltered int    // rules with no literal to prefilter on (checked on every row)
	Checked    uint64 // rows checked since open
	Alerts     uint64 // alerts written since open
	State      string
	LastError  string
	RuleError  string
}

type matcher struct {
	spec MatcherSpec
	c    *Catalog
	stop func()

	mu       sync.Mutex
	status   MatcherStatus
	set      *match.Set
	rulesSig <-chan struct{}
	// alerts already written for the row a crash interrupted (rule ids), skipped once
	resumeSrc   uint64
	resumeRules map[string]bool
}

func (c *Catalog) matcherCkpt(name string) string {
	return filepath.Join(c.dir, "matchers", name+".ckpt")
}

func truthy(v string) bool {
	switch strings.ToLower(strings.TrimSpace(v)) {
	case "1", "true", "yes", "on", "y":
		return true
	}
	return false
}

// compileRuleRows turns rule rows into a rule set.
func compileRuleRows(docs []segment.Document) (*match.Set, []error) {
	var rules []*match.Rule
	var errs []error
	for _, d := range docs {
		if v, ok := docField(d, "enabled"); ok && strings.TrimSpace(v) != "" && !truthy(v) {
			continue
		}
		id, ok := docField(d, "id")
		if !ok || id == "" {
			if id = d.Key; id == "" {
				id = strconv.FormatUint(d.ID, 10)
			}
		}
		r := &match.Rule{ID: id, Data: d}
		nocase := false
		if v, ok := docField(d, "nocase"); ok {
			nocase = truthy(v)
		}
		r.NoCase = nocase
		if t, ok := docField(d, "target"); ok && strings.TrimSpace(t) != "" && !strings.EqualFold(strings.TrimSpace(t), "payload") {
			toks, err := lex(t)
			if err != nil {
				errs = append(errs, fmt.Errorf("rule %s: target: %v", id, err))
				continue
			}
			p := &parser{toks: toks}
			col, err := p.parseColRef()
			if err != nil || p.pos != len(p.toks) {
				errs = append(errs, fmt.Errorf("rule %s: target %q is not a column, path or expression", id, t))
				continue
			}
			r.Target = col
		}
		if v, ok := docField(d, "contains"); ok && v != "" {
			var list []string
			if strings.HasPrefix(strings.TrimSpace(v), "[") && json.Unmarshal([]byte(v), &list) == nil {
			} else {
				list = []string{v}
			}
			for _, s := range list {
				r.Contains = append(r.Contains, match.Literal{B: []byte(s), NoCase: nocase})
			}
		}
		if v, ok := docField(d, "hex"); ok && v != "" {
			b, err := hex.DecodeString(strings.NewReplacer(" ", "", ":", "", "|", "").Replace(v))
			if err != nil {
				errs = append(errs, fmt.Errorf("rule %s: hex: %v", id, err))
				continue
			}
			r.Contains = append(r.Contains, match.Literal{B: b})
		}
		if v, ok := docField(d, "regex"); ok {
			r.Regex = v
		}
		if v, ok := docField(d, "cond"); ok && strings.TrimSpace(v) != "" {
			toks, err := lex(v)
			if err != nil {
				errs = append(errs, fmt.Errorf("rule %s: cond: %v", id, err))
				continue
			}
			p := &parser{toks: toks}
			ex, err := p.parseOr()
			if err != nil || p.pos != len(p.toks) {
				errs = append(errs, fmt.Errorf("rule %s: cond %q does not parse", id, v))
				continue
			}
			r.Cond = func(rec any) bool { return evalExpr(rec.(segment.Document), ex) }
		}
		rules = append(rules, r)
	}
	sort.SliceStable(rules, func(i, j int) bool { return rules[i].ID < rules[j].ID })
	set, cerrs := match.Compile(rules)
	return set, append(errs, cerrs...)
}

// reloadRules compiles the rules table if it changed; the old set stays on errors.
func (m *matcher) reloadRules(rulesMt *managedTable) {
	m.mu.Lock()
	sig := m.rulesSig
	m.mu.Unlock()
	if sig != nil {
		select {
		case <-sig:
		default:
			return // unchanged
		}
	}
	newSig := rulesMt.changed()
	docs, err := rulesMt.target.AllDocs()
	m.mu.Lock()
	defer m.mu.Unlock()
	if err != nil {
		m.status.RuleError = err.Error()
		return
	}
	set, errs := compileRuleRows(docs)
	m.set, m.rulesSig = set, newSig
	m.status.Rules, m.status.BadRules, m.status.Unfiltered = set.Rules, len(errs), set.Unfiltered
	m.status.RuleError = ""
	if len(errs) > 0 {
		m.status.RuleError = errs[0].Error()
	}
}

func (c *Catalog) startMatcherLocked(spec MatcherSpec) error {
	src, ok := c.tables[spec.From]
	if !ok {
		return fmt.Errorf("matcher %s: table %q does not exist", spec.Name, spec.From)
	}
	rulesMt, ok := c.tables[spec.Rules]
	if !ok {
		return fmt.Errorf("matcher %s: rules table %q does not exist", spec.Name, spec.Rules)
	}
	dst, ok := c.tables[spec.Into]
	if !ok {
		return fmt.Errorf("matcher %s: table %q does not exist", spec.Name, spec.Into)
	}
	if !src.target.IsAppendOnly() {
		return fmt.Errorf("matcher %s: source %q is not append-only (use a raw, log or timeseries table)", spec.Name, spec.From)
	}
	if spec.Into == spec.From || spec.Into == spec.Rules {
		return fmt.Errorf("matcher %s: alerts must go to another table", spec.Name)
	}
	m := &matcher{spec: spec, c: c, status: MatcherStatus{Name: spec.Name, State: "running"}}
	ckpt := uint64(0)
	if raw, err := os.ReadFile(c.matcherCkpt(spec.Name)); err == nil {
		ckpt, _ = strconv.ParseUint(strings.TrimSpace(string(raw)), 10, 64)
	}
	if dst.target.IsAppendOnly() { // alerts newer than the checkpoint: a crash came before saving it
		last := targetDurable(dst.target)
		if d, ok, _ := dst.target.Get(last); ok && d != nil {
			if v, err := strconv.ParseUint(d.Fields["src_id"], 10, 64); err == nil && v > ckpt {
				ckpt = v - 1
				m.resumeSrc, m.resumeRules = v, map[string]bool{}
				for id := last; id > 0; id-- {
					a, ok, _ := dst.target.Get(id)
					if !ok || a == nil || a.Fields["src_id"] != d.Fields["src_id"] {
						break
					}
					m.resumeRules[a.Fields["rule_id"]] = true
				}
			}
		}
	}
	m.status.Checkpoint = ckpt
	m.reloadRules(rulesMt)
	m.stop = c.follow(src, ckpt, spec.Batch, func(docs []segment.Document) (uint64, error) {
		m.reloadRules(rulesMt)
		return m.process(src, dst, docs)
	}, func(err error) {
		m.mu.Lock()
		m.status.State, m.status.LastError = "error", err.Error()
		m.mu.Unlock()
	})
	c.matchers[spec.Name] = m
	return nil
}

func (m *matcher) process(src, dst *managedTable, docs []segment.Document) (uint64, error) {
	m.mu.Lock()
	set := m.set
	m.mu.Unlock()
	keepSet := map[string]bool{}
	for _, k := range m.spec.Keep {
		keepSet[k] = true
	}
	var alerts []segment.Document
	for _, d := range docs {
		d := d
		get := func(target string) ([]byte, bool) {
			if target == "" {
				return d.Payload, d.Payload != nil
			}
			v, ok := docField(d, target)
			return []byte(v), ok
		}
		set.Match(get, d, func(h match.Hit) {
			if d.ID == m.resumeSrc && m.resumeRules[h.Rule.ID] {
				return
			}
			f := map[string]string{"rule_id": h.Rule.ID, "src_id": strconv.FormatUint(d.ID, 10)}
			if h.End >= 0 {
				f["end"] = strconv.Itoa(h.End)
			}
			for _, k := range m.spec.Keep {
				if v, ok := docField(d, k); ok {
					f[k] = v
				}
			}
			rd := h.Rule.Data.(segment.Document)
			cols := m.spec.RuleCols
			if len(cols) == 0 {
				cols = []string{"name", "severity"}
			}
			for _, k := range cols {
				if v, ok := docField(rd, k); ok {
					name := k
					if keepSet[k] || name == "rule_id" || name == "src_id" || name == "end" {
						name = "rule_" + k
					}
					f[name] = v
				}
			}
			alerts = append(alerts, segment.Document{Fields: f})
		})
	}
	if len(alerts) > 0 {
		if err := m.c.insertDocs(dst, alerts); err != nil {
			return 0, err
		}
	}
	upTo := docs[len(docs)-1].ID
	if err := writeFileAtomic(m.c.matcherCkpt(m.spec.Name), strconv.FormatUint(upTo, 10)); err != nil {
		return upTo, err
	}
	m.mu.Lock()
	m.resumeSrc, m.resumeRules = 0, nil
	m.status.Checkpoint = upTo
	m.status.Checked += uint64(len(docs))
	m.status.Alerts += uint64(len(alerts))
	m.status.State, m.status.LastError = "running", ""
	m.mu.Unlock()
	return upTo, nil
}

// MatcherStatuses reports every matcher, sorted by name.
func (c *Catalog) MatcherStatuses() []MatcherStatus {
	c.mu.RLock()
	defer c.mu.RUnlock()
	out := make([]MatcherStatus, 0, len(c.matchers))
	for _, m := range c.matchers {
		m.mu.Lock()
		st := m.status
		m.mu.Unlock()
		if src, ok := c.tables[m.spec.From]; ok {
			st.Durable = targetDurable(src.target)
		}
		out = append(out, st)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

type CreateMatcherStmt struct {
	IfNotExists bool
	Spec        MatcherSpec
}

func (p *parser) parseCreateMatcher() (*CreateMatcherStmt, error) {
	p.next() // CREATE
	p.next() // MATCHER
	st := &CreateMatcherStmt{}
	var err error
	if st.IfNotExists, err = p.parseIfNotExists(); err != nil {
		return nil, err
	}
	name, ok := p.next()
	if !ok || name.kind == "sym" {
		return nil, fmt.Errorf("expected matcher name")
	}
	st.Spec.Name = strings.ToLower(name.val)
	for _, kw := range []string{"FROM", "RULES", "INTO"} {
		if !p.matchUpper(kw) {
			return nil, fmt.Errorf("expected %s <table>", kw)
		}
		t, ok := p.next()
		if !ok || t.kind == "sym" {
			return nil, fmt.Errorf("expected a table after %s", kw)
		}
		v := strings.ToLower(t.val)
		switch kw {
		case "FROM":
			st.Spec.From = v
		case "RULES":
			st.Spec.Rules = v
		default:
			st.Spec.Into = v
		}
	}
	if p.matchUpper("WITH") {
		opts, err := p.parseOptionList()
		if err != nil {
			return nil, err
		}
		list := func(v string) []string {
			var out []string
			for _, c := range strings.Split(v, ",") {
				if c = strings.ToLower(strings.TrimSpace(c)); c != "" {
					out = append(out, c)
				}
			}
			return out
		}
		for k, v := range opts {
			switch k {
			case "keep":
				st.Spec.Keep = list(v)
			case "rule_cols":
				st.Spec.RuleCols = list(v)
			case "start":
				st.Spec.Start = strings.ToLower(v)
				if st.Spec.Start != "now" && st.Spec.Start != "beginning" {
					return nil, fmt.Errorf("start must be now or beginning")
				}
			case "batch":
				n, err := strconv.Atoi(v)
				if err != nil || n <= 0 {
					return nil, fmt.Errorf("batch must be a positive number")
				}
				st.Spec.Batch = n
			default:
				return nil, fmt.Errorf("unknown matcher option %q (want keep, rule_cols, start or batch)", k)
			}
		}
	}
	return st, nil
}

func (c *Catalog) execCreateMatcher(s *CreateMatcherStmt) (*Result, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	spec := s.Spec
	if _, ok := c.matchers[spec.Name]; ok {
		if s.IfNotExists {
			return &Result{Command: "CREATE MATCHER"}, nil
		}
		return nil, fmt.Errorf("matcher %q already exists", spec.Name)
	}
	_ = os.Remove(c.matcherCkpt(spec.Name))
	if spec.Start == "now" {
		if src, ok := c.tables[spec.From]; ok {
			if err := writeFileAtomic(c.matcherCkpt(spec.Name), strconv.FormatUint(targetDurable(src.target), 10)); err != nil {
				return nil, err
			}
		}
	}
	if err := c.startMatcherLocked(spec); err != nil {
		return nil, err
	}
	if err := c.persistLocked(); err != nil {
		c.matchers[spec.Name].stop()
		delete(c.matchers, spec.Name)
		return nil, err
	}
	return &Result{Command: "CREATE MATCHER", Affected: 1}, nil
}

func (c *Catalog) dropMatcherLocked(name string, ifExists bool) (*Result, error) {
	m, ok := c.matchers[name]
	if !ok {
		if ifExists {
			return &Result{Command: "DROP MATCHER"}, nil
		}
		return nil, fmt.Errorf("matcher %q does not exist", name)
	}
	m.stop()
	delete(c.matchers, name)
	if err := c.persistLocked(); err != nil {
		return nil, err
	}
	_ = os.Remove(c.matcherCkpt(name))
	return &Result{Command: "DROP MATCHER", Affected: 1}, nil
}

func (c *Catalog) showMatchers(res *Result) {
	c.mu.RLock()
	specs := map[string]MatcherSpec{}
	for n, m := range c.matchers {
		specs[n] = m.spec
	}
	c.mu.RUnlock()
	for _, st := range c.MatcherStatuses() {
		sp := specs[st.Name]
		res.Rows = append(res.Rows, map[string]any{
			"name": st.Name, "from": sp.From, "rules_table": sp.Rules, "into": sp.Into,
			"rules": st.Rules, "bad_rules": st.BadRules, "unfiltered": st.Unfiltered,
			"checkpoint": st.Checkpoint, "lag": st.Durable - min(st.Durable, st.Checkpoint),
			"checked": st.Checked, "alerts": st.Alerts, "state": st.State,
			"last_error": st.LastError, "rule_error": st.RuleError,
		})
	}
}

// usedBy names the pipeline or matcher that uses a table ("" when none); c.mu is held.
func (c *Catalog) usedByLocked(table string) string {
	for _, pl := range c.pipes {
		if pl.spec.From == table || pl.spec.Into == table {
			return "pipeline " + pl.spec.Name
		}
	}
	for _, m := range c.matchers {
		if m.spec.From == table || m.spec.Into == table || m.spec.Rules == table {
			return "matcher " + m.spec.Name
		}
	}
	return ""
}
