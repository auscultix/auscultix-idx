package dsl

// Tokenizing rules for the full-text index, defined as data and chosen per column:
//
//	CREATE ANALYZER kr WITH (tokenizer='ngram', min='2', max='2', filters='lower')
//	CREATE ANALYZER logw WITH (tokenizer='pattern', pattern='[\s,;=]+', filters='lower,stop,length', stopwords='the,a', min_len='2')
//	CREATE TABLE frames (msg TEXT) WITH (type='raw', analyzers='payload=bytes3, msg=kr')
//	SELECT analyze('Hello World', 'trigram')            -- the terms, as a JSON array
//
// Built in: standard (the default rules), word, whitespace, keyword, trigram, bigram, bytes3,
// bytes4. A table keeps a copy of each analyzer it uses, so redefining or dropping an analyzer
// later never changes how an existing table was indexed. Columns with an n-gram analyzer
// (ngram, bytes) also serve CONTAINS from the index; = and MATCH use any analyzer.

import (
	"fmt"
	"sort"
	"strings"
	"sync"

	"auscultix-idx/pkg/segment"
	"auscultix-idx/pkg/tokenizer"
)

type analyzerEntry struct {
	a      *tokenizer.Analyzer
	owners map[*Catalog]bool
}

var (
	analyzersMu sync.RWMutex
	analyzerReg = map[string]*analyzerEntry{}
)

func lookupAnalyzerSpec(c *Catalog, name string) (tokenizer.Spec, bool) {
	if c != nil {
		if sp, ok := c.analyzers[name]; ok {
			return sp, true
		}
	}
	sp, ok := tokenizer.Builtin[name]
	return sp, ok
}

func compiledAnalyzer(name string) (*tokenizer.Analyzer, error) {
	analyzersMu.RLock()
	e := analyzerReg[name]
	analyzersMu.RUnlock()
	if e != nil {
		return e.a, nil
	}
	if sp, ok := tokenizer.Builtin[name]; ok {
		return tokenizer.Compile(sp)
	}
	return nil, fmt.Errorf("unknown analyzer %q", name)
}

func registerAnalyzer(c *Catalog, sp tokenizer.Spec) error {
	a, err := tokenizer.Compile(sp)
	if err != nil {
		return err
	}
	analyzersMu.Lock()
	defer analyzersMu.Unlock()
	if e := analyzerReg[sp.Name]; e != nil {
		others := len(e.owners)
		if e.owners[c] {
			others--
		}
		if others > 0 && fmt.Sprint(e.a.Spec) != fmt.Sprint(sp) {
			return fmt.Errorf("analyzer %q is defined differently in another open database", sp.Name)
		}
		e.a = a
		e.owners[c] = true
		return nil
	}
	analyzerReg[sp.Name] = &analyzerEntry{a: a, owners: map[*Catalog]bool{c: true}}
	return nil
}

func unregisterAnalyzer(c *Catalog, name string) {
	analyzersMu.Lock()
	defer analyzersMu.Unlock()
	if e := analyzerReg[name]; e != nil {
		delete(e.owners, c)
		if len(e.owners) == 0 {
			delete(analyzerReg, name)
		}
	}
}

// resolveTableAnalyzers turns analyzers='col=name, ...' into copies of the definitions.
func (c *Catalog) resolveTableAnalyzers(opt string) (map[string]tokenizer.Spec, error) {
	if strings.TrimSpace(opt) == "" {
		return nil, nil
	}
	out := map[string]tokenizer.Spec{}
	for _, part := range strings.Split(opt, ",") {
		col, name, ok := strings.Cut(strings.TrimSpace(part), "=")
		col, name = strings.ToLower(strings.TrimSpace(col)), strings.ToLower(strings.TrimSpace(name))
		if !ok || col == "" || name == "" {
			return nil, fmt.Errorf("analyzers: want 'column=analyzer, ...', got %q", part)
		}
		sp, found := lookupAnalyzerSpec(c, name)
		if !found {
			return nil, fmt.Errorf("unknown analyzer %q (CREATE ANALYZER first)", name)
		}
		if _, err := tokenizer.Compile(sp); err != nil {
			return nil, err
		}
		out[col] = sp
	}
	return out, nil
}

type CreateAnalyzerStmt struct {
	IfNotExists bool
	Spec        tokenizer.Spec
}

func (p *parser) parseCreateAnalyzer() (*CreateAnalyzerStmt, error) {
	p.next() // CREATE
	p.next() // ANALYZER
	st := &CreateAnalyzerStmt{}
	var err error
	if st.IfNotExists, err = p.parseIfNotExists(); err != nil {
		return nil, err
	}
	name, ok := p.next()
	if !ok || name.kind == "sym" {
		return nil, fmt.Errorf("expected analyzer name")
	}
	st.Spec.Name = strings.ToLower(name.val)
	if !p.matchUpper("WITH") {
		return nil, fmt.Errorf("expected WITH (tokenizer='...', ...)")
	}
	opts, err := p.parseOptionList()
	if err != nil {
		return nil, err
	}
	st.Spec.Tokenizer = strings.ToLower(opts["tokenizer"])
	delete(opts, "tokenizer")
	for _, f := range strings.Split(opts["filters"], ",") {
		if f = strings.ToLower(strings.TrimSpace(f)); f != "" {
			st.Spec.Filters = append(st.Spec.Filters, f)
		}
	}
	delete(opts, "filters")
	if len(opts) > 0 {
		st.Spec.Options = opts
	}
	return st, nil
}

func (c *Catalog) execCreateAnalyzer(s *CreateAnalyzerStmt) (*Result, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	name := s.Spec.Name
	if _, ok := tokenizer.Builtin[name]; ok {
		return nil, fmt.Errorf("analyzer %q is built in", name)
	}
	if _, ok := c.analyzers[name]; ok {
		if s.IfNotExists {
			return &Result{Command: "CREATE ANALYZER"}, nil
		}
		return nil, fmt.Errorf("analyzer %q already exists", name)
	}
	if err := registerAnalyzer(c, s.Spec); err != nil {
		return nil, err
	}
	c.analyzers[name] = s.Spec
	if err := c.persistLocked(); err != nil {
		delete(c.analyzers, name)
		unregisterAnalyzer(c, name)
		return nil, err
	}
	return &Result{Command: "CREATE ANALYZER", Affected: 1}, nil
}

func (c *Catalog) dropAnalyzerLocked(name string, ifExists bool) (*Result, error) {
	sp, ok := c.analyzers[name]
	if !ok {
		if ifExists {
			return &Result{Command: "DROP ANALYZER"}, nil
		}
		return nil, fmt.Errorf("analyzer %q does not exist", name)
	}
	delete(c.analyzers, name)
	if err := c.persistLocked(); err != nil {
		c.analyzers[name] = sp
		return nil, err
	}
	unregisterAnalyzer(c, name)
	return &Result{Command: "DROP ANALYZER", Affected: 1}, nil
}

func (c *Catalog) showAnalyzers(res *Result) {
	c.mu.RLock()
	all := map[string]tokenizer.Spec{}
	for n, sp := range tokenizer.Builtin {
		all[n] = sp
	}
	for n, sp := range c.analyzers {
		all[n] = sp
	}
	c.mu.RUnlock()
	names := make([]string, 0, len(all))
	for n := range all {
		names = append(names, n)
	}
	sort.Strings(names)
	for _, n := range names {
		sp := all[n]
		_, builtin := tokenizer.Builtin[n]
		opts := make([]string, 0, len(sp.Options))
		for k, v := range sp.Options {
			opts = append(opts, k+"="+v)
		}
		sort.Strings(opts)
		res.Rows = append(res.Rows, map[string]any{"name": n, "tokenizer": sp.Tokenizer, "filters": strings.Join(sp.Filters, ","),
			"options": strings.Join(opts, ","), "builtin": builtin})
	}
}

// evalAnalyze is analyze(text, 'analyzer'): the terms as a JSON array.
func evalAnalyze(args []ScalarExpr, d segment.Document) (string, bool, bool) {
	if len(args) != 2 {
		return "", true, true
	}
	v, n1 := args[0].Eval(d)
	name, n2 := args[1].Eval(d)
	if n1 || n2 {
		return "", true, true
	}
	a, err := compiledAnalyzer(strings.ToLower(name))
	if err != nil {
		return "", true, true
	}
	terms := a.Terms([]byte(v))
	out := make([]any, len(terms))
	for i, t := range terms {
		out[i] = strings.ToValidUTF8(t, "�")
	}
	return encodeJSON(out), false, true
}
