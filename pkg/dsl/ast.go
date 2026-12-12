package dsl

import (
	"encoding/json"
	"fmt"
	"strings"
	"unicode"

	"auscultix-idx/pkg/segment"
)

type token struct {
	kind string // ident, str, num, sym
	val  string
	pos  int // byte offsets in the statement text (for SQLite-style column names)
	end  int
}

func lex(s string) ([]token, error) {
	var out []token
	mark := 0 // start of the token being read
	for i := 0; i < len(s); {
		if n := len(out); n > 0 && out[n-1].end == 0 {
			out[n-1].pos, out[n-1].end = mark, i
		}
		mark = i
		ch := s[i]
		if unicode.IsSpace(rune(ch)) {
			i++
			continue
		}
		if ch == '-' && i+1 < len(s) && s[i+1] == '-' {
			for i < len(s) && s[i] != '\n' {
				i++
			}
			continue
		}
		if ch == '\'' || ch == '"' {
			q := ch
			i++
			var b strings.Builder
			closed := false
			for i < len(s) {
				if s[i] == q {
					if i+1 < len(s) && s[i+1] == q {
						b.WriteByte(q)
						i += 2
						continue
					}
					closed = true
					i++
					break
				}
				b.WriteByte(s[i])
				i++
			}
			if !closed {
				return nil, fmt.Errorf("unterminated string literal")
			}
			out = append(out, token{kind: "str", val: b.String()})
			continue
		}
		if strings.HasPrefix(s[i:], "->>") {
			out = append(out, token{kind: "sym", val: "->>"})
			i += 3
			continue
		}
		if i+1 < len(s) {
			two := s[i : i+2]
			if two == "->" {
				out = append(out, token{kind: "sym", val: two})
				i += 2
				continue
			}
			if two == "<=" || two == ">=" || two == "!=" || two == "<>" || two == "||" {
				out = append(out, token{kind: "sym", val: two})
				i += 2
				continue
			}
		}
		if ch == '?' {
			out = append(out, token{kind: "param", val: "?"})
			i++
			continue
		}
		if ch == '$' && i+1 < len(s) && s[i+1] >= '0' && s[i+1] <= '9' {
			start := i + 1
			i++
			for i < len(s) && s[i] >= '0' && s[i] <= '9' {
				i++
			}
			out = append(out, token{kind: "param", val: s[start:i]})
			continue
		}
		if strings.ContainsRune("(),=*;<>.", rune(ch)) || ch == '+' || ch == '/' || ch == '%' {
			out = append(out, token{kind: "sym", val: string(ch)})
			i++
			continue
		}
		isBinaryMinus := len(out) > 0 && (out[len(out)-1].kind == "ident" || out[len(out)-1].kind == "num" || out[len(out)-1].val == ")")
		if ch == '-' && (isBinaryMinus || i+1 >= len(s) || s[i+1] < '0' || s[i+1] > '9') {
			out = append(out, token{kind: "sym", val: "-"})
			i++
			continue
		}
		if (ch >= '0' && ch <= '9') || (ch == '-' && i+1 < len(s) && s[i+1] >= '0' && s[i+1] <= '9') {
			start := i
			if ch == '-' {
				i++
			}
			hasDot := false
			for i < len(s) && ((s[i] >= '0' && s[i] <= '9') || (s[i] == '.' && !hasDot)) {
				if s[i] == '.' {
					hasDot = true
				}
				i++
			}
			out = append(out, token{kind: "num", val: s[start:i]})
			continue
		}
		if unicode.IsLetter(rune(ch)) || ch == '_' {
			start := i
			for i < len(s) && (unicode.IsLetter(rune(s[i])) || unicode.IsDigit(rune(s[i])) || s[i] == '_' || (s[i] == '-' && !strings.HasPrefix(s[i:], "->")) || s[i] == ':') {
				i++
			}
			out = append(out, token{kind: "ident", val: s[start:i]})
			continue
		}
		return nil, fmt.Errorf("unexpected character %q", ch)
	}
	if n := len(out); n > 0 && out[n-1].end == 0 {
		out[n-1].pos, out[n-1].end = mark, len(s)
	}
	return out, nil
}

type SelectItem struct {
	Func     string // "", COUNT, SUM, AVG, MIN, MAX
	Distinct bool
	Col      string // *, key, payload, doc_id, or field name
	Alias    string
	Expr     ScalarExpr
}

// hasScalarItem: a result column computes LENGTH, which the fast path returns as text. JSON
// functions stay on the fast path, which keeps nested JSON values as JSON.
func hasScalarItem(s *SelectStmt) bool {
	found := false
	for _, it := range s.Items {
		if it.Expr != nil {
			if scalarUses(it.Expr, func(n string) bool { return jsonFuncs[n] }) {
				return false
			}
			found = found || scalarUses(it.Expr, func(n string) bool { return n == "LENGTH" })
		}
	}
	return found
}

func scalarUses(e ScalarExpr, match func(string) bool) bool {
	switch x := e.(type) {
	case *scalarFunc:
		if match(strings.ToUpper(x.name)) {
			return true
		}
		for _, a := range x.args {
			if scalarUses(a, match) {
				return true
			}
		}
	case *scalarBin:
		return scalarUses(x.left, match) || scalarUses(x.right, match)
	}
	return false
}

type OrderItem struct {
	Col    string
	Desc   bool
	NoCase bool
}

type Expr interface {
	isExpr()
}

type BinaryExpr struct {
	Op    string // AND, OR
	Left  Expr
	Right Expr
}

func (*BinaryExpr) isExpr() {}

type NotExpr struct {
	Inner Expr
}

func (*NotExpr) isExpr() {}

type CompareExpr struct {
	Col    string
	Op     string // =, !=, <, <=, >, >=, LIKE, CONTAINS, MATCH
	Val    string
	ValCol string // non-empty when RHS is a column reference (e.g. t.fingerprint = f.fingerprint)
}

func (*CompareExpr) isExpr() {}

type InExpr struct {
	Col      string
	Negate   bool
	Vals     []string
	Subquery *SelectStmt
}

func (*InExpr) isExpr() {}

type BetweenExpr struct {
	Col    string
	Negate bool
	Low    string
	High   string
}

func (*BetweenExpr) isExpr() {}

type IsNullExpr struct {
	Col    string
	Negate bool
}

func (*IsNullExpr) isExpr() {}

type JoinClause struct {
	Type     string // "INNER" | "LEFT"
	Table    string
	Alias    string
	LeftCol  string
	RightCol string
	On       Expr
}

type SelectStmt struct {
	Distinct bool
	Items    []SelectItem
	Table    string
	Alias    string
	Join     *JoinClause
	Joins    []*JoinClause
	Where    Expr
	GroupBy  []string
	Having   Expr
	OrderBy  []OrderItem
	Limit    int
	Offset   int
	gen      *gSelect // the same statement read by the general parser (joins, GROUP BY)
}

type ConflictSetVal struct {
	Literal     string
	ExcludedCol string
	IsNull      bool
	// Fn computes the value from the existing row and the row that was refused (excluded)
	Fn func(prev, excluded segment.Document) (string, bool, error)
}

type InsertStmt struct {
	Command        string // INSERT | UPSERT | APPEND
	ConflictPolicy string // "" | "REPLACE" | "IGNORE" | "UPDATE"
	ConflictCols   []string
	ConflictSets   map[string]ConflictSetVal
	ConflictWhere  Expr
	// ConflictWhereFn is a DO UPDATE ... WHERE read by the general parser
	ConflictWhereFn func(prev, excluded segment.Document) (bool, error)
	Table           string
	Alias           string
	Cols            []string
	Rows            [][]string
	RowNulls        [][]bool
}

type UpdateStmt struct {
	Table    string
	Sets     map[string]string
	SetNulls map[string]bool
	SetExprs map[string]ScalarExpr
	Where    Expr
}

type DeleteStmt struct {
	Table string
	Where Expr
}

type SimpleStmt struct {
	Command string // COMPACT | SEAL | VERIFY | STATS
	Table   string
}

type ColumnDef struct {
	Name       string      `json:"name"`
	Type       string      `json:"type"`
	NotNull    bool        `json:"notNull,omitempty"`
	HasDefault bool        `json:"hasDefault,omitempty"`
	Default    string      `json:"default,omitempty"` // literal, or CURRENT_TIMESTAMP / CURRENT_DATE / CURRENT_TIME
	Ref        *ForeignKey `json:"ref,omitempty"`
}

// ForeignKey: the column holds a key of another table. OnDelete is what happens to this
// row when that row goes: CASCADE (delete it), SET NULL, or NO ACTION / RESTRICT (refuse
// the delete while rows point at it).
type ForeignKey struct {
	Table    string `json:"table"`
	Column   string `json:"column,omitempty"` // empty: the other table's primary key
	OnDelete string `json:"onDelete,omitempty"`
}

type CreateTableStmt struct {
	SQL         string            `json:"sql,omitempty"` // the statement as written (sqlite_master)
	Table       string            `json:"table"`
	IfNotExists bool              `json:"ifNotExists,omitempty"`
	Columns     []ColumnDef       `json:"columns,omitempty"`
	AutoIncCol  string            `json:"autoIncCol,omitempty"`
	PrimaryKey  []string          `json:"primaryKey,omitempty"`
	UniqueKeys  [][]string        `json:"uniqueKeys,omitempty"`
	Mode        string            `json:"mode"`           // "mutable" | "append_only"
	Layout      string            `json:"layout"`         // "hybrid" | "row" | "columnar"
	Sync        string            `json:"sync,omitempty"` // "never" | "batch" | "always"
	Options     map[string]string `json:"options,omitempty"`
}

type CreateIndexStmt struct {
	Name        string
	Table       string
	Column      string
	Columns     []string // more than one column: (a, b, ...)
	Unique      bool
	IfNotExists bool
}

type DropTableStmt struct {
	Table    string
	IfExists bool
}

type ShowTablesStmt struct{}

type DescribeTableStmt struct {
	Table string
}

type AlterTableStmt struct {
	Table  string
	Column ColumnDef
	ColSQL string // the column definition as written
	Drop   string // ALTER TABLE t DROP [COLUMN] c
}

type TxStmt struct {
	Action string // BEGIN | COMMIT | ROLLBACK
}

type BackupStmt struct {
	DestDir string
}

type parser struct {
	toks []token
	pos  int
	src  string // statement text, for column names
	aggs *aggSink
}

func (p *parser) peek() (token, bool) {
	if p.pos >= len(p.toks) {
		return token{}, false
	}
	return p.toks[p.pos], true
}

func (p *parser) peekUpper() string {
	if p.pos >= len(p.toks) {
		return ""
	}
	return strings.ToUpper(p.toks[p.pos].val)
}

func (p *parser) next() (token, bool) {
	if p.pos >= len(p.toks) {
		return token{}, false
	}
	t := p.toks[p.pos]
	p.pos++
	return t, true
}

func (p *parser) matchUpper(kw string) bool {
	if p.peekUpper() == kw {
		p.pos++
		return true
	}
	return false
}

func (p *parser) expectSym(sym string) error {
	t, ok := p.next()
	if !ok || t.val != sym {
		return fmt.Errorf("expected %q, got %q", sym, t.val)
	}
	return nil
}

func parseStatements(sql string) ([]any, error) {
	return parseStatementsParams(sql, nil)
}

func parseStatementsParams(sql string, params []any) ([]any, error) {
	toks, err := lex(sql)
	if err != nil {
		return nil, err
	}
	if err := bindTokenParams(toks, params); err != nil {
		return nil, err
	}
	p := &parser{toks: toks, src: sql}
	var stmts []any
	for p.pos < len(p.toks) {
		if p.matchUpper(";") {
			continue
		}
		start := p.pos
		stmt, err := p.parseOne()
		if err == nil && p.pos < len(p.toks) && p.toks[p.pos].val != ";" {
			err = fmt.Errorf("unexpected %q after statement", p.toks[p.pos].val)
		}
		if ct, ok := stmt.(*CreateTableStmt); ok && err == nil {
			ct.SQL = p.srcText(start, p.pos)
		}
		if sel, ok := stmt.(*SelectStmt); ok && err == nil && (len(sel.Joins) > 0 || sel.Join != nil || len(sel.GroupBy) > 0 || sel.Having != nil || hasScalarItem(sel)) {
			// keep a general reading too: SQLite results for joins, groups and functions of a
			// column such as length(data), typed as SQLite types them (see preferGeneral)
			end := p.pos
			p.pos = start
			if g, gerr := p.parseGeneral(); gerr == nil {
				sel.gen = g.(*GenSelectStmt).sel
			}
			p.pos = end
		}
		if err != nil || needsGeneral(stmt) {
			// The fast parser covers a subset of SQL. Anything else goes to the general
			// parser and executor (expressions anywhere, subqueries, INSERT ... SELECT ...).
			p.pos = start
			g, gerr := p.parseGeneral()
			if gerr != nil {
				if err == nil {
					err = gerr
				}
				if isGeneralStmtStart(p.toks[start].val) {
					err = gerr
				}
				return nil, err
			}
			stmt = g
		}
		stmts = append(stmts, stmt)
		p.matchUpper(";")
	}
	return stmts, nil
}

func bindTokenParams(toks []token, params []any) error {
	posIdx := 0
	for i := range toks {
		if toks[i].kind != "param" {
			continue
		}
		var idx int
		if toks[i].val == "?" {
			idx = posIdx
			posIdx++
		} else {
			n, err := fmt.Sscanf(toks[i].val, "%d", &idx)
			if err != nil || n != 1 || idx <= 0 {
				return fmt.Errorf("invalid parameter placeholder $%s", toks[i].val)
			}
			idx-- // 1-based $1 -> 0-based
		}
		if idx < 0 || idx >= len(params) {
			return fmt.Errorf("missing bind parameter #%d (have %d)", idx+1, len(params))
		}
		val := params[idx]
		pos, end := toks[i].pos, toks[i].end
		switch v := val.(type) {
		case nil:
			toks[i] = token{kind: "ident", val: "NULL"}
		case bool:
			if v { // stored as 1 / 0, as SQLite does
				toks[i] = token{kind: "num", val: "1"}
			} else {
				toks[i] = token{kind: "num", val: "0"}
			}
		case float64:
			toks[i] = token{kind: "num", val: formatNum(v)}
		case float32:
			toks[i] = token{kind: "num", val: formatNum(float64(v))}
		case json.Number:
			toks[i] = token{kind: "num", val: v.String()}
		case int, int64, int32, uint, uint64, uint32:
			toks[i] = token{kind: "num", val: fmt.Sprint(v)}
		case []byte:
			toks[i] = token{kind: "str", val: string(v)}
		default:
			toks[i] = token{kind: "str", val: fmt.Sprint(v)}
		}
		toks[i].pos, toks[i].end = pos, end
	}
	return nil
}

// IsReadOnlySQL reports whether every statement in sql is read-only
// (SELECT, SHOW TABLES, DESCRIBE, STATS, VERIFY).
func IsReadOnlySQL(sql string) (bool, error) {
	stmts, err := parseStatements(sql)
	if err != nil {
		return false, err
	}
	for _, st := range stmts {
		if !stmtReadOnly(st) {
			return false, nil
		}
	}
	return true, nil
}

func stmtReadOnly(st any) bool {
	switch s := st.(type) {
	case *SelectStmt, *GenSelectStmt, *PragmaStmt, *ShowTablesStmt, *DescribeTableStmt:
		return true
	case *SimpleStmt:
		return s.Command == "STATS" || s.Command == "VERIFY"
	}
	return false
}

func (p *parser) parseOne() (any, error) {
	kw := p.peekUpper()
	switch kw {
	case "SELECT":
		return p.parseSelect()
	case "INSERT", "UPSERT", "APPEND":
		return p.parseInsert()
	case "UPDATE":
		return p.parseUpdate()
	case "DELETE":
		return p.parseDelete()
	case "CREATE":
		if p.pos+1 < len(p.toks) {
			switch strings.ToUpper(p.toks[p.pos+1].val) {
			case "INDEX":
				return p.parseCreateIndex()
			case "UNIQUE":
				if p.pos+2 < len(p.toks) && strings.EqualFold(p.toks[p.pos+2].val, "INDEX") {
					return p.parseCreateIndex()
				}
			case "FORMAT":
				return p.parseCreateFormat()
			case "PIPELINE":
				return p.parseCreatePipeline()
			case "MATCHER":
				return p.parseCreateMatcher()
			case "ANALYZER":
				return p.parseCreateAnalyzer()
			}
		}
		return p.parseCreateTable()
	case "ALTER":
		return p.parseAlterTable()
	case "DROP":
		if p.pos+1 < len(p.toks) {
			if k := strings.ToUpper(p.toks[p.pos+1].val); k == "FORMAT" || k == "PIPELINE" || k == "MATCHER" || k == "ANALYZER" {
				return p.parseDropObject()
			}
		}
		return p.parseDropTable()
	case "SHOW":
		if p.pos+1 < len(p.toks) {
			if k := strings.ToUpper(p.toks[p.pos+1].val); k == "FORMATS" || k == "PIPELINES" || k == "MATCHERS" || k == "ANALYZERS" {
				p.next()
				p.next()
				return &ShowObjectsStmt{Kind: k}, nil
			}
		}
		return p.parseShow()
	case "DESCRIBE", "DESC":
		return p.parseDescribe()
	case "BEGIN", "COMMIT", "ROLLBACK":
		p.next()
		if kw == "BEGIN" {
			_ = p.matchUpper("TRANSACTION")
		}
		return &TxStmt{Action: kw}, nil
	case "BACKUP":
		p.next()
		_ = p.matchUpper("TO")
		dirTok, ok := p.next()
		if !ok || dirTok.val == ";" {
			return nil, fmt.Errorf("expected backup destination directory")
		}
		return &BackupStmt{DestDir: dirTok.val}, nil
	case "COMPACT", "SEAL", "VERIFY", "STATS":
		p.next()
		tbl := ""
		if t, ok := p.peek(); ok && t.val != ";" {
			tbl = t.val
			p.next()
		}
		return &SimpleStmt{Command: kw, Table: tbl}, nil
	default:
		return nil, fmt.Errorf("unsupported SQL statement %q", kw)
	}
}

func (p *parser) parseCreateTable() (*CreateTableStmt, error) {
	p.next() // CREATE
	if !p.matchUpper("TABLE") {
		return nil, fmt.Errorf("expected TABLE after CREATE")
	}
	st := &CreateTableStmt{
		Mode:    "mutable",
		Layout:  "hybrid",
		Options: map[string]string{},
	}
	if p.matchUpper("IF") {
		if !p.matchUpper("NOT") || !p.matchUpper("EXISTS") {
			return nil, fmt.Errorf("expected IF NOT EXISTS")
		}
		st.IfNotExists = true
	}
	tblTok, ok := p.next()
	if !ok || tblTok.val == ";" || tblTok.val == "(" {
		return nil, fmt.Errorf("expected table name")
	}
	st.Table = strings.ToLower(tblTok.val)

	// Optional column definitions: (col1 TYPE1 [PRIMARY KEY AUTOINCREMENT|UNIQUE], ..., [PRIMARY KEY (c1,c2)], [UNIQUE (c1,c2)])
	var fks []pendingFK
	if p.matchUpper("(") {
		for p.pos < len(p.toks) && p.peekUpper() != ")" {
			if p.matchUpper(",") {
				continue
			}
			// Table-level PRIMARY KEY (...) or UNIQUE (...)
			if p.matchUpper("PRIMARY") {
				if !p.matchUpper("KEY") {
					return nil, fmt.Errorf("expected KEY after PRIMARY")
				}
				cols, err := p.parseParenIdentList()
				if err != nil {
					return nil, err
				}
				st.PrimaryKey = cols
				continue
			}
			if p.matchUpper("UNIQUE") {
				cols, err := p.parseParenIdentList()
				if err != nil {
					return nil, err
				}
				st.UniqueKeys = append(st.UniqueKeys, cols)
				continue
			}
			if p.peekUpper() == "FOREIGN" {
				p.next()
				if !p.matchUpper("KEY") {
					return nil, fmt.Errorf("expected KEY after FOREIGN")
				}
				cols, err := p.parseParenIdentList()
				if err != nil {
					return nil, err
				}
				if !p.matchUpper("REFERENCES") {
					return nil, fmt.Errorf("expected REFERENCES after FOREIGN KEY (...)")
				}
				ref, err := p.parseReferences()
				if err != nil {
					return nil, err
				}
				if len(cols) != 1 {
					return nil, fmt.Errorf("FOREIGN KEY over more than one column is not supported")
				}
				fks = append(fks, pendingFK{cols[0], ref})
				continue
			}

			colTok, ok := p.next()
			if !ok {
				return nil, fmt.Errorf("unexpected EOF in column list")
			}
			colName := strings.ToLower(colTok.val)
			var notNull, hasDef bool
			var defVal string
			var ref *ForeignKey
			colType := "STRING"
			if nt, ok := p.peek(); ok && nt.val != "," && nt.val != ")" {
				colType = strings.ToUpper(nt.val)
				p.next()
			}
			// Consume column-level constraints (PRIMARY KEY, AUTOINCREMENT, UNIQUE, NOT NULL, DEFAULT x)
			for p.pos < len(p.toks) && p.peekUpper() != "," && p.peekUpper() != ")" {
				ck := p.peekUpper()
				switch ck {
				case "PRIMARY":
					p.next()
					if !p.matchUpper("KEY") {
						return nil, fmt.Errorf("expected KEY after PRIMARY")
					}
					st.PrimaryKey = []string{colName}
					if p.matchUpper("AUTOINCREMENT") {
						st.AutoIncCol = colName
					} else if strings.HasPrefix(colType, "INT") || strings.HasPrefix(colType, "UINT") {
						// SQLite INTEGER PRIMARY KEY implies auto-increment
						st.AutoIncCol = colName
					}
				case "AUTOINCREMENT":
					p.next()
					st.AutoIncCol = colName
				case "UNIQUE":
					p.next()
					st.UniqueKeys = append(st.UniqueKeys, []string{colName})
				case "NOT":
					p.next()
					if !p.matchUpper("NULL") {
						return nil, fmt.Errorf("expected NULL after NOT in column %s", colName)
					}
					notNull = true
				case "NULL":
					p.next()
				case "DEFAULT":
					p.next()
					v, isNull, err := p.parseDefault()
					if err != nil {
						return nil, fmt.Errorf("column %s: %w", colName, err)
					}
					hasDef, defVal = !isNull, v
				case "REFERENCES":
					p.next()
					r, err := p.parseReferences()
					if err != nil {
						return nil, fmt.Errorf("column %s: %w", colName, err)
					}
					ref = r
				default:
					return nil, fmt.Errorf("unexpected column constraint %q", ck)
				}
			}
			st.Columns = append(st.Columns, ColumnDef{
				Name:       colName,
				Type:       colType,
				NotNull:    notNull,
				HasDefault: hasDef,
				Default:    defVal,
				Ref:        ref,
			})
		}
		if err := p.expectSym(")"); err != nil {
			return nil, err
		}
		for _, fk := range fks {
			found := false
			for i := range st.Columns {
				if st.Columns[i].Name == fk.col {
					st.Columns[i].Ref, found = fk.ref, true
				}
			}
			if !found {
				return nil, fmt.Errorf("FOREIGN KEY: no column %q", fk.col)
			}
		}
	}

	// Optional storage clauses: WITH (mode='...', layout='...') or MODE=... / LAYOUT=... / ENGINE=...
	for p.pos < len(p.toks) && p.peekUpper() != ";" {
		kw := p.peekUpper()
		switch kw {
		case "WITHOUT": // SQLite WITHOUT ROWID: rows are found by the primary key here anyway
			p.next()
			if !p.matchUpper("ROWID") {
				return nil, fmt.Errorf("expected ROWID after WITHOUT")
			}
		case "STRICT", ",":
			p.next()
		case "WITH":
			p.next()
			if err := p.expectSym("("); err != nil {
				return nil, err
			}
			for p.pos < len(p.toks) && p.peekUpper() != ")" {
				if p.matchUpper(",") {
					continue
				}
				kTok, ok := p.next()
				if !ok {
					return nil, fmt.Errorf("unexpected EOF in WITH options")
				}
				if err := p.expectSym("="); err != nil {
					return nil, err
				}
				vTok, ok := p.next()
				if !ok {
					return nil, fmt.Errorf("expected option value for %s", kTok.val)
				}
				if err := applyTableOption(st, kTok.val, vTok.val); err != nil {
					return nil, err
				}
			}
			if err := p.expectSym(")"); err != nil {
				return nil, err
			}
		case "MODE", "LAYOUT", "ENGINE":
			p.next()
			if err := p.expectSym("="); err != nil {
				return nil, err
			}
			vTok, ok := p.next()
			if !ok {
				return nil, fmt.Errorf("expected value for %s", kw)
			}
			if err := applyTableOption(st, kw, vTok.val); err != nil {
				return nil, err
			}
		default:
			return nil, fmt.Errorf("unexpected token %q in CREATE TABLE", kw)
		}
	}
	return st, nil
}

// parseDefault reads a DEFAULT value: a literal, a signed number, NULL, CURRENT_TIMESTAMP/DATE/TIME,
// or one of these in parentheses.
func (p *parser) parseDefault() (string, bool, error) {
	paren := p.matchUpper("(")
	t, ok := p.next()
	if !ok {
		return "", false, fmt.Errorf("expected DEFAULT value")
	}
	val, isNull := t.val, false
	switch {
	case t.kind == "sym" && (t.val == "-" || t.val == "+"):
		n, ok := p.next()
		if !ok || n.kind != "num" {
			return "", false, fmt.Errorf("expected number after %s in DEFAULT", t.val)
		}
		val = strings.TrimPrefix(t.val, "+") + n.val
	case t.kind == "str" || t.kind == "num":
	case t.kind == "ident":
		switch strings.ToUpper(t.val) {
		case "NULL":
			isNull = true
		case "CURRENT_TIMESTAMP", "CURRENT_DATE", "CURRENT_TIME":
			val = strings.ToUpper(t.val)
		case "TRUE":
			val = "1"
		case "FALSE":
			val = "0"
		default:
			return "", false, fmt.Errorf("unsupported DEFAULT %q", t.val)
		}
	default:
		return "", false, fmt.Errorf("unsupported DEFAULT %q", t.val)
	}
	if paren {
		if err := p.expectSym(")"); err != nil {
			return "", false, err
		}
	}
	return val, isNull, nil
}

func applyTableOption(st *CreateTableStmt, key, val string) error {
	k := strings.ToLower(strings.TrimSpace(key))
	v := strings.ToLower(strings.TrimSpace(val))
	st.Options[k] = v
	switch k {
	case "type", "purpose":
		st.Options["type"] = v
	case "fulltext", "time", "parse", "analyzers":
	case "mode":
		switch v {
		case "mutable", "rw", "read_write":
			st.Mode = "mutable"
		case "append_only", "append-only", "appendonly", "worm":
			st.Mode = "append_only"
		default:
			return fmt.Errorf("unsupported table mode %q (want mutable or append_only)", val)
		}
	case "layout", "format":
		switch v {
		case "hybrid", "row", "columnar":
			st.Layout = v
		default:
			return fmt.Errorf("unsupported table layout %q (want hybrid, row, or columnar)", val)
		}
	case "sync":
		switch v {
		case "never", "batch", "always":
			st.Sync = v
		default:
			return fmt.Errorf("unsupported sync policy %q (want never, batch, or always)", val)
		}
	case "engine":
		switch v {
		case "mutable", "store":
			st.Mode = "mutable"
		case "append_only", "append-only", "appendlog", "worm":
			st.Mode = "append_only"
		case "columnar":
			st.Layout = "columnar"
		case "row":
			st.Layout = "row"
		case "hybrid":
			st.Layout = "hybrid"
		default:
			return fmt.Errorf("unsupported engine %q", val)
		}
	}
	return nil
}

func (p *parser) parseDropTable() (*DropTableStmt, error) {
	p.next() // DROP
	if !p.matchUpper("TABLE") {
		return nil, fmt.Errorf("expected TABLE after DROP")
	}
	st := &DropTableStmt{}
	if p.matchUpper("IF") {
		if !p.matchUpper("EXISTS") {
			return nil, fmt.Errorf("expected IF EXISTS")
		}
		st.IfExists = true
	}
	tblTok, ok := p.next()
	if !ok || tblTok.val == ";" {
		return nil, fmt.Errorf("expected table name")
	}
	st.Table = strings.ToLower(tblTok.val)
	return st, nil
}

func (p *parser) parseShow() (*ShowTablesStmt, error) {
	p.next() // SHOW
	if !p.matchUpper("TABLES") {
		return nil, fmt.Errorf("expected TABLES after SHOW")
	}
	return &ShowTablesStmt{}, nil
}

func (p *parser) parseDescribe() (*DescribeTableStmt, error) {
	p.next() // DESCRIBE / DESC
	_ = p.matchUpper("TABLE")
	tblTok, ok := p.next()
	if !ok || tblTok.val == ";" {
		return nil, fmt.Errorf("expected table name")
	}
	return &DescribeTableStmt{Table: strings.ToLower(tblTok.val)}, nil
}

func (p *parser) parseAlterTable() (*AlterTableStmt, error) {
	p.next() // ALTER
	if !p.matchUpper("TABLE") {
		return nil, fmt.Errorf("expected TABLE after ALTER")
	}
	tblTok, ok := p.next()
	if !ok || tblTok.val == ";" {
		return nil, fmt.Errorf("expected table name")
	}
	if p.matchUpper("DROP") {
		_ = p.matchUpper("COLUMN")
		ct, ok := p.next()
		if !ok || ct.val == ";" {
			return nil, fmt.Errorf("expected column name")
		}
		return &AlterTableStmt{Table: strings.ToLower(tblTok.val), Drop: strings.ToLower(ct.val)}, nil
	}
	if !p.matchUpper("ADD") {
		return nil, fmt.Errorf("expected ADD or DROP in ALTER TABLE")
	}
	_ = p.matchUpper("COLUMN")
	colStart := p.pos
	colTok, ok := p.next()
	if !ok || colTok.val == ";" {
		return nil, fmt.Errorf("expected column name")
	}
	col := ColumnDef{Name: strings.ToLower(colTok.val), Type: "STRING"}
	if nt, ok := p.peek(); ok && nt.val != ";" && nt.kind == "ident" {
		switch strings.ToUpper(nt.val) {
		case "NOT", "NULL", "DEFAULT", "REFERENCES", "COLLATE", "UNIQUE", "PRIMARY", "CHECK":
		default:
			col.Type = strings.ToUpper(nt.val)
			p.next()
		}
	}
	for p.pos < len(p.toks) && p.peekUpper() != ";" {
		switch ck := p.peekUpper(); ck {
		case "NOT":
			p.next()
			if !p.matchUpper("NULL") {
				return nil, fmt.Errorf("expected NULL after NOT in column %s", col.Name)
			}
			col.NotNull = true
		case "NULL":
			p.next()
		case "DEFAULT":
			p.next()
			v, isNull, err := p.parseDefault()
			if err != nil {
				return nil, fmt.Errorf("column %s: %w", col.Name, err)
			}
			col.HasDefault, col.Default = !isNull, v
		case "REFERENCES":
			p.next()
			r, err := p.parseReferences()
			if err != nil {
				return nil, fmt.Errorf("column %s: %w", col.Name, err)
			}
			col.Ref = r
		case "COLLATE":
			p.next()
			p.next()
		default:
			return nil, fmt.Errorf("unsupported column constraint %q in ALTER TABLE ADD COLUMN", ck)
		}
	}
	return &AlterTableStmt{Table: strings.ToLower(tblTok.val), Column: col, ColSQL: p.srcText(colStart, p.pos)}, nil
}

func (p *parser) parseSelect() (*SelectStmt, error) {
	p.next() // SELECT
	st := &SelectStmt{Limit: -1}
	if p.matchUpper("DISTINCT") {
		st.Distinct = true
	}
	for p.pos < len(p.toks) && p.peekUpper() != "FROM" {
		if p.matchUpper(",") {
			continue
		}
		item, err := p.parseSelectItem()
		if err != nil {
			return nil, err
		}
		st.Items = append(st.Items, item)
	}
	if !p.matchUpper("FROM") {
		return nil, fmt.Errorf("expected FROM")
	}
	tbl, ok := p.next()
	if !ok {
		return nil, fmt.Errorf("expected table name after FROM")
	}
	st.Table = tbl.val
	if p.matchUpper("AS") {
		if aTok, ok := p.next(); ok {
			st.Alias = strings.ToLower(aTok.val)
		}
	} else if nt := p.peekUpper(); nt != "" && nt != ";" && nt != ")" && nt != "WHERE" && nt != "GROUP" && nt != "HAVING" && nt != "ORDER" && nt != "LIMIT" && nt != "OFFSET" && nt != "JOIN" && nt != "INNER" && nt != "LEFT" {
		st.Alias = strings.ToLower(nt)
		p.next()
	}

	for p.peekUpper() == "INNER" || p.peekUpper() == "LEFT" || p.peekUpper() == "JOIN" {
		joinType := "INNER"
		if p.matchUpper("LEFT") {
			joinType = "LEFT"
			_ = p.matchUpper("OUTER")
		} else {
			_ = p.matchUpper("INNER")
		}
		if !p.matchUpper("JOIN") {
			return nil, fmt.Errorf("expected JOIN")
		}
		jTbl, ok := p.next()
		if !ok {
			return nil, fmt.Errorf("expected table name after JOIN")
		}
		jc := &JoinClause{
			Type:  joinType,
			Table: strings.ToLower(jTbl.val),
		}
		if p.matchUpper("AS") {
			if aTok, ok := p.next(); ok {
				jc.Alias = strings.ToLower(aTok.val)
			}
		} else if nt := p.peekUpper(); nt != "" && nt != "ON" && nt != ";" {
			jc.Alias = strings.ToLower(nt)
			p.next()
		}
		if !p.matchUpper("ON") {
			return nil, fmt.Errorf("expected ON in JOIN clause")
		}
		onExpr, err := p.parseOr()
		if err != nil {
			return nil, err
		}
		jc.On = onExpr
		jc.LeftCol, jc.RightCol = firstJoinCols(onExpr)
		st.Joins = append(st.Joins, jc)
		if st.Join == nil {
			st.Join = jc
		}
	}

	if p.matchUpper("WHERE") {
		ex, err := p.parseOr()
		if err != nil {
			return nil, err
		}
		st.Where = ex
	}
	if p.matchUpper("GROUP") {
		if !p.matchUpper("BY") {
			return nil, fmt.Errorf("expected BY after GROUP")
		}
		for p.pos < len(p.toks) {
			u := p.peekUpper()
			if u == "HAVING" || u == "ORDER" || u == "LIMIT" || u == "OFFSET" || u == ";" || u == ")" {
				break
			}
			if p.matchUpper(",") {
				continue
			}
			g, err := p.parseColRef()
			if err != nil {
				return nil, err
			}
			st.GroupBy = append(st.GroupBy, g)
		}
	}
	if p.matchUpper("HAVING") {
		ex, err := p.parseOr()
		if err != nil {
			return nil, err
		}
		st.Having = ex
	}
	if p.matchUpper("ORDER") {
		if !p.matchUpper("BY") {
			return nil, fmt.Errorf("expected BY after ORDER")
		}
		for p.pos < len(p.toks) {
			u := p.peekUpper()
			if u == "LIMIT" || u == "OFFSET" || u == ";" || u == ")" {
				break
			}
			if p.matchUpper(",") {
				continue
			}
			colTok, err := p.parseColRef()
			if err != nil {
				return nil, err
			}
			noCase := false
			if p.matchUpper("COLLATE") {
				cTok, ok := p.next()
				if !ok {
					return nil, fmt.Errorf("expected collation name after COLLATE")
				}
				if strings.EqualFold(cTok.val, "NOCASE") {
					noCase = true
				}
			}
			desc := false
			if p.matchUpper("DESC") {
				desc = true
			} else {
				p.matchUpper("ASC")
			}
			st.OrderBy = append(st.OrderBy, OrderItem{Col: colTok, Desc: desc, NoCase: noCase})
		}
	}
	if p.matchUpper("LIMIT") {
		t, ok := p.next()
		if !ok {
			return nil, fmt.Errorf("expected integer after LIMIT")
		}
		var n int
		_, _ = fmt.Sscanf(t.val, "%d", &n)
		if n >= 0 {
			st.Limit = n
		}
	}
	if p.matchUpper("OFFSET") {
		t, ok := p.next()
		if !ok {
			return nil, fmt.Errorf("expected integer after OFFSET")
		}
		_, _ = fmt.Sscanf(t.val, "%d", &st.Offset)
	}
	return st, nil
}

func (p *parser) parseQualifiedIdent() (string, error) {
	t, ok := p.next()
	if !ok {
		return "", fmt.Errorf("expected identifier")
	}
	ident := strings.ToLower(t.val)
	if p.matchUpper(".") {
		colTok, ok := p.next()
		if !ok {
			return "", fmt.Errorf("expected column name after '.'")
		}
		ident = ident + "." + strings.ToLower(colTok.val)
	}
	return ident, nil
}

func firstJoinCols(ex Expr) (string, string) {
	switch e := ex.(type) {
	case *CompareExpr:
		if e.Op == "=" && e.ValCol != "" {
			return e.Col, e.ValCol
		}
	case *BinaryExpr:
		if e.Op == "AND" {
			if l, r := firstJoinCols(e.Left); l != "" {
				return l, r
			}
			return firstJoinCols(e.Right)
		}
	}
	return "", ""
}

func (p *parser) parseSelectItem() (SelectItem, error) {
	t, ok := p.peek()
	if !ok {
		return SelectItem{}, fmt.Errorf("unexpected EOF in select list")
	}
	if t.val == "*" {
		p.next()
		item := SelectItem{Col: "*"}
		if p.matchUpper("AS") {
			al, ok := p.next()
			if !ok || al.kind == "sym" {
				return SelectItem{}, fmt.Errorf("expected alias after AS")
			}
			item.Alias = strings.ToLower(al.val)
		} else if nt, ok := p.peek(); ok && nt.kind == "ident" && strings.ToUpper(nt.val) != "FROM" {
			p.next()
			item.Alias = strings.ToLower(nt.val)
		}
		if nextUp := p.peekUpper(); nextUp != "," && nextUp != "FROM" {
			return SelectItem{}, fmt.Errorf("unexpected token %q in SELECT list", nextUp)
		}
		return item, nil
	}
	upper := strings.ToUpper(t.val)
	if (upper == "COUNT" || upper == "SUM" || upper == "AVG" || upper == "MIN" || upper == "MAX") && p.pos+1 < len(p.toks) && p.toks[p.pos+1].val == "(" {
		p.next() // func
		p.next() // (
		distinct := false
		if upper == "COUNT" && p.matchUpper("DISTINCT") {
			distinct = true
		}
		var col string
		if p.peekUpper() == "*" {
			p.next()
			col = "*"
		} else {
			c, err := p.parseColRef()
			if err != nil {
				return SelectItem{}, fmt.Errorf("expected column inside %s(...)", upper)
			}
			col = c
		}
		if err := p.expectSym(")"); err != nil {
			return SelectItem{}, err
		}
		item := SelectItem{Func: upper, Distinct: distinct, Col: col}
		if p.matchUpper("AS") {
			al, ok := p.next()
			if !ok || al.kind == "sym" {
				return SelectItem{}, fmt.Errorf("expected alias after AS")
			}
			item.Alias = strings.ToLower(al.val)
		} else if nt, ok := p.peek(); ok && nt.kind == "ident" && strings.ToUpper(nt.val) != "FROM" {
			p.next()
			item.Alias = strings.ToLower(nt.val)
		}
		if nextUp := p.peekUpper(); nextUp != "," && nextUp != "FROM" {
			return SelectItem{}, fmt.Errorf("unexpected token %q in SELECT list", nextUp)
		}
		return item, nil
	}

	ex, err := p.parseScalarExpr()
	if err != nil {
		return SelectItem{}, err
	}
	item := SelectItem{Col: ex.DefaultName(), Expr: ex}
	if sc, ok := ex.(*scalarCol); ok {
		item.Col = sc.col
		item.Expr = nil
	}
	if p.matchUpper("AS") {
		al, ok := p.next()
		if !ok || al.kind == "sym" {
			return SelectItem{}, fmt.Errorf("expected alias after AS")
		}
		item.Alias = strings.ToLower(al.val)
	} else if nt, ok := p.peek(); ok && nt.kind == "ident" && strings.ToUpper(nt.val) != "FROM" {
		p.next()
		item.Alias = strings.ToLower(nt.val)
	}
	if nextUp := p.peekUpper(); nextUp != "," && nextUp != "FROM" {
		return SelectItem{}, fmt.Errorf("unexpected token %q in SELECT list", nextUp)
	}
	return item, nil
}

func (p *parser) parseInsert() (*InsertStmt, error) {
	kw, _ := p.next()
	conflictPolicy := ""
	if p.matchUpper("OR") {
		pol, ok := p.next()
		if !ok {
			return nil, fmt.Errorf("expected REPLACE or IGNORE after OR")
		}
		conflictPolicy = strings.ToUpper(pol.val)
		if conflictPolicy != "REPLACE" && conflictPolicy != "IGNORE" {
			return nil, fmt.Errorf("unsupported INSERT OR %s", conflictPolicy)
		}
	}
	p.matchUpper("INTO")
	tbl, ok := p.next()
	if !ok {
		return nil, fmt.Errorf("expected table name")
	}
	st := &InsertStmt{
		Command:        strings.ToUpper(kw.val),
		ConflictPolicy: conflictPolicy,
		Table:          tbl.val,
	}
	if p.matchUpper("AS") {
		if aTok, ok := p.next(); ok {
			st.Alias = strings.ToLower(aTok.val)
		}
	}
	if p.matchUpper("(") {
		for p.pos < len(p.toks) && p.peekUpper() != ")" {
			if p.matchUpper(",") {
				continue
			}
			c, _ := p.next()
			st.Cols = append(st.Cols, strings.ToLower(c.val))
		}
		if err := p.expectSym(")"); err != nil {
			return nil, err
		}
	}
	if !p.matchUpper("VALUES") {
		return nil, fmt.Errorf("expected VALUES")
	}
	for {
		if err := p.expectSym("("); err != nil {
			return nil, err
		}
		var row []string
		var nulls []bool
		for p.pos < len(p.toks) && p.peekUpper() != ")" {
			if p.matchUpper(",") {
				continue
			}
			v, _ := p.next()
			row = append(row, v.val)
			nulls = append(nulls, v.kind == "ident" && strings.EqualFold(v.val, "NULL"))
		}
		if err := p.expectSym(")"); err != nil {
			return nil, err
		}
		st.Rows = append(st.Rows, row)
		st.RowNulls = append(st.RowNulls, nulls)
		if !p.matchUpper(",") {
			break
		}
	}
	if p.matchUpper("ON") {
		if !p.matchUpper("CONFLICT") {
			return nil, fmt.Errorf("expected CONFLICT after ON")
		}
		if p.peekUpper() == "(" {
			cols, err := p.parseParenIdentList()
			if err != nil {
				return nil, err
			}
			st.ConflictCols = cols
		}
		if !p.matchUpper("DO") {
			return nil, fmt.Errorf("expected DO in ON CONFLICT")
		}
		if p.matchUpper("NOTHING") {
			st.ConflictPolicy = "IGNORE"
		} else if p.matchUpper("UPDATE") {
			if !p.matchUpper("SET") {
				return nil, fmt.Errorf("expected SET after DO UPDATE")
			}
			st.ConflictPolicy = "UPDATE"
			st.ConflictSets = map[string]ConflictSetVal{}
			for p.pos < len(p.toks) && p.peekUpper() != ";" && p.peekUpper() != "WHERE" {
				if p.matchUpper(",") {
					continue
				}
				col, ok := p.next()
				if !ok {
					break
				}
				if err := p.expectSym("="); err != nil {
					return nil, err
				}
				val, ok := p.next()
				if !ok {
					return nil, fmt.Errorf("expected value in DO UPDATE SET")
				}
				if val.kind == "ident" && strings.EqualFold(val.val, "excluded") && p.peekUpper() == "." {
					p.next() // .
					refCol, ok := p.next()
					if !ok {
						return nil, fmt.Errorf("expected column name after excluded.")
					}
					st.ConflictSets[strings.ToLower(col.val)] = ConflictSetVal{
						ExcludedCol: strings.ToLower(refCol.val),
					}
				} else {
					st.ConflictSets[strings.ToLower(col.val)] = ConflictSetVal{
						Literal: val.val,
						IsNull:  val.kind == "ident" && strings.EqualFold(val.val, "NULL"),
					}
				}
			}
			if p.matchUpper("WHERE") {
				ex, err := p.parseOr()
				if err != nil {
					return nil, err
				}
				st.ConflictWhere = ex
			}
		} else {
			return nil, fmt.Errorf("expected NOTHING or UPDATE after DO")
		}
	}
	return st, nil
}

func (p *parser) parseParenIdentList() ([]string, error) {
	if err := p.expectSym("("); err != nil {
		return nil, err
	}
	var cols []string
	for p.pos < len(p.toks) && p.peekUpper() != ")" {
		if p.matchUpper(",") {
			continue
		}
		t, ok := p.next()
		if !ok {
			return nil, fmt.Errorf("unexpected EOF in column list")
		}
		cols = append(cols, strings.ToLower(t.val))
	}
	if err := p.expectSym(")"); err != nil {
		return nil, err
	}
	return cols, nil
}

type pendingFK struct {
	col string
	ref *ForeignKey
}

// parseReferences reads "table [(col)] [ON DELETE action] [ON UPDATE action]" after REFERENCES.
func (p *parser) parseReferences() (*ForeignKey, error) {
	t, ok := p.next()
	if !ok || t.kind == "sym" {
		return nil, fmt.Errorf("expected a table after REFERENCES")
	}
	fk := &ForeignKey{Table: strings.ToLower(t.val), OnDelete: "NO ACTION"}
	if p.peekUpper() == "(" {
		cols, err := p.parseParenIdentList()
		if err != nil {
			return nil, err
		}
		if len(cols) != 1 {
			return nil, fmt.Errorf("REFERENCES over more than one column is not supported")
		}
		fk.Column = cols[0]
	}
	for p.peekUpper() == "ON" {
		p.next()
		ev := p.peekUpper()
		if ev != "DELETE" && ev != "UPDATE" {
			return nil, fmt.Errorf("expected DELETE or UPDATE after ON")
		}
		p.next()
		var act string
		switch {
		case p.matchUpper("CASCADE"):
			act = "CASCADE"
		case p.matchUpper("RESTRICT"):
			act = "RESTRICT"
		case p.matchUpper("SET"):
			if p.matchUpper("NULL") {
				act = "SET NULL"
			} else if p.matchUpper("DEFAULT") {
				return nil, fmt.Errorf("ON %s SET DEFAULT is not supported", ev)
			} else {
				return nil, fmt.Errorf("expected NULL after SET")
			}
		case p.matchUpper("NO"):
			if !p.matchUpper("ACTION") {
				return nil, fmt.Errorf("expected ACTION after NO")
			}
			act = "NO ACTION"
		default:
			return nil, fmt.Errorf("expected CASCADE, SET NULL, RESTRICT or NO ACTION")
		}
		if ev == "DELETE" {
			fk.OnDelete = act
		} else if act != "NO ACTION" && act != "RESTRICT" {
			return nil, fmt.Errorf("ON UPDATE %s is not supported (keys are not changed in place)", act)
		}
	}
	return fk, nil
}

func (p *parser) parseCreateIndex() (*CreateIndexStmt, error) {
	p.next() // CREATE
	unique := p.matchUpper("UNIQUE")
	p.next() // INDEX
	st := &CreateIndexStmt{Unique: unique}
	if p.matchUpper("IF") {
		if !p.matchUpper("NOT") || !p.matchUpper("EXISTS") {
			return nil, fmt.Errorf("expected IF NOT EXISTS")
		}
		st.IfNotExists = true
	}
	nameTok, ok := p.next()
	if !ok {
		return nil, fmt.Errorf("expected index name")
	}
	st.Name = strings.ToLower(nameTok.val)
	if !p.matchUpper("ON") {
		return nil, fmt.Errorf("expected ON in CREATE INDEX")
	}
	tblTok, ok := p.next()
	if !ok {
		return nil, fmt.Errorf("expected table name in CREATE INDEX")
	}
	st.Table = strings.ToLower(tblTok.val)
	if err := p.expectSym("("); err != nil {
		return nil, err
	}
	col, err := p.parseColRef()
	if err != nil {
		return nil, fmt.Errorf("CREATE INDEX expects columns, a path or an expression: (col[, col...])")
	}
	st.Column = col
	st.Columns = []string{strings.ToLower(col)}
	for p.matchUpper(",") {
		t, ok := p.next()
		if !ok || t.kind == "sym" {
			return nil, fmt.Errorf("expected a column in CREATE INDEX")
		}
		st.Columns = append(st.Columns, strings.ToLower(t.val))
	}
	if err := p.expectSym(")"); err != nil {
		return nil, err
	}
	if st.Unique {
		for _, c := range st.Columns {
			if isExprCol(c) || strings.Contains(c, "->") {
				return nil, fmt.Errorf("CREATE UNIQUE INDEX takes plain columns")
			}
		}
	}
	return st, nil
}

func (p *parser) parseUpdate() (*UpdateStmt, error) {
	p.next() // UPDATE
	tbl, ok := p.next()
	if !ok {
		return nil, fmt.Errorf("expected table name")
	}
	if !p.matchUpper("SET") {
		return nil, fmt.Errorf("expected SET")
	}
	st := &UpdateStmt{Table: tbl.val, Sets: map[string]string{}, SetNulls: map[string]bool{}, SetExprs: map[string]ScalarExpr{}}
	for p.pos < len(p.toks) && p.peekUpper() != "WHERE" && p.peekUpper() != ";" {
		if p.matchUpper(",") {
			continue
		}
		col, ok := p.next()
		if !ok {
			break
		}
		if err := p.expectSym("="); err != nil {
			return nil, err
		}
		ex, err := p.parseScalarExpr()
		if err != nil {
			return nil, err
		}
		colLow := strings.ToLower(col.val)
		st.SetExprs[colLow] = ex
		if lit, ok := ex.(*scalarLit); ok {
			if lit.isNull {
				st.Sets[colLow] = "NULL"
				st.SetNulls[colLow] = true
			} else {
				st.Sets[colLow] = lit.val
			}
		} else {
			st.Sets[colLow] = ex.DefaultName()
		}
	}
	if p.matchUpper("WHERE") {
		ex, err := p.parseOr()
		if err != nil {
			return nil, err
		}
		st.Where = ex
	}
	return st, nil
}

func (p *parser) parseDelete() (*DeleteStmt, error) {
	p.next() // DELETE
	p.matchUpper("FROM")
	tbl, ok := p.next()
	if !ok {
		return nil, fmt.Errorf("expected table name")
	}
	st := &DeleteStmt{Table: tbl.val}
	if p.matchUpper("WHERE") {
		ex, err := p.parseOr()
		if err != nil {
			return nil, err
		}
		st.Where = ex
	}
	return st, nil
}

func (p *parser) parseOr() (Expr, error) {
	left, err := p.parseAnd()
	if err != nil {
		return nil, err
	}
	for p.matchUpper("OR") {
		right, err := p.parseAnd()
		if err != nil {
			return nil, err
		}
		left = &BinaryExpr{Op: "OR", Left: left, Right: right}
	}
	return left, nil
}

func (p *parser) parseAnd() (Expr, error) {
	left, err := p.parseNot()
	if err != nil {
		return nil, err
	}
	for p.matchUpper("AND") {
		right, err := p.parseNot()
		if err != nil {
			return nil, err
		}
		left = &BinaryExpr{Op: "AND", Left: left, Right: right}
	}
	return left, nil
}

func (p *parser) parseNot() (Expr, error) {
	if p.matchUpper("NOT") {
		inner, err := p.parseNot()
		if err != nil {
			return nil, err
		}
		return &NotExpr{Inner: inner}, nil
	}
	return p.parsePrimary()
}

func (p *parser) parsePrimary() (Expr, error) {
	if p.matchUpper("(") {
		ex, err := p.parseOr()
		if err != nil {
			return nil, err
		}
		if err := p.expectSym(")"); err != nil {
			return nil, err
		}
		return ex, nil
	}
	col, err := p.parseColRef()
	if err != nil {
		return nil, err
	}
	if p.peekUpper() == "(" {
		// e.g. COUNT(*) in HAVING
		p.next()
		argTok, _ := p.next()
		_ = p.expectSym(")")
		col = col + "(" + strings.ToLower(argTok.val) + ")"
	}

	if p.matchUpper("IS") {
		neg := p.matchUpper("NOT")
		if !p.matchUpper("NULL") {
			return nil, fmt.Errorf("expected NULL after IS")
		}
		return &IsNullExpr{Col: col, Negate: neg}, nil
	}

	neg := p.matchUpper("NOT")
	op := p.peekUpper()
	if op == "IN" {
		p.next()
		if err := p.expectSym("("); err != nil {
			return nil, err
		}
		if p.peekUpper() == "SELECT" {
			sub, err := p.parseSelect()
			if err != nil {
				return nil, err
			}
			if err := p.expectSym(")"); err != nil {
				return nil, err
			}
			return &InExpr{Col: col, Negate: neg, Subquery: sub}, nil
		}
		var vals []string
		for p.pos < len(p.toks) && p.peekUpper() != ")" {
			if p.matchUpper(",") {
				continue
			}
			v, _ := p.next()
			vals = append(vals, v.val)
		}
		if err := p.expectSym(")"); err != nil {
			return nil, err
		}
		return &InExpr{Col: col, Negate: neg, Vals: vals}, nil
	}
	if op == "BETWEEN" {
		p.next()
		low, ok1 := p.next()
		if !ok1 || !p.matchUpper("AND") {
			return nil, fmt.Errorf("expected BETWEEN low AND high")
		}
		high, ok2 := p.next()
		if !ok2 {
			return nil, fmt.Errorf("expected high bound in BETWEEN")
		}
		return &BetweenExpr{Col: col, Negate: neg, Low: low.val, High: high.val}, nil
	}

	opTok, ok := p.next()
	if !ok {
		return nil, fmt.Errorf("expected operator after %q", col)
	}
	valTok, ok := p.next()
	if !ok {
		return nil, fmt.Errorf("expected value after %q", opTok.val)
	}
	var valCol string
	if valTok.kind == "ident" && p.peekUpper() == "." {
		p.next()
		cTok, ok := p.next()
		if !ok || cTok.kind == "sym" {
			return nil, fmt.Errorf("expected column name after '.'")
		}
		valCol = strings.ToLower(valTok.val) + "." + strings.ToLower(cTok.val)
	}
	cmp := &CompareExpr{Col: col, Op: strings.ToUpper(opTok.val), Val: valTok.val, ValCol: valCol}
	if neg {
		return &NotExpr{Inner: cmp}, nil
	}
	return cmp, nil
}
