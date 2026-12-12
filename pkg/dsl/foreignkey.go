package dsl

// Foreign keys: a column declared REFERENCES other(col) points at rows of another table.
// When those rows are deleted, ON DELETE says what happens to the rows pointing at them:
// CASCADE deletes them (and so on down), SET NULL clears the column, and NO ACTION or
// RESTRICT (the default) refuses the delete while any row points at it. A delete that has
// such work runs as one transaction, so it happens entirely or not at all.
//
// Inserting or updating a row does not check that the row it points at exists.

import (
	"fmt"
	"sort"
	"strings"

	"auscultix-idx/pkg/segment"
)

type fkChild struct {
	table, col, parentCol, onDelete string
}

// referencingLocked lists the columns of other tables that point at table. Holds c.mu.
func (c *Catalog) referencingLocked(table string) []fkChild {
	var out []fkChild
	for name, mt := range c.tables {
		for _, col := range mt.spec.Columns {
			if col.Ref == nil || col.Ref.Table != table {
				continue
			}
			pc := col.Ref.Column
			if pc == "" {
				if pm := c.tables[table]; pm != nil && len(pm.spec.PrimaryKey) == 1 {
					pc = pm.spec.PrimaryKey[0]
				}
			}
			out = append(out, fkChild{table: name, col: col.Name, parentCol: pc, onDelete: col.Ref.OnDelete})
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].table+"."+out[i].col < out[j].table+"."+out[j].col })
	return out
}

func (c *Catalog) hasReferencing(table string) bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return len(c.referencingLocked(strings.ToLower(table))) > 0
}

// deleteActions applies ON DELETE of every table pointing at the rows about to be deleted.
func (c *Catalog) deleteActions(mt *managedTable, gone []segment.Document, tx *TxState, depth int) error {
	if len(gone) == 0 {
		return nil
	}
	if depth > 32 {
		return fmt.Errorf("foreign keys: delete goes more than 32 tables deep")
	}
	c.mu.RLock()
	kids := c.referencingLocked(mt.spec.Name)
	c.mu.RUnlock()
	for _, k := range kids {
		if k.parentCol == "" {
			return fmt.Errorf("foreign key %s.%s: %s has no single-column primary key to point at", k.table, k.col, mt.spec.Name)
		}
		seen := map[string]bool{}
		var keys []any
		for _, d := range gone {
			if v, ok := docField(d, k.parentCol); ok && !seen[v] {
				seen[v] = true
				keys = append(keys, v)
			}
		}
		for len(keys) > 0 {
			chunk := keys
			if len(chunk) > 500 {
				chunk = chunk[:500]
			}
			keys = keys[len(chunk):]
			marks := strings.TrimSuffix(strings.Repeat("?,", len(chunk)), ",")
			var sql string
			switch k.onDelete {
			case "CASCADE":
				sql = fmt.Sprintf("DELETE FROM %s WHERE %s IN (%s)", k.table, k.col, marks)
			case "SET NULL":
				sql = fmt.Sprintf("UPDATE %s SET %s = NULL WHERE %s IN (%s)", k.table, k.col, k.col, marks)
			default:
				sql = fmt.Sprintf("SELECT COUNT(*) AS n FROM %s WHERE %s IN (%s)", k.table, k.col, marks)
			}
			stmts, err := parseStatementsParams(sql, chunk)
			if err != nil {
				return err
			}
			st := stmts[0]
			if del, ok := st.(*DeleteStmt); ok {
				st = &fkDelete{del, depth + 1}
			}
			res, err := c.execOnTableTx(k.table, st, tx)
			if err != nil {
				return fmt.Errorf("foreign key %s.%s: %w", k.table, k.col, err)
			}
			if k.onDelete != "CASCADE" && k.onDelete != "SET NULL" && len(res.Rows) > 0 && fmt.Sprint(res.Rows[0]["n"]) != "0" {
				return fmt.Errorf("FOREIGN KEY constraint failed: rows of %s still point at %s", k.table, mt.spec.Name)
			}
		}
	}
	return nil
}

// fkDelete is a delete made by a foreign key, with its depth.
type fkDelete struct {
	*DeleteStmt
	depth int
}
