package dsl

import (
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"

	"auscultix-idx/pkg/columnar"
)

func collectExprCols(ex Expr, out map[string]bool) bool {
	if ex == nil {
		return true
	}
	switch e := ex.(type) {
	case *BinaryExpr:
		return collectExprCols(e.Left, out) && collectExprCols(e.Right, out)
	case *NotExpr:
		return collectExprCols(e.Inner, out)
	case *CompareExpr:
		if e.Col == "payload" || e.Col == "key" || e.Col == "doc_id" || e.Col == "id" {
			return false
		}
		out[e.Col] = true
		return true
	case *InExpr:
		if e.Col == "payload" || e.Col == "key" || e.Col == "doc_id" || e.Col == "id" {
			return false
		}
		out[e.Col] = true
		return true
	case *BetweenExpr:
		if e.Col == "payload" || e.Col == "key" || e.Col == "doc_id" || e.Col == "id" {
			return false
		}
		out[e.Col] = true
		return true
	case *IsNullExpr:
		if e.Col == "payload" || e.Col == "key" || e.Col == "doc_id" || e.Col == "id" {
			return false
		}
		out[e.Col] = true
		return true
	}
	return false
}

func zoneCanSkip(cols *columnar.Reader, ex Expr) bool {
	if cols == nil || ex == nil {
		return false
	}
	switch e := ex.(type) {
	case *BinaryExpr:
		if e.Op == "AND" {
			return zoneCanSkip(cols, e.Left) || zoneCanSkip(cols, e.Right)
		}
		if e.Op == "OR" {
			return zoneCanSkip(cols, e.Left) && zoneCanSkip(cols, e.Right)
		}
	case *BetweenExpr:
		if e.Negate {
			return false
		}
		z, ok := cols.Zone(e.Col)
		if !ok || !z.IsNumeric {
			return false
		}
		lo, errL := strconv.ParseFloat(e.Low, 64)
		hi, errH := strconv.ParseFloat(e.High, 64)
		if errL == nil && errH == nil {
			return z.Max < lo || z.Min > hi
		}
	case *CompareExpr:
		z, ok := cols.Zone(e.Col)
		if !ok || !z.IsNumeric {
			return false
		}
		v, err := strconv.ParseFloat(e.Val, 64)
		if err != nil {
			return false
		}
		switch e.Op {
		case ">":
			return z.Max <= v
		case ">=":
			return z.Max < v
		case "<":
			return z.Min >= v
		case "<=":
			return z.Min > v
		case "=":
			return v < z.Min || v > z.Max
		}
	}
	return false
}

type aggAccum struct {
	keyVals map[string]string
	count   int
	nonNull map[string]int
	sum     map[string]float64
	numCnt  map[string]int
	minVal  map[string]string
	maxVal  map[string]string
}

func tryAggregateColumnar(target Target, s *SelectStmt, colTypes ...map[string]string) ([]map[string]any, bool) {
	segs, memDocs := target.SegmentsSnapshot()
	defer func() {
		for _, seg := range segs {
			seg.Release()
		}
	}()
	if len(segs) == 0 {
		return nil, false // nothing on disk yet: the row path is as fast
	}

	neededCols := map[string]bool{}
	if !collectExprCols(s.Where, neededCols) {
		return nil, false
	}
	for _, g := range s.GroupBy {
		if g == "payload" || g == "key" || g == "doc_id" || g == "id" {
			return nil, false
		}
		neededCols[g] = true
	}
	for _, it := range s.Items {
		if it.Col != "*" {
			if it.Col == "payload" || it.Col == "key" || it.Col == "doc_id" || it.Col == "id" {
				return nil, false
			}
			neededCols[it.Col] = true
		}
	}

	needList := make([]string, 0, len(neededCols))
	for c := range neededCols {
		if isVirtualCol(c) {
			return nil, false
		}
		needList = append(needList, c)
	}
	for _, seg := range segs {
		// Only exact column data (current format, no values borrowed from the payload):
		// version 1 stored an empty string as NULL.
		if !seg.CanProject(needList) {
			return nil, false
		}
	}

	groups := map[string]*aggAccum{}
	var orderKeys []string
	if len(s.GroupBy) == 0 {
		groups[""] = &aggAccum{
			keyVals: map[string]string{},
			nonNull: map[string]int{},
			sum:     map[string]float64{},
			numCnt:  map[string]int{},
			minVal:  map[string]string{},
			maxVal:  map[string]string{},
		}
		orderKeys = []string{""}
	}

	var aggCols []string
	seenCol := map[string]bool{}
	for _, it := range s.Items {
		if it.Func != "" && it.Col != "*" && !seenCol[it.Col] {
			seenCol[it.Col] = true
			aggCols = append(aggCols, it.Col)
		}
	}
	addRow := func(get func(string) (string, bool)) {
		var gkBuilder strings.Builder
		kv := map[string]string{}
		for _, gcol := range s.GroupBy {
			v, _ := get(gcol)
			kv[gcol] = v
			gkBuilder.WriteString(v)
			gkBuilder.WriteByte(0)
		}
		gk := gkBuilder.String()
		acc, ok := groups[gk]
		if !ok {
			acc = &aggAccum{
				keyVals: kv,
				nonNull: map[string]int{},
				sum:     map[string]float64{},
				numCnt:  map[string]int{},
				minVal:  map[string]string{},
				maxVal:  map[string]string{},
			}
			groups[gk] = acc
			orderKeys = append(orderKeys, gk)
		}
		acc.count++
		// Each column once per row, however many aggregates use it.
		for _, col := range aggCols {
			v, has := get(col)
			if !has {
				continue
			}
			acc.nonNull[col]++
			if f, err := strconv.ParseFloat(v, 64); err == nil {
				acc.sum[col] += f
				acc.numCnt[col]++
			}
			if cur, exists := acc.minVal[col]; !exists || compareValues(v, cur) < 0 {
				acc.minVal[col] = v
			}
			if cur, exists := acc.maxVal[col]; !exists || compareValues(v, cur) > 0 {
				acc.maxVal[col] = v
			}
		}
	}

	for _, seg := range segs {
		if zoneCanSkip(seg.Cols, s.Where) {
			continue
		}
		colData := make(map[string]*columnar.ColumnData, len(neededCols))
		for c := range neededCols {
			cd, err := seg.Cols.ReadColumn(c)
			if err != nil || cd == nil {
				return nil, false
			}
			colData[c] = cd
		}

		for rIdx := range seg.Docs {
			if seg.IsDeleted(seg.Docs[rIdx].DocID) {
				continue
			}
			if s.Where != nil && !evalColExpr(colData, rIdx, s.Where) {
				continue
			}
			addRow(func(c string) (string, bool) { return colData[c].ValueAt(rIdx) })
		}
	}
	// Rows not yet flushed to a segment.
	for _, d := range memDocs {
		if s.Where != nil && !evalExpr(d, s.Where) {
			continue
		}
		addRow(func(c string) (string, bool) { return docField(d, c) })
	}

	var rows []map[string]any
	for _, gk := range orderKeys {
		acc := groups[gk]
		row := map[string]any{}
		for _, it := range s.Items {
			outKey := it.Alias
			if outKey == "" {
				if it.Func != "" {
					outKey = strings.ToLower(it.Func) + "(" + it.Col + ")"
				} else {
					outKey = it.Col
				}
			}
			switch it.Func {
			case "":
				row[outKey] = acc.keyVals[it.Col]
			case "COUNT":
				if it.Col == "*" {
					row[outKey] = acc.count
				} else {
					row[outKey] = acc.nonNull[it.Col]
				}
			case "SUM":
				row[outKey] = acc.sum[it.Col]
			case "AVG":
				if acc.numCnt[it.Col] == 0 {
					row[outKey] = 0.0
				} else {
					row[outKey] = math.Round((acc.sum[it.Col]/float64(acc.numCnt[it.Col]))*1000) / 1000
				}
			case "MIN", "MAX":
				v, ok := acc.minVal[it.Col]
				if it.Func == "MAX" {
					v, ok = acc.maxVal[it.Col]
				}
				switch {
				case !ok:
					row[outKey] = nil
				case len(colTypes) > 0:
					row[outKey] = castFieldValue(v, colTypes[0][it.Col]) // as the row path
				default:
					row[outKey] = v
				}
			}
		}
		if s.Having != nil && !evalGroupHaving(row, s.Having) {
			continue
		}
		rows = append(rows, row)
	}

	if len(s.OrderBy) > 0 {
		sort.Slice(rows, func(i, j int) bool {
			for _, o := range s.OrderBy {
				cmp := compareValues(fmt.Sprint(rows[i][o.Col]), fmt.Sprint(rows[j][o.Col]))
				if cmp != 0 {
					if o.Desc {
						return cmp > 0
					}
					return cmp < 0
				}
			}
			return false
		})
	}
	if s.Limit >= 0 && len(rows) > s.Limit {
		rows = rows[:s.Limit]
	}
	return rows, true
}

func evalColExpr(cols map[string]*columnar.ColumnData, rIdx int, ex Expr) bool {
	switch e := ex.(type) {
	case *BinaryExpr:
		if e.Op == "AND" {
			return evalColExpr(cols, rIdx, e.Left) && evalColExpr(cols, rIdx, e.Right)
		}
		return evalColExpr(cols, rIdx, e.Left) || evalColExpr(cols, rIdx, e.Right)
	case *NotExpr:
		return !evalColExpr(cols, rIdx, e.Inner)
	case *IsNullExpr:
		_, ok := cols[e.Col].ValueAt(rIdx)
		if e.Negate {
			return ok
		}
		return !ok
	case *InExpr:
		val, ok := cols[e.Col].ValueAt(rIdx)
		hit := false
		if ok {
			for _, c := range e.Vals {
				if strings.EqualFold(val, c) {
					hit = true
					break
				}
			}
		}
		if e.Negate {
			return !hit
		}
		return hit
	case *BetweenExpr:
		val, ok := cols[e.Col].ValueAt(rIdx)
		hit := ok && compareValues(val, e.Low) >= 0 && compareValues(val, e.High) <= 0
		if e.Negate {
			return !hit
		}
		return hit
	case *CompareExpr:
		val, ok := cols[e.Col].ValueAt(rIdx)
		if !ok {
			return false
		}
		switch e.Op {
		case "=":
			return strings.EqualFold(val, e.Val)
		case "!=", "<>":
			return !strings.EqualFold(val, e.Val)
		case "<":
			return compareValues(val, e.Val) < 0
		case "<=":
			return compareValues(val, e.Val) <= 0
		case ">":
			return compareValues(val, e.Val) > 0
		case ">=":
			return compareValues(val, e.Val) >= 0
		case "LIKE":
			return matchLike(strings.ToLower(val), strings.ToLower(e.Val))
		case "CONTAINS":
			return containsFold(val, e.Val)
		case "MATCH":
			return strings.Contains(strings.ToLower(val), strings.ToLower(e.Val))
		}
	}
	return false
}
